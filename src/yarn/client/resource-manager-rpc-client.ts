import { randomBytes } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { setTimeout as delay } from 'node:timers/promises';
import { YarnConfiguration } from '../../common/config/index.js';
import {
  HadoopRpcAuthenticationException,
  HadoopRpcClient,
  RemoteRpcException,
  type HadoopRpcClientOptions,
  type HadoopRpcToken,
  type ProtobufRpcRequestHeader,
  type RpcCallOptions,
  type RpcResponse,
} from '../../common/ipc/index.js';
import { IOException } from '../../common/io/index.js';
import { parseYarnRpcAddress, type YarnRpcAddress } from '../address.js';

interface ResourceManagerRpcOptions
  extends Omit<HadoopRpcClientOptions, 'host' | 'port' | 'protocolName' | 'configuration'> {
  readonly host?: string;
  readonly port?: number;
  readonly protocolName: string;
  readonly addressKey: string;
  readonly defaultAddress: string;
  readonly configuration: YarnConfiguration;
}

// Hadoop marks these operations idempotent or at most once. The latter use a
// stable RPC client ID and call ID across retries; allocate and heartbeats also
// carry their own response IDs.
const replayableMethods = new Set([
  'getNewApplication', 'submitApplication', 'forceKillApplication', 'getApplicationReport',
  'getApplications', 'getClusterNodes', 'getApplicationAttemptReport', 'getApplicationAttempts',
  'getQueueInfo', 'getQueueUserAcls',
  'getResourceProfiles', 'getResourceProfile', 'getResourceTypeInfo',
  'getContainerReport', 'getContainers',
  'moveApplicationAcrossQueues', 'updateApplicationPriority', 'updateApplicationTimeouts',
  'getClusterMetrics', 'getNodeToLabels', 'getLabelsToNodes', 'getClusterNodeLabels',
  'getClusterNodeAttributes', 'getNodesToAttributes', 'getAttributesToNodes',
  'getNewReservation', 'submitReservation', 'listReservations', 'addToClusterNodeLabels',
  'removeFromClusterNodeLabels', 'replaceLabelsOnNode', 'registerApplicationMaster',
  'updateNodeResource', 'refreshNodesResources', 'getGroupsForUser', 'refreshUserToGroupsMappings',
  'refreshClusterMaxPriority', 'refreshAdminAcls', 'refreshSuperUserGroupsConfiguration', 'refreshServiceAcls', 'refreshQueues',
  'refreshNodes', 'checkForDecommissioningNodes', 'mapAttributesToNodes',
  'allocate', 'finishApplicationMaster', 'registerNodeManager', 'nodeHeartbeat', 'unRegisterNodeManager',
]);

/** RPC connection selection and failover for the ResourceManager protocols. */
export class YarnResourceManagerRpcClient {
  readonly #options: ResourceManagerRpcOptions;
  readonly #endpoints: readonly YarnRpcAddress[];
  readonly #ha: boolean;
  readonly #clientId: Buffer;
  readonly #connections = new Map<number, Promise<HadoopRpcClient>>();
  readonly #maxWaitMs: number;
  readonly #sleepBaseMs: number;
  readonly #sleepMaxMs: number;
  readonly #maxFailovers: number;
  #endpointIndex = 0;
  #generation = 0;
  #nextCallId = 0;
  #closed = false;
  #token: HadoopRpcToken | undefined;

  private constructor(options: ResourceManagerRpcOptions) {
    this.#options = options;
    const { endpoints, ha } = resourceManagerEndpoints(options);
    this.#endpoints = endpoints;
    this.#ha = ha;
    this.#clientId = Buffer.from(options.clientId ?? randomBytes(16));
    this.#token = options.token;
    const config = options.configuration;
    this.#maxWaitMs = Number(config.getLong('yarn.resourcemanager.connect.max-wait.ms', 900_000n));
    const interval = config.getLong('yarn.resourcemanager.connect.retry-interval.ms', 30_000n);
    this.#sleepBaseMs = Number(config.getLong('yarn.client.failover-sleep-base-ms', interval));
    this.#sleepMaxMs = Number(config.getLong('yarn.client.failover-sleep-max-ms', interval));
    const configuredFailovers = config.getInt('yarn.client.failover-max-attempts', -1);
    this.#maxFailovers = configuredFailovers === -1
      ? Math.max(endpoints.length - 1, Math.floor(this.#maxWaitMs / this.#sleepBaseMs))
      : configuredFailovers;
    if (ha && (![this.#maxWaitMs, this.#sleepBaseMs, this.#sleepMaxMs, this.#maxFailovers]
      .every((value) => Number.isSafeInteger(value) && value >= 0) || this.#sleepBaseMs === 0)) {
      throw new RangeError('ResourceManager HA retry settings must be nonnegative and the sleep base must be positive');
    }
  }

  static async connect(options: ResourceManagerRpcOptions): Promise<YarnResourceManagerRpcClient> {
    const client = new YarnResourceManagerRpcClient(options);
    try {
      if (client.#ha) await client.withFailover(async (rpc) => rpc, true);
      else await client.connection();
      return client;
    } catch (error) {
      client.close();
      throw error;
    }
  }

  close(): void {
    this.#closed = true;
    for (const connection of this.#connections.values()) void connection.then((rpc) => rpc.close(), () => undefined);
    this.#connections.clear();
  }

  updateToken(token: HadoopRpcToken): void {
    this.#token = token;
  }

  async callProtobuf(
    header: ProtobufRpcRequestHeader,
    request: Uint8Array,
    options: RpcCallOptions = {},
  ): Promise<RpcResponse> {
    if (!this.#ha) return (await this.connection()).callProtobuf(header, request, options);
    const callId = options.callId ?? this.allocateCallId();
    return this.withFailover(
      (rpc, attempt, timeoutMs) => rpc.callProtobuf(header, request, {
        ...options,
        callId,
        retryCount: (options.retryCount ?? 0) + attempt,
        timeoutMs,
      }),
      replayableMethods.has(header.methodName),
      options.timeoutMs,
    );
  }

  private allocateCallId(): number {
    const id = this.#nextCallId;
    this.#nextCallId = (id + 1) & 0x7fffffff;
    return id;
  }

  private connection(deadline?: number): Promise<HadoopRpcClient> {
    if (this.#closed) return Promise.reject(new IOException('ResourceManager RPC client is closed'));
    const index = this.#endpointIndex;
    const cached = this.#connections.get(index);
    if (cached !== undefined) return cached;
    const endpoint = this.#endpoints[index]!;
    const { host: _host, port: _port, addressKey: _key, defaultAddress: _default, ...options } = this.#options;
    const config = options.configuration;
    const remaining = deadline === undefined ? undefined : Math.max(1, Math.min(Math.ceil(deadline - performance.now()), 2_147_483_647));
    const connectTimeout = options.connectTimeoutMs ?? config.getInt('ipc.client.connect.timeout', 20_000);
    const requestTimeout = options.requestTimeoutMs ?? config.getInt('ipc.client.rpc-timeout.ms', 120_000);
    const bounded = (value: number): number => remaining === undefined ? value : value === 0 ? remaining : Math.min(value, remaining);
    const connection = HadoopRpcClient.connect({
      ...options,
      ...endpoint,
      ...(this.#token === undefined ? {} : { token: this.#token }),
      ...(this.#ha ? {
        clientId: this.#clientId,
        connectRetries: options.connectRetries ?? config.getInt('yarn.client.failover-retries', 0),
        connectTimeoutRetries: options.connectTimeoutRetries ?? config.getInt('yarn.client.failover-retries-on-socket-timeouts', 0),
        connectTimeoutMs: bounded(connectTimeout),
        requestTimeoutMs: bounded(requestTimeout),
      } : {}),
    });
    this.#connections.set(index, connection);
    void connection.catch(() => {
      if (this.#connections.get(index) === connection) this.#connections.delete(index);
    });
    return connection;
  }

  private async withFailover<T>(
    operation: (rpc: HadoopRpcClient, attempt: number, timeoutMs: number) => Promise<T>,
    replayable: boolean,
    requestedTimeout?: number,
  ): Promise<T> {
    const waitLimit = requestedTimeout !== undefined && requestedTimeout > 0
      ? this.#maxWaitMs === 0 ? requestedTimeout : Math.min(this.#maxWaitMs, requestedTimeout)
      : this.#maxWaitMs;
    const deadline = waitLimit === 0 ? undefined : performance.now() + waitLimit;
    const rpcTimeout = requestedTimeout ?? this.#options.requestTimeoutMs
      ?? this.#options.configuration.getInt('ipc.client.rpc-timeout.ms', 120_000);
    for (let attempt = 0; ; attempt += 1) {
      const index = this.#endpointIndex;
      const generation = this.#generation;
      let connected = false;
      let connection: Promise<HadoopRpcClient> | undefined;
      try {
        connection = this.connection(deadline);
        const rpc = await connection;
        connected = true;
        const remaining = deadline === undefined ? undefined : Math.max(1, Math.min(Math.ceil(deadline - performance.now()), 2_147_483_647));
        const timeout = remaining === undefined ? rpcTimeout : rpcTimeout === 0 ? remaining : Math.min(rpcTimeout, remaining);
        return await operation(rpc, attempt, timeout);
      } catch (error) {
        const standby = error instanceof RemoteRpcException && error.remoteClassName.endsWith('StandbyException');
        const endpointAuthentication = !connected && error instanceof HadoopRpcAuthenticationException
          && attempt < this.#endpoints.length - 1;
        const network = error instanceof IOException && !(error instanceof RemoteRpcException)
          && !(error instanceof HadoopRpcAuthenticationException);
        if ((!standby && !endpointAuthentication && !(network && (!connected || replayable))) || attempt >= this.#maxFailovers
          || (deadline !== undefined && performance.now() >= deadline) || this.#closed) throw error;
        if (network) {
          if (connection !== undefined && this.#connections.get(index) === connection) {
            this.#connections.delete(index);
            void connection.then((rpc) => rpc.close(), () => undefined);
          }
        }
        if (generation === this.#generation) {
          this.#endpointIndex = (index + 1) % this.#endpoints.length;
          this.#generation += 1;
        }
        if (attempt > 0 && deadline !== undefined) {
          const ceiling = Math.min(this.#sleepMaxMs, this.#sleepBaseMs * 2 ** Math.min(attempt - 1, 30));
          const wait = Math.min(Math.floor(Math.random() * ceiling), Math.max(0, deadline - performance.now()));
          if (wait > 0) await delay(Math.min(wait, 2_147_483_647));
        }
      }
    }
  }
}

function resourceManagerEndpoints(options: ResourceManagerRpcOptions): { endpoints: YarnRpcAddress[]; ha: boolean } {
  const { configuration: config, addressKey, defaultAddress, host, port } = options;
  const ha = host === undefined && port === undefined && config.getBoolean('yarn.resourcemanager.ha.enabled', false);
  if (!ha) {
    const address = parseYarnRpcAddress(config.getTrimmed(addressKey, defaultAddress));
    return { endpoints: [{ host: host ?? address.host, port: port ?? address.port }], ha: false };
  }
  const ids = config.getTrimmed('yarn.resourcemanager.ha.rm-ids', '').split(/[\s,]+/).filter(Boolean);
  if (ids.length < 2 || new Set(ids).size !== ids.length) {
    throw new IOException('ResourceManager HA requires at least two distinct IDs');
  }
  const defaultPort = parseYarnRpcAddress(defaultAddress).port;
  const endpoints = ids.map((id) => {
    const address = config.getTrimmed(`${addressKey}.${id}`, '');
    if (address.length > 0) return parseYarnRpcAddress(address);
    const hostname = config.getTrimmed(`yarn.resourcemanager.hostname.${id}`, '');
    if (hostname.length === 0) throw new IOException(`Missing ResourceManager address ${addressKey}.${id}`);
    return { host: hostname.replace(/^\[|\]$/g, ''), port: defaultPort };
  });
  return { endpoints, ha: true };
}
