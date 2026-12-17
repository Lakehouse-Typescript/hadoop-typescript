import { randomBytes, randomInt } from 'node:crypto';
import { HdfsConfiguration } from '../../common/config/index.js';
import {
  HadoopRpcAuthenticationException,
  HadoopRpcClient,
  RemoteRpcException,
  type HadoopRpcClientOptions,
  type RpcCallOptions,
  type RpcResponse,
} from '../../common/ipc/index.js';
import { IOException } from '../../common/io/index.js';
import type { ProtobufRpcRequestHeader } from '../../common/ipc/index.js';

export interface HdfsNameNodeRpcEndpoint {
  readonly host: string;
  readonly port: number;
}

export interface HdfsNameNodeFailoverClientOptions {
  readonly endpoints: readonly HdfsNameNodeRpcEndpoint[];
  readonly nameserviceId: string;
  readonly protocolName: string;
  readonly configuration: HdfsConfiguration;
  readonly rpcOptions: Omit<HadoopRpcClientOptions, 'protocolName' | 'configuration'>;
}

type RetryDisposition = 'failover' | 'retry';

const maximumCallId = 0x7fffffff;
const defaultMaximumFailovers = 15;
const defaultMaximumRetries = 10;
const defaultFailoverSleepBaseMs = 500;
const defaultFailoverSleepMaxMs = 15_000;

// Hadoop retries @Idempotent and @AtMostOnce methods; stable call IDs let the
// NameNode retry cache deduplicate @AtMostOnce calls.
const retryableClientProtocolMethods = new Set([
  'abandonBlock',
  'addBlock',
  'addCacheDirective',
  'addCachePool',
  'addErasureCodingPolicies',
  'allowSnapshot',
  'append',
  'cancelDelegationToken',
  'checkAccess',
  'complete',
  'concat',
  'create',
  'createEncryptionZone',
  'createSnapshot',
  'createSymlink',
  'delete',
  'deleteSnapshot',
  'disableErasureCodingPolicy',
  'disallowSnapshot',
  'enableErasureCodingPolicy',
  'finalizeUpgrade',
  'fsync',
  'getAclStatus',
  'getAdditionalDatanode',
  'getBatchedListing',
  'getBlockLocations',
  'getContentSummary',
  'getCurrentEditLogTxid',
  'getDataEncryptionKey',
  'getDatanodeReport',
  'getDatanodeStorageReport',
  'getDelegationToken',
  'getECBlockGroupStats',
  'getECTopologyResultForPolicies',
  'getEZForPath',
  'getEditsFromTxid',
  'getEnclosingRoot',
  'getErasureCodingCodecs',
  'getErasureCodingPolicies',
  'getErasureCodingPolicy',
  'getFileInfo',
  'getFsStats',
  'getFileLinkInfo',
  'getHAServiceState',
  'getLinkTarget',
  'getListing',
  'getLocatedFileInfo',
  'getPreferredBlockSize',
  'getQuotaUsage',
  'getReplicatedBlockStats',
  'getServerDefaults',
  'getSlowDatanodeReport',
  'getSnapshotDiffReport',
  'getSnapshotDiffReportListing',
  'getSnapshotListing',
  'getSnapshottableDirListing',
  'getStats',
  'getStoragePolicies',
  'getStoragePolicy',
  'getXAttrs',
  'isFileClosed',
  'listCacheDirectives',
  'listCachePools',
  'listCorruptFileBlocks',
  'listEncryptionZones',
  'listOpenFiles',
  'listReencryptionStatus',
  'listXAttrs',
  'metaSave',
  'mkdirs',
  'modifyAclEntries',
  'modifyCacheDirective',
  'modifyCachePool',
  'msync',
  'recoverLease',
  'reencryptEncryptionZone',
  'refreshNodes',
  'removeAcl',
  'removeAclEntries',
  'removeCacheDirective',
  'removeCachePool',
  'removeDefaultAcl',
  'removeErasureCodingPolicy',
  'removeXAttr',
  'rename',
  'rename2',
  'renameSnapshot',
  'renewDelegationToken',
  'renewLease',
  'reportBadBlocks',
  'restoreFailedStorage',
  'rollEdits',
  'rollingUpgrade',
  'satisfyStoragePolicy',
  'saveNamespace',
  'setAcl',
  'setBalancerBandwidth',
  'setErasureCodingPolicy',
  'setOwner',
  'setPermission',
  'setQuota',
  'setReplication',
  'setSafeMode',
  'setStoragePolicy',
  'setTimes',
  'setXAttr',
  'truncate',
  'unsetErasureCodingPolicy',
  'unsetStoragePolicy',
  'updateBlockForPipeline',
  'updatePipeline',
  'upgradeStatus',
]);

export class HdfsNameNodeFailoverClient {
  readonly #endpoints: readonly HdfsNameNodeRpcEndpoint[];
  readonly #protocolName: string;
  readonly #configuration: HdfsConfiguration;
  readonly #rpcOptions: Omit<HadoopRpcClientOptions, 'protocolName' | 'configuration'>;
  readonly #clientId: Buffer;
  readonly #clients = new Map<number, Promise<HadoopRpcClient>>();
  readonly #activeCallIds = new Set<number>();
  readonly #maximumFailovers: number;
  readonly #maximumRetries: number;
  readonly #failoverSleepBaseMs: number;
  readonly #failoverSleepMaxMs: number;
  readonly #connectionRetries: number;
  readonly #connectionTimeoutRetries: number;
  #currentEndpointIndex = 0;
  #failoverGeneration = 0;
  #nextCallId = 0;
  #closed = false;
  #effectiveUser: string | undefined;

  private constructor(options: HdfsNameNodeFailoverClientOptions) {
    if (options.endpoints.length === 0) throw new RangeError('HDFS HA requires at least one NameNode endpoint');
    this.#configuration = options.configuration;
    this.#protocolName = options.protocolName;
    this.#rpcOptions = options.rpcOptions;
    this.#clientId = Buffer.from(options.rpcOptions.clientId ?? randomBytes(16));
    this.#endpoints = orderEndpoints(options.endpoints, options.configuration, options.nameserviceId);
    this.#maximumFailovers = options.configuration.getInt('dfs.client.failover.max.attempts', defaultMaximumFailovers);
    this.#maximumRetries = options.configuration.getInt('dfs.client.retry.max.attempts', defaultMaximumRetries);
    this.#failoverSleepBaseMs = options.configuration.getInt(
      'dfs.client.failover.sleep.base.millis',
      defaultFailoverSleepBaseMs,
    );
    this.#failoverSleepMaxMs = options.configuration.getInt(
      'dfs.client.failover.sleep.max.millis',
      defaultFailoverSleepMaxMs,
    );
    this.#connectionRetries = options.configuration.getInt('dfs.client.failover.connection.retries', 0);
    this.#connectionTimeoutRetries = options.configuration.getInt(
      'dfs.client.failover.connection.retries.on.timeouts',
      0,
    );
    validateRetrySettings({
      maximumFailovers: this.#maximumFailovers,
      maximumRetries: this.#maximumRetries,
      failoverSleepBaseMs: this.#failoverSleepBaseMs,
      failoverSleepMaxMs: this.#failoverSleepMaxMs,
      connectionRetries: this.#connectionRetries,
      connectionTimeoutRetries: this.#connectionTimeoutRetries,
    });
  }

  static async connect(options: HdfsNameNodeFailoverClientOptions): Promise<HdfsNameNodeFailoverClient> {
    const client = new HdfsNameNodeFailoverClient(options);
    try {
      await client.#connectInitialEndpoint();
      return client;
    } catch (error) {
      client.close();
      throw error;
    }
  }

  get effectiveUser(): string | undefined { return this.#effectiveUser; }

  async callProtobuf(
    requestHeader: ProtobufRpcRequestHeader,
    requestMessage: Uint8Array,
    options: RpcCallOptions = {},
  ): Promise<RpcResponse> {
    if (this.#closed) throw new IOException('HDFS NameNode failover client is closed');
    const callId = this.#reserveCallId(options.callId);
    let retries = 0;
    let failovers = 0;
    let retryCount = options.retryCount ?? 0;

    try {
      while (true) {
        if (this.#closed) throw new IOException('HDFS NameNode failover client is closed');
        const endpointIndex = this.#currentEndpointIndex;
        const generation = this.#failoverGeneration;
        let rpc: HadoopRpcClient | undefined;
        try {
          rpc = await this.#getClient(endpointIndex);
          return await rpc.callProtobuf(requestHeader, requestMessage, {
            ...options,
            callId,
            retryCount,
          });
        } catch (error) {
          const disposition = getRetryDisposition(error, requestHeader.methodName, rpc === undefined);
          if (disposition === undefined
            || retries - failovers > this.#maximumRetries
            || (disposition === 'failover' && failovers >= this.#maximumFailovers)) {
            throw error;
          }

          const sleepCount = disposition === 'failover' ? failovers : retries;
          const sleepMs = calculateRetryDelay(this.#failoverSleepBaseMs, sleepCount, this.#failoverSleepMaxMs);
          if (sleepMs > 0) await delay(sleepMs);

          retries += 1;
          retryCount += 1;
          if (disposition === 'failover') {
            failovers += 1;
            this.#performFailover(endpointIndex, generation);
          } else if (rpc?.isClosed) {
            this.#forgetClient(endpointIndex, rpc);
          }
        }
      }
    } finally {
      this.#activeCallIds.delete(callId);
    }
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    for (const pendingClient of this.#clients.values()) {
      void pendingClient.then((client) => client.close(), () => {});
    }
    this.#clients.clear();
  }

  async #connectInitialEndpoint(): Promise<void> {
    let retries = 0;
    let failovers = 0;
    while (true) {
      const endpointIndex = this.#currentEndpointIndex;
      const generation = this.#failoverGeneration;
      try {
        const client = await this.#getClient(endpointIndex);
        this.#effectiveUser = client.effectiveUser;
        return;
      } catch (error) {
        if (!isConnectionRetryableError(error)
          || retries - failovers > this.#maximumRetries
          || failovers >= this.#maximumFailovers) {
          throw error;
        }
        const sleepMs = calculateRetryDelay(this.#failoverSleepBaseMs, failovers, this.#failoverSleepMaxMs);
        if (sleepMs > 0) await delay(sleepMs);
        retries += 1;
        failovers += 1;
        this.#performFailover(endpointIndex, generation);
      }
    }
  }

  #getClient(endpointIndex: number): Promise<HadoopRpcClient> {
    if (this.#closed) return Promise.reject(new IOException('HDFS NameNode failover client is closed'));
    const cached = this.#clients.get(endpointIndex);
    if (cached !== undefined) {
      return cached.then((client) => {
        if (!client.isClosed) return client;
        this.#forgetClient(endpointIndex, client);
        return this.#createClient(endpointIndex);
      });
    }
    return this.#createClient(endpointIndex);
  }

  #createClient(endpointIndex: number): Promise<HadoopRpcClient> {
    const endpoint = this.#endpoints[endpointIndex];
    if (endpoint === undefined) return Promise.reject(new IOException(`Unknown NameNode endpoint index ${endpointIndex}`));
    const pendingClient = HadoopRpcClient.connect({
      ...this.#rpcOptions,
      host: endpoint.host,
      port: endpoint.port,
      protocolName: this.#protocolName,
      configuration: this.#configuration,
      clientId: this.#clientId,
      connectRetries: this.#connectionRetries,
      connectTimeoutRetries: this.#connectionTimeoutRetries,
    });
    this.#clients.set(endpointIndex, pendingClient);
    void pendingClient.then((client) => {
      if (this.#closed) client.close();
    }, () => {
      if (this.#clients.get(endpointIndex) === pendingClient) this.#clients.delete(endpointIndex);
    });
    return pendingClient;
  }

  #forgetClient(endpointIndex: number, client: HadoopRpcClient): void {
    const cached = this.#clients.get(endpointIndex);
    if (cached === undefined) return;
    void cached.then((cachedClient) => {
      if (cachedClient === client && this.#clients.get(endpointIndex) === cached) {
        this.#clients.delete(endpointIndex);
      }
    }, () => {
      if (this.#clients.get(endpointIndex) === cached) this.#clients.delete(endpointIndex);
    });
  }

  #performFailover(failedEndpointIndex: number, expectedGeneration: number): void {
    if (this.#failoverGeneration !== expectedGeneration || this.#currentEndpointIndex !== failedEndpointIndex) return;
    this.#currentEndpointIndex = (failedEndpointIndex + 1) % this.#endpoints.length;
    this.#failoverGeneration += 1;
  }

  #reserveCallId(requestedCallId: number | undefined): number {
    if (requestedCallId !== undefined) {
      if (!Number.isInteger(requestedCallId) || requestedCallId < 0 || requestedCallId > maximumCallId) {
        throw new RangeError(`Invalid Hadoop RPC call ID: ${requestedCallId}`);
      }
      if (this.#activeCallIds.has(requestedCallId)) {
        throw new IOException(`Hadoop RPC call ID ${requestedCallId} is already in use`);
      }
      this.#activeCallIds.add(requestedCallId);
      return requestedCallId;
    }

    for (let attempts = 0; attempts <= this.#activeCallIds.size; attempts += 1) {
      const callId = this.#nextCallId;
      this.#nextCallId = (this.#nextCallId + 1) % (maximumCallId + 1);
      if (!this.#activeCallIds.has(callId)) {
        this.#activeCallIds.add(callId);
        return callId;
      }
    }
    throw new IOException('No Hadoop RPC call IDs are available');
  }
}

function getRetryDisposition(
  error: unknown,
  methodName: string,
  duringConnect: boolean,
): RetryDisposition | undefined {
  if (error instanceof HadoopRpcAuthenticationException) return undefined;
  if (error instanceof RemoteRpcException) {
    const remoteName = error.remoteClassName.split('.').at(-1);
    if (remoteName === 'StandbyException' || remoteName === 'ObserverRetryOnActiveException') return 'failover';
    if (remoteName === 'RetriableException') return 'retry';
    return undefined;
  }
  if (duringConnect) return isConnectionRetryableError(error) ? 'failover' : undefined;
  return error instanceof IOException && retryableClientProtocolMethods.has(methodName) ? 'failover' : undefined;
}

function isConnectionRetryableError(error: unknown): boolean {
  return error instanceof IOException
    && !(error instanceof RemoteRpcException)
    && !(error instanceof HadoopRpcAuthenticationException);
}

function orderEndpoints(
  endpoints: readonly HdfsNameNodeRpcEndpoint[],
  configuration: HdfsConfiguration,
  nameserviceId: string,
): readonly HdfsNameNodeRpcEndpoint[] {
  const configuredProvider = configuration.getTrimmed(`dfs.client.failover.proxy.provider.${nameserviceId}`);
  const defaultProvider = 'org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider';
  if (configuredProvider !== undefined
    && configuredProvider.length > 0
    && configuredProvider !== defaultProvider) {
    throw new IOException(`Unsupported HDFS failover proxy provider: ${configuredProvider}`);
  }

  const randomized = configuration.getBoolean(
    `dfs.client.failover.random.order.${nameserviceId}`,
    configuration.getBoolean('dfs.client.failover.random.order', true),
  );
  if (!randomized) return [...endpoints];

  const ordered = [...endpoints];
  for (let index = ordered.length - 1; index > 0; index -= 1) {
    const otherIndex = randomInt(index + 1);
    [ordered[index], ordered[otherIndex]] = [ordered[otherIndex]!, ordered[index]!];
  }
  return ordered;
}

function validateRetrySettings(settings: {
  readonly maximumFailovers: number;
  readonly maximumRetries: number;
  readonly failoverSleepBaseMs: number;
  readonly failoverSleepMaxMs: number;
  readonly connectionRetries: number;
  readonly connectionTimeoutRetries: number;
}): void {
  for (const [name, value] of Object.entries(settings)) {
    if (!Number.isSafeInteger(value) || value < 0) throw new RangeError(`Invalid HDFS failover setting ${name}: ${value}`);
  }
}

function calculateRetryDelay(baseMs: number, retry: number, maxMs: number): number {
  if (retry === 0 || baseMs === 0 || maxMs === 0) return 0;
  let boundedBase = Math.min(baseMs, maxMs);
  for (let count = 0; count < retry && boundedBase < maxMs; count += 1) {
    boundedBase = Math.min(boundedBase * 2, maxMs);
  }
  return Math.floor(boundedBase * (Math.random() + 0.5));
}

function delay(delayMs: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, delayMs));
}
