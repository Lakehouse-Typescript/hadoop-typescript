import { HdfsConfiguration } from '../../common/config/index.js';
import {
  HadoopRpcClient, RemoteRpcException, type HadoopRpcClientOptions,
} from '../../common/ipc/index.js';
import { IOException, ProtobufReader } from '../../common/io/index.js';
import { CLIENT_NAMENODE_PROTOCOL_NAME, CLIENT_NAMENODE_PROTOCOL_VERSION } from '../client/name-node-client.js';
import type { HdfsNameNodeRpcEndpoint } from '../client/name-node-failover-client.js';
import { decodeVersionResponse } from '../protocol/data-node-protocol.js';
import {
  decodeHaServiceStatus, HA_SERVICE_PROTOCOL_NAME, HA_SERVICE_PROTOCOL_VERSION,
  NAMENODE_PROTOCOL_NAME, NAMENODE_PROTOCOL_VERSION,
} from '../protocol/ha-service-protocol.js';
import type { HdfsRouterNameService } from './federation-router.js';
import type {
  HdfsFederationMembership, HdfsFederationNamenodeState, HdfsFederationStateStore,
} from './federation-state-store.js';

export interface HdfsNamenodeObservation {
  readonly state: HdfsFederationNamenodeState;
  readonly blockPoolId?: string;
  readonly capacity?: bigint;
  readonly remaining?: bigint;
  readonly used?: bigint;
}

export interface HdfsNamenodeMonitorOptions {
  readonly routerId: string;
  readonly intervalMs?: number;
  readonly timeoutMs?: number;
  readonly concurrency?: number;
  readonly probe?: (
    service: HdfsRouterNameService, endpoint: HdfsNameNodeRpcEndpoint, signal: AbortSignal,
  ) => Promise<HdfsNamenodeObservation>;
  readonly rpcOptions?: (
    service: HdfsRouterNameService, endpoint: HdfsNameNodeRpcEndpoint,
  ) => Omit<HadoopRpcClientOptions, 'host' | 'port' | 'protocolName' | 'configuration'>;
}

/** Publishes one observation per NameNode endpoint for a router. */
export class HdfsFederationNamenodeMonitor {
  readonly #options: HdfsNamenodeMonitorOptions;
  readonly #services: readonly HdfsRouterNameService[];
  readonly #store: HdfsFederationStateStore;
  readonly #configuration: HdfsConfiguration;
  readonly #interval: number;
  readonly #timeout: number;
  readonly #concurrency: number;
  #timer: NodeJS.Timeout | undefined;
  #refreshing: Promise<void> | undefined;
  #closed = false;
  #error: Error | undefined;

  constructor(
    options: HdfsNamenodeMonitorOptions, services: readonly HdfsRouterNameService[],
    store: HdfsFederationStateStore, configuration = new HdfsConfiguration(),
  ) {
    if (options.routerId.length === 0 || options.routerId.length > 4096 || options.routerId.includes('\0')) {
      throw new RangeError('A unique federation router ID is required');
    }
    this.#options = options;
    this.#services = services.map((service) => ({ ...service, endpoints: service.endpoints.map((endpoint) => ({ ...endpoint })) }));
    this.#store = store;
    this.#configuration = configuration;
    this.#interval = bounded(options.intervalMs ?? 30_000, 'interval', 0x7fffffff);
    this.#timeout = bounded(options.timeoutMs ?? 10_000, 'timeout', 0x7fffffff);
    this.#concurrency = bounded(options.concurrency ?? 16, 'concurrency', 1024);
  }

  async start(): Promise<void> {
    if (this.#closed) throw new IOException('The NameNode monitor is closed');
    await this.refresh();
    if (this.#timer === undefined && !this.#closed) {
      this.#timer = setInterval(() => { void this.refresh().catch(() => {}); }, this.#interval);
      this.#timer.unref();
    }
  }

  async refresh(): Promise<void> {
    if (this.#closed) throw new IOException('The NameNode monitor is closed');
    if (this.#refreshing !== undefined) return this.#refreshing;
    const pending = this.#publish();
    this.#refreshing = pending;
    try {
      await pending;
      this.#error = undefined;
    } catch (error) {
      this.#error = error instanceof Error ? error : new IOException(String(error));
      throw error;
    } finally {
      if (this.#refreshing === pending) this.#refreshing = undefined;
    }
  }

  getLastError(): Error | undefined { return this.#error; }

  async close(): Promise<void> {
    this.#closed = true;
    if (this.#timer !== undefined) clearInterval(this.#timer);
    await this.#refreshing?.catch(() => undefined);
  }

  async #publish(): Promise<void> {
    const endpoints = this.#services.flatMap((service) => service.endpoints.map((endpoint) => ({ service, endpoint })));
    let cursor = 0;
    const failures: unknown[] = [];
    const worker = async (): Promise<void> => {
      while (!this.#closed) {
        const item = endpoints[cursor++];
        if (item === undefined) return;
        let observation: HdfsNamenodeObservation;
        try {
          observation = await withProbeTimeout(this.#timeout, (signal) => this.#options.probe === undefined
            ? this.#probe(item.service, item.endpoint, signal)
            : this.#options.probe(item.service, item.endpoint, signal));
        } catch {
          observation = { state: 'unavailable' };
        }
        if (this.#closed) return;
        const record: HdfsFederationMembership = {
          ...observation, routerId: this.#options.routerId, nameserviceId: item.service.id,
          endpoint: item.endpoint, observedAt: Date.now(),
        };
        try { await this.#store.putMembership(record); } catch (error) { failures.push(error); }
      }
    };
    await Promise.all(Array.from({ length: Math.min(this.#concurrency, endpoints.length) }, worker));
    if (failures.length !== 0) throw new AggregateError(failures, 'Could not publish NameNode observations');
  }

  async #probe(service: HdfsRouterNameService, endpoint: HdfsNameNodeRpcEndpoint, signal: AbortSignal): Promise<HdfsNamenodeObservation> {
    const rpcOptions = this.#options.rpcOptions?.(service, endpoint) ?? {};
    const call = async (protocolName: string, version: number | bigint, methodName: string): Promise<Buffer> => {
      if (signal.aborted) throw new IOException('NameNode observation timed out');
      const rpc = await HadoopRpcClient.connect({
        connectTimeoutMs: Math.min(this.#timeout, 3000), connectRetries: 0, connectTimeoutRetries: 0,
        requestTimeoutMs: this.#timeout, ...rpcOptions, ...endpoint, protocolName, configuration: this.#configuration,
      });
      try {
        if (signal.aborted) throw new IOException('NameNode observation timed out');
        return (await rpc.callProtobuf({
          methodName, declaringClassProtocolName: protocolName, clientProtocolVersion: version,
        }, Buffer.alloc(0), { timeoutMs: this.#timeout })).payload;
      } finally {
        rpc.close();
      }
    };
    const namespace = decodeVersionResponse(await call(NAMENODE_PROTOCOL_NAME, NAMENODE_PROTOCOL_VERSION, 'versionRequest'));
    let state: HdfsFederationNamenodeState;
    try {
      const status = decodeHaServiceStatus(await call(HA_SERVICE_PROTOCOL_NAME, HA_SERVICE_PROTOCOL_VERSION, 'getServiceStatus'));
      state = status === 'initializing' ? 'unavailable' : status;
    } catch (error) {
      // Hadoop reports this for a reachable NameNode without HA enabled.
      if (!(error instanceof RemoteRpcException) || !/HA for namenode is not enabled/i.test(error.remoteMessage)) throw error;
      state = 'active';
    }
    let metrics: Pick<HdfsNamenodeObservation, 'capacity' | 'remaining' | 'used'> = {};
    if (state === 'active' || state === 'observer') {
      try {
        metrics = decodeCapacity(await call(CLIENT_NAMENODE_PROTOCOL_NAME, CLIENT_NAMENODE_PROTOCOL_VERSION, 'getFsStats'));
      } catch {
        // HA status and namespace identity remain useful when capacity is unavailable.
      }
    }
    return { state, blockPoolId: namespace.blockPoolId, ...metrics };
  }
}

/** Prefer fresh observations for configured endpoints while retaining failover candidates. */
export function resolveFederationNameServices(
  services: readonly HdfsRouterNameService[], memberships: readonly HdfsFederationMembership[],
  now: number, expirationMs: number,
): ReadonlyMap<string, HdfsRouterNameService> {
  const result = new Map<string, HdfsRouterNameService>();
  const assignedPools = new Set<string>();
  const observations = new Map(services.map((service) => [service.id, {
    endpoints: new Set(service.endpoints.map(endpointKey)),
    latest: new Map<string, HdfsFederationMembership>(),
    pools: new Set(service.blockPoolId === undefined ? [] : [service.blockPoolId]),
  }]));
  for (const entry of memberships) {
    const service = observations.get(entry.nameserviceId);
    const key = endpointKey(entry.endpoint);
    if (service === undefined || !service.endpoints.has(key)
      || entry.observedAt > now + 30_000 || now - entry.observedAt > expirationMs) continue;
    if (entry.blockPoolId !== undefined) service.pools.add(entry.blockPoolId);
    const previous = service.latest.get(key);
    if (previous === undefined || entry.observedAt > previous.observedAt) service.latest.set(key, entry);
  }
  for (const service of services) {
    const { latest: latestByEndpoint, pools } = observations.get(service.id)!;
    if (pools.size > 1) throw new IOException('Conflicting block pool IDs for nameservice ' + service.id);
    const endpoints = service.endpoints.map((endpoint, index) => {
      const latest = latestByEndpoint.get(endpointKey(endpoint));
      const rank = latest === undefined ? 3 : { active: 0, observer: 1, standby: 2, unavailable: 4 }[latest.state];
      return { endpoint, index, rank };
    }).sort((a, b) => a.rank - b.rank || a.index - b.index).map(({ endpoint }) => endpoint);
    const blockPoolId = pools.values().next().value as string | undefined;
    if (blockPoolId !== undefined && assignedPools.has(blockPoolId)) throw new IOException('Duplicate federation block pool ID');
    if (blockPoolId !== undefined) assignedPools.add(blockPoolId);
    result.set(service.id, { id: service.id, endpoints, ...(blockPoolId === undefined ? {} : { blockPoolId }) });
  }
  return result;
}

function endpointKey(endpoint: HdfsNameNodeRpcEndpoint): string {
  return JSON.stringify([endpoint.host, endpoint.port]);
}

function decodeCapacity(bytes: Uint8Array): Pick<HdfsNamenodeObservation, 'capacity' | 'remaining' | 'used'> {
  const reader = new ProtobufReader(bytes);
  const values = new Map<number, bigint>();
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber >= 1 && field.fieldNumber <= 3) values.set(field.fieldNumber, reader.readUInt64(field));
    else reader.skipField(field);
  }
  if (!values.has(1) || !values.has(2) || !values.has(3)) throw new IOException('Incomplete NameNode capacity response');
  return { capacity: values.get(1)!, used: values.get(2)!, remaining: values.get(3)! };
}

async function withProbeTimeout<T>(timeout: number, operation: (signal: AbortSignal) => Promise<T>): Promise<T> {
  const controller = new AbortController();
  let timer: NodeJS.Timeout | undefined;
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      controller.abort();
      reject(new IOException('NameNode observation timed out'));
    }, timeout);
  });
  try { return await Promise.race([operation(controller.signal), expired]); }
  finally { if (timer !== undefined) clearTimeout(timer); }
}

function bounded(value: number, label: string, maximum: number): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > maximum) throw new RangeError('Invalid monitor ' + label);
  return value;
}
