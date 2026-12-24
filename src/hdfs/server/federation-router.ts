import { posix } from 'node:path';
import { AsyncLocalStorage } from 'node:async_hooks';
import { HdfsConfiguration } from '../../common/config/index.js';
import {
  HadoopRpcServer, RemoteRpcException, isHadoopRpcSecurityEnabled, getHadoopRpcKerberosServerOptions,
  createHadoopRpcSecurityPolicy, parseHadoopRpcQop,
  type HadoopRpcCallContext, type HadoopRpcTokenResolver, type HadoopRpcKerberosServerOptions,
  type ProtobufRpcRequestHeader, type RpcCallOptions, type RpcResponse,
} from '../../common/ipc/index.js';
import { IOException, ProtobufWriter } from '../../common/io/index.js';
import { ContentSummary, type StorageTypeQuotaInfo } from '../../common/fs/content-summary.js';
import { QuotaUsage } from '../../common/fs/quota-usage.js';
import {
  HdfsNameNodeFailoverClient, type HdfsNameNodeRpcEndpoint,
} from '../client/name-node-failover-client.js';
import { CLIENT_NAMENODE_PROTOCOL_NAME, CLIENT_NAMENODE_PROTOCOL_VERSION } from '../client/name-node-client.js';
import { compareHdfsNames } from '../protocol/name-order.js';
import { decodeGetContentSummaryResponse, encodeContentSummaryProto } from '../protocol/content-summary.js';
import { decodeGetQuotaUsageResponse, encodeQuotaUsageProto } from '../protocol/quota-usage.js';
import { encodeHaServiceStatus } from '../protocol/ha-service-protocol.js';
import {
  decodeDataNodeReportRequest, decodeDataNodeReports, decodeDataNodeStorageReports,
  encodeDataNodeReports, encodeDataNodeStorageReports, mergeDataNodeStorageReports,
} from '../protocol/data-node-report.js';
import { decodeBatchedListingKey, encodeBatchedListingKey, getBatchedListingException } from '../protocol/batched-listing.js';
import {
  readRouterFields, ROUTER_PATH_METHODS, routerBytes, routerField, routerText, routerUInt,
  writeRouterFields, type RouterWireField,
} from './router-protocol.js';
import {
  decodeRouterAdminMount, encodeRouterAdminMount, ROUTER_ADMIN_METHODS,
  ROUTER_ADMIN_PROTOCOL_NAME, ROUTER_ADMIN_PROTOCOL_VERSION,
} from './router-admin-protocol.js';
import {
  validateFederationDisabledNameservices, validateFederationMounts,
  type HdfsFederationDisabledNameservices, type HdfsFederationMountTable, type HdfsFederationStateStore,
} from './federation-state-store.js';
import {
  HdfsFederationNamenodeMonitor, resolveFederationNameServices, type HdfsNamenodeMonitorOptions,
} from './federation-namenode-monitor.js';

export interface HdfsRouterNameService {
  readonly id: string;
  readonly endpoints: readonly HdfsNameNodeRpcEndpoint[];
  readonly blockPoolId?: string;
}

export interface HdfsRouterMount {
  readonly source: string;
  readonly nameserviceId: string;
  readonly destination: string;
  readonly readOnly?: boolean;
  readonly owner?: string;
  readonly group?: string;
  readonly mode?: number;
  readonly destinationOrder?: number;
  readonly createdAt?: number;
  readonly modifiedAt?: number;
}

export interface HdfsRouterIdentity {
  readonly effectiveUser: string;
  readonly realUser?: string;
  readonly authenticatedUser?: string;
  readonly clientId: Uint8Array;
}

export type HdfsRouterAdminOperation =
  | 'add' | 'update' | 'remove' | 'list' | 'refresh' | 'destination'
  | 'enterSafeMode' | 'leaveSafeMode' | 'getSafeMode' | 'disableNameservice'
  | 'enableNameservice' | 'listDisabledNameservices' | 'refreshGroups';

export interface HdfsRouterAdminRequest {
  readonly operation: HdfsRouterAdminOperation;
  readonly path?: string;
  /** The existing mount, or the nearest parent for an addition. */
  readonly mount?: HdfsRouterMount;
  readonly proposed?: HdfsRouterMount;
  readonly nameserviceId?: string;
}

export interface HdfsRouterAdminOptions {
  readonly port: number;
  readonly host?: string;
  readonly defaultOwner?: string;
  readonly defaultGroup?: string;
  readonly refreshSuperUserGroupsConfiguration?: () => void | Promise<void>;
  readonly authorize: (identity: HdfsRouterIdentity, request: HdfsRouterAdminRequest) => boolean | Promise<boolean>;
}

export interface HdfsRouterConnection {
  callProtobuf(header: ProtobufRpcRequestHeader, request: Uint8Array, options?: RpcCallOptions): Promise<RpcResponse>;
  close(): void;
}

export interface HdfsFederationRouterOptions {
  readonly port: number;
  readonly host?: string;
  readonly nameservices: readonly HdfsRouterNameService[];
  readonly mounts: readonly HdfsRouterMount[];
  readonly defaultNameserviceId?: string;
  readonly configuration?: HdfsConfiguration;
  readonly tokenResolver?: HadoopRpcTokenResolver;
  readonly kerberos?: HadoopRpcKerberosServerOptions;
  readonly allowSimpleAuthentication?: boolean;
  readonly connect?: (nameservice: HdfsRouterNameService, identity: HdfsRouterIdentity) => Promise<HdfsRouterConnection>;
  readonly maximumRequestLength?: number;
  readonly maximumListingEntries?: number;
  readonly maximumConnections?: number;
  readonly connectionIdleMs?: number;
  readonly stateStore?: HdfsFederationStateStore;
  readonly stateRefreshMs?: number;
  readonly membershipExpirationMs?: number;
  readonly membershipMonitor?: HdfsNamenodeMonitorOptions;
  readonly admin?: HdfsRouterAdminOptions;
}

interface Route {
  readonly mount: HdfsRouterMount;
  readonly logical: string;
  readonly physical: string;
}

interface ConnectionEntry {
  readonly key: string;
  readonly pending: Promise<HdfsRouterConnection>;
  readonly calls: Map<number, Promise<void>>;
  users: number;
  lastUsed: number;
  timer?: NodeJS.Timeout;
  failed: boolean;
}

interface RouterMountState extends HdfsFederationMountTable {
  readonly nodes: ReadonlyMap<string, ReadonlySet<string>>;
  readonly bySource: ReadonlyMap<string, HdfsRouterMount>;
  readonly byPool: ReadonlyMap<string, HdfsRouterNameService>;
  readonly services: ReadonlyMap<string, HdfsRouterNameService>;
  readonly disabled: HdfsFederationDisabledNameservices;
}

const globalMethods = ['getStoragePolicies', 'getErasureCodingPolicies', 'getErasureCodingCodecs'];
const specialMethods = [
  'getListing', 'getBatchedListing', 'renewLease', 'abandonBlock', 'rename', 'rename2', 'concat', 'createSymlink',
  'getServerDefaults', 'getFsStats', 'getDataEncryptionKey', 'reportBadBlocks', 'updateBlockForPipeline', 'updatePipeline',
  'getSnapshottableDirListing', 'getCurrentEditLogTxid', 'getHAServiceState', 'msync',
  'getDatanodeReport', 'getDatanodeStorageReport',
];
const destructiveMethods = new Set(['create', 'append', 'delete', 'truncate', 'addBlock', 'abandonBlock', 'complete', 'fsync']);
const safeModeWrites = new Set([
  'create', 'append', 'setReplication', 'setStoragePolicy', 'unsetStoragePolicy', 'setPermission', 'setOwner',
  'addBlock', 'complete', 'truncate', 'delete', 'mkdirs', 'recoverLease', 'setQuota', 'fsync', 'setTimes',
  'modifyAclEntries', 'removeAclEntries', 'removeDefaultAcl', 'removeAcl', 'setAcl', 'setXAttr', 'removeXAttr',
  'setErasureCodingPolicy', 'unsetErasureCodingPolicy', 'allowSnapshot', 'disallowSnapshot',
  'createSnapshot', 'renameSnapshot', 'deleteSnapshot', 'rename', 'rename2', 'concat', 'createSymlink',
  'createEncryptionZone', 'reencryptEncryptionZone',
  'renewLease', 'abandonBlock', 'updateBlockForPipeline', 'updatePipeline', 'reportBadBlocks',
]);

/** A mount table exposed through the HDFS ClientProtocol RPC interface. */
export class HdfsFederationRouter {
  readonly #rpc: HadoopRpcServer;
  readonly #adminRpc: HadoopRpcServer | undefined;
  readonly #admin: HdfsRouterAdminOptions | undefined;
  readonly #nameservices = new Map<string, HdfsRouterNameService>();
  readonly #pools = new Map<string, HdfsRouterNameService>();
  readonly #requestStates = new AsyncLocalStorage<RouterMountState>();
  readonly #stateStore: HdfsFederationStateStore | undefined;
  readonly #stateRefreshMs: number;
  readonly #membershipExpirationMs: number;
  readonly #monitor: HdfsFederationNamenodeMonitor | undefined;
  readonly #defaultNameservice: HdfsRouterNameService;
  readonly #configuration: HdfsConfiguration;
  readonly #connect: NonNullable<HdfsFederationRouterOptions['connect']>;
  readonly #allowSimple: boolean;
  readonly #maximumListing: number;
  readonly #maximumBatchedListingPaths: number;
  readonly #maximumConnections: number;
  readonly #idleMs: number;
  readonly #connections = new Map<string, ConnectionEntry>();
  readonly #created = BigInt(Date.now());
  #state: RouterMountState;
  #refreshing: Promise<void> | undefined;
  #refreshTimer: NodeJS.Timeout | undefined;
  #stateStoreError: Error | undefined;
  #safeMode = false;
  #closed = false;
  #closing: Promise<void> | undefined;

  constructor(options: HdfsFederationRouterOptions) {
    this.#allowSimple = options.allowSimpleAuthentication === true;
    if (!this.#allowSimple && (options.tokenResolver === undefined || options.connect === undefined)) {
      throw new RangeError('The router requires a token resolver and connection factory, or explicit simple authentication');
    }
    this.#configuration = options.configuration ?? new HdfsConfiguration();
    this.#maximumListing = positiveInteger(options.maximumListingEntries ?? 1000, 'listing size', 100_000);
    this.#maximumBatchedListingPaths = positiveInteger(
      this.#configuration.getInt('dfs.batched.ls.limit', 100), 'batched listing path limit', 0x7fffffff,
    );
    this.#maximumConnections = positiveInteger(options.maximumConnections ?? 256, 'connection count', 100_000);
    this.#idleMs = positiveInteger(options.connectionIdleMs ?? 60_000, 'connection idle time', 0x7fffffff);
    this.#stateStore = options.stateStore;
    this.#admin = options.admin === undefined ? undefined : { ...options.admin };
    if (this.#admin !== undefined && (this.#stateStore === undefined || typeof this.#admin.authorize !== 'function')) {
      throw new RangeError('Router administration requires a state store and an authorization function');
    }
    for (const value of [this.#admin?.defaultOwner, this.#admin?.defaultGroup]) {
      if (value !== undefined && (value.length === 0 || value.length > 4096 || value.includes(String.fromCharCode(0)))) {
        throw new RangeError('Invalid router administration owner or group');
      }
    }
    this.#stateRefreshMs = positiveInteger(options.stateRefreshMs ?? 60_000, 'state refresh interval', 0x7fffffff);
    this.#membershipExpirationMs = positiveInteger(options.membershipExpirationMs ?? 300_000, 'membership expiration', 0x7fffffff);
    if (options.membershipMonitor !== undefined && this.#stateStore === undefined) {
      throw new RangeError('A NameNode monitor requires a federation state store');
    }
    if (options.membershipMonitor !== undefined && !this.#allowSimple
      && options.membershipMonitor.probe === undefined && options.membershipMonitor.rpcOptions === undefined) {
      throw new RangeError('A secure NameNode monitor requires authenticated RPC options or a probe');
    }
    for (const service of options.nameservices) {
      if (service.id.length === 0 || this.#nameservices.has(service.id) || service.endpoints.length === 0) {
        throw new RangeError('Nameservices require unique IDs and at least one endpoint');
      }
      for (const endpoint of service.endpoints) {
        if (endpoint.host.length === 0 || !Number.isInteger(endpoint.port) || endpoint.port < 1 || endpoint.port > 65535) {
          throw new RangeError('Invalid NameNode endpoint for ' + service.id);
        }
      }
      const copy = { ...service, endpoints: service.endpoints.map((endpoint) => ({ ...endpoint })) };
      this.#nameservices.set(copy.id, copy);
      if (copy.blockPoolId !== undefined) {
        if (copy.blockPoolId.length === 0 || this.#pools.has(copy.blockPoolId)) throw new RangeError('Duplicate block pool ID');
        this.#pools.set(copy.blockPoolId, copy);
      }
    }
    const defaultService = options.defaultNameserviceId === undefined
      ? this.#nameservices.values().next().value : this.#nameservices.get(options.defaultNameserviceId);
    if (defaultService === undefined) throw new RangeError('A valid default nameservice is required');
    this.#defaultNameservice = defaultService;
    this.#state = this.#buildMountState(-1, options.mounts);
    if (this.#state.mounts.length === 0 && this.#stateStore === undefined) {
      throw new RangeError('At least one router mount is required');
    }
    this.#monitor = options.membershipMonitor === undefined ? undefined : new HdfsFederationNamenodeMonitor(
      options.membershipMonitor, [...this.#nameservices.values()], this.#stateStore!, this.#configuration,
    );
    this.#connect = options.connect ?? (async (service, identity) => {
      const endpoint = service.endpoints[0]!;
      const configuration = this.#configuration.clone();
      if (this.#stateStore !== undefined) configuration.setBoolean('dfs.client.failover.random.order.' + service.id, false);
      return HdfsNameNodeFailoverClient.connect({
        endpoints: service.endpoints, nameserviceId: service.id, protocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
        configuration,
        rpcOptions: {
          ...endpoint, clientId: identity.clientId, userInfo: { effectiveUser: identity.effectiveUser },
        },
      });
    });
    const kerberos = options.kerberos ?? getHadoopRpcKerberosServerOptions(
      this.#configuration, 'dfs.federation.router.kerberos.principal', 'dfs.federation.router.keytab.file',
      this.#configuration.getTrimmed('dfs.federation.router.kerberos.principal.hostname', options.host ?? '0.0.0.0'),
    );
    const rpcSecurity = {
      protection: parseHadoopRpcQop(this.#configuration.getTrimmed('hadoop.rpc.protection', 'authentication')),
      ...createHadoopRpcSecurityPolicy(this.#configuration, kerberos),
      ...(kerberos === undefined ? {} : { kerberos }),
    };
    this.#rpc = new HadoopRpcServer({
      ...rpcSecurity,
      port: options.port,
      requireSaslAuthentication: !this.#allowSimple || isHadoopRpcSecurityEnabled(this.#configuration),
      ...(options.host === undefined ? {} : { host: options.host }),
      ...(options.maximumRequestLength === undefined ? {} : { maximumRequestLength: options.maximumRequestLength }),
      ...(options.tokenResolver === undefined ? {} : { tokenResolver: options.tokenResolver }),
    });
    const methods = new Set([...Object.keys(ROUTER_PATH_METHODS), ...globalMethods, ...specialMethods]);
    this.#rpc.registerProtocol({
      protocolName: CLIENT_NAMENODE_PROTOCOL_NAME, protocolVersion: CLIENT_NAMENODE_PROTOCOL_VERSION,
      methods: Object.fromEntries([...methods].map((method) => [method, async (request: Buffer, context: HadoopRpcCallContext) => {
        try {
          this.#identity(context);
          return await this.#requestStates.run(this.#state, () => this.#dispatch(method, request, context));
        } catch (error) {
          if (error instanceof RemoteRpcException) throw remoteError(error.remoteClassName, error.remoteMessage);
          throw error;
        }
      }])),
    });
    if (this.#admin !== undefined) {
      const host = this.#admin.host;
      this.#adminRpc = new HadoopRpcServer({
        ...rpcSecurity,
        port: this.#admin.port,
        requireSaslAuthentication: !this.#allowSimple || isHadoopRpcSecurityEnabled(this.#configuration),
        ...(host === undefined ? {} : { host }),
        maximumRequestLength: Math.min(options.maximumRequestLength ?? 4 * 1024 * 1024, 4 * 1024 * 1024),
        ...(options.tokenResolver === undefined ? {} : { tokenResolver: options.tokenResolver }),
      });
      this.#adminRpc.registerProtocol({
        protocolName: ROUTER_ADMIN_PROTOCOL_NAME, protocolVersion: ROUTER_ADMIN_PROTOCOL_VERSION,
        methods: Object.fromEntries(ROUTER_ADMIN_METHODS.map((method) => [method,
          async (request: Buffer, context: HadoopRpcCallContext) => {
            try {
              return await this.#adminRequest(method, request, context);
            } catch (error) {
              if (error instanceof RemoteRpcException) throw remoteError(error.remoteClassName, error.remoteMessage);
              throw error;
            }
          },
        ])),
      });
    } else {
      this.#adminRpc = undefined;
    }
  }

  async listen(): Promise<void> {
    if (this.#closed) throw new IOException('The federation router is closed');
    try {
      if (this.#monitor !== undefined) await this.#monitor.start();
      if (this.#stateStore !== undefined) await this.refreshState();
      if (this.#closed) throw new IOException('The federation router is closed');
      await this.#rpc.listen();
      await this.#adminRpc?.listen();
      if (this.#stateStore !== undefined && this.#refreshTimer === undefined) {
        this.#refreshTimer = setInterval(() => { void this.refreshState().catch(() => {}); }, this.#stateRefreshMs);
        this.#refreshTimer.unref();
      }
    } catch (error) {
      await this.close().catch(() => undefined);
      throw error;
    }
  }

  getAddress(): ReturnType<HadoopRpcServer['getAddress']> { return this.#rpc.getAddress(); }
  getAdminAddress(): ReturnType<HadoopRpcServer['getAddress']> | undefined { return this.#adminRpc?.getAddress(); }

  /** Return the mount revision currently used for new requests. */
  getMountTable(): HdfsFederationMountTable {
    return { revision: this.#state.revision, mounts: this.#state.mounts.map((mount) => ({ ...mount })) };
  }

  /** Publish a new revision if the expected revision is still current. */
  async updateMountTable(expectedRevision: number, mounts: readonly HdfsRouterMount[]): Promise<boolean> {
    if (this.#closed) throw new IOException('The federation router is closed');
    if (this.#stateStore === undefined) throw new IOException('A shared state store is required to update mounts');
    const candidate = this.#buildMountState(expectedRevision + 1, mounts, this.#state.services, this.#state.disabled);
    const table = await this.#stateStore.compareAndSetMountTable(expectedRevision, candidate.mounts);
    if (table === undefined) return false;
    if (!this.#closed && table.revision > this.#state.revision) {
      this.#state = this.#buildMountState(table.revision, table.mounts, this.#state.services, this.#state.disabled);
    }
    return true;
  }

  /** Refresh the local routing snapshot from the shared store. */
  async refreshState(): Promise<void> {
    if (this.#closed) throw new IOException('The federation router is closed');
    const store = this.#stateStore;
    if (store === undefined) return;
    if (this.#refreshing !== undefined) return this.#refreshing;
    const refresh = (async () => {
      let table = await store.getMountTable();
      if (table === undefined && this.#state.revision < 0 && this.#state.mounts.length > 0) {
        table = await store.compareAndSetMountTable(-1, this.#state.mounts) ?? await store.getMountTable();
      }
      if (table === undefined) throw new IOException('The federation mount table is not initialized');
      const [memberships, storedDisabled] = await Promise.all([
        store.getMemberships(), store.getDisabledNameservices?.(),
      ]);
      const services = resolveFederationNameServices([...this.#nameservices.values()], memberships, Date.now(), this.#membershipExpirationMs);
      if (!this.#closed) {
        const current = this.#state;
        const selected = table.revision > current.revision ? table : current;
        const disabled = storedDisabled === undefined ? current.disabled : validateFederationDisabledNameservices(storedDisabled);
        this.#state = this.#buildMountState(selected.revision, selected.mounts, services,
          disabled.revision > current.disabled.revision ? disabled : current.disabled);
      }
      this.#stateStoreError = undefined;
    })();
    this.#refreshing = refresh;
    try {
      await refresh;
    } catch (error) {
      this.#stateStoreError = error instanceof Error ? error : new IOException(String(error));
      throw error;
    } finally {
      if (this.#refreshing === refresh) this.#refreshing = undefined;
    }
  }

  getStateStoreError(): Error | undefined { return this.#stateStoreError; }
  getMembershipMonitorError(): Error | undefined { return this.#monitor?.getLastError(); }

  /** Publish fresh NameNode observations and reload the routing snapshot. */
  async refreshMembership(): Promise<void> {
    if (this.#monitor === undefined) throw new IOException('The NameNode monitor is not configured');
    await this.#monitor.refresh();
    await this.#refreshLatestState();
  }

  async #refreshLatestState(): Promise<void> {
    const pending = this.#refreshing;
    if (pending !== undefined) await pending.catch(() => undefined);
    await this.refreshState();
  }

  async #adminRequest(
    method: typeof ROUTER_ADMIN_METHODS[number], request: Buffer, context: HadoopRpcCallContext,
  ): Promise<Buffer> {
    const identity = this.#identity(context);
    if (method === 'enterSafeMode' || method === 'leaveSafeMode' || method === 'getSafeMode') {
      readRouterFields(request, 0);
      await this.#requireAdmin(identity, method);
      if (method !== 'getSafeMode') this.#safeMode = method === 'enterSafeMode';
      return new ProtobufWriter().writeBool(1, method === 'getSafeMode' ? this.#safeMode : true).toBuffer();
    }
    if (method === 'refreshSuperUserGroupsConfiguration') {
      readRouterFields(request, 0);
      await this.#requireAdmin(identity, 'refreshGroups');
      const refresh = this.#admin!.refreshSuperUserGroupsConfiguration;
      if (refresh !== undefined) await refresh();
      return new ProtobufWriter().writeBool(1, refresh !== undefined).toBuffer();
    }
    if (method === 'getDestination') {
      const fields = readRouterFields(request, 1);
      const field = routerField(fields, 1, false);
      const path = field === undefined ? undefined : absolutePath(routerText(field));
      const state = this.#state;
      const mount = path === undefined ? undefined : findMount(state.bySource, path);
      await this.#requireAdmin(identity, 'destination', path, mount);
      const writer = new ProtobufWriter();
      if (mount !== undefined && !state.disabled.nameservices.includes(mount.nameserviceId)) {
        writer.writeString(1, mount.nameserviceId);
      }
      return writer.toBuffer();
    }
    if (method === 'getDisabledNameservices') {
      readRouterFields(request, 0);
      await this.#requireAdmin(identity, 'listDisabledNameservices');
      const disabled = await this.#stateStore!.getDisabledNameservices?.();
      const writer = new ProtobufWriter();
      if (disabled !== undefined) {
        const current = validateFederationDisabledNameservices(disabled);
        this.#adoptDisabled(current);
        for (const id of current.nameservices) writer.writeString(1, id);
      }
      return writer.toBuffer();
    }
    if (method === 'disableNameservice' || method === 'enableNameservice') {
      const field = routerField(readRouterFields(request, 1), 1, false);
      if (field === undefined) return new ProtobufWriter().writeBool(1, false).toBuffer();
      const id = routerText(field);
      await this.#requireAdminRequest(identity, { operation: method, nameserviceId: id });
      const changed = this.#nameservices.has(id) && await this.#setNameserviceDisabled(id, method === 'disableNameservice');
      return new ProtobufWriter().writeBool(1, changed).toBuffer();
    }
    if (method === 'refreshMountTableEntries') {
      readRouterFields(request, 0);
      await this.#requireAdmin(identity, 'refresh');
      await this.#refreshLatestState();
      return new ProtobufWriter().writeBool(1, true).toBuffer();
    }
    const fields = readRouterFields(request, 1);
    if (method === 'getMountTableEntries') {
      const path = routerField(fields, 1, false);
      const text = path === undefined ? '' : routerText(path);
      const prefix = text.length === 0 ? '/' : absolutePath(text);
      await this.#requireAdmin(identity, 'list', prefix);
      const table = await this.#readAdminTable();
      const writer = new ProtobufWriter();
      const mounts = [...table.mounts].sort((left, right) => {
        const a = left.source.replaceAll('/', ' ');
        const b = right.source.replaceAll('/', ' ');
        return a < b ? -1 : a > b ? 1 : 0;
      });
      for (const mount of mounts) {
        if (containsPath(prefix, mount.source) && await this.#adminAllowed(identity, 'list', mount.source, mount)) {
          writer.writeBytes(1, encodeRouterAdminMount(mount, this.#admin!.defaultOwner ?? 'hdfs', this.#admin!.defaultGroup ?? 'supergroup'));
        }
      }
      return writer.writeUInt64(2, Date.now()).toBuffer();
    }
    if (method === 'removeMountTableEntry') {
      const field = routerField(fields, 1, false);
      if (field === undefined) return new ProtobufWriter().writeBool(1, false).toBuffer();
      const path = absolutePath(routerText(field));
      const removed = await this.#editAdminMounts(async (mounts) => {
        const current = mounts.find((mount) => mount.source === path);
        await this.#requireAdmin(identity, 'remove', path, current);
        return current === undefined ? { result: false }
          : { mounts: mounts.filter((mount) => mount.source !== path), result: true };
      });
      return new ProtobufWriter().writeBool(1, removed).toBuffer();
    }
    const entries = method === 'addMountTableEntries'
      ? fields : [routerField(fields, 1, false)].filter((field): field is RouterWireField => field !== undefined);
    if (entries.length > 10_000) throw new IOException('Too many router mount entries');
    if (entries.length === 0) return new ProtobufWriter().writeBool(1, false).toBuffer();
    const proposed = entries.map((field) => {
      const mount = decodeRouterAdminMount(routerBytes(field));
      const normalized = { ...mount, source: absolutePath(mount.source), destination: absolutePath(mount.destination) };
      if (!this.#nameservices.has(normalized.nameserviceId)) throw new IOException('Unknown nameservice: ' + normalized.nameserviceId);
      return validateFederationMounts([normalized])[0]!;
    });
    if (method === 'updateMountTableEntry') {
      const entry = proposed[0]!;
      const updated = await this.#editAdminMounts(async (mounts) => {
        const current = mounts.find((mount) => mount.source === entry.source);
        const next = current === undefined ? entry : this.#completeAdminMount(entry, identity, current);
        await this.#requireAdmin(identity, 'update', entry.source, current, next);
        return current === undefined ? { result: false }
          : { mounts: mounts.map((mount) => mount.source === entry.source ? next : mount), result: true };
      });
      return new ProtobufWriter().writeBool(1, updated).toBuffer();
    }
    const failed = await this.#editAdminMounts(async (mounts) => {
      const current = new Map(mounts.map((mount) => [mount.source, mount]));
      const next = new Map(current);
      const failures: string[] = [];
      for (const entry of proposed) {
        const parent = findMount(current, entry.source);
        const candidate = this.#completeAdminMount(entry, identity);
        await this.#requireAdmin(identity, 'add', entry.source, parent, candidate);
        if (next.has(entry.source)) failures.push(entry.source);
        else next.set(entry.source, candidate);
      }
      return next.size === mounts.length ? { result: failures } : { mounts: [...next.values()], result: failures };
    });
    const writer = new ProtobufWriter().writeBool(1, failed.length === 0);
    if (method === 'addMountTableEntries') for (const path of failed) writer.writeString(2, path);
    return writer.toBuffer();
  }

  async #setNameserviceDisabled(id: string, disabled: boolean): Promise<boolean> {
    const store = this.#stateStore!;
    if (store.getDisabledNameservices === undefined || store.compareAndSetDisabledNameservices === undefined) {
      throw unsupported('The federation state store does not support disabled nameservices');
    }
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const stored = await store.getDisabledNameservices();
      const current = stored === undefined ? { revision: -1, nameservices: [] } : validateFederationDisabledNameservices(stored);
      this.#adoptDisabled(current);
      if (current.nameservices.includes(id) === disabled) return false;
      const nameservices = disabled ? [...current.nameservices, id] : current.nameservices.filter((name) => name !== id);
      const published = await store.compareAndSetDisabledNameservices(current.revision, nameservices);
      if (published === undefined) continue;
      const next = validateFederationDisabledNameservices(published);
      this.#adoptDisabled(next);
      return true;
    }
    throw new IOException('Disabled nameservices changed repeatedly; retry the operation');
  }

  #adoptDisabled(disabled: HdfsFederationDisabledNameservices): void {
    if (!this.#closed && disabled.revision > this.#state.disabled.revision) this.#state = { ...this.#state, disabled };
  }

  async #readAdminTable(): Promise<HdfsFederationMountTable> {
    if (this.#closed) throw new IOException('The federation router is closed');
    const table = await this.#stateStore!.getMountTable();
    if (table === undefined) throw new IOException('The federation mount table is not initialized');
    return this.#buildMountState(table.revision, table.mounts, this.#state.services, this.#state.disabled);
  }

  async #editAdminMounts<T>(
    edit: (mounts: readonly HdfsRouterMount[]) => Promise<{ readonly mounts?: readonly HdfsRouterMount[]; readonly result: T }>,
  ): Promise<T> {
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const table = await this.#readAdminTable();
      const change = await edit(table.mounts);
      if (change.mounts === undefined || await this.updateMountTable(table.revision, change.mounts)) return change.result;
    }
    throw new IOException('The federation mount table changed repeatedly; retry the operation');
  }

  #completeAdminMount(
    entry: HdfsRouterMount, identity: HdfsRouterIdentity, current?: HdfsRouterMount,
  ): HdfsRouterMount {
    const now = Date.now();
    return {
      ...current, ...entry,
      owner: entry.owner ?? current?.owner ?? (current === undefined ? identity.effectiveUser : this.#admin!.defaultOwner ?? 'hdfs'),
      group: entry.group ?? current?.group ?? (current === undefined ? identity.effectiveUser : this.#admin!.defaultGroup ?? 'supergroup'),
      mode: entry.mode ?? current?.mode ?? 0o755,
      readOnly: entry.readOnly ?? current?.readOnly ?? false,
      destinationOrder: entry.destinationOrder ?? current?.destinationOrder ?? 0,
      createdAt: current?.createdAt || entry.createdAt || now,
      modifiedAt: now,
    };
  }

  async #adminAllowed(
    identity: HdfsRouterIdentity, operation: HdfsRouterAdminOperation, path?: string, mount?: HdfsRouterMount, proposed?: HdfsRouterMount,
  ): Promise<boolean> {
    return await this.#admin!.authorize(identity, {
      operation,
      ...(path === undefined ? {} : { path }),
      ...(mount === undefined ? {} : { mount: {
        ...mount,
        owner: mount.owner ?? this.#admin!.defaultOwner ?? 'hdfs',
        group: mount.group ?? this.#admin!.defaultGroup ?? 'supergroup',
        mode: mount.mode ?? 0o755,
      } }),
      ...(proposed === undefined ? {} : { proposed: { ...proposed } }),
    });
  }

  async #requireAdmin(
    identity: HdfsRouterIdentity, operation: HdfsRouterAdminOperation, path?: string, mount?: HdfsRouterMount, proposed?: HdfsRouterMount,
  ): Promise<void> {
    if (!await this.#adminAllowed(identity, operation, path, mount, proposed)) {
      throw remoteError('org.apache.hadoop.security.AccessControlException', 'Router administration access denied');
    }
  }

  async #requireAdminRequest(identity: HdfsRouterIdentity, request: HdfsRouterAdminRequest): Promise<void> {
    if (!await this.#admin!.authorize(identity, request)) {
      throw remoteError('org.apache.hadoop.security.AccessControlException', 'Router administration access denied');
    }
  }

  close(): Promise<void> {
    if (this.#closing !== undefined) return this.#closing;
    this.#closed = true;
    if (this.#refreshTimer !== undefined) clearInterval(this.#refreshTimer);
    this.#closing = this.#closeRouter();
    return this.#closing;
  }

  async #closeRouter(): Promise<void> {
    for (const entry of this.#connections.values()) this.#retire(entry);
    this.#connections.clear();
    const results = await Promise.allSettled([this.#rpc.close(), this.#adminRpc?.close(), this.#monitor?.close()]);
    const failures = results.flatMap((result) => result.status === 'rejected' ? [result.reason as unknown] : []);
    if (failures.length === 1) throw failures[0];
    if (failures.length > 1) throw new AggregateError(failures, 'Could not close the federation router');
  }

  get #mounts(): readonly HdfsRouterMount[] { return (this.#requestStates.getStore() ?? this.#state).mounts; }
  get #nodes(): ReadonlyMap<string, ReadonlySet<string>> { return (this.#requestStates.getStore() ?? this.#state).nodes; }

  #buildMountState(
    revision: number, mounts: readonly HdfsRouterMount[], services: ReadonlyMap<string, HdfsRouterNameService> = this.#nameservices,
    disabled: HdfsFederationDisabledNameservices = { revision: -1, nameservices: [] },
  ): RouterMountState {
    if (!Number.isSafeInteger(revision) || revision < -1) throw new RangeError('Invalid router mount revision');
    const nodes = new Map<string, Set<string>>([['/', new Set()]]);
    const sources = new Set<string>();
    const normalized = validateFederationMounts(mounts).map((mount) => {
      const source = absolutePath(mount.source);
      const destination = absolutePath(mount.destination);
      if (sources.has(source) || !this.#nameservices.has(mount.nameserviceId)) {
        throw new RangeError('Duplicate mount or unknown nameservice: ' + source);
      }
      sources.add(source);
      let parent = '/';
      for (const part of source.split('/').filter(Boolean)) {
        nodes.get(parent)!.add(part);
        parent = childPath(parent, part);
        if (!nodes.has(parent)) nodes.set(parent, new Set());
      }
      return { ...mount, source, destination };
    }).sort((left, right) => right.source.length - left.source.length);
    const byPool = new Map(this.#pools);
    for (const service of services.values()) {
      if (service.blockPoolId === undefined) continue;
      const configured = this.#nameservices.get(service.id);
      if (configured === undefined) throw new RangeError('Unknown nameservice: ' + service.id);
      const existing = byPool.get(service.blockPoolId);
      if (existing !== undefined && existing.id !== service.id) throw new RangeError('Duplicate block pool ID');
      byPool.set(service.blockPoolId, configured);
    }
    return {
      revision, mounts: normalized, nodes, services, disabled,
      bySource: new Map(normalized.map((mount) => [mount.source, mount])),
      byPool,
    };
  }

  #identity(context: HadoopRpcCallContext): HdfsRouterIdentity {
    const effectiveUser = context.authenticatedUser ?? context.userInfo?.effectiveUser;
    if (effectiveUser === undefined || effectiveUser.length === 0
      || (!this.#allowSimple && context.authenticatedUser === undefined)) {
      throw remoteError('org.apache.hadoop.security.AccessControlException', 'Authenticated router user required');
    }
    return {
      effectiveUser, clientId: Buffer.from(context.clientId),
      ...(context.userInfo?.realUser === undefined ? {} : { realUser: context.userInfo.realUser }),
      ...(context.authenticatedUser === undefined ? {} : { authenticatedUser: context.authenticatedUser }),
    };
  }

  #route(logical: string): Route | undefined {
    const mount = findMount((this.#requestStates.getStore() ?? this.#state).bySource, logical);
    if (mount === undefined) return undefined;
    const suffix = mount.source === '/' ? (logical === '/' ? '' : logical) : logical.slice(mount.source.length);
    return { mount, logical, physical: appendPath(mount.destination, suffix) };
  }

  #requireRoute(logical: string): Route {
    const route = this.#route(logical);
    if (route === undefined) throw remoteError('java.io.FileNotFoundException', 'No router mount for ' + logical);
    return route;
  }

  #enabledServices(): HdfsRouterNameService[] {
    const disabled = (this.#requestStates.getStore() ?? this.#state).disabled.nameservices;
    const services = [...this.#nameservices.values()].filter((service) => !disabled.includes(service.id));
    if (services.length === 0) throw remoteError('org.apache.hadoop.ipc.StandbyException', 'All router nameservices are disabled');
    return services;
  }

  #preferredService(services: readonly HdfsRouterNameService[]): HdfsRouterNameService {
    return services.find((service) => service.id === this.#defaultNameservice.id) ?? services[0]!;
  }

  #mutablePath(logical: string, method: string): void {
    if (this.#route(logical)?.mount.readOnly === true) {
      throw remoteError('org.apache.hadoop.security.AccessControlException', 'Router mount is read only: ' + logical);
    }
    const children = this.#nodes.get(logical);
    if (children !== undefined && (destructiveMethods.has(method) || children.size > 0 || this.#route(logical) === undefined)) {
      throw remoteError('org.apache.hadoop.security.AccessControlException', 'Router mount table is read only: ' + logical);
    }
  }

  async #dispatch(method: string, request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    if (this.#safeMode && safeModeWrites.has(method)) {
      throw remoteError('org.apache.hadoop.ipc.StandbyException', 'The federation router is in safe mode');
    }
    if (method === 'getServerDefaults') return this.#serverDefaults(request, context);
    if (method === 'getHAServiceState') {
      readRouterFields(request, 0);
      return encodeHaServiceStatus(this.#safeMode ? 'standby' : 'active');
    }
    if (method === 'msync' || method === 'getCurrentEditLogTxid') {
      readRouterFields(request, 0);
      const responses = await Promise.all(this.#enabledServices().map((service) => this.#invoke(service, method, request, context)));
      if (method === 'msync') return Buffer.alloc(0);
      let maximum = 0n;
      for (const response of responses) {
        const txid = BigInt.asIntN(64, routerUInt(routerField(readRouterFields(response), 1)));
        if (txid > maximum) maximum = txid;
      }
      return new ProtobufWriter().writeInt64(1, maximum).toBuffer();
    }
    if (globalMethods.includes(method)) {
      readRouterFields(request, 0);
      return this.#invoke(this.#preferredService(this.#enabledServices()), method, request, context);
    }
    if (method === 'getFsStats') {
      readRouterFields(request, 0);
      const responses = await Promise.all(this.#enabledServices().map((service) =>
        this.#invoke(service, method, request, context)));
      return sumFsStats(responses);
    }
    if (method === 'getDatanodeReport' || method === 'getDatanodeStorageReport') {
      decodeDataNodeReportRequest(request);
      const responses = await Promise.all(this.#enabledServices().map((service) =>
        this.#invoke(service, method, request, context)));
      const reports = responses.flatMap((response) => method === 'getDatanodeReport'
        ? decodeDataNodeReports(response).map((dataNode) => ({ dataNode, storageReports: [] }))
        : decodeDataNodeStorageReports(response));
      const merged = mergeDataNodeStorageReports(reports);
      return method === 'getDatanodeReport'
        ? encodeDataNodeReports(merged.map((report) => report.dataNode))
        : encodeDataNodeStorageReports(merged);
    }
    if (method === 'getSnapshottableDirListing') return this.#snapshottableDirectories(request, context);
    if (method === 'renewLease') return this.#renewLease(request, context);
    if (method === 'getDataEncryptionKey') {
      readRouterFields(request, 0);
      const services = this.#enabledServices();
      if (services.length !== 1) throw unsupported('Data transfer encryption requires one nameservice');
      return this.#invoke(services[0]!, method, request, context);
    }
    if (method === 'reportBadBlocks' || method === 'updateBlockForPipeline' || method === 'updatePipeline') {
      return this.#blockRequest(method, request, context);
    }
    const maximum = ROUTER_PATH_METHODS[method] ?? specialMaximum[method];
    if (maximum === undefined) throw unsupported('Unsupported router operation: ' + method);
    const fields = readRouterFields(request, maximum);
    if (method === 'getFileInfo' || method === 'getFileLinkInfo' || method === 'getLocatedFileInfo') {
      return this.#fileInfo(method, fields, context);
    }
    if (method === 'getListing') return this.#listing(fields, context);
    if (method === 'getBatchedListing') return this.#batchedListing(fields, context);
    if (method === 'rename' || method === 'rename2' || method === 'concat') {
      return this.#multiPath(method, fields, context);
    }
    if (method === 'createSymlink') return this.#createSymlink(fields, context);
    const pathField = routerField(fields, method === 'abandonBlock' || method === 'reencryptEncryptionZone' ? 2 : 1)!;
    const logical = absolutePath(routerText(pathField));
    if (method === 'mkdirs' && this.#nodes.has(logical)) return new ProtobufWriter().writeBool(1, true).toBuffer();
    if (method === 'checkAccess' && this.#route(logical)?.mount.readOnly === true
      && (routerUInt(routerField(fields, 2)) & 2n) !== 0n) {
      throw remoteError('org.apache.hadoop.security.AccessControlException', 'Router mount is read only: ' + logical);
    }
    if (method === 'checkAccess' && this.#route(logical) === undefined && this.#nodes.has(logical)) {
      const action = routerUInt(routerField(fields, 2));
      if (action > 7n || (action & 2n) !== 0n) {
        throw remoteError('org.apache.hadoop.security.AccessControlException', 'Router directory is read only: ' + logical);
      }
      return Buffer.alloc(0);
    }
    if (method === 'setQuota') {
      if ((this.#requestStates.getStore() ?? this.#state).bySource.has(logical)) {
        throw remoteError('org.apache.hadoop.security.AccessControlException', 'Cannot set a quota on a router mount: ' + logical);
      }
      if ((this.#nodes.get(logical)?.size ?? 0) > 0) {
        return this.#setMountQuotas(fields, pathField, logical, context);
      }
    }
    if (destructiveMethods.has(method) || method === 'mkdirs' || method === 'recoverLease'
      || method === 'createEncryptionZone' || method === 'reencryptEncryptionZone'
      || method.startsWith('set') || method.startsWith('unset')
      || method.startsWith('remove') || method.startsWith('modify') || method.endsWith('Snapshot')) {
      this.#mutablePath(logical, method);
    }
    if ((this.#nodes.get(logical)?.size ?? 0) > 0) {
      if (method === 'getContentSummary' || method === 'getQuotaUsage') {
        return this.#aggregateUsage(method, fields, pathField, logical, context);
      }
    }
    const route = this.#requireRoute(logical);
    const rewritten = writeRouterFields(fields, new Map([[pathField, route.physical]]));
    const response = await this.#invoke(this.#nameservices.get(route.mount.nameserviceId)!, method, rewritten, context);
    if (method === 'getSnapshotDiffReport') {
      const result = readRouterFields(response);
      const report = routerField(result, 1)!;
      const reportFields = readRouterFields(routerBytes(report));
      const root = routerField(reportFields, 1)!;
      const physicalRoot = absolutePath(routerText(root));
      if (!containsPath(route.mount.destination, physicalRoot)) return response;
      const logicalRoot = this.#globalPhysicalPath(route, physicalRoot);
      return writeRouterFields(result, new Map([[report, writeRouterFields(reportFields, new Map([[root, logicalRoot]]))]]));
    }
    if (method === 'getSnapshotListing') {
      const result = readRouterFields(response);
      const listing = routerField(result, 1, false);
      if (listing === undefined) return response;
      const listingFields = readRouterFields(routerBytes(listing));
      const replacements = new Map<RouterWireField, Uint8Array>();
      for (const entry of listingFields.filter((field) => field.number === 1)) {
        const status = readRouterFields(routerBytes(entry));
        const parent = routerField(status, 3, false);
        if (parent !== undefined) replacements.set(entry, writeRouterFields(status, new Map([[parent, logical]])));
      }
      return writeRouterFields(result, new Map([[listing, writeRouterFields(listingFields, replacements)]]));
    }
    if (method === 'create' || method === 'append') {
      const result = readRouterFields(response);
      const status = routerField(result, method === 'create' ? 1 : 2, false);
      if (status === undefined) return response;
      const translated = this.#rewriteStatus(routerBytes(status), route, logical, true);
      const writer = new ProtobufWriter();
      for (const field of readRouterFields(translated)) if (field.number !== 19) writer.writeRaw(field.raw);
      writer.writeString(19, route.mount.nameserviceId);
      return writeRouterFields(result, new Map([[status, writer.toBuffer()]]));
    }
    if (method === 'getEZForPath') {
      const result = readRouterFields(response);
      const zone = routerField(result, 1, false);
      if (zone === undefined) return response;
      const zoneFields = readRouterFields(routerBytes(zone));
      const path = routerField(zoneFields, 2)!;
      const physical = absolutePath(routerText(path));
      const logicalZone = containsPath(physical, route.mount.destination)
        ? route.mount.source : this.#globalPhysicalPath(route, physical);
      const translated = writeRouterFields(zoneFields, new Map([[path, logicalZone]]));
      return writeRouterFields(result, new Map([[zone, translated]]));
    }
    if (method === 'getEnclosingRoot') {
      const result = readRouterFields(response);
      const root = routerField(result, 1)!;
      const physical = absolutePath(routerText(root));
      const logicalRoot = containsPath(physical, route.mount.destination)
        ? route.mount.source : this.#globalPhysicalPath(route, physical);
      return writeRouterFields(result, new Map([[root, logicalRoot]]));
    }
    if (method === 'getLinkTarget' || method === 'createSnapshot') {
      const result = readRouterFields(response);
      const value = routerField(result, 1, false);
      if (value === undefined) return response;
      const text = routerText(value);
      const translated = method === 'getLinkTarget'
        ? this.#globalLinkTarget(route, text) : this.#globalPhysicalPath(route, text);
      return writeRouterFields(result, new Map([[value, translated]]));
    }
    return response;
  }

  async #snapshottableDirectories(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    readRouterFields(request, 0);
    const services = this.#enabledServices();
    const responses = await Promise.all(services.map((service) =>
      this.#invoke(service, 'getSnapshottableDirListing', request, context)));
    const directories = new Map<string, Buffer>();
    for (let index = 0; index < services.length; index += 1) {
      const response = readRouterFields(responses[index]!);
      const listing = routerField(response, 1, false);
      if (listing === undefined) continue;
      for (const field of readRouterFields(routerBytes(listing))) {
        if (field.number !== 1) continue;
        const directory = readRouterFields(routerBytes(field));
        const statusField = routerField(directory, 1)!;
        const parentField = routerField(directory, 4)!;
        const status = readRouterFields(routerBytes(statusField));
        const nameField = routerField(status, 2)!;
        const name = routerText(nameField);
        if (name.includes('/') || name === '.' || name === '..' || name.includes('\0')) {
          throw new IOException('Invalid snapshottable directory name');
        }
        const parent = absolutePath(routerText(parentField) || '/');
        const physical = name.length === 0 ? parent : childPath(parent, name);
        for (const mount of this.#mounts) {
          if (mount.nameserviceId !== services[index]!.id || !containsPath(mount.destination, physical)) continue;
          const suffix = mount.destination === '/' ? (physical === '/' ? '' : physical) : physical.slice(mount.destination.length);
          const logical = appendPath(mount.source, suffix);
          const route = this.#route(logical);
          if (route?.mount !== mount || route.physical !== physical) continue;
          const translatedStatus = writeRouterFields(status, new Map([[nameField, posix.basename(logical)]]));
          directories.set(logical, writeRouterFields(directory, new Map<RouterWireField, Uint8Array | string>([
            [statusField, translatedStatus], [parentField, posix.dirname(logical)],
          ])));
        }
      }
    }
    const listing = new ProtobufWriter();
    for (const [, directory] of [...directories].sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0)) {
      listing.writeMessage(1, directory);
    }
    return new ProtobufWriter().writeMessage(1, listing.toBuffer()).toBuffer();
  }

  async #setMountQuotas(
    fields: readonly RouterWireField[], pathField: RouterWireField, logical: string, context: HadoopRpcCallContext,
  ): Promise<Buffer> {
    const state = this.#requestStates.getStore() ?? this.#state;
    if (this.#route(logical)?.mount.readOnly === true) {
      throw remoteError('org.apache.hadoop.security.AccessControlException', 'Cannot set a quota on a router mount: ' + logical);
    }
    routerUInt(routerField(fields, 2));
    routerUInt(routerField(fields, 3));
    const targets = new Map<string, HdfsRouterMount>();
    for (const mount of state.mounts) {
      if (containsPath(logical, mount.source)) {
        if (mount.readOnly === true) {
          throw remoteError('org.apache.hadoop.security.AccessControlException', 'Router mount is read only: ' + mount.source);
        }
        targets.set(JSON.stringify([mount.nameserviceId, mount.destination]), mount);
      }
    }
    const mounts = [...targets.values()];
    const failures: unknown[] = [];
    let cursor = 0;
    const worker = async (): Promise<void> => {
      while (failures.length === 0) {
        const mount = mounts[cursor++];
        if (mount === undefined) return;
        try {
          await this.#invoke(this.#nameservices.get(mount.nameserviceId)!, 'setQuota',
            writeRouterFields(fields, new Map([[pathField, mount.destination]])), context);
        } catch (error) {
          failures.push(error);
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(mounts.length, 16) }, worker));
    if (failures.length > 0) throw failures[0];
    return Buffer.alloc(0);
  }

  async #aggregateUsage(
    method: 'getContentSummary' | 'getQuotaUsage', fields: readonly RouterWireField[], pathField: RouterWireField,
    logical: string, context: HadoopRpcCallContext,
  ): Promise<Buffer> {
    const route = this.#route(logical);
    const candidates: { mount: HdfsRouterMount; physical: string }[] = route === undefined ? [] : [route];
    for (const mount of this.#mounts) {
      if (mount.source !== logical && containsPath(logical, mount.source)) {
        candidates.push({ mount, physical: mount.destination });
      }
    }
    candidates.sort((left, right) => left.physical.length - right.physical.length
      || left.mount.nameserviceId.localeCompare(right.mount.nameserviceId) || left.physical.localeCompare(right.physical));
    const covered = new Map<string, Set<string>>();
    const locations = candidates.filter(({ mount, physical }) => {
      const paths = covered.get(mount.nameserviceId) ?? new Set<string>();
      let current = physical;
      while (true) {
        if (paths.has(current)) return false;
        if (current === '/') break;
        const separator = current.lastIndexOf('/');
        current = separator <= 0 ? '/' : current.slice(0, separator);
      }
      paths.add(physical);
      covered.set(mount.nameserviceId, paths);
      return true;
    });
    if (locations.length === 0) throw remoteError('java.io.FileNotFoundException', 'No router mount for ' + logical);
    const responses = new Array<Buffer | undefined>(locations.length);
    const missing: unknown[] = [];
    const failures: unknown[] = [];
    let cursor = 0;
    const worker = async (): Promise<void> => {
      while (failures.length === 0) {
        const index = cursor++;
        const location = locations[index];
        if (location === undefined) return;
        try {
          responses[index] = await this.#invoke(this.#nameservices.get(location.mount.nameserviceId)!, method,
            writeRouterFields(fields, new Map([[pathField, location.physical]])), context);
        } catch (error) {
          if (isRemoteNotFound(error)) missing.push(error);
          else failures.push(error);
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(locations.length, 16) }, worker));
    if (failures.length > 0) throw failures[0];
    const present = responses.filter((response): response is Buffer => response !== undefined);
    if (present.length === 0) {
      if (missing.length > 0) throw missing[0];
      throw remoteError('java.io.FileNotFoundException', 'No router mount for ' + logical);
    }
    if (method === 'getContentSummary') {
      if (present.length === 1) return present[0]!;
      return new ProtobufWriter().writeBytes(1, encodeContentSummaryProto(
        mergeContentSummaries(present.map(decodeGetContentSummaryResponse)),
      )).toBuffer();
    }
    const usage = mergeQuotaUsages(present.map(decodeGetQuotaUsageResponse),
      (this.#requestStates.getStore() ?? this.#state).bySource.has(logical));
    return new ProtobufWriter().writeBytes(1, encodeQuotaUsageProto(usage)).toBuffer();
  }

  async #fileInfo(method: string, fields: readonly RouterWireField[], context: HadoopRpcCallContext): Promise<Buffer> {
    const pathField = routerField(fields, 1)!;
    const logical = absolutePath(routerText(pathField));
    const route = this.#route(logical);
    const node = this.#nodes.get(logical);
    let response: Buffer | undefined;
    if (route !== undefined) {
      try {
        response = await this.#invoke(this.#nameservices.get(route.mount.nameserviceId)!, method,
          writeRouterFields(fields, new Map([[pathField, route.physical]])), context);
      } catch (error) {
        if (!isRemoteNotFound(error)) throw error;
      }
    }
    const status = response === undefined ? undefined : routerField(readRouterFields(response), 1, false);
    if (node !== undefined && (status === undefined || (node.size > 0 && statusType(routerBytes(status)) !== 1n))) {
      return new ProtobufWriter().writeBytes(1, this.#virtualStatus(logical)).toBuffer();
    }
    if (status === undefined || route === undefined) return Buffer.alloc(0);
    const translated = this.#rewriteStatus(routerBytes(status), route, logical, true);
    return new ProtobufWriter().writeBytes(1, translated).toBuffer();
  }

  async #listing(fields: readonly RouterWireField[], context: HadoopRpcCallContext): Promise<Buffer> {
    const pathField = routerField(fields, 1)!;
    const logical = absolutePath(routerText(pathField));
    const start = routerBytes(routerField(fields, 2));
    const needLocation = routerUInt(routerField(fields, 3));
    if (needLocation > 1n) throw new IOException('Invalid listing location flag');
    const route = this.#route(logical);
    const node = this.#nodes.get(logical);
    let listing: Buffer | undefined;
    if (route !== undefined) {
      try {
        const response = await this.#invoke(this.#nameservices.get(route.mount.nameserviceId)!, 'getListing',
          writeRouterFields(fields, new Map([[pathField, route.physical]])), context);
        listing = routerField(readRouterFields(response), 1, false)?.bytes;
      } catch (error) {
        if (!isRemoteNotFound(error)) throw error;
      }
    }
    if (listing === undefined && node === undefined) return Buffer.alloc(0);
    const listingFields = listing === undefined ? [] : readRouterFields(listing);
    const remainingField = routerField(listingFields, 2, false);
    const remoteRemaining = remainingField === undefined ? 0 : Number(routerUInt(remainingField));
    if (!Number.isSafeInteger(remoteRemaining) || remoteRemaining > 0xffffffff) throw new IOException('Invalid listing count');
    const entries = new Map<string, { name: Buffer; status: Buffer }>();
    let last: Buffer | undefined;
    for (const field of listingFields.filter((entry) => entry.number === 1)) {
      const status = routerBytes(field);
      const name = statusName(status);
      if (name.includes(47) || name.equals(Buffer.from('.')) || name.equals(Buffer.from('..'))) {
        throw new IOException('Invalid listing entry name');
      }
      if (last !== undefined && compareHdfsNames(name, last) <= 0) throw new IOException('Unordered router listing');
      last = name;
      if (name.length === 0) {
        if ((node?.size ?? 0) > 0 || route === undefined) continue;
        const translated = this.#rewriteStatus(status, route, logical, false);
        return new ProtobufWriter().writeMessage(1, new ProtobufWriter().writeBytes(1, translated).writeUInt32(2, 0)).toBuffer();
      }
      if (route === undefined || compareHdfsNames(name, start) <= 0) continue;
      const childName = routerTextFromBytes(name);
      if (node?.has(childName)) continue;
      const child = childPath(logical, childName);
      entries.set(name.toString('hex'), { name, status: this.#rewriteStatus(status, route, child, false) });
    }
    if (remoteRemaining > 0 && last === undefined) throw new IOException('Incomplete router listing has no cursor');
    if (remoteRemaining > 0 && last !== undefined && compareHdfsNames(last, start) <= 0) {
      throw new IOException('Router listing cursor did not advance');
    }
    let deferred = 0;
    for (const name of node ?? []) {
      const bytes = Buffer.from(name);
      if (compareHdfsNames(bytes, start) <= 0) continue;
      if (remoteRemaining > 0 && last !== undefined && compareHdfsNames(bytes, last) > 0) {
        deferred += 1;
        continue;
      }
      entries.set(bytes.toString('hex'), { name: bytes, status: this.#virtualStatus(childPath(logical, name)) });
    }
    const sorted = [...entries.values()].sort((left, right) => compareHdfsNames(left.name, right.name));
    const result = new ProtobufWriter();
    for (const entry of sorted.slice(0, this.#maximumListing)) result.writeBytes(1, entry.status);
    result.writeUInt32(2, Math.min(0xffffffff, remoteRemaining + deferred + Math.max(0, sorted.length - this.#maximumListing)));
    return new ProtobufWriter().writeMessage(1, result).toBuffer();
  }

  async #batchedListing(fields: readonly RouterWireField[], context: HadoopRpcCallContext): Promise<Buffer> {
    const paths = fields.filter((field) => field.number === 1).map(routerText);
    const startAfter = routerBytes(routerField(fields, 2));
    const locationFlag = routerUInt(routerField(fields, 3));
    if (locationFlag > 1n) throw new IOException('Invalid listing location flag');
    if (paths.length > this.#maximumBatchedListingPaths) {
      throw remoteError('java.lang.IllegalArgumentException',
        `Too many source paths (${paths.length} > ${this.#maximumBatchedListingPaths})`);
    }
    const cursor = decodeBatchedListingKey(paths, startAfter);
    const response = new ProtobufWriter();
    let count = 0;
    let nextKey: Buffer = Buffer.alloc(0);
    for (let index = cursor.index; index < paths.length; index += 1) {
      const partial = new ProtobufWriter().writeUInt32(2, index);
      try {
        const request = new ProtobufWriter().writeString(1, paths[index]!)
          .writeBytes(2, index === cursor.index ? cursor.startAfter : Buffer.alloc(0))
          .writeBool(3, locationFlag === 1n).toBuffer();
        const listing = routerField(readRouterFields(await this.#listing(readRouterFields(request), context)), 1, false);
        if (listing === undefined) throw remoteError('java.io.FileNotFoundException', 'Path ' + paths[index] + ' does not exist');
        const listingFields = readRouterFields(routerBytes(listing));
        const entries = listingFields.filter((field) => field.number === 1).map(routerBytes);
        for (const entry of entries) partial.writeBytes(1, entry);
        count += entries.length;
        const remaining = routerUInt(routerField(listingFields, 2));
        if (remaining > 0n) {
          const last = entries.at(-1);
          if (last === undefined || statusName(last).length === 0) throw new IOException('Incomplete router listing has no cursor');
          nextKey = encodeBatchedListingKey(paths, index, statusName(last));
        }
      } catch (error) {
        const exception = error instanceof RemoteRpcException
          ? { className: error.remoteClassName, message: error.remoteMessage }
          : getBatchedListingException(error);
        partial.writeMessage(3, new ProtobufWriter().writeString(1, exception.className).writeString(2, exception.message));
      }
      response.writeMessage(1, partial);
      if (nextKey.length > 0) break;
      if (count >= this.#maximumListing && index + 1 < paths.length) {
        nextKey = encodeBatchedListingKey(paths, index, Buffer.alloc(0));
        break;
      }
    }
    return response.writeBool(2, nextKey.length > 0).writeBytes(3, nextKey).toBuffer();
  }

  #virtualStatus(path: string): Buffer {
    const mount = (this.#requestStates.getStore() ?? this.#state).bySource.get(path);
    const modified = mount?.modifiedAt ?? mount?.createdAt;
    return new ProtobufWriter().writeEnum(1, 1).writeString(2, posix.basename(path))
      .writeUInt64(3, 0).writeMessage(4, new ProtobufWriter().writeUInt32(1, mount?.mode ?? (mount === undefined ? 0o555 : 0o755)))
      .writeString(5, mount?.owner ?? this.#admin?.defaultOwner ?? 'hdfs')
      .writeString(6, mount?.group ?? this.#admin?.defaultGroup ?? 'supergroup')
      .writeUInt64(7, modified ?? this.#created).writeUInt64(8, mount?.createdAt ?? this.#created).writeUInt64(13, 0)
      .writeInt32(14, this.#nodes.get(path)?.size ?? 0).toBuffer();
  }

  #rewriteStatus(status: Buffer, route: Route, logical: string, rename: boolean): Buffer {
    const fields = readRouterFields(status);
    const replacements = new Map<RouterWireField, string>();
    const name = routerField(fields, 2, false);
    if (rename && name !== undefined) replacements.set(name, posix.basename(logical));
    const link = routerField(fields, 9, false);
    if (link !== undefined) {
      const linkRoute = this.#route(logical);
      if (linkRoute === undefined || linkRoute.mount !== route.mount) throw unsupported('Link is hidden by another mount');
      replacements.set(link, this.#globalLinkTarget(linkRoute, routerText(link)));
    }
    return writeRouterFields(fields, replacements);
  }

  async #multiPath(method: string, fields: readonly RouterWireField[], context: HadoopRpcCallContext): Promise<Buffer> {
    const first = routerField(fields, 1)!;
    const second = method === 'concat' ? fields.filter((field) => field.number === 2) : [routerField(fields, 2)!];
    if (second.length === 0) throw new IOException('Missing source paths for ' + method);
    const replacements = new Map<RouterWireField, string>();
    let service: HdfsRouterNameService | undefined;
    for (const field of [first, ...second]) {
      const logical = absolutePath(routerText(field));
      this.#mutablePath(logical, method);
      if (this.#nodes.has(logical)) {
        throw remoteError('org.apache.hadoop.security.AccessControlException', 'Router mount table is read only: ' + logical);
      }
      const route = this.#requireRoute(logical);
      const next = this.#nameservices.get(route.mount.nameserviceId)!;
      if (service !== undefined && service !== next) throw unsupported('Cross-namespace ' + method + ' is unavailable');
      service = next;
      replacements.set(field, route.physical);
    }
    return this.#invoke(service!, method, writeRouterFields(fields, replacements), context);
  }

  async #createSymlink(fields: readonly RouterWireField[], context: HadoopRpcCallContext): Promise<Buffer> {
    const targetField = routerField(fields, 1)!;
    const linkField = routerField(fields, 2)!;
    const logical = absolutePath(routerText(linkField));
    this.#mutablePath(logical, 'createSymlink');
    if (this.#nodes.has(logical)) throw unsupported('Cannot create a link at a router mount point');
    const route = this.#requireRoute(logical);
    const target = routerText(targetField);
    const physicalTarget = this.#physicalLinkTarget(route, target);
    return this.#invoke(this.#nameservices.get(route.mount.nameserviceId)!, 'createSymlink',
      writeRouterFields(fields, new Map([[targetField, physicalTarget], [linkField, route.physical]])), context);
  }

  #physicalLinkTarget(route: Route, target: string): string {
    validateLinkTarget(target);
    if (target.startsWith('/')) {
      const destination = this.#requireRoute(absolutePath(target));
      if (destination.mount.nameserviceId !== route.mount.nameserviceId) throw unsupported('Cross-namespace symlink');
      return destination.physical;
    }
    const logical = absolutePath(posix.resolve(posix.dirname(route.logical), target));
    const destination = this.#requireRoute(logical);
    if (destination.mount.nameserviceId !== route.mount.nameserviceId
      || destination.physical !== posix.resolve(posix.dirname(route.physical), target)) {
      throw unsupported('Symlink crosses a router mount');
    }
    return target;
  }

  #globalLinkTarget(route: Route, target: string): string {
    validateLinkTarget(target);
    if (target.startsWith('/')) return this.#globalPhysicalPath(route, target);
    this.#physicalLinkTarget(route, target);
    return target;
  }

  #globalPhysicalPath(route: Route, physical: string): string {
    const path = absolutePath(physical);
    const candidates = this.#mounts.filter((mount) => mount.nameserviceId === route.mount.nameserviceId
      && containsPath(mount.destination, path));
    const mount = candidates.find((entry) => entry === route.mount)
      ?? candidates.sort((left, right) => right.destination.length - left.destination.length)[0];
    if (mount === undefined) throw unsupported('Path is outside the router mount table');
    const suffix = mount.destination === '/' ? (path === '/' ? '' : path) : path.slice(mount.destination.length);
    const logical = appendPath(mount.source, suffix);
    const resolved = this.#route(logical);
    if (resolved?.mount !== mount || resolved.physical !== path) throw unsupported('Path is hidden by another router mount');
    return logical;
  }

  async #renewLease(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const fields = readRouterFields(request, 2);
    const client = routerField(fields, 1)!;
    routerText(client);
    const ids = fields.filter((field) => field.number === 2).map(routerText);
    const services = ids.length === 0 ? this.#enabledServices() : [...new Set(ids)].map((id) => {
      const service = this.#nameservices.get(id);
      if (service === undefined) throw new IOException('Unknown nameservice: ' + id);
      return service;
    });
    const results = await Promise.allSettled(services.map((service) => (
      this.#invoke(service, 'renewLease', client.raw, context)
    )));
    // One unavailable nameservice must not stop writers on the others.
    const failure = results.find((result) => result.status === 'rejected');
    if (failure !== undefined && results.every((result) => result.status === 'rejected')) throw failure.reason;
    return Buffer.alloc(0);
  }

  async #serverDefaults(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    readRouterFields(request, 0);
    const services = this.#enabledServices();
    if (services.length === 1) return this.#invoke(services[0]!, 'getServerDefaults', request, context);
    const responses = await Promise.all(services.map((service) =>
      this.#invoke(service, 'getServerDefaults', request, context)));
    let expected: string | undefined;
    for (const response of responses) {
      const defaults = readRouterFields(routerBytes(routerField(readRouterFields(response), 1)));
      const encrypted = routerField(defaults, 6, false);
      if (encrypted !== undefined && routerUInt(encrypted) !== 0n) {
        throw unsupported('Data transfer encryption requires one nameservice');
      }
      const checksum = routerField(defaults, 8, false);
      const keyProvider = routerField(defaults, 9, false);
      const signature = JSON.stringify([
        routerUInt(routerField(defaults, 2)).toString(), checksum === undefined ? '1' : routerUInt(checksum).toString(),
        keyProvider === undefined ? '' : routerText(keyProvider),
      ]);
      if (expected !== undefined && expected !== signature) throw unsupported('Nameservices use different client security or checksum defaults');
      expected = signature;
    }
    return responses[services.indexOf(this.#preferredService(services))]!;
  }

  async #blockRequest(method: string, request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const maximum = method === 'reportBadBlocks' ? 1 : method === 'updateBlockForPipeline' ? 2 : 5;
    const fields = readRouterFields(request, maximum);
    if (method !== 'reportBadBlocks') {
      const block = routerField(fields, method === 'updatePipeline' ? 2 : 1)!;
      const service = this.#blockService(routerBytes(block));
      if (method === 'updatePipeline') {
        const next = routerField(fields, 3)!;
        if (this.#blockService(routerBytes(next)) !== service) throw unsupported('Cross-namespace block pipeline');
      }
      return this.#invoke(service, method, request, context);
    }
    const groups = new Map<HdfsRouterNameService, RouterWireField[]>();
    for (const field of fields) {
      const block = routerField(readRouterFields(routerBytes(field)), 1)!;
      const service = this.#blockService(routerBytes(block));
      const group = groups.get(service) ?? [];
      group.push(field);
      groups.set(service, group);
    }
    await Promise.all([...groups].map(([service, group]) =>
      this.#invoke(service, method, writeRouterFields(group, new Map()), context)));
    return Buffer.alloc(0);
  }

  #blockService(block: Buffer): HdfsRouterNameService {
    const pool = routerText(routerField(readRouterFields(block), 1));
    const service = (this.#requestStates.getStore() ?? this.#state).byPool.get(pool);
    if (service === undefined) throw unsupported('No nameservice configured for block pool ' + pool);
    return service;
  }

  async #invoke(service: HdfsRouterNameService, method: string, request: Uint8Array, context: HadoopRpcCallContext): Promise<Buffer> {
    if (this.#closed) throw new IOException('The federation router is closed');
    const state = this.#requestStates.getStore() ?? this.#state;
    if (state.disabled.nameservices.includes(service.id)) {
      throw remoteError('org.apache.hadoop.ipc.StandbyException', 'Router nameservice is disabled: ' + service.id);
    }
    service = state.services.get(service.id) ?? service;
    const identity = this.#identity(context);
    const key = JSON.stringify([service.id, service.endpoints, service.blockPoolId, identity.effectiveUser, identity.realUser, identity.authenticatedUser,
      Buffer.from(identity.clientId).toString('hex')]);
    let entry = this.#connections.get(key);
    if (entry === undefined) {
      if (this.#connections.size >= this.#maximumConnections) {
        const idle = [...this.#connections.values()].filter((item) => item.users === 0)
          .sort((left, right) => left.lastUsed - right.lastUsed)[0];
        if (idle === undefined) throw new IOException('Router connection limit reached');
        this.#retire(idle);
      }
      const pending = Promise.resolve().then(() => this.#connect(service, identity));
      entry = { key, pending, calls: new Map(), users: 0, lastUsed: Date.now(), failed: false };
      this.#connections.set(key, entry);
    }
    if (entry.timer !== undefined) {
      clearTimeout(entry.timer);
      delete entry.timer;
    }
    entry.users += 1;
    const previousCall = entry.calls.get(context.callId);
    let releaseCall!: () => void;
    const currentCall = new Promise<void>((resolve) => { releaseCall = resolve; });
    entry.calls.set(context.callId, currentCall);
    try {
      await previousCall;
      const connection = await entry.pending;
      const response = await connection.callProtobuf({
        methodName: method, declaringClassProtocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
        clientProtocolVersion: CLIENT_NAMENODE_PROTOCOL_VERSION,
      }, request, { callId: context.callId, retryCount: Math.max(0, context.retryCount) });
      return Buffer.from(response.payload);
    } catch (error) {
      if (!(error instanceof RemoteRpcException)) entry.failed = true;
      if (error instanceof RemoteRpcException && /(?:UnresolvedPathException|UnresolvedLinkException)$/.test(error.remoteClassName)) {
        throw unsupported('Symlink traversal requires an explicit router path');
      }
      throw error;
    } finally {
      releaseCall();
      if (entry.calls.get(context.callId) === currentCall) entry.calls.delete(context.callId);
      entry.users -= 1;
      entry.lastUsed = Date.now();
      if (entry.users === 0) {
        if (entry.failed || this.#closed) this.#retire(entry);
        else {
          const current = entry;
          entry.timer = setTimeout(() => this.#retire(current), this.#idleMs);
          entry.timer.unref();
        }
      }
    }
  }

  #retire(entry: ConnectionEntry): void {
    if (this.#connections.get(entry.key) === entry) this.#connections.delete(entry.key);
    if (entry.timer !== undefined) clearTimeout(entry.timer);
    void entry.pending.then((connection) => connection.close(), () => undefined).catch(() => undefined);
  }
}

const specialMaximum: Readonly<Record<string, number>> = {
  getListing: 3, getBatchedListing: 3, getCurrentEditLogTxid: 0, getHAServiceState: 0, msync: 0,
  abandonBlock: 4, rename: 2, rename2: 4, concat: 2, createSymlink: 4,
};

function positiveInteger(value: number, label: string, maximum: number): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > maximum) throw new RangeError('Invalid router ' + label);
  return value;
}

function absolutePath(value: string): string {
  if (!value.startsWith('/') || value.includes('\0') || value.split('/').includes('..')) {
    throw new IOException('Expected an absolute router path: ' + value);
  }
  const normalized = posix.normalize(value);
  return normalized === '/' ? normalized : normalized.replace(/\/$/, '');
}

function containsPath(parent: string, path: string): boolean {
  return parent === '/' || path === parent || path.startsWith(parent + '/');
}

function findMount(mounts: ReadonlyMap<string, HdfsRouterMount>, path: string): HdfsRouterMount | undefined {
  let current = path;
  while (true) {
    const mount = mounts.get(current);
    if (mount !== undefined || current === '/') return mount;
    const separator = current.lastIndexOf('/');
    current = separator <= 0 ? '/' : current.slice(0, separator);
  }
}

function appendPath(base: string, suffix: string): string {
  if (suffix.length === 0) return base;
  return base === '/' ? suffix : base + suffix;
}

function childPath(parent: string, name: string): string { return parent === '/' ? '/' + name : parent + '/' + name; }

function validateLinkTarget(target: string): void {
  if (target.length === 0 || target.includes('\0') || target.startsWith('//') || /^[A-Za-z][A-Za-z0-9+.-]*:/.test(target)) {
    throw unsupported('External symlink targets are unavailable');
  }
}

function remoteError(name: string, message: string): IOException {
  const error = new IOException(message);
  error.name = name;
  return error;
}

function unsupported(message: string): IOException { return remoteError('java.lang.UnsupportedOperationException', message); }
function isRemoteNotFound(error: unknown): boolean {
  return error instanceof RemoteRpcException && error.remoteClassName.endsWith('FileNotFoundException');
}

function routerTextFromBytes(bytes: Buffer): string {
  try { return new TextDecoder('utf-8', { fatal: true }).decode(bytes); }
  catch (error) { throw new IOException('Invalid UTF-8 in router listing', { cause: error }); }
}

function statusName(status: Buffer): Buffer { return routerBytes(routerField(readRouterFields(status), 2)); }
function statusType(status: Buffer): bigint { return routerUInt(routerField(readRouterFields(status), 1)); }

function mergeContentSummaries(summaries: readonly ContentSummary[]): ContentSummary {
  const last = summaries[summaries.length - 1]!;
  const policy = summaries.map((summary) => summary.getErasureCodingPolicy()).find((value) => value !== undefined && value.length > 0);
  return new ContentSummary({
    length: sumValues(summaries, (summary) => summary.getLength()),
    fileCount: sumValues(summaries, (summary) => summary.getFileCount()),
    directoryCount: sumValues(summaries, (summary) => summary.getDirectoryCount()),
    quota: last.getQuota(), spaceQuota: last.getSpaceQuota(),
    spaceConsumed: sumValues(summaries, (summary) => summary.getSpaceConsumed()),
    storageTypeQuotaInfos: mergeTypeQuotas(summaries, false),
    snapshotLength: sumValues(summaries, (summary) => summary.getSnapshotLength()),
    snapshotFileCount: sumValues(summaries, (summary) => summary.getSnapshotFileCount()),
    snapshotDirectoryCount: sumValues(summaries, (summary) => summary.getSnapshotDirectoryCount()),
    snapshotSpaceConsumed: sumValues(summaries, (summary) => summary.getSnapshotSpaceConsumed()),
    ...(policy === undefined ? {} : { erasureCodingPolicy: policy }),
  });
}

function mergeQuotaUsages(usages: readonly QuotaUsage[], isMount: boolean): QuotaUsage {
  const last = usages[usages.length - 1]!;
  const reset = isMount || usages.some((usage) => usage.getQuota() < 0n && usage.getSpaceQuota() < 0n
    && usage.getStorageTypeQuotaInfos().every((info) => info.quota < 0n));
  return new QuotaUsage({
    fileAndDirectoryCount: sumValues(usages, (usage) => usage.getFileAndDirectoryCount()),
    spaceConsumed: sumValues(usages, (usage) => usage.getSpaceConsumed()),
    quota: reset ? -1n : last.getQuota(), spaceQuota: reset ? -1n : last.getSpaceQuota(),
    storageTypeQuotaInfos: mergeTypeQuotas(usages, reset),
  });
}

function mergeTypeQuotas(values: readonly (ContentSummary | QuotaUsage)[], reset: boolean): StorageTypeQuotaInfo[] {
  const consumed = new Map<number, bigint>();
  for (const value of values) {
    for (const info of value.getStorageTypeQuotaInfos()) consumed.set(info.type, (consumed.get(info.type) ?? 0n) + info.consumed);
  }
  const last = values[values.length - 1]!;
  return [...consumed].sort(([left], [right]) => left - right)
    .map(([type, count]) => ({ type, consumed: count, quota: reset ? -1n : last.getTypeQuota(type) }));
}

function sumValues<T>(values: readonly T[], read: (value: T) => bigint): bigint {
  return values.reduce((sum, value) => sum + read(value), 0n);
}

function sumFsStats(responses: readonly Buffer[]): Buffer {
  const sums = new Map<number, bigint>();
  for (const response of responses) {
    const fields = readRouterFields(response, 9);
    for (let number = 1; number <= 6; number += 1) routerUInt(routerField(fields, number));
    for (const field of fields) {
      const value = routerUInt(field);
      sums.set(field.number, (sums.get(field.number) ?? 0n) + value);
    }
  }
  const result = new ProtobufWriter();
  for (const [number, value] of [...sums].sort(([left], [right]) => left - right)) {
    if (value >= (1n << 64n)) throw new IOException('Router filesystem statistics overflow');
    result.writeUInt64(number, value);
  }
  return result.toBuffer();
}
