import { createHmac, timingSafeEqual } from 'node:crypto';
import { hostname, tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { YarnConfiguration } from '../../common/config/index.js';
import { IOException } from '../../common/io/index.js';
import {
  HadoopRpcServer, getHadoopRpcKerberosServerOptions,
  createHadoopRpcSecurityPolicy, parseHadoopRpcQop,
  type HadoopRpcKerberosServerOptions,
  type HadoopRpcServerOptions,
  type HadoopRpcTokenResolver,
} from '../../common/ipc/index.js';
import { parseYarnRpcAddress } from '../address.js';
import { YarnResourceTrackerClient, type YarnResourceTrackerClientOptions } from '../client/resource-tracker-client.js';
import { createYarnNodeLabelsProvider, type YarnNodeLabelsProvider } from './node-labels-provider.js';
import {
  createYarnNodeAttributesProvider, YarnNodeAttributesReporter, type YarnNodeAttributesProvider,
} from './node-attributes-provider.js';
import {
  YarnFileSystemContainerResourceLocalizer,
  type YarnContainerResourceLocalizer,
  type YarnLocalizedContainerResources,
} from './container-resource-localizer.js';
import {
  CONTAINER_MANAGEMENT_PROTOCOL_NAME,
  CONTAINER_MANAGEMENT_PROTOCOL_VERSION,
  decodeContainerManagementContainerIdsRequest,
  decodeStartContainersRequest,
  decodeYarnContainerLaunchContext,
  encodeGetContainerStatusesResponse,
  encodeStartContainersResponse,
  encodeStopContainersResponse,
  type YarnContainerManagementFailure,
  type YarnContainerLaunchContext,
} from '../protocol/container-management-protocol.js';
import {
  decodeContainerTokenIdentifier,
  encodeContainerStatus,
  type YarnContainerId,
  type YarnContainerStatus,
  type YarnContainerTokenIdentifier,
  YarnContainerState,
} from '../protocol/scheduling-protocol.js';
import { resolveYarnNMTokenCredentials } from '../protocol/nm-token.js';
import {
  YARN_PROTOCOL_VERSION,
  YarnNodeAction,
  nodeIdKey,
  type YarnMasterKey,
  type YarnNodeHeartbeatResponse,
  type YarnNodeId,
  type YarnNodeUtilizationReport,
  validateYarnResourceUtilization,
} from '../protocol/resource-tracker-protocol.js';
import type { YarnNodeLabel } from '../protocol/node-label-record.js';
import {
  applicationIdKey,
  decodeResource,
  encodeResource,
  parseApplicationAttemptId,
  type YarnResource,
} from '../protocol/application-client-protocol.js';
import { decodeContainerId, encodeContainerId } from '../protocol/scheduling-protocol.js';
import {
  YarnFileSystemNodeManagerStateStore,
  type YarnNodeManagerContainerStateRecord,
  type YarnNodeManagerStateStore,
} from './node-manager-state-store.js';

const defaultNodeManagerAddress = '0.0.0.0:0';
const defaultNodeManagerWebAddress = '0.0.0.0:8042';
const defaultHeartbeatIntervalMs = 1000n;
const defaultStoppedContainerTrackingMs = 600_000n;
const defaultSigkillDelayMs = 250n;
const defaultProcessKillWaitMs = 5_000n;
const containerShutdownSlopMs = 1_000n;
const invalidExitStatus = -1000;
const failedLaunchExitStatus = -1;

export interface YarnContainerExecutorInput {
  readonly containerId: YarnContainerId;
  readonly nodeId: YarnNodeId;
  readonly user: string;
  readonly resource: YarnResource;
  readonly launchContext: Buffer;
  readonly launchContextSpec: YarnContainerLaunchContext;
  readonly workingDirectory: string;
  readonly localizedResources: ReadonlyMap<string, string>;
  readonly preserveProcessOnNodeManagerExit?: boolean;
  readonly onProcessStarted?: (recoveryState: string) => void | Promise<void>;
}

export interface YarnContainerExecutionResult {
  readonly exitStatus: number;
  readonly diagnostics?: string;
}

export interface YarnContainerExecution {
  readonly completion: Promise<YarnContainerExecutionResult>;
  readonly recoveryState?: string;
  stop(): void | Promise<void>;
}

export interface YarnContainerExecutor {
  startContainer(input: YarnContainerExecutorInput): YarnContainerExecution | Promise<YarnContainerExecution>;
  recoverContainer?(
    input: YarnContainerExecutorInput,
    recoveryState: string | undefined,
  ): YarnContainerExecution | Promise<YarnContainerExecution>;
}

export interface YarnNodeResourceUtilizationProvider {
  sample(): YarnNodeUtilizationReport | Promise<YarnNodeUtilizationReport>;
}

export interface YarnNodeManagerServerOptions {
  readonly host?: string;
  readonly port?: number;
  readonly nodeHost?: string;
  readonly httpPort?: number;
  readonly resource: YarnResource;
  readonly physicalResource?: YarnResource;
  readonly resourceUtilizationProvider?: YarnNodeResourceUtilizationProvider;
  readonly stateStore?: YarnNodeManagerStateStore;
  readonly configuration?: YarnConfiguration;
  readonly containerExecutor: YarnContainerExecutor;
  readonly containerResourceLocalizer?: YarnContainerResourceLocalizer;
  readonly nodeLabelsProvider?: YarnNodeLabelsProvider;
  readonly nodeAttributesProvider?: YarnNodeAttributesProvider;
  readonly tokenResolver?: HadoopRpcTokenResolver;
  readonly kerberos?: HadoopRpcKerberosServerOptions;
  readonly resourceTrackerClientOptions?: Omit<YarnResourceTrackerClientOptions, 'host' | 'port' | 'configuration'>;
  readonly authorizeContainerOperation?: (
    user: string | undefined,
    operation: 'stop' | 'status',
    containerId: YarnContainerId,
    containerUser: string,
  ) => boolean;
  readonly healthCheck?: () => { readonly healthy: boolean; readonly healthReport?: string };
  readonly clock?: () => number;
  readonly maximumRequestLength?: number;
}

interface ManagedContainer {
  readonly containerId: YarnContainerId;
  readonly user: string;
  readonly resource: YarnResource;
  state: YarnContainerState;
  diagnostics: string;
  exitStatus: number;
  execution: YarnContainerExecution | undefined;
  localizedResources: YarnLocalizedContainerResources | undefined;
  launchContext: Buffer | undefined;
  launchContextSpec: YarnContainerLaunchContext | undefined;
  executorRecoveryState: string | undefined;
  readonly tokenExpiry: bigint | undefined;
  stopOperation: Promise<void> | undefined;
  /** Set once the ResourceManager has processed the completion; the container is forgotten after this time. */
  trackedUntil: bigint | undefined;
}

interface PendingContainerCleanup {
  readonly containerId: YarnContainerId;
  readonly trackedUntil: bigint;
}

/** NodeManager ResourceTracker and ContainerManagementProtocol services. */
export class YarnNodeManagerServer {
  readonly #configuration: YarnConfiguration;
  readonly #containerExecutor: YarnContainerExecutor;
  readonly #containerResourceLocalizer: YarnContainerResourceLocalizer;
  readonly #authorizeContainerOperation: NonNullable<YarnNodeManagerServerOptions['authorizeContainerOperation']>;
  readonly #clock: () => number;
  readonly #nodeHost: string;
  readonly #httpPort: number;
  #resource: YarnResource;
  readonly #physicalResource: YarnResource;
  readonly #resourceUtilizationProvider: YarnNodeResourceUtilizationProvider | undefined;
  readonly #stateStore: YarnNodeManagerStateStore | undefined;
  readonly #supervisedRecovery: boolean;
  readonly #resourceTrackerClientOptions: YarnNodeManagerServerOptions['resourceTrackerClientOptions'];
  readonly #healthCheck: NonNullable<YarnNodeManagerServerOptions['healthCheck']>;
  readonly #nodeLabelsProvider: YarnNodeLabelsProvider | undefined;
  readonly #nodeLabelsFetchIntervalMs: bigint;
  readonly #nodeLabelsResyncIntervalMs: bigint;
  readonly #nodeAttributesReporter: YarnNodeAttributesReporter;
  readonly #rpc: HadoopRpcServer;
  readonly #containers = new Map<string, ManagedContainer>();
  readonly #containerManagementOperations = new Set<Promise<unknown>>();
  readonly #resourceCleanupOperations = new Set<Promise<void>>();
  readonly #stateStoreOperations = new Set<Promise<void>>();
  readonly #pendingContainersToCleanup = new Map<string, PendingContainerCleanup>();
  readonly #containerStopOperations = new Set<Promise<void>>();
  readonly #stoppedContainerTrackingMs: bigint;
  readonly #containerShutdownWaitMs: number;
  #resourceTracker: YarnResourceTrackerClient | undefined;
  #nodeId: YarnNodeId | undefined;
  #rmIdentifier: bigint | undefined;
  #containerTokenMasterKey: YarnMasterKey | undefined;
  #nmTokenMasterKey: YarnMasterKey | undefined;
  #responseId = 0;
  #unansweredHeartbeat: { readonly responseId: number; readonly completed: readonly ManagedContainer[] } | undefined;
  #heartbeatIntervalMs: bigint;
  #heartbeatTimer: NodeJS.Timeout | undefined;
  #heartbeatInFlight: Promise<YarnNodeHeartbeatResponse> | undefined;
  #nodeLabelsRefreshInFlight: Promise<void> | undefined;
  #nodeLabels: YarnNodeLabel[] = [];
  #nodeLabelsFetchedAt = 0;
  #nodeLabelsLastSentAt = 0;
  #nodeLabelsProviderError: Error | undefined;
  #hasFetchedNodeLabels = false;
  #hasSentNodeLabels = false;
  #nodeLabelsResyncPending = false;
  #lastHeartbeatError: Error | undefined;
  #resourceUtilizationProviderError: Error | undefined;
  #rmShuttingDown = false;
  #closed = false;
  #registered = false;

  constructor(options: YarnNodeManagerServerOptions) {
    this.#configuration = options.configuration ?? new YarnConfiguration();
    this.#containerExecutor = options.containerExecutor;
    this.#containerResourceLocalizer = options.containerResourceLocalizer
      ?? new YarnFileSystemContainerResourceLocalizer({ configuration: this.#configuration });
    this.#authorizeContainerOperation = (user, operation, containerId, containerUser) => {
      const authenticatedApplicationId = applicationIdForRpcUser(user);
      if (authenticatedApplicationId !== undefined
        && applicationIdKey(authenticatedApplicationId) !== applicationIdKey(containerId.applicationAttemptId.applicationId)) {
        return false;
      }
      return options.authorizeContainerOperation?.(user, operation, containerId, containerUser)
        ?? (user === containerUser || authenticatedApplicationId !== undefined);
    };
    this.#clock = options.clock ?? Date.now;
    this.#resource = validateResource(options.resource, 'NodeManager resource');
    this.#physicalResource = validateResource(options.physicalResource ?? options.resource, 'NodeManager physical resource');
    this.#resourceUtilizationProvider = options.resourceUtilizationProvider;
    const recoveryEnabled = options.stateStore !== undefined
      || this.#configuration.getBoolean('yarn.nodemanager.recovery.enabled', false);
    const hadoopTemporaryDirectory = this.#configuration.getTrimmed(
      'hadoop.tmp.dir',
      join(tmpdir(), `hadoop-${userInfo().username}`, 'tmp'),
    );
    const recoveryDirectory = this.#configuration.getTrimmed(
      'yarn.nodemanager.recovery.dir',
      join(hadoopTemporaryDirectory, 'yarn-nm-recovery'),
    );
    this.#stateStore = options.stateStore ?? (recoveryEnabled
      ? new YarnFileSystemNodeManagerStateStore({ directory: recoveryDirectory })
      : undefined);
    this.#supervisedRecovery = this.#stateStore !== undefined
      && this.#configuration.getBoolean('yarn.nodemanager.recovery.supervised', false);
    if (this.#supervisedRecovery && this.#containerExecutor.recoverContainer === undefined) {
      throw new IOException('Supervised NodeManager recovery requires a container executor that can recover processes');
    }
    this.#resourceTrackerClientOptions = options.resourceTrackerClientOptions;
    this.#healthCheck = options.healthCheck ?? (() => ({ healthy: true }));
    this.#nodeLabelsProvider = options.nodeLabelsProvider ?? createYarnNodeLabelsProvider(this.#configuration);
    this.#nodeAttributesReporter = new YarnNodeAttributesReporter(
      this.#configuration,
      options.nodeAttributesProvider ?? createYarnNodeAttributesProvider(this.#configuration),
      this.#clock,
    );
    this.#nodeLabelsFetchIntervalMs = this.#configuration.getLong(
      'yarn.nodemanager.node-labels.provider.fetch-interval-ms',
      600_000n,
    );
    if (this.#nodeLabelsFetchIntervalMs < -1n) {
      throw new RangeError('Node-label provider fetch interval must be -1 or non-negative');
    }
    this.#nodeLabelsResyncIntervalMs = positiveLong(
      this.#configuration.getLong('yarn.nodemanager.node-labels.resync-interval-ms', 120_000n),
      120_000n,
    );
    const nodeAddress = parseYarnRpcAddress(this.#configuration.getTrimmed(
      'yarn.nodemanager.address',
      defaultNodeManagerAddress,
    ));
    const webAddress = parseYarnRpcAddress(this.#configuration.getTrimmed(
      'yarn.nodemanager.webapp.address',
      defaultNodeManagerWebAddress,
    ));
    const configuredNodeHost = this.#configuration.getTrimmed('yarn.nodemanager.hostname', '');
    this.#nodeHost = options.nodeHost ?? (configuredNodeHost && configuredNodeHost !== '0.0.0.0'
      && configuredNodeHost !== '::' ? configuredNodeHost : hostname());
    this.#httpPort = options.httpPort ?? webAddress.port;
    this.#heartbeatIntervalMs = positiveLong(
      this.#configuration.getLong('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', defaultHeartbeatIntervalMs),
      defaultHeartbeatIntervalMs,
    );
    this.#stoppedContainerTrackingMs = positiveLong(
      this.#configuration.getLong(
        'yarn.nodemanager.duration-to-track-stopped-containers', defaultStoppedContainerTrackingMs,
      ),
      defaultStoppedContainerTrackingMs,
    );
    const shutdownWait = this.#configuration.getLong(
      'yarn.nodemanager.sleep-delay-before-sigkill.ms', defaultSigkillDelayMs,
    ) + this.#configuration.getLong('yarn.nodemanager.process-kill-wait.ms', defaultProcessKillWaitMs)
      + containerShutdownSlopMs;
    this.#containerShutdownWaitMs = Number(
      shutdownWait > 2_147_483_647n ? 2_147_483_647n : shutdownWait > 0n ? shutdownWait : containerShutdownSlopMs,
    );
    const kerberos = options.kerberos ?? getHadoopRpcKerberosServerOptions(
      this.#configuration, 'yarn.nodemanager.principal', 'yarn.nodemanager.keytab', this.#nodeHost,
    );
    // Hadoop's NodeManager accepts only NMTokens on this port, even when the cluster uses simple authentication.
    const rpcOptions: HadoopRpcServerOptions = {
      requireSaslAuthentication: true,
      protection: parseHadoopRpcQop(this.#configuration.getTrimmed('hadoop.rpc.protection', 'authentication')),
      ...createHadoopRpcSecurityPolicy(this.#configuration, kerberos),
      host: options.host ?? nodeAddress.host,
      port: options.port ?? nodeAddress.port,
      ...(options.maximumRequestLength === undefined
        ? {}
        : { maximumRequestLength: options.maximumRequestLength }),
      tokenResolver: (identifier) => options.tokenResolver?.(identifier)
        ?? resolveYarnNMTokenCredentials(identifier, this.#nmTokenMasterKey, this.#nodeId),
    };
    this.#rpc = new HadoopRpcServer(rpcOptions);
    this.#rpc.registerProtocol({
      protocolName: CONTAINER_MANAGEMENT_PROTOCOL_NAME,
      protocolVersion: CONTAINER_MANAGEMENT_PROTOCOL_VERSION,
      methods: {
        startContainers: (request, context) => this.trackContainerManagementOperation(() => this.startContainers(
          request,
          context.shortUserName ?? context.authenticatedUser ?? context.userInfo?.effectiveUser,
        )),
        stopContainers: (request, context) => this.trackContainerManagementOperation(() => this.stopContainers(
          request,
          context.shortUserName ?? context.authenticatedUser ?? context.userInfo?.effectiveUser,
        )),
        getContainerStatuses: (request, context) => this.getContainerStatuses(
          request,
          context.shortUserName ?? context.authenticatedUser ?? context.userInfo?.effectiveUser,
        ),
      },
    });
  }

  getAddress(): { readonly address: string; readonly family: string; readonly port: number } {
    return this.#rpc.getAddress();
  }

  getNodeId(): YarnNodeId {
    if (this.#nodeId === undefined) throw new IOException('NodeManager has not registered with the ResourceManager');
    return this.#nodeId;
  }

  get lastHeartbeatError(): Error | undefined {
    return this.#lastHeartbeatError;
  }

  async listen(): Promise<void> {
    if (this.#closed) throw new IOException('NodeManager is closed');
    if (this.#resourceTracker !== undefined) return;
    await this.#rpc.listen();
    const address = this.#rpc.getAddress();
    this.#nodeId = { host: this.#nodeHost, port: address.port };
    try {
      await this.recoverContainers();
      this.#resourceTracker = await YarnResourceTrackerClient.connect({
        configuration: this.#configuration,
        ...this.#resourceTrackerClientOptions,
      });
      await this.registerWithResourceManager();
      this.scheduleHeartbeat(this.#heartbeatIntervalMs);
    } catch (error) {
      this.#closed = true;
      this.#nodeAttributesReporter.close();
      this.#resourceTracker?.close();
      this.#resourceTracker = undefined;
      await this.#rpc.close();
      if (!this.#supervisedRecovery) {
        await this.stopAllContainers('NodeManager failed to register with the ResourceManager');
      }
      await Promise.allSettled([...this.#resourceCleanupOperations]);
      await Promise.allSettled([...this.#stateStoreOperations]);
      await this.#stateStore?.close().catch(() => undefined);
      throw error;
    }
  }

  async heartbeat(): Promise<YarnNodeHeartbeatResponse> {
    if (this.#closed) throw new IOException('NodeManager is closed');
    if (this.#heartbeatInFlight !== undefined) return this.#heartbeatInFlight;
    const operation = this.sendHeartbeat();
    this.#heartbeatInFlight = operation;
    try {
      return await operation;
    } finally {
      if (this.#heartbeatInFlight === operation) this.#heartbeatInFlight = undefined;
    }
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#nodeAttributesReporter.close();
    if (this.#heartbeatTimer !== undefined) clearTimeout(this.#heartbeatTimer);
    this.#heartbeatTimer = undefined;
    await this.#rpc.close();
    await Promise.allSettled([...this.#containerManagementOperations]);
    const nodeId = this.#nodeId;
    if (this.#resourceTracker !== undefined) {
      if (this.#registered && nodeId !== undefined && !this.#supervisedRecovery) {
        await this.#resourceTracker.unRegisterNodeManager(nodeId).catch(() => undefined);
      }
      this.#resourceTracker.close();
      this.#resourceTracker = undefined;
    }
    await this.#heartbeatInFlight?.catch(() => undefined);
    if (!this.#supervisedRecovery) await this.stopAllContainers('NodeManager stopped');
    await Promise.allSettled([...this.#containerStopOperations]);
    await Promise.allSettled([...this.#resourceCleanupOperations]);
    await Promise.allSettled([...this.#stateStoreOperations]);
    await this.#stateStore?.close();
  }

  private async registerWithResourceManager(): Promise<void> {
    const resourceTracker = this.#resourceTracker;
    const nodeId = this.#nodeId;
    if (resourceTracker === undefined || nodeId === undefined) {
      throw new IOException('NodeManager ResourceTracker client is not ready');
    }
    await this.refreshNodeLabels(true);
    const nodeAttributes = await this.#nodeAttributesReporter.forRegistration();
    const health = this.#healthCheck();
    const utilization = await this.readResourceUtilization();
    const containers = this.unacknowledgedContainers();
    const completed = containers.filter((container) => container.state === YarnContainerState.COMPLETE);
    const response = await resourceTracker.registerNodeManager({
      nodeId,
      httpPort: this.#httpPort,
      resource: this.#resource,
      physicalResource: this.#physicalResource,
      version: YARN_PROTOCOL_VERSION,
      nodeStatus: {
        nodeId,
        responseId: 0,
        healthy: health.healthy,
        ...(health.healthReport === undefined ? {} : { healthReport: health.healthReport }),
        lastHealthReportTime: timestamp(this.#clock()),
        containersStatuses: containers.map((container) => encodeContainerStatus(this.toStatus(container))),
        ...utilization,
      },
      ...(this.#nodeLabelsProvider === undefined ? {} : { nodeLabels: this.#nodeLabels }),
      ...(nodeAttributes === undefined ? {} : { nodeAttributes }),
    });
    if (response.action !== YarnNodeAction.NORMAL) {
      throw new IOException(response.diagnosticsMessage ?? `ResourceManager rejected NodeManager registration: ${response.action}`);
    }
    if (response.rmIdentifier === undefined || response.containerTokenMasterKey === undefined) {
      throw new IOException('RegisterNodeManagerResponseProto is missing rm_identifier or container_token_master_key');
    }
    this.#rmIdentifier = response.rmIdentifier;
    if (response.resource !== undefined) this.#resource = validateResource(response.resource, 'ResourceManager node resource');
    this.#containerTokenMasterKey = response.containerTokenMasterKey;
    this.#nmTokenMasterKey = response.nmTokenMasterKey;
    this.#responseId = 0;
    this.#unansweredHeartbeat = undefined;
    this.#registered = true;
    if (this.#nodeLabelsProvider !== undefined) {
      this.#nodeLabelsLastSentAt = this.#clock();
      this.#hasSentNodeLabels = true;
      this.#nodeLabelsResyncPending = false;
    }
    if (nodeAttributes !== undefined) {
      this.#nodeAttributesReporter.markSent(nodeAttributes, this.#clock(), response.areNodeAttributesAcceptedByRM, response.diagnosticsMessage);
    }
    this.acknowledgeCompletedContainers(completed);
    await this.releaseAcknowledgedContainers();
    this.#lastHeartbeatError = this.#nodeAttributesReporter.error ?? this.#resourceUtilizationProviderError;
  }

  private async sendHeartbeat(): Promise<YarnNodeHeartbeatResponse> {
    const resourceTracker = this.#resourceTracker;
    const nodeId = this.#nodeId;
    if (resourceTracker === undefined || nodeId === undefined || !this.#registered) {
      throw new IOException('NodeManager is not registered with the ResourceManager');
    }
    void this.refreshNodeLabels(false);
    const now = this.#clock();
    const nodeAttributes = this.#nodeAttributesReporter.forHeartbeat(now);
    const sendNodeLabels = this.#nodeLabelsProvider !== undefined
      && (this.#nodeLabelsResyncPending
        || !this.#hasSentNodeLabels
        || BigInt(Math.max(0, now - this.#nodeLabelsLastSentAt)) >= this.#nodeLabelsResyncIntervalMs);
    const health = this.#healthCheck();
    const utilization = await this.readResourceUtilization();
    const containers = this.unacknowledgedContainers();
    const responseId = this.#responseId;
    // The ResourceManager answers a repeated response ID without reading its statuses, so a
    // retry acknowledges only the completions that the first request carried.
    const completed = this.#unansweredHeartbeat?.responseId === responseId
      ? this.#unansweredHeartbeat.completed
      : containers.filter((container) => container.state === YarnContainerState.COMPLETE);
    this.#unansweredHeartbeat = { responseId, completed };
    const response = await resourceTracker.nodeHeartbeat({
      nodeId,
      responseId,
      healthy: health.healthy,
      ...(health.healthReport === undefined ? {} : { healthReport: health.healthReport }),
      lastHealthReportTime: timestamp(now),
      containersStatuses: containers.map((container) => encodeContainerStatus(this.toStatus(container))),
      ...utilization,
      ...(this.#containerTokenMasterKey === undefined
        ? {}
        : { lastKnownContainerTokenMasterKey: this.#containerTokenMasterKey }),
      ...(this.#nmTokenMasterKey === undefined
        ? {}
        : { lastKnownNmTokenMasterKey: this.#nmTokenMasterKey }),
      ...(sendNodeLabels ? { nodeLabels: this.#nodeLabels } : {}),
      ...(nodeAttributes === undefined ? {} : { nodeAttributes }),
    });
    if (response.action === YarnNodeAction.RESYNC) {
      await this.reconnectAndRegister();
      return response;
    }
    if (sendNodeLabels) {
      this.#nodeLabelsLastSentAt = now;
      this.#hasSentNodeLabels = true;
      this.#nodeLabelsResyncPending = false;
    }
    if (response.action === YarnNodeAction.SHUTDOWN) {
      this.#registered = false;
      this.#rmShuttingDown = true;
      this.trackContainerStop(this.stopAllContainers('ResourceManager requested NodeManager shutdown'));
      throw new IOException(response.diagnosticsMessage ?? 'ResourceManager requested NodeManager shutdown');
    }
    if (response.responseId === undefined) throw new IOException('NodeHeartbeatResponseProto is missing response_id');
    if (nodeAttributes !== undefined) {
      this.#nodeAttributesReporter.markSent(nodeAttributes, now, response.areNodeAttributesAcceptedByRM, response.diagnosticsMessage);
    }
    this.#nodeAttributesReporter.acknowledgeHeartbeat();
    if (response.resource !== undefined) this.#resource = validateResource(response.resource, 'ResourceManager node resource');
    this.#lastHeartbeatError = undefined;
    this.processContainerCleanupRequests(response.containersToCleanup ?? []);
    this.#responseId = response.responseId;
    this.#unansweredHeartbeat = undefined;
    if (response.containerTokenMasterKey !== undefined) {
      this.#containerTokenMasterKey = response.containerTokenMasterKey;
    }
    if (response.nmTokenMasterKey !== undefined) {
      this.#nmTokenMasterKey = response.nmTokenMasterKey;
    }
    if (response.nextHeartbeatIntervalMs !== undefined && response.nextHeartbeatIntervalMs > 0n) {
      this.#heartbeatIntervalMs = response.nextHeartbeatIntervalMs;
    }
    this.acknowledgeCompletedContainers(completed);
    await this.releaseAcknowledgedContainers();
    this.#lastHeartbeatError ??= this.#nodeLabelsProviderError ?? this.#nodeAttributesReporter.error
      ?? this.#resourceUtilizationProviderError;
    return response;
  }

  private async readResourceUtilization(): Promise<YarnNodeUtilizationReport> {
    const provider = this.#resourceUtilizationProvider;
    if (provider === undefined) return {};
    try {
      const sample = await provider.sample();
      const containersUtilization = sample.containersUtilization === undefined
        ? undefined
        : validateYarnResourceUtilization(sample.containersUtilization);
      const nodeUtilization = sample.nodeUtilization === undefined
        ? undefined
        : validateYarnResourceUtilization(sample.nodeUtilization);
      this.#resourceUtilizationProviderError = undefined;
      return {
        ...(containersUtilization === undefined ? {} : { containersUtilization }),
        ...(nodeUtilization === undefined ? {} : { nodeUtilization }),
      };
    } catch (error) {
      this.#resourceUtilizationProviderError = asError(error);
      return {};
    }
  }

  private trackContainerManagementOperation<T>(operation: () => Promise<T>): Promise<T> {
    const pending = Promise.resolve().then(operation);
    this.#containerManagementOperations.add(pending);
    void pending.finally(() => this.#containerManagementOperations.delete(pending)).catch(() => undefined);
    return pending;
  }

  private async recoverContainers(): Promise<void> {
    const stateStore = this.#stateStore;
    const nodeId = this.#nodeId;
    if (stateStore === undefined || nodeId === undefined) return;
    for (const record of await stateStore.loadContainers()) {
      const container = this.restoreContainer(record);
      this.#containers.set(record.key, container);
      if (container.state === YarnContainerState.COMPLETE) {
        try {
          await this.cleanupLocalizedResources(container);
        } catch (error) {
          container.diagnostics = appendDiagnostics(container.diagnostics, errorMessage(error));
          this.persistContainerStateInBackground(container);
        }
        continue;
      }
      const recoverContainer = this.#containerExecutor.recoverContainer;
      if (recoverContainer === undefined || record.executorRecoveryState === undefined
        || container.localizedResources === undefined
        || container.launchContext === undefined || container.launchContextSpec === undefined) {
        this.completeContainer(
          container,
          -100,
          'Container process was interrupted before it could be recovered by the NodeManager',
        );
        continue;
      }
      try {
        const execution = await recoverContainer.call(
          this.#containerExecutor,
          this.executorInput(container, nodeId),
          record.executorRecoveryState,
        );
        container.execution = execution;
        container.state = YarnContainerState.RUNNING;
        container.executorRecoveryState = execution.recoveryState ?? record.executorRecoveryState;
        await this.persistContainerState(container);
        this.watchContainerExecution(container, execution);
      } catch (error) {
        this.completeContainer(container, -100, `Container recovery failed: ${errorMessage(error)}`);
      }
    }
  }

  private restoreContainer(record: YarnNodeManagerContainerStateRecord): ManagedContainer {
    const containerId = decodeContainerId(Buffer.from(record.containerId, 'base64'));
    if (containerIdKey(containerId) !== record.key) {
      throw new IOException(`NodeManager recovery record key does not match container ID ${record.key}`);
    }
    const launchContext = Buffer.from(record.launchContext, 'base64');
    const localizedResources = record.workingDirectory === undefined || record.cleanupPath === undefined
      ? undefined
      : {
        workDirectory: record.workingDirectory,
        cleanupPath: record.cleanupPath,
        resources: new Map(record.localizedResources ?? []),
      };
    return {
      containerId,
      user: record.user,
      resource: decodeResource(Buffer.from(record.resource, 'base64')),
      state: record.state,
      diagnostics: record.diagnostics,
      exitStatus: record.exitStatus,
      execution: undefined,
      localizedResources,
      launchContext,
      launchContextSpec: decodeYarnContainerLaunchContext(launchContext),
      executorRecoveryState: record.executorRecoveryState,
      tokenExpiry: undefined,
      stopOperation: undefined,
      trackedUntil: undefined,
    };
  }

  private executorInput(container: ManagedContainer, nodeId: YarnNodeId): YarnContainerExecutorInput {
    if (container.launchContext === undefined || container.launchContextSpec === undefined
      || container.localizedResources === undefined) {
      throw new IOException(`Container ${containerIdKey(container.containerId)} has incomplete recovery data`);
    }
    return {
      containerId: container.containerId,
      nodeId,
      user: container.user,
      resource: container.resource,
      launchContext: Buffer.from(container.launchContext),
      launchContextSpec: container.launchContextSpec,
      workingDirectory: container.localizedResources.workDirectory,
      localizedResources: container.localizedResources.resources,
      ...(this.#supervisedRecovery ? { preserveProcessOnNodeManagerExit: true } : {}),
    };
  }

  private watchContainerExecution(container: ManagedContainer, execution: YarnContainerExecution): void {
    void execution.completion.catch(() => undefined);
    void execution.completion.then(
      (result) => {
        if (!this.#closed || !this.#supervisedRecovery) {
          this.completeContainer(container, result.exitStatus, result.diagnostics ?? '');
        }
      },
      (error: unknown) => {
        if (!this.#closed || !this.#supervisedRecovery) {
          this.completeContainer(container, 1, errorMessage(error));
        }
      },
    );
  }

  private async persistContainerState(container: ManagedContainer): Promise<void> {
    const stateStore = this.#stateStore;
    const launchContext = container.launchContext;
    if (stateStore === undefined || launchContext === undefined) return;
    const localizedResources = container.localizedResources;
    const record: YarnNodeManagerContainerStateRecord = {
      key: containerIdKey(container.containerId),
      containerId: encodeContainerId(container.containerId).toString('base64'),
      user: container.user,
      resource: encodeResource(container.resource).toString('base64'),
      launchContext: launchContext.toString('base64'),
      state: container.state,
      diagnostics: container.diagnostics,
      exitStatus: container.exitStatus,
      ...(localizedResources === undefined ? {} : {
        workingDirectory: localizedResources.workDirectory,
        cleanupPath: localizedResources.cleanupPath,
        localizedResources: [...localizedResources.resources.entries()],
      }),
      ...(container.executorRecoveryState === undefined
        ? {}
        : { executorRecoveryState: container.executorRecoveryState }),
    };
    const operation = stateStore.saveContainer(record);
    this.#stateStoreOperations.add(operation);
    try {
      await operation;
    } finally {
      this.#stateStoreOperations.delete(operation);
    }
  }

  /** Containers whose current state the ResourceManager still needs to hear about. */
  private unacknowledgedContainers(): ManagedContainer[] {
    return [...this.#containers.values()].filter((container) => container.trackedUntil === undefined);
  }

  private acknowledgeCompletedContainers(containers: readonly ManagedContainer[]): void {
    for (const container of containers) container.trackedUntil ??= this.stoppedContainerDeadline(container.tokenExpiry);
  }

  /** Completed containers stay known until their container token expires, so that nobody can start them again. */
  private stoppedContainerDeadline(tokenExpiry = 0n): bigint {
    const deadline = timestamp(this.#clock()) + this.#stoppedContainerTrackingMs;
    return deadline > tokenExpiry ? deadline : tokenExpiry;
  }

  private async releaseAcknowledgedContainers(): Promise<void> {
    const now = timestamp(this.#clock());
    const keys: string[] = [];
    for (const [key, container] of this.#containers) {
      if (container.trackedUntil === undefined) continue;
      // A failed cleanup keeps its record, because the next NodeManager start tries it again.
      if (container.localizedResources === undefined && container.launchContext !== undefined) {
        container.launchContext = undefined;
        container.launchContextSpec = undefined;
        keys.push(key);
      }
      if (container.trackedUntil <= now) this.#containers.delete(key);
    }
    for (const [key, cleanup] of this.#pendingContainersToCleanup) {
      if (cleanup.trackedUntil <= now && !this.#containers.has(key)) this.#pendingContainersToCleanup.delete(key);
    }
    const stateStore = this.#stateStore;
    if (stateStore === undefined || keys.length === 0) return;
    const operation = stateStore.removeContainers === undefined
      ? Promise.all(keys.map((key) => stateStore.removeContainer(key))).then(() => undefined)
      : stateStore.removeContainers(keys);
    this.#stateStoreOperations.add(operation);
    try {
      await operation;
    } finally {
      this.#stateStoreOperations.delete(operation);
    }
  }

  private persistContainerStateInBackground(container: ManagedContainer): void {
    void this.persistContainerState(container).catch((error: unknown) => {
      this.#lastHeartbeatError = asError(error);
    });
  }

  private refreshNodeLabels(force: boolean): Promise<void> {
    const provider = this.#nodeLabelsProvider;
    if (provider === undefined) return Promise.resolve();
    const inFlight = this.#nodeLabelsRefreshInFlight;
    if (inFlight !== undefined) return force ? inFlight : Promise.resolve();
    const now = this.#clock();
    if (!force && this.#hasFetchedNodeLabels) {
      if (this.#nodeLabelsFetchIntervalMs < 0n
        || BigInt(Math.max(0, now - this.#nodeLabelsFetchedAt)) < this.#nodeLabelsFetchIntervalMs) {
        return Promise.resolve();
      }
    }
    const refresh = this.readNodeLabels(provider);
    let trackedRefresh: Promise<void>;
    trackedRefresh = refresh
      .catch((error: unknown) => {
        this.#nodeLabelsProviderError = asError(error);
      })
      .finally(() => {
        if (this.#nodeLabelsRefreshInFlight === trackedRefresh) {
          this.#nodeLabelsRefreshInFlight = undefined;
        }
      });
    this.#nodeLabelsRefreshInFlight = trackedRefresh;
    return force ? trackedRefresh : Promise.resolve();
  }

  private async readNodeLabels(provider: YarnNodeLabelsProvider): Promise<void> {
    try {
      const labels = normalizeProviderNodeLabels(await provider.getNodeLabels());
      const changed = labels.length !== this.#nodeLabels.length
        || labels.some((label, index) => {
          const current = this.#nodeLabels[index];
          return current === undefined || current.name !== label.name || current.exclusive !== label.exclusive;
        });
      this.#nodeLabels = labels;
      if (changed) this.#nodeLabelsResyncPending = true;
      this.#nodeLabelsProviderError = undefined;
    } catch (error) {
      this.#nodeLabelsProviderError = asError(error);
    }
    this.#hasFetchedNodeLabels = true;
    this.#nodeLabelsFetchedAt = this.#clock();
  }

  private processContainerCleanupRequests(containerIds: readonly YarnContainerId[]): void {
    for (const containerId of containerIds) {
      this.#pendingContainersToCleanup.set(containerIdKey(containerId), {
        containerId, trackedUntil: this.stoppedContainerDeadline(),
      });
    }
    for (const key of this.#pendingContainersToCleanup.keys()) {
      const container = this.#containers.get(key);
      if (container === undefined) continue;
      if (container.state === YarnContainerState.COMPLETE) {
        this.#pendingContainersToCleanup.delete(key);
        continue;
      }
      if (container.stopOperation !== undefined) continue;
      this.trackContainerStop(this.stopContainer(container, 'ResourceManager requested container cleanup')
        .then(() => { this.#pendingContainersToCleanup.delete(key); }));
    }
  }

  /** Lets a stop finish in the background; close() waits for it. */
  private trackContainerStop(stop: Promise<void>): void {
    const operation = stop.catch((error: unknown) => { this.#lastHeartbeatError = asError(error); });
    this.#containerStopOperations.add(operation);
    void operation.then(() => this.#containerStopOperations.delete(operation));
  }

  private scheduleHeartbeat(delayMs: bigint): void {
    if (this.#closed || this.#rmShuttingDown || this.#resourceTracker === undefined) return;
    const maximumTimeout = 2_147_483_647n;
    const timeout = Number(delayMs > maximumTimeout ? maximumTimeout : delayMs);
    this.#heartbeatTimer = setTimeout(() => {
      this.#heartbeatTimer = undefined;
      const heartbeat = this.#registered ? this.heartbeat() : this.reconnectAndRegister();
      void heartbeat
        .catch(async (error: unknown) => {
          this.#lastHeartbeatError = asError(error);
          if (!this.#closed && !this.#rmShuttingDown) {
            try {
              await this.reconnectAndRegister();
            } catch (reconnectError) {
              this.#lastHeartbeatError = asError(reconnectError);
            }
          }
        })
        .finally(() => this.scheduleHeartbeat(this.#heartbeatIntervalMs));
    }, Math.max(timeout, 1));
    this.#heartbeatTimer.unref();
  }

  private async reconnectAndRegister(): Promise<void> {
    if (this.#closed || this.#rmShuttingDown) return;
    if (!this.#configuration.getBoolean('yarn.resourcemanager.work-preserving-recovery.enabled', false)) {
      const stops = this.stopAllContainers('NodeManager reconnected to the ResourceManager');
      this.trackContainerStop(stops);
      await settledWithin(stops, this.#containerShutdownWaitMs);
    }
    this.#registered = false;
    this.#resourceTracker?.close();
    this.#resourceTracker = await YarnResourceTrackerClient.connect({
      configuration: this.#configuration,
      ...this.#resourceTrackerClientOptions,
    });
    await this.registerWithResourceManager();
  }

  private async startContainers(requestBytes: Uint8Array, user: string | undefined): Promise<Buffer> {
    const requests = decodeStartContainersRequest(requestBytes);
    const succeededRequests: YarnContainerId[] = [];
    const failedRequests: YarnContainerManagementFailure[] = [];
    for (const request of requests) {
      const identifier = decodeContainerTokenIdentifier(request.containerToken.identifier);
      try {
        const authenticatedApplicationId = applicationIdForRpcUser(user);
        if (authenticatedApplicationId !== undefined
          && applicationIdKey(authenticatedApplicationId) !== applicationIdKey(identifier.containerId.applicationAttemptId.applicationId)) {
          throw new IOException('NMToken is for another application');
        }
        if (this.#rmShuttingDown) throw new IOException('NodeManager is shutting down');
        this.verifyContainerToken(request.containerToken, identifier);
        const key = containerIdKey(identifier.containerId);
        const existing = this.#containers.get(key);
        if (existing !== undefined) {
          if (existing.state !== YarnContainerState.COMPLETE) succeededRequests.push(identifier.containerId);
          else failedRequests.push(failure(identifier.containerId, 'Container has already completed'));
          continue;
        }
        if (this.#pendingContainersToCleanup.has(key)) {
          failedRequests.push(failure(identifier.containerId, 'Container was scheduled for cleanup by the ResourceManager'));
          continue;
        }
        const container: ManagedContainer = {
          containerId: identifier.containerId,
          user: identifier.appSubmitter,
          resource: identifier.resource,
          state: YarnContainerState.NEW,
          diagnostics: '',
          exitStatus: invalidExitStatus,
          execution: undefined,
          localizedResources: undefined,
          launchContext: undefined,
          launchContextSpec: undefined,
          executorRecoveryState: undefined,
          tokenExpiry: identifier.expiryTimeStamp,
          stopOperation: undefined,
          trackedUntil: undefined,
        };
        this.#containers.set(key, container);
        let execution: YarnContainerExecution | undefined;
        try {
          const launchContextSpec = decodeYarnContainerLaunchContext(request.launchContext);
          const launchContext = Buffer.from(request.launchContext);
          container.launchContext = launchContext;
          container.launchContextSpec = launchContextSpec;
          const localizedResources = await this.#containerResourceLocalizer.localize({
            containerId: identifier.containerId,
            user: identifier.appSubmitter,
            launchContext: launchContextSpec,
          });
          container.localizedResources = localizedResources;
          await this.persistContainerState(container);
          if (this.isContainerComplete(container)) {
            await this.cleanupLocalizedResources(container);
            failedRequests.push(failure(identifier.containerId, 'Container was stopped while its resources were localizing'));
            continue;
          }
          execution = await this.#containerExecutor.startContainer({
            containerId: identifier.containerId,
            nodeId: this.getNodeId(),
            user: identifier.appSubmitter,
            resource: identifier.resource,
            launchContext,
            launchContextSpec,
            workingDirectory: localizedResources.workDirectory,
            localizedResources: localizedResources.resources,
            ...(this.#supervisedRecovery ? { preserveProcessOnNodeManagerExit: true } : {}),
            ...(this.#stateStore === undefined ? {} : {
              onProcessStarted: async (recoveryState: string): Promise<void> => {
                if (this.isContainerComplete(container)) return;
                container.state = YarnContainerState.RUNNING;
                container.executorRecoveryState = recoveryState;
                await this.persistContainerState(container);
              },
            }),
          });
          void execution.completion.catch(() => undefined);
          if (container.state === YarnContainerState.COMPLETE) {
            await execution.stop();
            failedRequests.push(failure(identifier.containerId, 'Container was stopped while it was starting'));
            continue;
          }
          container.execution = execution;
          container.state = YarnContainerState.RUNNING;
          container.executorRecoveryState = execution.recoveryState;
          await this.persistContainerState(container);
          succeededRequests.push(identifier.containerId);
          this.watchContainerExecution(container, execution);
        } catch (error) {
          if (execution !== undefined) await Promise.resolve(execution.stop()).catch(() => undefined);
          if (this.isContainerComplete(container)) await this.cleanupLocalizedResources(container);
          else {
            // The container stays in the map so that the next heartbeat tells the ResourceManager about it.
            this.completeContainer(
              container,
              container.localizedResources === undefined ? invalidExitStatus : failedLaunchExitStatus,
              errorMessage(error),
            );
          }
          failedRequests.push(failure(identifier.containerId, errorMessage(error), errorClass(error)));
        }
      } catch (error) {
        failedRequests.push(failure(identifier.containerId, errorMessage(error), errorClass(error)));
      }
    }
    return encodeStartContainersResponse({
      succeededRequests,
      failedRequests,
      servicesMetaData: new Map(),
    });
  }

  private async stopContainers(requestBytes: Uint8Array, user: string | undefined): Promise<Buffer> {
    const containerIds = decodeContainerManagementContainerIdsRequest(requestBytes);
    const succeededRequests: YarnContainerId[] = [];
    const failedRequests: YarnContainerManagementFailure[] = [];
    for (const containerId of containerIds) {
      const container = this.#containers.get(containerIdKey(containerId));
      if (container === undefined) {
        failedRequests.push(failure(containerId, 'Container is not handled by this NodeManager'));
      } else if (!this.#authorizeContainerOperation(user, 'stop', containerId, container.user)) {
        failedRequests.push(failure(containerId, `User ${user ?? '<unknown>'} is not authorized to stop this container`, 'java.lang.SecurityException'));
      } else {
        try {
          await this.stopContainer(container, 'Container stopped by request');
          succeededRequests.push(containerId);
        } catch (error) {
          failedRequests.push(failure(containerId, errorMessage(error), errorClass(error)));
        }
      }
    }
    return encodeStopContainersResponse({ succeededRequests, failedRequests });
  }

  private getContainerStatuses(requestBytes: Uint8Array, user: string | undefined): Buffer {
    const containerIds = decodeContainerManagementContainerIdsRequest(requestBytes);
    const statuses: YarnContainerStatus[] = [];
    const failedRequests: YarnContainerManagementFailure[] = [];
    for (const containerId of containerIds) {
      const container = this.#containers.get(containerIdKey(containerId));
      if (container === undefined) {
        failedRequests.push(failure(containerId, 'Container is not handled by this NodeManager'));
      } else if (!this.#authorizeContainerOperation(user, 'status', containerId, container.user)) {
        failedRequests.push(failure(containerId, `User ${user ?? '<unknown>'} is not authorized to read this container`, 'java.lang.SecurityException'));
      } else {
        statuses.push(this.toStatus(container));
      }
    }
    return encodeGetContainerStatusesResponse({ statuses, failedRequests });
  }

  private verifyContainerToken(
    token: { readonly identifier: Uint8Array; readonly password: Uint8Array; readonly kind: string; readonly service: string },
    identifier: YarnContainerTokenIdentifier,
  ): void {
    const masterKey = this.#containerTokenMasterKey;
    const nodeId = this.#nodeId;
    const rmIdentifier = this.#rmIdentifier;
    if (masterKey === undefined || nodeId === undefined || rmIdentifier === undefined) {
      throw new IOException('NodeManager has no active container token key');
    }
    const service = nodeIdKey(nodeId);
    if (token.kind !== 'ContainerToken') throw new IOException(`Invalid container token kind: ${token.kind}`);
    if (token.service !== service || identifier.nodeAddress !== service) {
      throw new IOException(`Container token is for another NodeManager: ${identifier.nodeAddress}`);
    }
    if (identifier.rmIdentifier !== rmIdentifier) throw new IOException('Container token was issued by another ResourceManager');
    if (identifier.masterKeyId !== masterKey.keyId) throw new IOException('Container token uses an expired master key');
    if (identifier.expiryTimeStamp <= timestamp(this.#clock())) throw new IOException('Container token has expired');
    const expectedPassword = createHmac('sha1', masterKey.bytes).update(token.identifier).digest();
    const providedPassword = Buffer.from(token.password);
    if (expectedPassword.byteLength !== providedPassword.byteLength
      || !timingSafeEqual(expectedPassword, providedPassword)) {
      throw new IOException('Container token password did not match');
    }
  }

  private toStatus(container: ManagedContainer): YarnContainerStatus {
    return {
      containerId: container.containerId,
      state: container.state,
      diagnostics: container.diagnostics,
      exitStatus: container.exitStatus,
      capability: container.resource,
    };
  }

  private completeContainer(container: ManagedContainer, exitStatus: number, diagnostics: string): void {
    if (container.state === YarnContainerState.COMPLETE) return;
    container.state = YarnContainerState.COMPLETE;
    container.exitStatus = Number.isSafeInteger(exitStatus)
      && exitStatus >= -0x80000000 && exitStatus <= 0x7fffffff
      ? exitStatus
      : 1;
    container.diagnostics = diagnostics;
    container.execution = undefined;
    container.executorRecoveryState = undefined;
    this.persistContainerStateInBackground(container);
    this.queueLocalizedResourceCleanup(container);
  }

  private stopContainer(container: ManagedContainer, diagnostics: string): Promise<void> {
    if (container.state === YarnContainerState.COMPLETE) return Promise.resolve();
    if (container.stopOperation !== undefined) return container.stopOperation;
    const operation = this.stopContainerExecution(container, diagnostics);
    container.stopOperation = operation;
    const clear = (): void => { container.stopOperation = undefined; };
    void operation.then(clear, clear);
    return operation;
  }

  private async stopContainerExecution(container: ManagedContainer, diagnostics: string): Promise<void> {
    await container.execution?.stop();
    this.completeContainer(container, -100, diagnostics);
  }

  private async stopAllContainers(diagnostics: string): Promise<void> {
    await Promise.allSettled([...this.#containers.values()].map((container) => this.stopContainer(container, diagnostics)));
  }

  private async cleanupLocalizedResources(container: ManagedContainer): Promise<void> {
    const localizedResources = container.localizedResources;
    if (localizedResources === undefined) return;
    await this.#containerResourceLocalizer.cleanup(localizedResources);
    if (container.localizedResources === localizedResources) {
      container.localizedResources = undefined;
      if (this.#containers.get(containerIdKey(container.containerId)) === container) {
        await this.persistContainerState(container);
      }
    }
  }

  private isContainerComplete(container: ManagedContainer): boolean {
    return container.state === YarnContainerState.COMPLETE;
  }

  private queueLocalizedResourceCleanup(container: ManagedContainer): void {
    const cleanup = this.cleanupLocalizedResources(container).catch((error: unknown) => {
      const diagnostics = errorMessage(error);
      container.diagnostics = container.diagnostics.length === 0
        ? diagnostics
        : `${container.diagnostics}\n${diagnostics}`;
      this.persistContainerStateInBackground(container);
    });
    this.#resourceCleanupOperations.add(cleanup);
    void cleanup.finally(() => this.#resourceCleanupOperations.delete(cleanup));
  }
}

function validateResource(resource: YarnResource, label: string): YarnResource {
  if (resource.memory < 0n || !Number.isSafeInteger(resource.virtualCores) || resource.virtualCores < 0) {
    throw new RangeError(`${label} values must be non-negative`);
  }
  const names = new Set<string>();
  const resourceValueMap = resource.resourceValueMap?.map((information) => {
    if (information.name.trim().length === 0 || names.has(information.name)) {
      throw new RangeError(`${label} contains an empty or duplicate resource type name`);
    }
    if (information.value < 0n) throw new RangeError(`${label} ${information.name} value must be non-negative`);
    if (information.name === 'memory-mb' && information.value !== resource.memory) {
      throw new RangeError(`${label} memory-mb value must match the memory field`);
    }
    if (information.name === 'vcores' && information.value !== BigInt(resource.virtualCores)) {
      throw new RangeError(`${label} vcores value must match the virtualCores field`);
    }
    names.add(information.name);
    return {
      ...information,
      ...(information.tags === undefined ? {} : { tags: [...information.tags] }),
      ...(information.attributes === undefined ? {} : {
        attributes: information.attributes.map((attribute) => ({ ...attribute })),
      }),
    };
  });
  return {
    memory: resource.memory,
    virtualCores: resource.virtualCores,
    ...(resourceValueMap === undefined ? {} : { resourceValueMap }),
  };
}

function positiveLong(value: bigint, defaultValue: bigint): bigint {
  return value > 0n ? value : defaultValue;
}

function normalizeProviderNodeLabels(labels: readonly YarnNodeLabel[]): YarnNodeLabel[] {
  if (!Array.isArray(labels)) throw new IOException('Node-label provider did not return an array');
  if (labels.length > 1) throw new IOException('A NodeManager can report at most one node partition label');
  return labels.map((label) => {
    if (typeof label !== 'object' || label === null || typeof label.name !== 'string') {
      throw new IOException('Node-label provider returned an invalid label');
    }
    const name = label.name.trim();
    if (name.length === 0 || name.length > 255 || !/^[0-9a-zA-Z][0-9a-zA-Z_-]*$/u.test(name)) {
      throw new IOException(`Node-label provider returned an invalid label name: ${label.name}`);
    }
    if (typeof label.exclusive !== 'boolean') {
      throw new IOException(`Node-label provider returned an invalid exclusivity setting for ${name}`);
    }
    return { name, exclusive: label.exclusive };
  });
}

async function settledWithin(operation: Promise<unknown>, timeoutMs: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<void>((resolveTimeout) => { timer = setTimeout(resolveTimeout, timeoutMs); });
  try {
    await Promise.race([operation.catch(() => undefined), timeout]);
  } finally {
    clearTimeout(timer);
  }
}

function timestamp(value: number): bigint {
  if (!Number.isSafeInteger(value) || value < 0) throw new RangeError(`Invalid NodeManager clock timestamp: ${value}`);
  return BigInt(value);
}

function applicationIdForRpcUser(user: string | undefined) {
  if (user === undefined) return undefined;
  try {
    return parseApplicationAttemptId(user).applicationId;
  } catch {
    return undefined;
  }
}

function containerIdKey(containerId: YarnContainerId): string {
  return `${containerId.applicationAttemptId.applicationId.clusterTimestamp}-${containerId.applicationAttemptId.applicationId.id}`
    + `-${containerId.applicationAttemptId.attemptId}#${containerId.id}`;
}

function failure(
  containerId: YarnContainerId,
  message: string,
  exceptionClass = 'java.io.IOException',
): YarnContainerManagementFailure {
  return {
    containerId,
    exceptionClass,
    message,
    encodedException: Buffer.alloc(0),
  };
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function appendDiagnostics(previous: string, next: string): string {
  return previous.length === 0 ? next : `${previous}\n${next}`;
}

function errorClass(error: unknown): string {
  return error instanceof Error ? error.name : 'java.io.IOException';
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}
