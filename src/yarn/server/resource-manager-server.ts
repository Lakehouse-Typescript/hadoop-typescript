import { createHmac, randomBytes } from 'node:crypto';
import { userInfo as getSystemUserInfo } from 'node:os';
import { isDeepStrictEqual } from 'node:util';
import { YarnConfiguration } from '../../common/config/index.js';
import { HadoopGroups, type UserGroupResolver } from '../../common/security/index.js';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  HadoopRpcServer,
  type HadoopRpcTokenResolver,
  type HadoopRpcServerOptions,
} from '../../common/ipc/index.js';
import { parseYarnRpcAddress, parseYarnWebAddress } from '../address.js';
import { YarnContainerManagementClient } from '../client/container-management-client.js';
import {
  APPLICATION_CLIENT_PROTOCOL_NAME,
  APPLICATION_CLIENT_PROTOCOL_VERSION,
  YarnApplicationState,
  YarnFinalApplicationStatus,
  applicationIdKey,
  decodeApplicationId,
  decodeApplicationSubmissionContext,
  encodeApplicationId,
  encodeApplicationReport,
  encodeClusterMetrics,
  encodeResource,
  formatApplicationAttemptId,
  formatApplicationId,
  parseApplicationAttemptId,
  type YarnResource,
  type YarnResourceInformation,
  type YarnApplicationId,
  type YarnApplicationAttemptId,
  type YarnApplicationReport,
  type YarnApplicationSubmissionContext,
} from '../protocol/application-client-protocol.js';
import {
  DEFAULT_YARN_RESOURCE_CALCULATOR_CLASS,
  createYarnResourceCalculator,
  createYarnResource,
  addYarnResources,
  getYarnCountableResourceTypes,
  getYarnResourceValue,
  getYarnResourceTypes,
  subtractNonNegativeYarnResources,
  sumYarnResources,
  type YarnResourceCalculator,
} from '../resource-calculator.js';
import {
  createYarnAMRMToken,
  createYarnAMRMTokenPassword,
  decodeYarnAMRMTokenIdentifier,
  encodeYarnAMRMTokenIdentifier,
  injectYarnAMRMToken,
  YARN_APPLICATION_SUBMIT_TIME_ENV,
  YARN_APPLICATION_WEB_PROXY_BASE_ENV,
} from '../protocol/amrm-token.js';
import { createYarnNMToken, encodeYarnNMToken } from '../protocol/nm-token.js';
import {
  APPLICATION_MASTER_PROTOCOL_NAME,
  APPLICATION_MASTER_PROTOCOL_VERSION,
  decodeAllocateRequest,
  decodeFinishApplicationMasterRequest,
  decodeRegisterApplicationMasterRequest,
  encodeAllocateResponse,
  encodeFinishApplicationMasterResponse,
  encodeRegisterApplicationMasterResponse,
  requireAttemptIdentity,
} from '../protocol/application-master-protocol.js';
import {
  YarnExecutionType,
  YarnContainerState,
  YarnPlacementConstraintCompositeType,
  YarnSchedulingRequestRejectionReason,
  decodeContainerId,
  decodeContainerStatus,
  decodeResourceBlacklistRequest,
  decodeResourceRequest,
  decodeSchedulingRequest,
  encodeContainer,
  encodeContainerStatus,
  encodeContainerTokenIdentifier,
  encodeSchedulingRequest,
  encodeRejectedSchedulingRequest,
  type YarnContainer,
  type YarnContainerId,
  type YarnContainerToken,
  type YarnPlacementConstraint,
  type YarnPlacementConstraintMapEntry,
  type YarnResourceRequest,
  type YarnSchedulingRequest,
} from '../protocol/scheduling-protocol.js';
import {
  RESOURCE_MANAGER_ADMINISTRATION_PROTOCOL_NAME,
  RESOURCE_MANAGER_ADMINISTRATION_PROTOCOL_VERSION,
  decodeAddToClusterNodeLabelsRequest,
  decodeGetLabelsToNodesRequest,
  decodeRemoveFromClusterNodeLabelsRequest,
  decodeReplaceLabelsOnNodesRequest,
  encodeGetClusterNodeLabelsResponse,
  encodeGetLabelsToNodesResponse,
  encodeGetNodesToLabelsResponse,
} from '../protocol/node-label-protocol.js';
import {
  RESOURCE_TRACKER_PROTOCOL_NAME,
  RESOURCE_TRACKER_PROTOCOL_VERSION,
  YARN_PROTOCOL_VERSION,
  YarnNodeAction,
  YarnNodeState,
  decodeNodeHeartbeat,
  decodeNodeIdRequest,
  decodeNodeRegistration,
  encodeNodeHeartbeatResponse,
  encodeNodeRegistrationResponse,
  nodeIdKey,
  type YarnNodeId,
  type YarnMasterKey,
  type YarnNodeUtilizationReport,
  type YarnResourceUtilization,
} from '../protocol/resource-tracker-protocol.js';
import {
  CapacitySchedulerQueueError,
  CapacitySchedulerQueues,
  type CapacitySchedulerReservationAcl,
} from './capacity-scheduler-queues.js';
import { CapacitySchedulerQueueMappings } from './capacity-scheduler-queue-mappings.js';
import { YarnNodeLabelManager } from './node-label-manager.js';
import type { YarnNodeLabelsMappingProvider } from './node-labels-mapping-provider.js';
import {
  decodeReservationDeleteRequest,
  decodeReservationListRequest,
  decodeReservationSubmissionRequest,
  decodeReservationUpdateRequest,
  encodeGetNewReservationResponse,
  encodeReservationListResponse,
  parseReservationId,
  type YarnReservationId,
} from '../protocol/reservation-protocol.js';
import {
  YarnAllocationTagsManager,
  supportsYarnSchedulerPlacementConstraint,
  validateYarnPlacementConstraint,
  validateYarnPlacementConstraintMapEntry,
  yarnPlacementConstraintMatches,
  type YarnPlacementApplication,
  type YarnPlacementAlgorithm,
  type YarnPlacementAlgorithmInput,
  type YarnPlacementAlgorithmPlacement,
} from './placement-constraints.js';
import {
  CapacityReservationSystem,
} from './capacity-reservation-system.js';
import {
  YarnResourceManagerWebApp,
  type YarnResourceManagerNodeLabelPartition,
} from './resource-manager-webapp.js';

const defaultResourceManagerAddress = '0.0.0.0:8032';
const defaultResourceTrackerAddress = '0.0.0.0:8031';
const defaultSchedulerAddress = '0.0.0.0:8030';
const defaultResourceManagerAdminAddress = '0.0.0.0:8033';
const defaultResourceManagerWebappAddress = '0.0.0.0:8088';
const defaultMaximumAllocationMemoryMb = 8192;
const defaultMaximumAllocationVirtualCores = 4;
const defaultMinimumAllocationMemoryMb = 1024;
const defaultMinimumAllocationVirtualCores = 1;
const defaultNodeHeartbeatIntervalMs = 1000n;
const defaultNodeLivenessExpiryMs = 600_000n;
const defaultApplicationMasterLivenessExpiryMs = 900_000n;
const defaultContainerTokenExpiryIntervalMs = 600_000n;
const defaultApplicationType = 'YARN';
const defaultApplicationName = 'N/A';
const defaultQueue = 'default';
const defaultMaximumApplicationAttempts = 2;
const defaultMaximumApplicationTags = 10;
const defaultMaximumApplicationTagLength = 100;
const defaultApplicationHost = 'N/A';
const placementConstraintsHandlerKey = 'yarn.resourcemanager.placement-constraints.handler';
const placementConstraintsAlgorithmClassKey = 'yarn.resourcemanager.placement-constraints.algorithm.class';
const placementConstraintsAlgorithmIteratorKey = 'yarn.resourcemanager.placement-constraints.algorithm.iterator';
const reservationSystemEnabledKey = 'yarn.resourcemanager.reservation-system.enable';
const capacityReservationSystemClass =
  'org.apache.hadoop.yarn.server.resourcemanager.reservation.CapacityReservationSystem';
const fairReservationSystemClass =
  'org.apache.hadoop.yarn.server.resourcemanager.reservation.FairReservationSystem';
const defaultPlacementConstraintsAlgorithmClass =
  'org.apache.hadoop.yarn.server.resourcemanager.scheduler.constraint.algorithm.DefaultPlacementAlgorithm';
const placementConstraintHandlers = ['disabled', 'scheduler', 'placement-processor'] as const;
const placementConstraintAlgorithmIterators = ['SERIAL', 'POPULAR_TAGS'] as const;
const maximumApplicationTypeLength = 20;
const maximumApplicationId = 0x7fffffff;

interface ConfiguredYarnResourceType {
  readonly information: YarnResourceInformation;
  readonly minimumAllocation: bigint;
  readonly maximumAllocation: bigint;
}

function configuredMandatoryAllocation(configuration: YarnConfiguration, resourceName: string,
  allocation: 'minimum-allocation' | 'maximum-allocation', defaultValue: bigint): bigint {
  const configured = configuration.getLong(`yarn.resource-types.${resourceName}.${allocation}`, -1n);
  if (configured === -1n) return defaultValue;
  if (configured < 0n) throw new RangeError(`Invalid ${allocation} for YARN resource ${resourceName}`);
  return configured;
}

function getConfiguredResourceTypeAllocations(configuration: YarnConfiguration): ConfiguredYarnResourceType[] {
  const configuredNames = configuration.getTrimmed('yarn.resource-types', '');
  const names = configuredNames.split(',').map((name) => name.trim()).filter((name) => name.length > 0);
  const seenNames = new Set<string>();
  const prefix = 'yarn.resource-types.';
  return names.map((name) => {
    if (!isValidYarnResourceTypeName(name) || name === 'memory' || name === 'memory-mb' || name === 'vcores') {
      throw new RangeError(`Invalid or mandatory YARN resource type name: ${name}`);
    }
    if (seenNames.has(name)) throw new RangeError(`YARN resource type ${name} is configured more than once`);
    seenNames.add(name);
    const typeName = configuration.getTrimmed(`${prefix}${name}.type`, 'COUNTABLE');
    const type = typeName === 'COUNTABLE' ? 0 : typeName === 'NON_COUNTABLE' ? 1 : undefined;
    if (type === undefined) throw new RangeError(`Invalid YARN resource type for ${name}: ${typeName}`);
    const minimumAllocation = configuration.getLong(`${prefix}${name}.minimum-allocation`, 0n);
    const maximumAllocation = configuration.getLong(`${prefix}${name}.maximum-allocation`, 0x7fffffffffffffffn);
    if (minimumAllocation < 0n || maximumAllocation < minimumAllocation) {
      throw new RangeError(`Invalid minimum or maximum allocation for YARN resource ${name}`);
    }
    const configuredTags = configuration.getTrimmed(`${prefix}${name}.tags`, '');
    const tags = configuredTags.split(',').map((tag) => tag.trim()).filter((tag) => tag.length > 0);
    const units = configuration.getTrimmed(`${prefix}${name}.units`, '');
    return {
      information: {
        name,
        value: 0n,
        units,
        type,
        ...(tags.length === 0 ? {} : { tags }),
      },
      minimumAllocation,
      maximumAllocation,
    };
  });
}

function isValidYarnResourceTypeName(name: string): boolean {
  return /^(?:(?:[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?\.)*[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?\/)?[A-Za-z][\w.-]*$/u.test(name);
}
const uncountedApplicationMasterFailureExitStatuses = new Set([-100, -101, -102, -106]);

type PlacementConstraintHandler = (typeof placementConstraintHandlers)[number];
type PlacementConstraintAlgorithmIterator = (typeof placementConstraintAlgorithmIterators)[number];

export interface YarnGlobalPlacementConstraint {
  readonly allocationTags: readonly string[];
  readonly placementConstraint: YarnPlacementConstraint;
}

export interface YarnResourceManagerServerOptions {
  readonly host?: string;
  readonly port?: number;
  readonly resourceTrackerHost?: string;
  readonly resourceTrackerPort?: number;
  readonly schedulerHost?: string;
  readonly schedulerPort?: number;
  readonly adminHost?: string;
  readonly adminPort?: number;
  readonly webappHost?: string;
  readonly webappPort?: number;
  readonly configuration?: YarnConfiguration;
  readonly groupResolver?: UserGroupResolver;
  readonly clock?: () => number;
  readonly maximumRequestLength?: number;
  readonly tokenResolver?: HadoopRpcTokenResolver;
  readonly containerTokenMasterKey?: Uint8Array;
  readonly nmTokenMasterKey?: Uint8Array;
  readonly nodeLabelsMappingProvider?: YarnNodeLabelsMappingProvider;
  readonly nodeRackResolver?: (nodeId: YarnNodeId) => string;
  readonly nodeAttributesResolver?: (nodeId: YarnNodeId) => Readonly<Record<string, string>>;
  /** Cluster-wide constraints keyed by their single source allocation tag. */
  readonly globalPlacementConstraints?: readonly YarnGlobalPlacementConstraint[];
  /** Custom strategy used by the `placement-processor` handler. */
  readonly placementAlgorithm?: YarnPlacementAlgorithm;
  /** Resource calculators available to this ResourceManager, keyed by Hadoop class name. */
  readonly resourceCalculators?: ReadonlyMap<string, YarnResourceCalculator>;
}

interface StoredSchedulingRequest {
  request: YarnSchedulingRequest;
  submittedAtMs: bigint;
  schedulingOpportunities: bigint;
  retryCount: number;
  failureReason: YarnSchedulingRequestRejectionReason | undefined;
  readonly failedNodeKeys: Set<string>;
}

interface StoredApplication {
  readonly applicationId: YarnApplicationId;
  readonly user: string;
  queue: string;
  readonly name: string;
  readonly applicationType: string;
  readonly applicationTags: readonly string[];
  readonly priority: number;
  readonly applicationMasterContainerSpec: Buffer;
  readonly applicationMasterResource: YarnResource;
  readonly nodeLabelExpression: string;
  readonly applicationMasterNodeLabelExpression: string;
  readonly maximumAttempts: number;
  readonly attemptFailuresValidityInterval: bigint;
  readonly keepContainersAcrossApplicationAttempts: boolean;
  readonly startTime: bigint;
  readonly submitTime: bigint;
  currentApplicationAttemptId: YarnApplicationAttemptId;
  applicationMasterContainerId: YarnContainerId | undefined;
  amHost: string;
  amRpcPort: number;
  trackingUrl: string;
  launchTime: bigint;
  progress: number;
  readonly unmanagedApplication: boolean;
  state: YarnApplicationState;
  diagnostics: string;
  finishTime: bigint;
  finalStatus: YarnFinalApplicationStatus;
}

interface StoredApplicationAttempt {
  readonly attemptId: YarnApplicationAttemptId;
  readonly application: StoredApplication;
  registered: boolean;
  finished: boolean;
  finishedAt: bigint | undefined;
  lastHeartbeatAt: bigint | undefined;
  amrmToken: ReturnType<typeof createYarnAMRMToken> | undefined;
  countsTowardAttemptLimit: boolean;
  responseId: number;
  lastAllocateResponse: Buffer;
  readonly resourceRequests: Map<string, YarnResourceRequest>;
  readonly schedulingRequests: Map<string, StoredSchedulingRequest>;
  readonly placementConstraintMappings: Map<string, YarnPlacementConstraint>;
  readonly missedNonPartitionedRequestOpportunities: Map<number, number>;
  readonly reReservationCounts: Map<number, number>;
  readonly blacklistedLocations: Set<string>;
  readonly issuedNmTokenNodes: Set<string>;
  readonly newlyAllocatedContainers: Buffer[];
  readonly newlyAllocatedNmTokens: Buffer[];
  readonly completedContainerStatuses: Buffer[];
  readonly newlyRejectedSchedulingRequests: Buffer[];
}

interface StoredNodeManager {
  readonly nodeId: YarnNodeId;
  readonly httpPort: number;
  readonly memory: bigint;
  readonly virtualCores: number;
  readonly resources: YarnResource;
  readonly rackName: string;
  readonly nodeAttributes: ReadonlyMap<string, string>;
  nodeLabel: string;
  lastHeartbeatAt: number;
  lastResponseId: number;
  lastHeartbeatResponse: Buffer;
  readonly containersToCleanup: Map<string, YarnContainerId>;
  reservation: StoredNodeReservation | undefined;
  state: YarnNodeState;
  healthReport: string;
  containersUtilization: YarnResourceUtilization | undefined;
  nodeUtilization: YarnResourceUtilization | undefined;
}

interface StoredNodeReservation {
  readonly attempt: StoredApplicationAttempt;
  readonly applicationMaster: boolean;
  readonly priority: number;
  readonly resource: YarnResource;
  readonly nodeLabel: string;
  readonly ignorePartitionExclusivity: boolean;
  readonly defaultPartitionRequest: boolean;
}

interface ReleasedNodeReservation {
  readonly node: StoredNodeManager;
  readonly reservation: StoredNodeReservation;
  readonly reReservationCount: number;
}

interface StoredContainer {
  readonly containerId: YarnContainerId;
  attempt: StoredApplicationAttempt;
  readonly nodeKey: string;
  readonly nodeId: YarnNodeId;
  readonly resource: YarnResource;
  readonly protocolRecord: Buffer;
  readonly allocationTags: readonly string[];
  readonly applicationMaster: boolean;
  state: YarnContainerState;
}

/** ResourceManager client protocol over Hadoop IPC with Hadoop's default in-memory recovery model. */
export class YarnResourceManagerServer {
  readonly #configuration: YarnConfiguration;
  readonly #resourceCalculator: YarnResourceCalculator;
  readonly #placementConstraintHandler: PlacementConstraintHandler;
  readonly #reservationSystemEnabled: boolean;
  readonly #reservationSystem: CapacityReservationSystem | undefined;
  readonly #placementConstraintRetryAttempts: number;
  readonly #placementConstraintAlgorithmIterator: PlacementConstraintAlgorithmIterator;
  readonly #placementAlgorithm: YarnPlacementAlgorithm | undefined;
  readonly #nodeRackResolver: (nodeId: YarnNodeId) => string;
  readonly #nodeAttributesResolver: (nodeId: YarnNodeId) => Readonly<Record<string, string>>;
  readonly #clock: () => number;
  readonly #clusterTimestamp: bigint;
  readonly #maximumCapability: YarnResource;
  readonly #maximumApplicationTags: number;
  readonly #maximumApplicationTagLength: number;
  readonly #minimumCapability: YarnResource;
  readonly #capacityScheduler: CapacitySchedulerQueues;
  readonly #reservationsContinueLooking: boolean;
  readonly #nodeLabelManager: YarnNodeLabelManager;
  readonly #nodeLabelsMappingProvider: YarnNodeLabelsMappingProvider | undefined;
  readonly #nodeLabelsProviderFetchIntervalMs: bigint;
  readonly #nodeLabelsNewNodeUpdateIntervalMs: bigint;
  readonly #groups: HadoopGroups;
  readonly #capacitySchedulerQueueMappings: CapacitySchedulerQueueMappings;
  readonly #nodeHeartbeatIntervalMs: bigint;
  readonly #nodeLivenessExpiryMs: bigint;
  readonly #applicationMasterLivenessExpiryMs: bigint;
  readonly #applicationMasterLivenessMonitorIntervalMs: number;
  readonly #containerTokenExpiryIntervalMs: bigint;
  readonly #containerTokenMasterKey: YarnMasterKey;
  readonly #nmTokenMasterKey: YarnMasterKey;
  readonly #rpc: HadoopRpcServer;
  readonly #resourceTrackerRpc: HadoopRpcServer;
  readonly #applicationMasterRpc: HadoopRpcServer;
  readonly #adminRpc: HadoopRpcServer;
  readonly #webapp: YarnResourceManagerWebApp;
  readonly #applications = new Map<string, StoredApplication>();
  readonly #applicationAttempts = new Map<string, StoredApplicationAttempt>();
  readonly #activeAmrmTokenAttempts = new Set<string>();
  readonly #nodeManagers = new Map<string, StoredNodeManager>();
  readonly #newlyRegisteredNodeLabels = new Map<string, bigint>();
  readonly #containers = new Map<string, StoredContainer>();
  readonly #allocationTags = new YarnAllocationTagsManager();
  readonly #globalPlacementConstraintMappings = new Map<string, YarnPlacementConstraint>();
  readonly #amrmTokenMasterKey = randomBytes(32);
  readonly #amrmTokenKeyId = 1;
  #applicationMasterLivenessTimer: ReturnType<typeof setInterval> | undefined;
  #capacitySchedulerQueueManagementTimer: ReturnType<typeof setInterval> | undefined;
  #reservationSystemPlanFollowerTimer: ReturnType<typeof setInterval> | undefined;
  #nodeLabelsUpdateTimer: ReturnType<typeof setTimeout> | undefined;
  #nodeLabelsUpdateInFlight: Promise<void> | undefined;
  #nodeLabelsProviderStarted = false;
  #lastAllNodeLabelsUpdateAt: number | undefined;
  #lastNodeLabelsProviderError: Error | undefined;
  #lastReservationPlanFollowerError: Error | undefined;
  #nextNodeRegistrationGeneration = 0n;
  #closed = false;
  #nextApplicationId = 0;
  #nextReservationId = 0n;
  #nextContainerId = 0n;

  constructor(options: YarnResourceManagerServerOptions = {}) {
    this.#configuration = options.configuration ?? new YarnConfiguration();
    this.#resourceCalculator = createYarnResourceCalculator(
      this.#configuration.getTrimmed(
        'yarn.scheduler.capacity.resource-calculator',
        DEFAULT_YARN_RESOURCE_CALCULATOR_CLASS,
      ),
      options.resourceCalculators,
    );
    this.#reservationSystemEnabled = this.#configuration.getBoolean(reservationSystemEnabledKey, false);
    const reservationSystemClass = this.#configuration.getTrimmed('yarn.resourcemanager.reservation-system.class');
    if (this.#reservationSystemEnabled && reservationSystemClass !== undefined
      && reservationSystemClass.length > 0
      && reservationSystemClass !== capacityReservationSystemClass
      && reservationSystemClass !== fairReservationSystemClass) {
      throw new RangeError(
        `Unsupported YARN reservation system class: ${reservationSystemClass}`,
      );
    }
    if (this.#reservationSystemEnabled && reservationSystemClass === fairReservationSystemClass) {
      throw new RangeError(
        `${fairReservationSystemClass} requires the FairScheduler; this ResourceManager uses CapacityScheduler`,
      );
    }
    const configuredPlacementConstraintHandler = this.#configuration.getTrimmed(
      placementConstraintsHandlerKey,
      'disabled',
    );
    if (!placementConstraintHandlers.includes(configuredPlacementConstraintHandler as PlacementConstraintHandler)) {
      throw new RangeError(
        `Invalid ${placementConstraintsHandlerKey}: ${configuredPlacementConstraintHandler}; `
          + `expected one of ${placementConstraintHandlers.join(', ')}`,
      );
    }
    this.#placementConstraintHandler = configuredPlacementConstraintHandler as PlacementConstraintHandler;
    const configuredPlacementConstraintAlgorithmIterator = this.#configuration.getTrimmed(
      placementConstraintsAlgorithmIteratorKey,
      'SERIAL',
    );
    if (this.#placementConstraintHandler === 'placement-processor'
      && !placementConstraintAlgorithmIterators.includes(
        configuredPlacementConstraintAlgorithmIterator as PlacementConstraintAlgorithmIterator,
      )) {
      throw new RangeError(
        `Invalid ${placementConstraintsAlgorithmIteratorKey}: ${configuredPlacementConstraintAlgorithmIterator}; `
          + `expected one of ${placementConstraintAlgorithmIterators.join(', ')}`,
      );
    }
    this.#placementConstraintAlgorithmIterator = placementConstraintAlgorithmIterators.includes(
      configuredPlacementConstraintAlgorithmIterator as PlacementConstraintAlgorithmIterator,
    )
      ? configuredPlacementConstraintAlgorithmIterator as PlacementConstraintAlgorithmIterator
      : 'SERIAL';
    const configuredPlacementConstraintsAlgorithmClass = this.#configuration.getTrimmed(
      placementConstraintsAlgorithmClassKey,
      defaultPlacementConstraintsAlgorithmClass,
    );
    this.#placementAlgorithm = options.placementAlgorithm;
    if (this.#placementConstraintHandler === 'placement-processor'
      && this.#placementAlgorithm === undefined
      && configuredPlacementConstraintsAlgorithmClass !== defaultPlacementConstraintsAlgorithmClass) {
      throw new RangeError(
        `A TypeScript placementAlgorithm option is required for ${configuredPlacementConstraintsAlgorithmClass}`,
      );
    }
    this.#placementConstraintRetryAttempts = this.#configuration.getInt(
      'yarn.resourcemanager.placement-constraints.retry-attempts',
      3,
    );
    if (this.#placementConstraintRetryAttempts < 0) {
      throw new RangeError('Placement constraint retry attempts must be non-negative');
    }
    this.#nodeRackResolver = options.nodeRackResolver ?? (() => '/default-rack');
    this.#nodeAttributesResolver = options.nodeAttributesResolver ?? (() => ({}));
    this.#capacityScheduler = new CapacitySchedulerQueues(this.#configuration, this.#resourceCalculator);
    this.#reservationsContinueLooking = this.#configuration.getBoolean(
      'yarn.scheduler.capacity.reservations-continue-look-all-nodes',
      true,
    );
    this.#nodeLabelManager = new YarnNodeLabelManager(this.#configuration, {
      queueUsesLabel: (label) => this.#capacityScheduler.isNodeLabelUsedByQueue(label),
    });
    this.#nodeLabelsMappingProvider = options.nodeLabelsMappingProvider;
    if (this.#nodeLabelManager.enabled && this.#nodeLabelManager.configurationType === 'delegated-centralized') {
      if (this.#nodeLabelsMappingProvider === undefined) {
        throw new IOException(
          'A YarnNodeLabelsMappingProvider is required when node-label configuration type is delegated-centralized',
        );
      }
      this.#nodeLabelsProviderFetchIntervalMs = this.#configuration.getLong(
        'yarn.resourcemanager.node-labels.provider.fetch-interval-ms',
        1_800_000n,
      );
      if (this.#nodeLabelsProviderFetchIntervalMs < -1n) {
        throw new RangeError('Node-label provider fetch interval must be -1 or non-negative');
      }
      const newlyRegisteredUpdateIntervalMs = this.#configuration.getLong(
        'yarn.resourcemanager.node-labels.provider.update-newly-registered-nodes-interval-ms',
        30_000n,
      );
      if (newlyRegisteredUpdateIntervalMs <= 0n) {
        throw new RangeError('Newly registered node-label update interval must be positive');
      }
      this.#nodeLabelsNewNodeUpdateIntervalMs = newlyRegisteredUpdateIntervalMs;
    } else {
      this.#nodeLabelsProviderFetchIntervalMs = -1n;
      this.#nodeLabelsNewNodeUpdateIntervalMs = 30_000n;
    }
    this.#groups = new HadoopGroups(this.#configuration, options.groupResolver);
    this.#capacitySchedulerQueueMappings = new CapacitySchedulerQueueMappings(
      this.#configuration,
      this.#capacityScheduler,
      this.#groups,
    );
    this.#clock = options.clock ?? Date.now;
    this.#clusterTimestamp = toTimestamp(this.#clock());
    const masterKeyBytes = Buffer.from(options.containerTokenMasterKey ?? randomBytes(32));
    if (masterKeyBytes.byteLength === 0) throw new RangeError('YARN container token master key must not be empty');
    this.#containerTokenMasterKey = { keyId: 1, bytes: masterKeyBytes };
    const nmMasterKeyBytes = Buffer.from(options.nmTokenMasterKey ?? randomBytes(32));
    if (nmMasterKeyBytes.byteLength === 0) throw new RangeError('YARN NM token master key must not be empty');
    this.#nmTokenMasterKey = { keyId: 1, bytes: nmMasterKeyBytes };
    const maximumMemory = this.#configuration.getInt(
      'yarn.scheduler.maximum-allocation-mb',
      defaultMaximumAllocationMemoryMb,
    );
    const maximumVirtualCores = this.#configuration.getInt(
      'yarn.scheduler.maximum-allocation-vcores',
      defaultMaximumAllocationVirtualCores,
    );
    const minimumMemory = this.#configuration.getInt(
      'yarn.scheduler.minimum-allocation-mb',
      defaultMinimumAllocationMemoryMb,
    );
    const minimumVirtualCores = this.#configuration.getInt(
      'yarn.scheduler.minimum-allocation-vcores',
      defaultMinimumAllocationVirtualCores,
    );
    const configuredMaximumMemory = configuredMandatoryAllocation(
      this.#configuration,
      'memory-mb',
      'maximum-allocation',
      BigInt(maximumMemory),
    );
    const configuredMaximumCores = configuredMandatoryAllocation(
      this.#configuration,
      'vcores',
      'maximum-allocation',
      BigInt(maximumVirtualCores),
    );
    const configuredMinimumMemory = configuredMandatoryAllocation(
      this.#configuration,
      'memory-mb',
      'minimum-allocation',
      BigInt(minimumMemory),
    );
    const configuredMinimumCores = configuredMandatoryAllocation(
      this.#configuration,
      'vcores',
      'minimum-allocation',
      BigInt(minimumVirtualCores),
    );
    if (configuredMaximumMemory <= 0n || configuredMaximumCores <= 0n
      || configuredMaximumCores > 2_147_483_647n) {
      throw new RangeError('YARN maximum allocation values must be positive');
    }
    if (configuredMinimumMemory <= 0n || configuredMinimumCores <= 0n
      || configuredMinimumMemory > configuredMaximumMemory
      || configuredMinimumCores > configuredMaximumCores) {
      throw new RangeError('YARN minimum allocation values must be positive and no greater than the maximum allocation');
    }
    const resourceTypeAllocations = getConfiguredResourceTypeAllocations(this.#configuration);
    this.#maximumCapability = {
      memory: configuredMaximumMemory,
      virtualCores: Number(configuredMaximumCores),
      ...(resourceTypeAllocations.length === 0 ? {} : { resourceValueMap: resourceTypeAllocations.map((resource) => ({
        ...resource.information,
        value: resource.maximumAllocation,
      })) }),
    };
    this.#minimumCapability = {
      memory: configuredMinimumMemory,
      virtualCores: Number(configuredMinimumCores),
      ...(resourceTypeAllocations.length === 0 ? {} : { resourceValueMap: resourceTypeAllocations.map((resource) => ({
        ...resource.information,
        value: resource.minimumAllocation,
      })) }),
    };
    this.#reservationSystem = this.#reservationSystemEnabled
      ? new CapacityReservationSystem({
        configuration: this.#configuration,
        capacityScheduler: this.#capacityScheduler,
        clusterTimestamp: this.#clusterTimestamp,
        clock: this.#clock,
        getClusterResources: () => this.getClusterResourcesForReservations(),
        maximumAllocation: this.#maximumCapability,
        resourceCalculator: this.#resourceCalculator,
        ...(options.resourceCalculators === undefined ? {} : { resourceCalculators: options.resourceCalculators }),
        handleExpiredReservationQueue: (expiredQueuePath, defaultQueuePath, applicationKeys) => {
          this.moveReservationApplicationsOnExpiry(
            expiredQueuePath,
            defaultQueuePath,
            applicationKeys,
          );
        },
      })
      : undefined;
    const heartbeatInterval = this.#configuration.getLong(
      'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms',
      defaultNodeHeartbeatIntervalMs,
    );
    this.#nodeHeartbeatIntervalMs = heartbeatInterval > 0n ? heartbeatInterval : defaultNodeHeartbeatIntervalMs;
    const livenessExpiry = this.#configuration.getLong(
      'yarn.nm.liveness-monitor.expiry-interval-ms',
      defaultNodeLivenessExpiryMs,
    );
    this.#nodeLivenessExpiryMs = livenessExpiry > 0n ? livenessExpiry : defaultNodeLivenessExpiryMs;
    const applicationMasterLivenessExpiry = this.#configuration.getLong(
      'yarn.am.liveness-monitor.expiry-interval-ms',
      defaultApplicationMasterLivenessExpiryMs,
    );
    this.#applicationMasterLivenessExpiryMs = applicationMasterLivenessExpiry > 0n
      ? applicationMasterLivenessExpiry
      : defaultApplicationMasterLivenessExpiryMs;
    const applicationMasterLivenessMonitorInterval = this.#applicationMasterLivenessExpiryMs / 3n;
    this.#applicationMasterLivenessMonitorIntervalMs = Number(
      applicationMasterLivenessMonitorInterval > 2_147_483_647n
        ? 2_147_483_647n
        : applicationMasterLivenessMonitorInterval > 0n ? applicationMasterLivenessMonitorInterval : 1n,
    );
    const containerTokenExpiryInterval = this.#configuration.getLong(
      'yarn.resourcemanager.container-allocation.expiry-interval-ms',
      defaultContainerTokenExpiryIntervalMs,
    );
    this.#containerTokenExpiryIntervalMs = containerTokenExpiryInterval > 0n
      ? containerTokenExpiryInterval
      : defaultContainerTokenExpiryIntervalMs;
    this.#maximumApplicationTags = this.#configuration.getInt(
      'yarn.resourcemanager.application.max-tags',
      defaultMaximumApplicationTags,
    );
    this.#maximumApplicationTagLength = this.#configuration.getInt(
      'yarn.resourcemanager.application.max-tag.length',
      defaultMaximumApplicationTagLength,
    );

    const address = parseYarnRpcAddress(this.#configuration.getTrimmed(
      'yarn.resourcemanager.address',
      defaultResourceManagerAddress,
    ));
    const resourceTrackerAddress = parseYarnRpcAddress(this.#configuration.getTrimmed(
      'yarn.resourcemanager.resource-tracker.address',
      defaultResourceTrackerAddress,
    ));
    const schedulerAddress = parseYarnRpcAddress(this.#configuration.getTrimmed(
      'yarn.resourcemanager.scheduler.address',
      defaultSchedulerAddress,
    ));
    const adminAddress = parseYarnRpcAddress(this.#configuration.getTrimmed(
      'yarn.resourcemanager.admin.address',
      defaultResourceManagerAdminAddress,
    ));
    const webappAddress = parseYarnWebAddress(this.#configuration.getTrimmed(
      'yarn.resourcemanager.webapp.address',
      defaultResourceManagerWebappAddress,
    ));
    const configuredBindHost = this.#configuration.getTrimmed('yarn.resourcemanager.bind-host');
    const rpcOptions: HadoopRpcServerOptions = {
      host: options.host ?? address.host,
      port: options.port ?? address.port,
      ...(options.maximumRequestLength === undefined
        ? {}
        : { maximumRequestLength: options.maximumRequestLength }),
      ...(options.tokenResolver === undefined ? {} : { tokenResolver: options.tokenResolver }),
    };
    this.#rpc = new HadoopRpcServer(rpcOptions);
    const resourceTrackerOptions: HadoopRpcServerOptions = {
      host: options.resourceTrackerHost ?? options.host ?? resourceTrackerAddress.host,
      port: options.resourceTrackerPort ?? resourceTrackerAddress.port,
      ...(options.maximumRequestLength === undefined
        ? {}
        : { maximumRequestLength: options.maximumRequestLength }),
    };
    this.#resourceTrackerRpc = new HadoopRpcServer(resourceTrackerOptions);
    const applicationMasterOptions: HadoopRpcServerOptions = {
      host: options.schedulerHost ?? options.host ?? schedulerAddress.host,
      port: options.schedulerPort ?? schedulerAddress.port,
      ...(options.maximumRequestLength === undefined
        ? {}
        : { maximumRequestLength: options.maximumRequestLength }),
      tokenResolver: (identifier) => options.tokenResolver?.(identifier)
        ?? this.resolveApplicationMasterToken(identifier),
    };
    this.#applicationMasterRpc = new HadoopRpcServer(applicationMasterOptions);
    const adminOptions: HadoopRpcServerOptions = {
      host: options.adminHost ?? options.host ?? adminAddress.host,
      port: options.adminPort ?? adminAddress.port,
      ...(options.maximumRequestLength === undefined
        ? {}
        : { maximumRequestLength: options.maximumRequestLength }),
      ...(options.tokenResolver === undefined ? {} : { tokenResolver: options.tokenResolver }),
    };
    this.#adminRpc = new HadoopRpcServer(adminOptions);
    this.#webapp = new YarnResourceManagerWebApp({
      host: options.webappHost ?? options.host
        ?? (configuredBindHost === undefined || configuredBindHost.length === 0 ? webappAddress.host : configuredBindHost),
      port: options.webappPort ?? webappAddress.port,
      getNodeLabelPartitions: () => this.getNodeLabelPartitions(),
    });
    this.#rpc.registerProtocol({
      protocolName: APPLICATION_CLIENT_PROTOCOL_NAME,
      protocolVersion: APPLICATION_CLIENT_PROTOCOL_VERSION,
      methods: {
        getNewApplication: () => this.getNewApplication(),
        getNewReservation: () => this.getNewReservation(),
        submitReservation: (request, context) => this.submitReservation(
          request,
          context.userInfo?.effectiveUser,
          context.userInfo?.realUser,
        ),
        updateReservation: (request, context) => this.updateReservation(
          request,
          context.userInfo?.effectiveUser,
          context.userInfo?.realUser,
        ),
        deleteReservation: (request, context) => this.deleteReservation(
          request,
          context.userInfo?.effectiveUser,
          context.userInfo?.realUser,
        ),
        listReservations: (request, context) => this.listReservations(
          request,
          context.userInfo?.effectiveUser,
          context.userInfo?.realUser,
        ),
        getApplicationReport: (request, context) => this.getApplicationReport(request, context.userInfo?.effectiveUser),
        submitApplication: (request, context) => this.submitApplication(
          request,
          context.userInfo?.effectiveUser,
          context.userInfo?.realUser,
        ),
        forceKillApplication: (request, context) => this.forceKillApplication(
          request,
          context.userInfo?.effectiveUser,
          context.userInfo?.realUser,
        ),
        getClusterMetrics: () => this.getClusterMetrics(),
        getNodeToLabels: () => encodeGetNodesToLabelsResponse(
          this.#nodeLabelManager.getNodeToLabels(this.getRegisteredNodeIds()),
        ),
        getLabelsToNodes: (request) => encodeGetLabelsToNodesResponse(
          this.#nodeLabelManager.getLabelsToNodes(
            decodeGetLabelsToNodesRequest(request),
            this.getActiveNodeIds(),
          ),
        ),
        getClusterNodeLabels: () => encodeGetClusterNodeLabelsResponse(
          this.#nodeLabelManager.getClusterNodeLabels(),
        ),
      },
    });
    this.#resourceTrackerRpc.registerProtocol({
      protocolName: RESOURCE_TRACKER_PROTOCOL_NAME,
      protocolVersion: RESOURCE_TRACKER_PROTOCOL_VERSION,
      methods: {
        registerNodeManager: (request) => this.registerNodeManager(request),
        nodeHeartbeat: (request) => this.nodeHeartbeat(request),
        unRegisterNodeManager: (request) => this.unRegisterNodeManager(request),
      },
    });
    this.#applicationMasterRpc.registerProtocol({
      protocolName: APPLICATION_MASTER_PROTOCOL_NAME,
      protocolVersion: APPLICATION_MASTER_PROTOCOL_VERSION,
      methods: {
        registerApplicationMaster: (request, context) => this.registerApplicationMaster(request, context.authenticatedUser),
        allocate: (request, context) => this.allocate(request, context.authenticatedUser),
        finishApplicationMaster: (request, context) => this.finishApplicationMaster(request, context.authenticatedUser),
      },
    });
    this.#adminRpc.registerProtocol({
      protocolName: RESOURCE_MANAGER_ADMINISTRATION_PROTOCOL_NAME,
      protocolVersion: RESOURCE_MANAGER_ADMINISTRATION_PROTOCOL_VERSION,
      methods: {
        addToClusterNodeLabels: (request, context) => this.addToClusterNodeLabels(
          request,
          context.userInfo?.effectiveUser,
          context.userInfo?.realUser,
        ),
        removeFromClusterNodeLabels: (request, context) => this.removeFromClusterNodeLabels(
          request,
          context.userInfo?.effectiveUser,
          context.userInfo?.realUser,
        ),
        replaceLabelsOnNodes: (request, context) => this.replaceLabelsOnNodes(
          request,
          context.userInfo?.effectiveUser,
          context.userInfo?.realUser,
        ),
      },
    });
    for (const entry of options.globalPlacementConstraints ?? []) {
      this.addGlobalPlacementConstraint(entry.allocationTags, entry.placementConstraint);
    }
  }

  async listen(): Promise<void> {
    if (this.#closed) throw new IOException('ResourceManager is closed');
    await this.#nodeLabelManager.initialize();
    try {
      if (this.#nodeLabelManager.enabled
        && this.#nodeLabelManager.configurationType === 'delegated-centralized'
        && this.#nodeLabelsMappingProvider !== undefined) {
        this.#nodeLabelsProviderStarted = true;
        await this.#nodeLabelsMappingProvider.start?.(this.#configuration);
      }
      await this.#rpc.listen();
      await this.#resourceTrackerRpc.listen();
      await this.#applicationMasterRpc.listen();
      await this.#adminRpc.listen();
      await this.#webapp.listen();
      this.#applicationMasterLivenessTimer = setInterval(
        () => this.expireInactiveApplicationMasterAttempts(),
        this.#applicationMasterLivenessMonitorIntervalMs,
      );
      this.#applicationMasterLivenessTimer.unref();
      const queueManagementIntervalMs = this.#configuration.getLong(
        'yarn.resourcemanager.monitor.capacity.queue-management.monitoring-interval',
        1500n,
      );
      if (queueManagementIntervalMs <= 0n) {
        throw new RangeError('CapacityScheduler queue management interval must be positive');
      }
      this.#capacitySchedulerQueueManagementTimer = setInterval(
        () => this.#capacityScheduler.removeExpiredDynamicQueues(this.#clock()),
        Number(queueManagementIntervalMs),
      );
      this.#capacitySchedulerQueueManagementTimer.unref();
      if (this.#reservationSystem !== undefined) {
        this.synchronizeReservationPlanQueues();
        const maximumTimerDelayMs = 2_147_483_647n;
        const followerIntervalMs = this.#reservationSystem.planFollowerStepMs > maximumTimerDelayMs
          ? Number(maximumTimerDelayMs)
          : Number(this.#reservationSystem.planFollowerStepMs);
        this.#reservationSystemPlanFollowerTimer = setInterval(
          () => this.synchronizeReservationPlanQueues(),
          followerIntervalMs,
        );
        this.#reservationSystemPlanFollowerTimer.unref();
      }
      if (this.#nodeLabelsProviderStarted) this.scheduleNodeLabelsUpdate();
    } catch (error) {
      this.#closed = true;
      if (this.#applicationMasterLivenessTimer !== undefined) {
        clearInterval(this.#applicationMasterLivenessTimer);
        this.#applicationMasterLivenessTimer = undefined;
      }
      if (this.#capacitySchedulerQueueManagementTimer !== undefined) {
        clearInterval(this.#capacitySchedulerQueueManagementTimer);
        this.#capacitySchedulerQueueManagementTimer = undefined;
      }
      if (this.#reservationSystemPlanFollowerTimer !== undefined) {
        clearInterval(this.#reservationSystemPlanFollowerTimer);
        this.#reservationSystemPlanFollowerTimer = undefined;
      }
      if (this.#nodeLabelsUpdateTimer !== undefined) {
        clearTimeout(this.#nodeLabelsUpdateTimer);
        this.#nodeLabelsUpdateTimer = undefined;
      }
      await this.#nodeLabelsUpdateInFlight?.catch(() => undefined);
      await this.stopNodeLabelsMappingProvider().catch(() => undefined);
      await Promise.allSettled([
        this.#rpc.close(),
        this.#resourceTrackerRpc.close(),
        this.#applicationMasterRpc.close(),
        this.#adminRpc.close(),
        this.#webapp.close(),
        this.#nodeLabelManager.close(),
      ]);
      throw error;
    }
  }

  getAddress(): { readonly address: string; readonly family: string; readonly port: number } {
    return this.#rpc.getAddress();
  }

  getResourceTrackerAddress(): { readonly address: string; readonly family: string; readonly port: number } {
    return this.#resourceTrackerRpc.getAddress();
  }

  getApplicationMasterAddress(): { readonly address: string; readonly family: string; readonly port: number } {
    return this.#applicationMasterRpc.getAddress();
  }

  getAdminAddress(): { readonly address: string; readonly family: string; readonly port: number } {
    return this.#adminRpc.getAddress();
  }

  getWebappAddress(): { readonly address: string; readonly family: string; readonly port: number } {
    return this.#webapp.getAddress();
  }

  getNodeResourceUtilization(nodeId: YarnNodeId): YarnNodeUtilizationReport | undefined {
    const node = this.#nodeManagers.get(nodeIdKey(nodeId));
    if (node === undefined) return undefined;
    return {
      ...(node.containersUtilization === undefined
        ? {}
        : { containersUtilization: cloneResourceUtilization(node.containersUtilization) }),
      ...(node.nodeUtilization === undefined
        ? {}
        : { nodeUtilization: cloneResourceUtilization(node.nodeUtilization) }),
    };
  }

  addGlobalPlacementConstraint(
    allocationTags: readonly string[],
    constraint: YarnPlacementConstraint,
    replace = false,
  ): void {
    const entry: YarnPlacementConstraintMapEntry = { allocationTags, placementConstraint: constraint };
    validateYarnPlacementConstraintMapEntry(entry);
    if (this.#placementConstraintHandler === 'scheduler'
      && !supportsYarnSchedulerPlacementConstraint(constraint)) {
      throw new RangeError('The scheduler placement handler supports node anti-affinity constraints');
    }
    const key = placementConstraintSourceKey(allocationTags);
    if (replace || !this.#globalPlacementConstraintMappings.has(key)) {
      this.#globalPlacementConstraintMappings.set(key, constraint);
    }
  }

  getGlobalPlacementConstraint(allocationTags: readonly string[]): YarnPlacementConstraint | undefined {
    validateYarnPlacementConstraintMapEntry({ allocationTags });
    return this.#globalPlacementConstraintMappings.get(placementConstraintSourceKey(allocationTags));
  }

  removeGlobalPlacementConstraint(allocationTags: readonly string[]): void {
    validateYarnPlacementConstraintMapEntry({ allocationTags });
    this.#globalPlacementConstraintMappings.delete(placementConstraintSourceKey(allocationTags));
  }

  get applicationCount(): number {
    return this.#applications.size;
  }

  get lastNodeLabelsProviderError(): Error | undefined {
    return this.#lastNodeLabelsProviderError;
  }

  get lastReservationPlanFollowerError(): Error | undefined {
    return this.#lastReservationPlanFollowerError;
  }

  async close(): Promise<void> {
    this.#closed = true;
    if (this.#applicationMasterLivenessTimer !== undefined) {
      clearInterval(this.#applicationMasterLivenessTimer);
      this.#applicationMasterLivenessTimer = undefined;
    }
    if (this.#capacitySchedulerQueueManagementTimer !== undefined) {
      clearInterval(this.#capacitySchedulerQueueManagementTimer);
      this.#capacitySchedulerQueueManagementTimer = undefined;
    }
    if (this.#reservationSystemPlanFollowerTimer !== undefined) {
      clearInterval(this.#reservationSystemPlanFollowerTimer);
      this.#reservationSystemPlanFollowerTimer = undefined;
    }
    if (this.#nodeLabelsUpdateTimer !== undefined) {
      clearTimeout(this.#nodeLabelsUpdateTimer);
      this.#nodeLabelsUpdateTimer = undefined;
    }
    await this.#nodeLabelsUpdateInFlight?.catch(() => undefined);
    await Promise.all([
      this.stopNodeLabelsMappingProvider(),
      this.#rpc.close(),
      this.#resourceTrackerRpc.close(),
      this.#applicationMasterRpc.close(),
      this.#adminRpc.close(),
      this.#webapp.close(),
      this.#nodeLabelManager.close(),
    ]);
  }

  private async addToClusterNodeLabels(
    request: Uint8Array,
    effectiveUser: string | undefined,
    realUser: string | undefined,
  ): Promise<Buffer> {
    await this.authorizeYarnAdmin(effectiveUser, realUser);
    await this.#nodeLabelManager.addToClusterNodeLabels(decodeAddToClusterNodeLabelsRequest(request));
    return Buffer.alloc(0);
  }

  private async removeFromClusterNodeLabels(
    request: Uint8Array,
    effectiveUser: string | undefined,
    realUser: string | undefined,
  ): Promise<Buffer> {
    await this.authorizeYarnAdmin(effectiveUser, realUser);
    await this.#nodeLabelManager.removeFromClusterNodeLabels(
      decodeRemoveFromClusterNodeLabelsRequest(request),
    );
    await this.refreshNodeLabelAssignments();
    return Buffer.alloc(0);
  }

  private async replaceLabelsOnNodes(
    request: Uint8Array,
    effectiveUser: string | undefined,
    realUser: string | undefined,
  ): Promise<Buffer> {
    await this.authorizeYarnAdmin(effectiveUser, realUser);
    const replacement = decodeReplaceLabelsOnNodesRequest(request);
    await this.#nodeLabelManager.replaceLabelsOnNodes(
      replacement.mappings,
      new Set(this.#nodeManagers.keys()),
      replacement.failOnUnknownNodes,
    );
    await this.refreshNodeLabelAssignments();
    return Buffer.alloc(0);
  }

  private async authorizeYarnAdmin(effectiveUser: string | undefined, realUser: string | undefined): Promise<void> {
    const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const proxyUser = realUser === undefined ? undefined : toShortUserName(realUser);
    const acl = this.#configuration.get('yarn.admin.acl', '*');
    if (aclAllowsYarnAdmin(acl, user, proxyUser, await this.getGroupsForAdminAcl(user))) return;
    throw new IOException(`User ${user} is not authorized to administer the YARN ResourceManager`);
  }

  private async getGroupsForAdminAcl(user: string): Promise<readonly string[]> {
    try {
      return await this.#groups.getGroups(user);
    } catch {
      return [];
    }
  }

  private getRegisteredNodeIds(): YarnNodeId[] {
    return [...this.#nodeManagers.values()].map((node) => node.nodeId);
  }

  private getActiveNodeIds(): YarnNodeId[] {
    return [...this.#nodeManagers.values()]
      .filter((node) => node.state === YarnNodeState.RUNNING || node.state === YarnNodeState.UNHEALTHY)
      .map((node) => node.nodeId);
  }

  private getClusterResourcesForReservations(): YarnResource {
    this.refreshNodeLiveness();
    return sumYarnResources([...this.#nodeManagers.values()]
      .filter((node) => node.state === YarnNodeState.RUNNING)
      .map((node) => node.resources));
  }

  private getNodeLabelPartitions(): YarnResourceManagerNodeLabelPartition[] {
    const partitions = new Map<string, {
      readonly name: string;
      readonly exclusivity: boolean;
      activeNMs: number;
      resources: YarnResource;
    }>();
    const addPartition = (label: string, exclusivity: boolean): void => {
      if (partitions.has(label)) return;
      partitions.set(label, {
        name: label.length === 0 ? '<DEFAULT_PARTITION>' : label,
        exclusivity,
        activeNMs: 0,
        resources: { memory: 0n, virtualCores: 0 },
      });
    };

    addPartition('', true);
    for (const label of this.#nodeLabelManager.getClusterNodeLabels()) {
      addPartition(label.name, label.exclusive);
    }
    for (const node of this.#nodeManagers.values()) {
      if (node.state !== YarnNodeState.RUNNING && node.state !== YarnNodeState.UNHEALTHY) continue;
      addPartition(node.nodeLabel, this.#nodeLabelManager.isExclusiveNodeLabel(node.nodeLabel));
      const partition = partitions.get(node.nodeLabel);
      if (partition === undefined) continue;
      partition.activeNMs += 1;
      partition.resources = addYarnResources(partition.resources, node.resources);
    }

    return [...partitions.entries()].map(([label, partition]) => ({
      name: partition.name,
      exclusivity: partition.exclusivity,
      activeNMs: partition.activeNMs,
      resourceAvailable: {
        memory: partition.resources.memory,
        vCores: partition.resources.virtualCores,
        ...(partition.resources.resourceValueMap === undefined
          ? {}
          : { resourceValueMap: partition.resources.resourceValueMap }),
      },
    }));
  }

  private async refreshNodeLabelAssignments(): Promise<void> {
    const nodes = [...this.#nodeManagers.values()];
    for (const node of nodes) node.nodeLabel = this.#nodeLabelManager.getNodeLabel(node.nodeId);
    for (const node of nodes) {
      if (node.state === YarnNodeState.RUNNING) await this.scheduleNode(node);
    }
  }

  private scheduleNodeLabelsUpdate(delayRemainingMs = this.#nodeLabelsNewNodeUpdateIntervalMs): void {
    if (this.#closed || !this.#nodeLabelsProviderStarted || this.#nodeLabelsUpdateTimer !== undefined) return;
    const maximumTimerDelayMs = 2_147_483_647n;
    const delay = delayRemainingMs > maximumTimerDelayMs
      ? maximumTimerDelayMs
      : delayRemainingMs;
    const delayMs = Number(delay);
    this.#nodeLabelsUpdateTimer = setTimeout(() => {
      this.#nodeLabelsUpdateTimer = undefined;
      if (delayRemainingMs > delay) {
        this.scheduleNodeLabelsUpdate(delayRemainingMs - delay);
        return;
      }
      let trackedUpdate: Promise<void>;
      trackedUpdate = this.updateDelegatedNodeLabels()
        .catch((error: unknown) => {
          this.#lastNodeLabelsProviderError = error instanceof Error
            ? error
            : new IOException(String(error));
        })
        .finally(() => {
          if (this.#nodeLabelsUpdateInFlight === trackedUpdate) {
            this.#nodeLabelsUpdateInFlight = undefined;
          }
          this.scheduleNodeLabelsUpdate();
        });
      this.#nodeLabelsUpdateInFlight = trackedUpdate;
    }, delayMs);
    this.#nodeLabelsUpdateTimer.unref();
  }

  private async updateDelegatedNodeLabels(): Promise<void> {
    const provider = this.#nodeLabelsMappingProvider;
    if (provider === undefined) return;
    const now = this.#clock();
    toTimestamp(now);
    const shouldUpdateAllNodes = this.#nodeLabelsProviderFetchIntervalMs !== -1n
      && (this.#lastAllNodeLabelsUpdateAt === undefined
        || BigInt(Math.max(0, now - this.#lastAllNodeLabelsUpdateAt))
          > this.#nodeLabelsProviderFetchIntervalMs);
    const requestedNodeGenerations = new Map<string, bigint>();
    const nodes = shouldUpdateAllNodes
      ? this.getActiveNodeIds()
      : [...this.#newlyRegisteredNodeLabels.keys()]
        .flatMap((key) => {
          const node = this.#nodeManagers.get(key);
          if (node === undefined
            || node.state !== YarnNodeState.RUNNING && node.state !== YarnNodeState.UNHEALTHY) {
            this.#newlyRegisteredNodeLabels.delete(key);
            return [];
          }
          requestedNodeGenerations.set(key, this.#newlyRegisteredNodeLabels.get(key) ?? 0n);
          return [{ ...node.nodeId }];
        });
    if (nodes.length === 0) return;
    if (shouldUpdateAllNodes) {
      for (const node of nodes) {
        const key = nodeIdKey(node);
        const generation = this.#newlyRegisteredNodeLabels.get(key);
        if (generation !== undefined) requestedNodeGenerations.set(key, generation);
      }
    }

    const mappings = await provider.getNodeLabels(nodes.map((node) => ({ ...node })));
    if (mappings !== null && mappings !== undefined) {
      if (!Array.isArray(mappings)) throw new IOException('Node-label mapping provider must return an array of mappings');
      const requestedNodeKeys = new Set(nodes.map(nodeIdKey));
      for (const mapping of mappings) {
        const key = nodeIdKey(mapping.nodeId);
        const hostRequested = mapping.nodeId.port === 0
          && nodes.some((node) => node.host === mapping.nodeId.host);
        if (!requestedNodeKeys.has(key) && !hostRequested) {
          throw new IOException(`Node-label mapping provider returned an unrequested node ${key}`);
        }
      }
      if (mappings.length > 0) {
        await this.#nodeLabelManager.updateNodeLabelsFromProvider(mappings);
        await this.refreshNodeLabelAssignments();
      }
    }
    for (const [key, generation] of requestedNodeGenerations) {
      if (this.#newlyRegisteredNodeLabels.get(key) === generation) {
        this.#newlyRegisteredNodeLabels.delete(key);
      }
    }
    if (shouldUpdateAllNodes) {
      const updatedAt = this.#clock();
      toTimestamp(updatedAt);
      this.#lastAllNodeLabelsUpdateAt = updatedAt;
    }
    this.#lastNodeLabelsProviderError = undefined;
  }

  private async stopNodeLabelsMappingProvider(): Promise<void> {
    if (!this.#nodeLabelsProviderStarted) return;
    this.#nodeLabelsProviderStarted = false;
    await this.#nodeLabelsMappingProvider?.close?.();
  }

  private getNewApplication(): Buffer {
    if (this.#nextApplicationId >= maximumApplicationId) {
      throw new IOException('ResourceManager application ID counter is exhausted');
    }
    const applicationId: YarnApplicationId = {
      id: ++this.#nextApplicationId,
      clusterTimestamp: this.#clusterTimestamp,
    };
    return new ProtobufWriter()
      .writeMessage(1, encodeApplicationId(applicationId))
      .writeMessage(2, encodeResource(this.#maximumCapability))
      .toBuffer();
  }

  private getNewReservation(): Buffer {
    if (!this.#reservationSystemEnabled) {
      throw new YarnReservationSystemDisabledError();
    }
    if (this.#nextReservationId >= 0x7fffffffffffffffn) {
      throw new IOException('ResourceManager reservation ID counter is exhausted');
    }
    const reservationId: YarnReservationId = {
      id: ++this.#nextReservationId,
      clusterTimestamp: this.#clusterTimestamp,
    };
    return encodeGetNewReservationResponse(reservationId);
  }

  private async submitReservation(
    request: Uint8Array,
    effectiveUser: string | undefined,
    realUser: string | undefined,
  ): Promise<Buffer> {
    const submission = decodeReservationSubmissionRequest(request);
    const reservationSystem = this.requireReservationSystem();
    const queuePath = reservationSystem.getPlanQueuePath(submission.queue);
    const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    await this.authorizeReservationAccess(queuePath, 'submit', user, realUser);
    reservationSystem.submit(
      submission.queue,
      submission.reservationId,
      submission.reservationDefinition,
      user,
    );
    return Buffer.alloc(0);
  }

  private async updateReservation(
    request: Uint8Array,
    effectiveUser: string | undefined,
    realUser: string | undefined,
  ): Promise<Buffer> {
    const update = decodeReservationUpdateRequest(request);
    const reservationSystem = this.requireReservationSystem();
    const context = reservationSystem.requireReservationAccessContext(update.reservationId);
    const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const allowForeignOwner = await this.authorizeReservationAccess(
      context.queuePath,
      'administer',
      user,
      realUser,
      context.user,
    );
    reservationSystem.update(
      update.reservationId,
      update.reservationDefinition,
      user,
      allowForeignOwner,
    );
    return Buffer.alloc(0);
  }

  private async deleteReservation(
    request: Uint8Array,
    effectiveUser: string | undefined,
    realUser: string | undefined,
  ): Promise<Buffer> {
    const reservationId = decodeReservationDeleteRequest(request);
    const reservationSystem = this.requireReservationSystem();
    const context = reservationSystem.requireReservationAccessContext(reservationId);
    const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const allowForeignOwner = await this.authorizeReservationAccess(
      context.queuePath,
      'administer',
      user,
      realUser,
      context.user,
    );
    reservationSystem.delete(
      reservationId,
      user,
      allowForeignOwner,
    );
    return Buffer.alloc(0);
  }

  private async listReservations(
    request: Uint8Array,
    effectiveUser: string | undefined,
    realUser: string | undefined,
  ): Promise<Buffer> {
    const listRequest = decodeReservationListRequest(request);
    const reservationSystem = this.requireReservationSystem();
    const queuePath = reservationSystem.getPlanQueuePath(listRequest.queue);
    const reservationId = listRequest.reservationId === undefined || listRequest.reservationId.length === 0
      ? undefined
      : parseReservationId(listRequest.reservationId);
    const reservation = reservationId === undefined
      ? undefined
      : reservationSystem.getReservationAccessContext(reservationId);
    const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const allowAllReservations = await this.authorizeReservationAccess(
      queuePath,
      'list',
      user,
      realUser,
      reservation?.queuePath === queuePath ? reservation.user : undefined,
    );
    const states = reservationSystem.list(
      listRequest,
      user,
      allowAllReservations,
    );
    return encodeReservationListResponse(states);
  }

  private async authorizeReservationAccess(
    queuePath: string,
    access: CapacitySchedulerReservationAcl,
    user: string,
    realUser: string | undefined,
    reservationOwner?: string,
  ): Promise<boolean> {
    const reservationSystem = this.#reservationSystem;
    if (reservationSystem === undefined || !reservationSystem.reservationAclsEnabled) return true;
    if (reservationOwner === user) return false;

    const userGroups = await this.getUserGroupsForAcl(user);
    const proxyUser = realUser === undefined ? undefined : toShortUserName(realUser);
    const hasAccess = (requestedAccess: CapacitySchedulerReservationAcl): boolean => (
      this.#capacityScheduler.isReservationAccessAllowed(
        queuePath,
        requestedAccess,
        user,
        userGroups,
        proxyUser,
      )
    );
    if (hasAccess(access) || hasAccess('administer')) return true;
    throw new YarnReservationAccessControlError(user, queuePath, access);
  }

  private requireReservationSystem(): CapacityReservationSystem {
    if (this.#reservationSystem === undefined) throw new YarnReservationSystemDisabledError();
    return this.#reservationSystem;
  }

  private moveReservationApplicationsOnExpiry(
    expiredQueuePath: string,
    defaultQueuePath: string,
    applicationKeys: readonly string[],
  ): void {
    for (const applicationKey of applicationKeys) {
      const application = this.#applications.get(applicationKey);
      if (application !== undefined
        && application.queue === expiredQueuePath
        && !isFinalState(application.state)) {
        application.queue = defaultQueuePath;
      }
      this.#capacityScheduler.unregisterApplication(applicationKey);
    }
  }

  private synchronizeReservationPlanQueues(): void {
    try {
      this.#reservationSystem?.synchronizePlanQueues();
      this.#lastReservationPlanFollowerError = undefined;
    } catch (error) {
      this.#lastReservationPlanFollowerError = error instanceof Error ? error : new Error(String(error));
    }
  }

  private getApplicationReport(request: Uint8Array, effectiveUser: string | undefined): Buffer {
    const applicationId = decodeApplicationIdRequest(request, 'GetApplicationReportRequestProto');
    const application = this.#applications.get(applicationIdKey(applicationId));
    if (application === undefined) throw new YarnApplicationNotFoundError(applicationId);
    const attempt = this.#applicationAttempts.get(formatApplicationAttemptId(application.currentApplicationAttemptId));
    const requester = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const amrmToken = application.unmanagedApplication
      && application.user === requester
      && attempt !== undefined
      && !attempt.registered
      && !attempt.finished
      ? attempt.amrmToken
      : undefined;
    const report: YarnApplicationReport = {
      applicationId: application.applicationId,
      user: application.user,
      queue: application.queue,
      name: application.name,
      host: application.amHost,
      rpcPort: application.amRpcPort,
      state: application.state,
      trackingUrl: application.trackingUrl,
      diagnostics: application.diagnostics,
      startTime: application.startTime,
      finishTime: application.finishTime,
      finalStatus: application.finalStatus,
      progress: application.progress,
      applicationType: application.applicationType,
      submitTime: application.submitTime,
      launchTime: application.launchTime,
      currentApplicationAttemptId: application.currentApplicationAttemptId,
      ...(amrmToken === undefined ? {} : {
        amrmToken: {
          identifier: amrmToken.identifier,
          password: amrmToken.password,
          kind: amrmToken.kind,
          service: amrmToken.service,
        },
      }),
      applicationTags: application.applicationTags,
      unmanagedApplication: application.unmanagedApplication,
      priority: application.priority,
    };
    return new ProtobufWriter().writeMessage(1, encodeApplicationReport(report)).toBuffer();
  }

  private async submitApplication(
    request: Uint8Array,
    effectiveUser: string | undefined,
    realUser: string | undefined,
  ): Promise<Buffer> {
    const submission = decodeSubmissionRequest(request);
    const applicationId = submission.applicationId;
    validateApplicationId(applicationId);
    const applicationTags = [...new Set(submission.applicationTags ?? [])];
    this.validateApplicationTags(applicationTags);
    const key = applicationIdKey(applicationId);
    if (this.#applications.has(key)) return Buffer.alloc(0);
    if (submission.applicationMasterContainerSpec === undefined) {
      throw new IOException('ApplicationSubmissionContextProto is missing am_container_spec');
    }
    const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const proxyUser = realUser === undefined ? undefined : toShortUserName(realUser);
    const name = submission.applicationName ?? defaultApplicationName;
    let queue: string;
    let reservationPlanPath: string | undefined;
    try {
      const placedQueue = await this.#capacitySchedulerQueueMappings.resolve(
        submission.queue,
        user,
        name,
        this.#clock(),
      );
      if (placedQueue.reservable) reservationPlanPath = placedQueue.path;
      queue = this.#capacityScheduler.resolveSubmissionQueue(placedQueue.path, submission.reservationId).path;
    } catch (error) {
      if (error instanceof CapacitySchedulerQueueError) throw new YarnInvalidQueueError(error.message);
      throw error;
    }
    if (reservationPlanPath !== undefined && this.#reservationSystem !== undefined) {
      const reservation = submission.reservationId === undefined
        ? undefined
        : this.#reservationSystem.getReservationAccessContext(submission.reservationId);
      await this.authorizeReservationAccess(
        reservationPlanPath,
        'submit',
        user,
        realUser,
        reservation?.queuePath === reservationPlanPath ? reservation.user : undefined,
      );
    }
    const userGroups = await this.getUserGroupsForAcl(user);
    if (!this.#capacityScheduler.isAccessAllowed(queue, 'submit', user, userGroups, proxyUser)) {
      throw new YarnQueueAccessControlError(user, queue, applicationId, 'submit');
    }

    let applicationType = submission.applicationType ?? defaultApplicationType;
    if (applicationType.length > maximumApplicationTypeLength) {
      applicationType = applicationType.slice(0, maximumApplicationTypeLength);
    }
    const applicationMasterResource = this.normalizeRequestCapability(
      submission.amContainerResourceRequest?.resource ?? submission.resource ?? this.#minimumCapability,
    );
    const queueConfiguration = this.#capacityScheduler.getConfiguredQueue(queue);
    const queueDefaultNodeLabelExpression = queueConfiguration?.defaultNodeLabelExpression ?? '';
    const nodeLabelExpression = submission.nodeLabelExpression === undefined
      ? queueDefaultNodeLabelExpression
      : submission.nodeLabelExpression.trim();
    const configuredAmNodeLabelExpression = this.#configuration.getTrimmed(
      'yarn.resourcemanager.node-labels.am.default-node-label-expression',
    );
    const applicationMasterNodeLabelExpression = submission.amContainerResourceRequest?.nodeLabelExpression !== undefined
      ? submission.amContainerResourceRequest.nodeLabelExpression.trim()
      : submission.nodeLabelExpression !== undefined
        ? nodeLabelExpression
        : configuredAmNodeLabelExpression ?? queueDefaultNodeLabelExpression;
    this.validateNodeLabelExpression(nodeLabelExpression, queue, 'application');
    this.validateNodeLabelExpression(applicationMasterNodeLabelExpression, queue, 'ApplicationMaster');
    const now = toTimestamp(this.#clock());
    const currentApplicationAttemptId: YarnApplicationAttemptId = { applicationId, attemptId: 1 };
    const application: StoredApplication = {
      applicationId,
      user,
      queue,
      name,
      applicationType,
      applicationTags,
      priority: submission.priority ?? 0,
      applicationMasterContainerSpec: Buffer.from(submission.applicationMasterContainerSpec),
      applicationMasterResource,
      nodeLabelExpression,
      applicationMasterNodeLabelExpression,
      maximumAttempts: this.getMaximumApplicationAttempts(submission.maxAppAttempts),
      attemptFailuresValidityInterval: submission.attemptFailuresValidityInterval ?? -1n,
      keepContainersAcrossApplicationAttempts: submission.keepContainersAcrossApplicationAttempts ?? false,
      startTime: now,
      submitTime: now,
      currentApplicationAttemptId,
      applicationMasterContainerId: undefined,
      amHost: defaultApplicationHost,
      amRpcPort: -1,
      trackingUrl: defaultApplicationHost,
      launchTime: 0n,
      progress: 0,
      unmanagedApplication: submission.unmanagedApplication ?? false,
      state: YarnApplicationState.ACCEPTED,
      diagnostics: '',
      finishTime: 0n,
      finalStatus: YarnFinalApplicationStatus.UNDEFINED,
    };
    this.#applications.set(key, application);
    this.#capacityScheduler.registerApplication(queue, key, application.priority, application.submitTime);
    this.createApplicationAttempt(application, currentApplicationAttemptId);
    return Buffer.alloc(0);
  }

  private getMaximumApplicationAttempts(requestedAttempts: number | undefined): number {
    const globalMaximumProperty = 'yarn.resourcemanager.am.global.max-attempts';
    const resourceManagerMaximum = this.#configuration.getInt(
      'yarn.resourcemanager.am.max-attempts',
      defaultMaximumApplicationAttempts,
    );
    const globalMaximumValue = this.#configuration.getTrimmed(globalMaximumProperty);
    const globalMaximum = globalMaximumValue === undefined || globalMaximumValue.length === 0
      ? resourceManagerMaximum
      : this.#configuration.getInt(globalMaximumProperty, resourceManagerMaximum);
    if (requestedAttempts === undefined || requestedAttempts <= 0) return resourceManagerMaximum;
    return requestedAttempts > globalMaximum ? globalMaximum : requestedAttempts;
  }

  private createApplicationAttempt(
    application: StoredApplication,
    attemptId: YarnApplicationAttemptId,
  ): StoredApplicationAttempt {
    const attempt: StoredApplicationAttempt = {
      attemptId,
      application,
      registered: false,
      finished: false,
      finishedAt: undefined,
      lastHeartbeatAt: undefined,
      amrmToken: undefined,
      countsTowardAttemptLimit: false,
      responseId: -1,
      lastAllocateResponse: encodeAllocateResponse(createEmptyAllocateResponse(-1)),
      resourceRequests: new Map(),
      schedulingRequests: new Map(),
      placementConstraintMappings: new Map(),
      missedNonPartitionedRequestOpportunities: new Map(),
      reReservationCounts: new Map(),
      blacklistedLocations: new Set(),
      issuedNmTokenNodes: new Set(),
      newlyAllocatedContainers: [],
      newlyAllocatedNmTokens: [],
      completedContainerStatuses: [],
      newlyRejectedSchedulingRequests: [],
    };
    this.#applicationAttempts.set(formatApplicationAttemptId(attemptId), attempt);
    if (application.unmanagedApplication) {
      application.launchTime = application.submitTime;
      attempt.lastHeartbeatAt = application.submitTime;
      attempt.amrmToken = this.createApplicationMasterToken(attempt);
    }
    return attempt;
  }

  private async forceKillApplication(
    request: Uint8Array,
    effectiveUser: string | undefined,
    realUser: string | undefined,
  ): Promise<Buffer> {
    const parsed = decodeKillRequest(request);
    const application = this.#applications.get(applicationIdKey(parsed.applicationId));
    if (application === undefined) throw new YarnApplicationNotFoundError(parsed.applicationId);
    let isKillCompleted = true;
    if (!isFinalState(application.state)) {
      const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
      const proxyUser = realUser === undefined ? undefined : toShortUserName(realUser);
      if (user !== application.user) {
        const userGroups = await this.getUserGroupsForAcl(user);
        if (!this.#capacityScheduler.isAccessAllowed(application.queue, 'administer', user, userGroups, proxyUser)) {
          throw new YarnQueueAccessControlError(user, application.queue, application.applicationId, 'administer');
        }
      }
      const diagnostics = parsed.diagnostics?.trim();
      application.diagnostics = `Application ${formatApplicationId(application.applicationId)} was killed by user ${user}`
        + (diagnostics === undefined || diagnostics.length === 0 ? '' : ` with diagnostic message: ${diagnostics}`);
      application.state = YarnApplicationState.KILLED;
      application.finishTime = toTimestamp(this.#clock());
      application.finalStatus = YarnFinalApplicationStatus.KILLED;
      const attempt = this.#applicationAttempts.get(formatApplicationAttemptId(application.currentApplicationAttemptId));
      if (attempt !== undefined) {
        attempt.finished = true;
        this.#activeAmrmTokenAttempts.delete(formatApplicationAttemptId(attempt.attemptId));
        this.releaseAttemptContainers(attempt, application.diagnostics);
      }
      this.#capacityScheduler.unregisterApplication(applicationIdKey(application.applicationId));
      isKillCompleted = application.unmanagedApplication;
    }
    return new ProtobufWriter().writeBool(1, isKillCompleted).toBuffer();
  }

  private async getUserGroupsForAcl(user: string): Promise<readonly string[]> {
    if (!this.#configuration.getBoolean('yarn.acl.enable', false)) return [];
    try {
      return await this.#groups.getGroups(user);
    } catch {
      return [];
    }
  }

  private registerNodeManager(request: Uint8Array): Buffer {
    const registration = decodeNodeRegistration(request);
    const { nodeId, httpPort } = registration;
    const reportedResource = registration.resource;
    if (reportedResource.memory < 0n || reportedResource.virtualCores < 0) {
      throw new IOException(`NodeManager ${nodeId.host}:${nodeId.port} reported a negative resource capability`);
    }
    const configuredResourceNames = new Set(getYarnResourceTypes(this.#maximumCapability));
    const reportedResourceNames = new Set<string>();
    for (const information of reportedResource.resourceValueMap ?? []) {
      if (information.name.trim().length === 0 || reportedResourceNames.has(information.name)) {
        throw new IOException(`NodeManager ${nodeId.host}:${nodeId.port} reported an empty or duplicate resource type name`);
      }
      if (information.value < 0n) {
        throw new IOException(`NodeManager ${nodeId.host}:${nodeId.port} reported a negative ${information.name} resource capability`);
      }
      if (information.name === 'memory-mb' && information.value !== reportedResource.memory) {
        throw new IOException(`NodeManager ${nodeId.host}:${nodeId.port} reported inconsistent memory-mb resource values`);
      }
      if (information.name === 'vcores' && information.value !== BigInt(reportedResource.virtualCores)) {
        throw new IOException(`NodeManager ${nodeId.host}:${nodeId.port} reported inconsistent vcores resource values`);
      }
      reportedResourceNames.add(information.name);
    }
    const unknownResource = (reportedResource.resourceValueMap ?? []).find((information) =>
      !configuredResourceNames.has(information.name));
    if (unknownResource !== undefined) {
      throw new IOException(`NodeManager ${nodeId.host}:${nodeId.port} reported unconfigured resource type ${unknownResource.name}`);
    }
    const resource = createYarnResource(
      new Map(getYarnResourceTypes(this.#maximumCapability, reportedResource)
        .map((name) => [name, getYarnResourceValue(reportedResource, name)])),
      this.#maximumCapability,
      reportedResource,
    );
    const missingMinimum = getYarnCountableResourceTypes(this.#minimumCapability, resource)
      .find((name) => getYarnResourceValue(resource, name) < getYarnResourceValue(this.#minimumCapability, name));
    if (missingMinimum !== undefined) {
      const coreOrMemory = missingMinimum === 'memory-mb' || missingMinimum === 'vcores';
      const diagnosticsMessage = `NodeManager from ${nodeId.host} doesn't satisfy minimum allocations; `
        + (coreOrMemory
          ? `node capabilities are ${resource.memory}mb and ${resource.virtualCores} vcores, minimums are `
            + `${this.#minimumCapability.memory}mb and ${this.#minimumCapability.virtualCores} vcores`
          : `node capability for ${missingMinimum} is ${getYarnResourceValue(resource, missingMinimum)}, `
            + `minimum is ${getYarnResourceValue(this.#minimumCapability, missingMinimum)}`);
      return encodeNodeRegistrationResponse({ action: YarnNodeAction.SHUTDOWN, diagnosticsMessage });
    }

    let areNodeLabelsAcceptedByRM = false;
    let nodeLabelDiagnostics: string | undefined;
    if (this.#nodeLabelManager.enabled
      && this.#nodeLabelManager.configurationType === 'distributed'
      && registration.nodeLabels !== undefined) {
      try {
        this.#nodeLabelManager.setNodeLabelsFromNodeManager(nodeId, registration.nodeLabels);
        areNodeLabelsAcceptedByRM = true;
      } catch (error) {
        nodeLabelDiagnostics = error instanceof Error ? error.message : String(error);
      }
    }

    const now = this.#clock();
    toTimestamp(now);
    const rackName = this.#nodeRackResolver(nodeId).trim();
    if (rackName.length === 0) throw new IOException(`NodeManager ${nodeId.host}:${nodeId.port} has no rack name`);
    const nodeAttributes = new Map(Object.entries(this.#nodeAttributesResolver(nodeId)));
    const node: StoredNodeManager = {
      nodeId,
      httpPort,
      memory: resource.memory,
      virtualCores: resource.virtualCores,
      resources: resource,
      rackName,
      nodeAttributes,
      nodeLabel: this.#nodeLabelManager.getNodeLabel(nodeId),
      lastHeartbeatAt: now,
      lastResponseId: 0,
      lastHeartbeatResponse: encodeNodeHeartbeatResponse({
        action: YarnNodeAction.NORMAL,
        responseId: 0,
        nextHeartbeatIntervalMs: this.#nodeHeartbeatIntervalMs,
      }),
      containersToCleanup: new Map(),
      reservation: undefined,
      state: registration.healthy === false ? YarnNodeState.UNHEALTHY : YarnNodeState.RUNNING,
      healthReport: '',
      containersUtilization: registration.nodeStatus?.containersUtilization,
      nodeUtilization: registration.nodeStatus?.nodeUtilization,
    };
    const nodeKey = nodeIdKey(nodeId);
    const reportedContainerStatuses = registration.nodeStatus?.containersStatuses ?? [];
    const preservedContainerKeys = new Set<string>();
    for (const encodedStatus of reportedContainerStatuses) {
      const status = decodeContainerStatus(encodedStatus);
      const key = containerIdKey(status.containerId);
      if (this.#containers.get(key)?.nodeKey === nodeKey) preservedContainerKeys.add(key);
    }
    this.releaseNodeContainers(nodeKey, 'NodeManager re-registered', preservedContainerKeys);
    this.#nodeManagers.set(nodeKey, node);
    this.processNodeContainerStatuses(nodeKey, reportedContainerStatuses);
    if (this.#nodeLabelManager.enabled
      && this.#nodeLabelsProviderStarted
      && this.#nodeLabelManager.configurationType === 'delegated-centralized') {
      this.#newlyRegisteredNodeLabels.set(nodeKey, ++this.#nextNodeRegistrationGeneration);
    }
    return encodeNodeRegistrationResponse({
      action: YarnNodeAction.NORMAL,
      rmIdentifier: this.#clusterTimestamp,
      rmVersion: YARN_PROTOCOL_VERSION,
      containerTokenMasterKey: this.#containerTokenMasterKey,
      nmTokenMasterKey: this.#nmTokenMasterKey,
      ...(registration.nodeLabels === undefined ? {} : { areNodeLabelsAcceptedByRM }),
      ...(nodeLabelDiagnostics === undefined ? {} : { diagnosticsMessage: nodeLabelDiagnostics }),
    });
  }

  private async nodeHeartbeat(request: Uint8Array): Promise<Buffer> {
    const status = decodeNodeHeartbeat(request);
    const key = nodeIdKey(status.nodeId);
    const node = this.#nodeManagers.get(key);
    if (node === undefined) {
      return encodeNodeHeartbeatResponse({
        action: YarnNodeAction.RESYNC,
        diagnosticsMessage: `Node not found; registering again: ${status.nodeId.host}:${status.nodeId.port}`,
      });
    }
    const now = this.#clock();
    toTimestamp(now);
    if (BigInt(now) - BigInt(node.lastHeartbeatAt) >= this.#nodeLivenessExpiryMs) {
      node.state = YarnNodeState.LOST;
      this.#newlyRegisteredNodeLabels.delete(key);
      this.releaseNodeContainers(key, 'NodeManager heartbeat expired');
    }
    if (node.state === YarnNodeState.LOST || node.state === YarnNodeState.SHUTDOWN) {
      return encodeNodeHeartbeatResponse({
        action: YarnNodeAction.RESYNC,
        diagnosticsMessage: `Node ${status.nodeId.host}:${status.nodeId.port} must register again`,
      });
    }
    node.lastHeartbeatAt = now;
    if (nextNodeResponseId(status.responseId) === node.lastResponseId) {
      return Buffer.from(node.lastHeartbeatResponse);
    }
    if (status.responseId !== node.lastResponseId) {
      return encodeNodeHeartbeatResponse({
        action: YarnNodeAction.RESYNC,
        diagnosticsMessage: `Node heartbeat response ID mismatch: ResourceManager ${node.lastResponseId}, NodeManager ${status.responseId}`,
      });
    }

    let areNodeLabelsAcceptedByRM = false;
    let nodeLabelDiagnostics: string | undefined;
    if (this.#nodeLabelManager.enabled
      && this.#nodeLabelManager.configurationType === 'distributed'
      && status.nodeLabels !== undefined) {
      try {
        this.#nodeLabelManager.setNodeLabelsFromNodeManager(status.nodeId, status.nodeLabels);
        areNodeLabelsAcceptedByRM = true;
        node.nodeLabel = this.#nodeLabelManager.getNodeLabel(status.nodeId);
      } catch (error) {
        nodeLabelDiagnostics = error instanceof Error ? error.message : String(error);
      }
    }

    node.state = status.healthy ? YarnNodeState.RUNNING : YarnNodeState.UNHEALTHY;
    node.healthReport = status.healthReport ?? '';
    if (status.containersUtilization !== undefined) {
      node.containersUtilization = status.containersUtilization;
    }
    if (status.nodeUtilization !== undefined) node.nodeUtilization = status.nodeUtilization;
    this.processNodeContainerStatuses(key, status.containersStatuses ?? []);
    if (node.state === YarnNodeState.RUNNING && node.containersToCleanup.size === 0) {
      await this.scheduleNode(node);
    }
    const response = encodeNodeHeartbeatResponse({
      action: YarnNodeAction.NORMAL,
      responseId: nextNodeResponseId(node.lastResponseId),
      containersToCleanup: [...node.containersToCleanup.values()],
      nextHeartbeatIntervalMs: this.#nodeHeartbeatIntervalMs,
      ...(nodeLabelDiagnostics === undefined ? {} : { diagnosticsMessage: nodeLabelDiagnostics }),
      ...(status.lastKnownContainerTokenMasterKey?.keyId === this.#containerTokenMasterKey.keyId
        ? {}
        : { containerTokenMasterKey: this.#containerTokenMasterKey }),
      ...(status.lastKnownNmTokenMasterKey?.keyId === this.#nmTokenMasterKey.keyId
        ? {}
        : { nmTokenMasterKey: this.#nmTokenMasterKey }),
      ...(status.nodeLabels === undefined ? {} : { areNodeLabelsAcceptedByRM }),
    });
    node.containersToCleanup.clear();
    const responseId = nextNodeResponseId(node.lastResponseId);
    node.lastResponseId = responseId;
    node.lastHeartbeatResponse = response;
    return response;
  }

  private unRegisterNodeManager(request: Uint8Array): Buffer {
    const nodeId = decodeNodeIdRequest(request);
    const key = nodeIdKey(nodeId);
    this.releaseNodeContainers(key, 'NodeManager unregistered');
    this.#nodeManagers.delete(key);
    this.#newlyRegisteredNodeLabels.delete(key);
    return Buffer.alloc(0);
  }

  private registerApplicationMaster(request: Uint8Array, authenticatedUser: string | undefined): Buffer {
    const attempt = this.requireApplicationAttempt(authenticatedUser);
    attempt.lastHeartbeatAt = toTimestamp(this.#clock());
    const application = attempt.application;
    if (isFinalState(application.state)) {
      throw new YarnInvalidApplicationMasterRequestError(
        `Application ${formatApplicationId(application.applicationId)} is already in a final state`,
      );
    }
    if (attempt.registered) {
      throw new YarnInvalidApplicationMasterRequestError(
        `Application Master is already registered : ${formatApplicationId(application.applicationId)}`,
      );
    }

    const registration = decodeRegisterApplicationMasterRequest(request);
    const placementConstraintMappings = new Map<string, YarnPlacementConstraint>();
    for (const entry of registration.placementConstraints ?? []) {
      try {
        validateYarnPlacementConstraintMapEntry(entry);
        if (entry.placementConstraint !== undefined) {
          if (this.#placementConstraintHandler === 'scheduler'
            && !supportsYarnSchedulerPlacementConstraint(entry.placementConstraint)) {
            throw new RangeError('The scheduler placement handler supports node anti-affinity constraints');
          }
          placementConstraintMappings.set(placementConstraintSourceKey(entry.allocationTags), entry.placementConstraint);
        }
      } catch (error) {
        throw new YarnInvalidResourceRequestError(error instanceof Error ? error.message : String(error));
      }
    }
    const launchTime = toTimestamp(this.#clock());
    application.amHost = registration.host ?? defaultApplicationHost;
    application.amRpcPort = registration.rpcPort ?? -1;
    application.trackingUrl = registration.trackingUrl ?? defaultApplicationHost;
    if (application.launchTime === 0n) application.launchTime = launchTime;
    application.state = YarnApplicationState.RUNNING;
    attempt.registered = true;
    for (const [sourceTags, constraint] of placementConstraintMappings) {
      attempt.placementConstraintMappings.set(sourceTags, constraint);
    }
    attempt.responseId = 0;
    attempt.lastAllocateResponse = encodeAllocateResponse(createEmptyAllocateResponse(0));

    const transferredContainers = [...this.#containers.values()]
      .filter((container) => container.attempt === attempt
        && !container.applicationMaster
        && !sameApplicationAttemptId(container.containerId.applicationAttemptId, attempt.attemptId));
    const transferredNodeTokens = new Map<string, Buffer>();
    for (const container of transferredContainers) {
      const token = this.createNMTokenForContainer(attempt, container);
      if (token !== undefined) transferredNodeTokens.set(container.nodeKey, token);
    }

    return encodeRegisterApplicationMasterResponse({
      maximumCapability: this.#maximumCapability,
      applicationAcls: [],
      containersFromPreviousAttempts: transferredContainers.map((container) => container.protocolRecord),
      queue: application.queue,
      nmTokensFromPreviousAttempts: [...transferredNodeTokens.values()],
      schedulerResourceTypes: [],
      resourceTypes: [],
    });
  }

  private allocate(request: Uint8Array, authenticatedUser: string | undefined): Buffer {
    const attempt = this.requireApplicationAttempt(authenticatedUser);
    attempt.lastHeartbeatAt = toTimestamp(this.#clock());
    const allocationRequest = decodeAllocateRequest(request);
    if (!attempt.registered) {
      throw new YarnApplicationMasterNotRegisteredError(
        `AM is not registered for known application attempt: ${formatApplicationAttemptId(attempt.attemptId)}. AM should re-register.`,
      );
    }
    if (nextApplicationMasterResponseId(allocationRequest.responseId) === attempt.responseId) {
      return Buffer.from(attempt.lastAllocateResponse);
    }
    if (allocationRequest.responseId !== attempt.responseId) {
      throw new YarnInvalidApplicationMasterRequestError(
        `Invalid responseId in AllocateRequest from application attempt: ${formatApplicationAttemptId(attempt.attemptId)} `
          + `expect responseId to be ${attempt.responseId} but get ${allocationRequest.responseId}`,
      );
    }
    const schedulingRequests = allocationRequest.schedulingRequests ?? [];
    const asks = allocationRequest.asks ?? [];
    if (asks.length > 0 && schedulingRequests.length > 0) {
      throw new YarnInvalidApplicationMasterRequestError(
        'AllocateRequest must contain ResourceRequests or SchedulingRequests, not both',
      );
    }
    if (schedulingRequests.length > 0) {
      if (this.#placementConstraintHandler === 'disabled') {
        throw new YarnPlacementConstraintHandlerError(
          `SchedulingRequests are disabled because ${placementConstraintsHandlerKey} is set to disabled`,
        );
      }
    }

    const progress = allocationRequest.progress ?? 0;
    attempt.application.progress = Number.isNaN(progress) || progress === Number.NEGATIVE_INFINITY || progress < 0
      ? 0
      : progress === Number.POSITIVE_INFINITY || progress > 1
        ? 1
        : progress;
    if (allocationRequest.trackingUrl !== undefined) {
      attempt.application.trackingUrl = allocationRequest.trackingUrl;
    }
    for (const encodedRequest of asks) {
      this.updateResourceRequest(attempt, decodeResourceRequest(encodedRequest));
    }
    for (const encodedRequest of schedulingRequests) {
      this.updateSchedulingRequest(attempt, decodeSchedulingRequest(encodedRequest));
    }
    if (allocationRequest.blacklistRequest !== undefined) {
      this.updateBlacklist(attempt, decodeResourceBlacklistRequest(allocationRequest.blacklistRequest));
    }
    for (const encodedContainerId of allocationRequest.releases ?? []) {
      this.releaseApplicationContainer(attempt, decodeContainerId(encodedContainerId));
    }

    this.refreshNodeLiveness();
    if (this.#placementConstraintHandler === 'placement-processor') {
      this.processPlacementProcessorSchedulingRequests(attempt);
    }
    const responseId = nextApplicationMasterResponseId(attempt.responseId);
    const response = encodeAllocateResponse({
      ...createEmptyAllocateResponse(responseId),
      allocatedContainers: [...attempt.newlyAllocatedContainers],
      completedContainerStatuses: [...attempt.completedContainerStatuses],
      rejectedSchedulingRequests: [...attempt.newlyRejectedSchedulingRequests],
      nmTokens: [...attempt.newlyAllocatedNmTokens],
      limit: this.getAvailableNodeResource(),
      numClusterNodes: this.getSchedulerNodeCount(),
    });
    attempt.responseId = responseId;
    attempt.lastAllocateResponse = response;
    attempt.newlyAllocatedContainers.length = 0;
    attempt.newlyAllocatedNmTokens.length = 0;
    attempt.completedContainerStatuses.length = 0;
    attempt.newlyRejectedSchedulingRequests.length = 0;
    return Buffer.from(response);
  }

  private finishApplicationMaster(request: Uint8Array, authenticatedUser: string | undefined): Buffer {
    const attempt = this.requireApplicationAttempt(authenticatedUser);
    attempt.lastHeartbeatAt = toTimestamp(this.#clock());
    const application = attempt.application;
    if (isFinalState(application.state)) {
      return encodeFinishApplicationMasterResponse({ isUnregistered: true });
    }
    if (!attempt.registered) {
      throw new YarnApplicationMasterNotRegisteredError(
        `Application Master is trying to unregister before registering for: ${formatApplicationId(application.applicationId)}`,
      );
    }

    const finish = decodeFinishApplicationMasterRequest(request);
    const finalStatus = finish.finalStatus ?? YarnFinalApplicationStatus.UNDEFINED;
    if (!isYarnFinalApplicationStatus(finalStatus)) {
      throw new YarnIllegalArgumentError(`Invalid final application status: ${finalStatus}`);
    }
    if (finish.diagnostics !== undefined) application.diagnostics = finish.diagnostics;
    if (finish.trackingUrl !== undefined) application.trackingUrl = finish.trackingUrl;
    application.finalStatus = finalStatus;
    application.progress = 1;
    application.finishTime = toTimestamp(this.#clock());
    application.state = applicationStateForFinalStatus(finalStatus);
    attempt.finished = true;
    this.#activeAmrmTokenAttempts.delete(formatApplicationAttemptId(attempt.attemptId));
    this.releaseAttemptContainers(attempt, 'Application completed');
    this.#capacityScheduler.unregisterApplication(applicationIdKey(application.applicationId));
    return encodeFinishApplicationMasterResponse({ isUnregistered: application.unmanagedApplication });
  }

  private requireApplicationAttempt(authenticatedUser: string | undefined): StoredApplicationAttempt {
    const identity = requireAttemptIdentity(authenticatedUser);
    const attemptId = parseApplicationAttemptId(identity);
    const attempt = this.#applicationAttempts.get(formatApplicationAttemptId(attemptId));
    if (attempt === undefined) throw new YarnApplicationAttemptNotFoundError(attemptId);
    return attempt;
  }

  private createApplicationMasterToken(attempt: StoredApplicationAttempt) {
    this.#activeAmrmTokenAttempts.add(formatApplicationAttemptId(attempt.attemptId));
    return createYarnAMRMToken(
      attempt.attemptId,
      this.#amrmTokenKeyId,
      this.#amrmTokenMasterKey,
    );
  }

  private resolveApplicationMasterToken(identifierBytes: Buffer) {
    let identifier: ReturnType<typeof decodeYarnAMRMTokenIdentifier>;
    try {
      identifier = decodeYarnAMRMTokenIdentifier(identifierBytes);
    } catch {
      return undefined;
    }
    if (identifier.keyId !== this.#amrmTokenKeyId) return undefined;
    const attemptKey = formatApplicationAttemptId(identifier.applicationAttemptId);
    const attempt = this.#applicationAttempts.get(attemptKey);
    if (!this.#activeAmrmTokenAttempts.has(attemptKey)
      || attempt === undefined
      || attempt.finished
      || isFinalState(attempt.application.state)) return undefined;
    const canonicalIdentifier = encodeYarnAMRMTokenIdentifier(identifier);
    return {
      password: createYarnAMRMTokenPassword(canonicalIdentifier, this.#amrmTokenMasterKey),
      effectiveUser: attemptKey,
    };
  }

  private getAvailableNodeResource(): YarnResource {
    return sumYarnResources([...this.#nodeManagers.values()]
      .filter((node) => node.state === YarnNodeState.RUNNING)
      .map((node) => this.getNodeAvailableResource(node)));
  }

  private updateResourceRequest(attempt: StoredApplicationAttempt, request: YarnResourceRequest): void {
    if (!Number.isSafeInteger(request.priority)) {
      throw new YarnInvalidResourceRequestError(`Invalid resource request priority: ${request.priority}`);
    }
    if (request.resourceName.length === 0) {
      throw new YarnInvalidResourceRequestError('ResourceRequestProto is missing resource_name');
    }
    if (!Number.isSafeInteger(request.numContainers) || request.numContainers < 0) {
      throw new YarnInvalidResourceRequestError(`Invalid requested container count: ${request.numContainers}`);
    }
    if (request.nodeLabelExpression !== undefined) {
      this.validateNodeLabelExpression(request.nodeLabelExpression.trim(), attempt.application.queue, 'resource request');
    }
    const capability = this.normalizeRequestCapability(request.capability);
    const normalizedRequest: YarnResourceRequest = {
      ...request,
      capability,
      ...(request.nodeLabelExpression === undefined ? {} : { nodeLabelExpression: request.nodeLabelExpression.trim() }),
    };
    attempt.resourceRequests.set(resourceRequestKey(request.priority, request.resourceName), normalizedRequest);
  }

  private updateSchedulingRequest(attempt: StoredApplicationAttempt, request: YarnSchedulingRequest): void {
    const priority = request.priority;
    const sizing = request.resourceSizing;
    if (priority === undefined || !Number.isSafeInteger(priority)) {
      throw new YarnInvalidResourceRequestError(`Invalid SchedulingRequest priority: ${priority}`);
    }
    if (request.allocationRequestId < 0n) {
      throw new YarnInvalidResourceRequestError(
        `Invalid SchedulingRequest allocation request ID: ${request.allocationRequestId}`,
      );
    }
    if (sizing?.numAllocations === undefined || !Number.isSafeInteger(sizing.numAllocations)
      || sizing.numAllocations < 0 || sizing.resources === undefined) {
      throw new YarnInvalidResourceRequestError(
        'SchedulingRequest resource sizing must include a non-negative allocation count and resources',
      );
    }
    const executionType = request.executionType ?? {
      executionType: YarnExecutionType.GUARANTEED,
      enforceExecutionType: false,
    };
    if (executionType.executionType !== YarnExecutionType.GUARANTEED) {
      throw new YarnInvalidResourceRequestError(
        `The CapacityScheduler does not support ${YarnExecutionType[executionType.executionType]} SchedulingRequests`,
      );
    }
    const allocationTags = [...new Set(request.allocationTags)].sort();
    const normalizedRequest: YarnSchedulingRequest = {
      allocationRequestId: request.allocationRequestId,
      priority,
      executionType,
      allocationTags,
      resourceSizing: {
        numAllocations: sizing.numAllocations,
        resources: this.normalizeRequestCapability(sizing.resources),
      },
      ...(request.placementConstraint === undefined ? {} : { placementConstraint: request.placementConstraint }),
    };
    if (normalizedRequest.placementConstraint !== undefined) {
      try {
        validateYarnPlacementConstraint(normalizedRequest.placementConstraint);
      } catch (error) {
        throw new YarnInvalidResourceRequestError(error instanceof Error ? error.message : String(error));
      }
      if (this.#placementConstraintHandler === 'scheduler'
        && !supportsYarnSchedulerPlacementConstraint(normalizedRequest.placementConstraint)) {
        throw new YarnInvalidResourceRequestError(
          'The scheduler placement handler supports node anti-affinity constraints',
        );
      }
    }

    const key = schedulingRequestKey(priority, request.allocationRequestId);
    const existing = attempt.schedulingRequests.get(key);
    if (existing !== undefined
      && !sameSchedulingRequestShape(existing.request, normalizedRequest)) {
      throw new YarnInvalidResourceRequestError(
        'A SchedulingRequest may only change numAllocations for an existing priority and allocation request ID',
      );
    }
    if (sizing.numAllocations === 0) {
      attempt.schedulingRequests.delete(key);
      return;
    }
    if (existing === undefined) {
      attempt.schedulingRequests.set(key, {
        request: normalizedRequest,
        submittedAtMs: toTimestamp(this.#clock()),
        schedulingOpportunities: 0n,
        retryCount: 0,
        failureReason: undefined,
        failedNodeKeys: new Set(),
      });
    } else {
      const allocationCountChanged = existing.request.resourceSizing?.numAllocations
        !== normalizedRequest.resourceSizing?.numAllocations;
      existing.request = normalizedRequest;
      if (allocationCountChanged) {
        existing.retryCount = 0;
        existing.failureReason = undefined;
        existing.failedNodeKeys.clear();
      }
    }
  }

  private processPlacementProcessorSchedulingRequests(attempt: StoredApplicationAttempt): void {
    const requests = [...attempt.schedulingRequests.entries()]
      .filter(([, stored]) => (stored.request.resourceSizing?.numAllocations ?? 0) > 0);
    if (requests.length === 0) return;

    const originalCounts = new Map<StoredSchedulingRequest, number>();
    const remainingCounts = new Map<StoredSchedulingRequest, number>();
    for (const [, stored] of requests) {
      const count = stored.request.resourceSizing!.numAllocations!;
      originalCounts.set(stored, count);
      remainingCounts.set(stored, count);
    }

    const candidates = [...this.#nodeManagers.values()].filter((node) =>
      node.state === YarnNodeState.RUNNING
        && node.reservation === undefined
        && this.#capacityScheduler.isNodeLabelAccessible(attempt.application.queue, node.nodeLabel)
        && !isNodeBlacklisted(attempt.blacklistedLocations, node),
    );
    const availableResources = new Map(candidates.map((node) => [
      nodeIdKey(node.nodeId),
      this.getNodeAvailableResource(node),
    ]));
    const temporaryTags = this.#allocationTags.fork();
    const placements: { readonly stored: StoredSchedulingRequest; readonly node: StoredNodeManager; readonly tagKey: string }[] = [];
    const schedulerFailures = new Set<StoredSchedulingRequest>();

    if (this.#placementAlgorithm === undefined) {
      for (let placementPass = 0; placementPass < 2; placementPass++) {
        let lastSatisfiedNodeKey: string | undefined;
        const pendingRequests = requests.filter(([, stored]) => (remainingCounts.get(stored) ?? 0) > 0);
        const orderedRequests = this.#placementConstraintAlgorithmIterator === 'POPULAR_TAGS'
          ? orderSchedulingRequestsByTagPopularity(pendingRequests)
          : pendingRequests;
        for (const [, stored] of orderedRequests) {
          let remaining = remainingCounts.get(stored) ?? 0;
          if (remaining <= 0 || candidates.length === 0) continue;
          const lastIndex = lastSatisfiedNodeKey === undefined
            ? -1
            : candidates.findIndex((node) => nodeIdKey(node.nodeId) === lastSatisfiedNodeKey);
          const firstIndex = lastIndex < 0 ? 0 : lastIndex;
          const constraint = this.getSchedulingRequestConstraint(attempt, stored.request);
          const resource = stored.request.resourceSizing!.resources!;
          for (let offset = 0; offset < candidates.length && remaining > 0; offset++) {
            const node = candidates[(firstIndex + offset) % candidates.length]!;
            if (stored.failedNodeKeys.has(nodeIdKey(node.nodeId))) continue;
            stored.schedulingOpportunities++;
            const nodeKey = nodeIdKey(node.nodeId);
            const available = availableResources.get(nodeKey)!;
            if (!this.#resourceCalculator.fitsIn(resource, available)) continue;
            if (constraint !== undefined && !yarnPlacementConstraintMatches(
              constraint,
              this.getPlacementConstraintEvaluationContext(attempt, node, stored, temporaryTags),
            )) continue;
            if (!this.canPlanSchedulingRequestWithinQueueLimits(attempt, resource, node.nodeLabel, placements)) {
              schedulerFailures.add(stored);
              continue;
            }

            const tagKey = `placement-plan:${formatApplicationAttemptId(attempt.attemptId)}:${placements.length}`;
            temporaryTags.add(
              tagKey,
              formatApplicationId(attempt.application.applicationId),
              nodeIdKey(node.nodeId),
              node.rackName,
              stored.request.allocationTags,
            );
            availableResources.set(nodeKey, subtractNonNegativeYarnResources(available, resource));
            placements.push({ stored, node, tagKey });
            remaining--;
            remainingCounts.set(stored, remaining);
            lastSatisfiedNodeKey = nodeIdKey(node.nodeId);
          }
        }

        const validPlacements: typeof placements = [];
        for (const placement of placements) {
          temporaryTags.remove(placement.tagKey);
          const constraint = this.getSchedulingRequestConstraint(attempt, placement.stored.request);
          if (constraint === undefined || yarnPlacementConstraintMatches(
            constraint,
            this.getPlacementConstraintEvaluationContext(attempt, placement.node, placement.stored, temporaryTags),
          )) {
            temporaryTags.add(
              placement.tagKey,
              formatApplicationId(attempt.application.applicationId),
              nodeIdKey(placement.node.nodeId),
              placement.node.rackName,
              placement.stored.request.allocationTags,
            );
            validPlacements.push(placement);
            continue;
          }

          const resource = placement.stored.request.resourceSizing!.resources!;
          const nodeKey = nodeIdKey(placement.node.nodeId);
          const available = availableResources.get(nodeKey)!;
          availableResources.set(nodeKey, addYarnResources(available, resource));
          remainingCounts.set(placement.stored, (remainingCounts.get(placement.stored) ?? 0) + 1);
        }
        placements.splice(0, placements.length, ...validPlacements);
        if ([...remainingCounts.values()].every((count) => count === 0)) break;
      }
    } else {
      this.planWithCustomPlacementAlgorithm(
        attempt,
        requests,
        candidates,
        originalCounts,
        remainingCounts,
        placements,
        schedulerFailures,
      );
    }

    const allocatedCounts = new Map<StoredSchedulingRequest, number>();
    for (const placement of placements) {
      const stored = placement.stored;
      const request = stored.request;
      const resource = request.resourceSizing!.resources!;
      const available = this.getNodeAvailableResource(placement.node);
      if (placement.node.state !== YarnNodeState.RUNNING
        || !this.#capacityScheduler.isNodeLabelAccessible(attempt.application.queue, placement.node.nodeLabel)
        || !this.#resourceCalculator.fitsIn(resource, available)
        || !this.canAllocateWithinQueueLimits(attempt, resource, placement.node.nodeLabel)) {
        schedulerFailures.add(stored);
        stored.failedNodeKeys.add(nodeIdKey(placement.node.nodeId));
        continue;
      }

      const resourceRequest: YarnResourceRequest = {
        priority: request.priority!,
        resourceName: '*',
        capability: resource,
        numContainers: 1,
        relaxLocality: true,
        allocationRequestId: request.allocationRequestId,
      };
      this.allocateContainer(
        attempt,
        placement.node,
        { request: resourceRequest, requestKeys: [] },
        request.allocationTags,
        request.executionType?.executionType,
      );
      allocatedCounts.set(stored, (allocatedCounts.get(stored) ?? 0) + 1);
    }

    for (const [key, stored] of requests) {
      const requestedCount = originalCounts.get(stored)!;
      const remaining = requestedCount - (allocatedCounts.get(stored) ?? 0);
      if (remaining <= 0) {
        attempt.schedulingRequests.delete(key);
        stored.retryCount = 0;
        stored.failureReason = undefined;
        stored.failedNodeKeys.clear();
        continue;
      }

      stored.request = {
        ...stored.request,
        resourceSizing: { ...stored.request.resourceSizing!, numAllocations: remaining },
      };
      stored.failureReason = schedulerFailures.has(stored)
        ? YarnSchedulingRequestRejectionReason.COULD_NOT_SCHEDULE_ON_NODE
        : YarnSchedulingRequestRejectionReason.COULD_NOT_PLACE_ON_NODE;
      stored.retryCount++;
      if (stored.retryCount >= this.#placementConstraintRetryAttempts) {
        attempt.schedulingRequests.delete(key);
        attempt.newlyRejectedSchedulingRequests.push(encodeRejectedSchedulingRequest({
          reason: stored.failureReason,
          request: stored.request,
        }));
        stored.failureReason = undefined;
        stored.failedNodeKeys.clear();
      }
    }
  }

  private planWithCustomPlacementAlgorithm(
    attempt: StoredApplicationAttempt,
    requests: readonly (readonly [string, StoredSchedulingRequest])[],
    candidates: readonly StoredNodeManager[],
    originalCounts: ReadonlyMap<StoredSchedulingRequest, number>,
    remainingCounts: Map<StoredSchedulingRequest, number>,
    placements: { readonly stored: StoredSchedulingRequest; readonly node: StoredNodeManager; readonly tagKey: string }[],
    schedulerFailures: Set<StoredSchedulingRequest>,
  ): void {
    const pendingRequests = requests.filter(([, stored]) => (remainingCounts.get(stored) ?? 0) > 0);
    const orderedRequests = this.#placementConstraintAlgorithmIterator === 'POPULAR_TAGS'
      ? orderSchedulingRequestsByTagPopularity(pendingRequests)
      : pendingRequests;
    const storedByRequestId = new Map(requests);
    const nodeById = new Map(candidates.map((node) => [nodeIdKey(node.nodeId), node]));
    const algorithmRequests = orderedRequests.map(([id, stored]) => ({
      id,
      request: stored.request,
      remainingAllocations: remainingCounts.get(stored) ?? 0,
      ...(this.getSchedulingRequestConstraint(attempt, stored.request) === undefined
        ? {}
        : { placementConstraint: this.getSchedulingRequestConstraint(attempt, stored.request)! }),
      excludedNodeIds: [...stored.failedNodeKeys],
    }));
    const algorithmNodes = candidates.map((node) => ({
      id: nodeIdKey(node.nodeId),
      rackName: node.rackName,
      nodePartition: node.nodeLabel,
      nodeAttributes: Object.fromEntries(node.nodeAttributes),
      availableResource: this.getNodeAvailableResource(node),
    }));

    const canPlace = (
      requestId: string,
      nodeId: string,
      planned: readonly YarnPlacementAlgorithmPlacement[],
      countOpportunity = true,
    ): boolean => {
      const stored = storedByRequestId.get(requestId);
      const node = nodeById.get(nodeId);
      if (stored === undefined || node === undefined || stored.failedNodeKeys.has(nodeId)) return false;
      if (countOpportunity) stored.schedulingOpportunities++;

      const plannedCounts = new Map<StoredSchedulingRequest, number>();
      const internalPlanned: { readonly stored: StoredSchedulingRequest; readonly node: StoredNodeManager }[] = [];
      for (const placement of planned) {
        const plannedStored = storedByRequestId.get(placement.requestId);
        const plannedNode = nodeById.get(placement.nodeId);
        if (plannedStored === undefined || plannedNode === undefined
          || plannedStored.failedNodeKeys.has(placement.nodeId)) return false;
        const count = (plannedCounts.get(plannedStored) ?? 0) + 1;
        if (count > (originalCounts.get(plannedStored) ?? 0)) return false;
        plannedCounts.set(plannedStored, count);
        internalPlanned.push({ stored: plannedStored, node: plannedNode });
      }
      if ((plannedCounts.get(stored) ?? 0) >= (originalCounts.get(stored) ?? 0)) return false;

      const resource = stored.request.resourceSizing!.resources!;
      const available = this.getNodeAvailableResource(node);
      const projectedOnNode = sumYarnResources(internalPlanned
        .filter((placement) => nodeIdKey(placement.node.nodeId) === nodeId)
        .map((placement) => placement.stored.request.resourceSizing!.resources!));
      if (!this.#resourceCalculator.fitsIn(addYarnResources(resource, projectedOnNode), available)) return false;

      const constraint = this.getSchedulingRequestConstraint(attempt, stored.request);
      if (constraint !== undefined) {
        const temporaryTags = this.#allocationTags.fork();
        for (let index = 0; index < internalPlanned.length; index++) {
          const placement = internalPlanned[index]!;
          temporaryTags.add(
            `custom-placement-plan:${formatApplicationAttemptId(attempt.attemptId)}:${index}`,
            formatApplicationId(attempt.application.applicationId),
            nodeIdKey(placement.node.nodeId),
            placement.node.rackName,
            placement.stored.request.allocationTags,
          );
        }
        if (!yarnPlacementConstraintMatches(
          constraint,
          this.getPlacementConstraintEvaluationContext(attempt, node, stored, temporaryTags),
        )) return false;
      }
      if (!this.canPlanSchedulingRequestWithinQueueLimits(
        attempt,
        resource,
        node.nodeLabel,
        internalPlanned,
      )) {
        schedulerFailures.add(stored);
        return false;
      }
      return true;
    };

    const input: YarnPlacementAlgorithmInput = { requests: algorithmRequests, nodes: algorithmNodes, canPlace };
    const proposed = this.#placementAlgorithm!.place(input);
    const proposedCounts = new Map<StoredSchedulingRequest, number>();
    let accepted = proposed.filter((placement) => {
      const stored = storedByRequestId.get(placement.requestId);
      if (stored === undefined || !nodeById.has(placement.nodeId)) return false;
      const count = (proposedCounts.get(stored) ?? 0) + 1;
      if (count > (originalCounts.get(stored) ?? 0)) return false;
      proposedCounts.set(stored, count);
      return true;
    });

    for (let validationPass = 0; validationPass <= accepted.length; validationPass++) {
      const validated = accepted.filter((placement, index) => canPlace(
        placement.requestId,
        placement.nodeId,
        accepted.filter((_, otherIndex) => otherIndex !== index),
        false,
      ));
      if (validated.length === accepted.length) break;
      accepted = validated;
    }

    for (const placement of accepted) {
      const stored = storedByRequestId.get(placement.requestId)!;
      const node = nodeById.get(placement.nodeId)!;
      const tagKey = `custom-placement:${formatApplicationAttemptId(attempt.attemptId)}:${placements.length}`;
      placements.push({ stored, node, tagKey });
      remainingCounts.set(stored, (remainingCounts.get(stored) ?? 0) - 1);
    }
  }

  private canPlanSchedulingRequestWithinQueueLimits(
    attempt: StoredApplicationAttempt,
    requestedResource: YarnResource,
    nodeLabel: string,
    placements: readonly { readonly stored: StoredSchedulingRequest; readonly node: StoredNodeManager }[],
  ): boolean {
    const projectedResources = sumYarnResources(placements
      .filter((placement) => placement.node.nodeLabel === nodeLabel)
      .map((placement) => placement.stored.request.resourceSizing!.resources!));
    const clusterResources = sumYarnResources([...this.#nodeManagers.values()]
      .filter((node) => node.state === YarnNodeState.RUNNING && node.nodeLabel === nodeLabel)
      .map((node) => node.resources));
    if (!this.#resourceCalculator.isAnyMajorResourceAboveZero(clusterResources)) return false;

    const queuePath = attempt.application.queue;
    for (const queue of this.#capacityScheduler.ancestors(queuePath)) {
      const maximumResources = this.#capacityScheduler.getMaximumCapacityResourceForNodeLabel(
        queue.path,
        clusterResources,
        this.#minimumCapability,
        nodeLabel,
        false,
      );
      const projectedUsed = addYarnResources(
        addYarnResources(this.getQueueUsedResource(queue.path, nodeLabel), projectedResources),
        requestedResource,
      );
      if (!this.#resourceCalculator.fitsIn(projectedUsed, maximumResources)) return false;
    }

    const leafQueue = this.#capacityScheduler.ancestors(queuePath)[0];
    if (leafQueue === undefined) return false;
    const queueUsed = addYarnResources(this.getQueueUsedResource(queuePath, nodeLabel), projectedResources);
    const userLimit = this.#capacityScheduler.getUserLimitResource(
      leafQueue,
      clusterResources,
      queueUsed,
      this.getActiveQueueUserCount(queuePath, nodeLabel),
      this.#minimumCapability,
      nodeLabel,
      false,
    );
    const userUsed = addYarnResources(
      this.getQueueUserUsedResource(queuePath, attempt.application.user, nodeLabel),
      projectedResources,
    );
    return this.#resourceCalculator.fitsIn(addYarnResources(userUsed, requestedResource), userLimit);
  }

  private getRequestNodeLabel(attempt: StoredApplicationAttempt, request: YarnResourceRequest): string {
    return request.nodeLabelExpression === undefined
      ? attempt.application.nodeLabelExpression
      : request.nodeLabelExpression.trim();
  }

  private validateNodeLabelExpression(expression: string, queuePath: string, subject: string): void {
    if (expression.length === 0) return;
    if (!this.#nodeLabelManager.enabled) {
      throw new YarnInvalidResourceRequestError(
        `${subject} uses node label ${expression}, but node-label-based scheduling is disabled`,
      );
    }
    if (!this.#nodeLabelManager.hasNodeLabel(expression)) {
      throw new YarnInvalidResourceRequestError(`Unknown node label in ${subject}: ${expression}`);
    }
    if (!this.#capacityScheduler.isNodeLabelAccessible(queuePath, expression)) {
      throw new YarnInvalidResourceRequestError(
        `Queue ${queuePath} does not have access to node label ${expression}`,
      );
    }
  }

  private normalizeRequestCapability(resource: YarnResource): YarnResource {
    if (resource.memory < 0n || resource.virtualCores < 0 || !Number.isSafeInteger(resource.virtualCores)) {
      throw new YarnInvalidResourceRequestError('Container resource capability must be non-negative');
    }
    const configuredResourceNames = new Set(getYarnResourceTypes(this.#maximumCapability));
    const seenResourceNames = new Set<string>();
    for (const information of resource.resourceValueMap ?? []) {
      if (information.name.trim().length === 0 || seenResourceNames.has(information.name)) {
        throw new YarnInvalidResourceRequestError('Container resource capability has an empty or duplicate resource type name');
      }
      if (information.value < 0n) {
        throw new YarnInvalidResourceRequestError(`Container resource capability has a negative ${information.name} value`);
      }
      if (information.name === 'memory-mb' && information.value !== resource.memory) {
        throw new YarnInvalidResourceRequestError('Container resource capability has an inconsistent memory-mb value');
      }
      if (information.name === 'vcores' && information.value !== BigInt(resource.virtualCores)) {
        throw new YarnInvalidResourceRequestError('Container resource capability has an inconsistent vcores value');
      }
      if (!configuredResourceNames.has(information.name)) {
        throw new YarnInvalidResourceRequestError(`Container resource capability has unconfigured resource type ${information.name}`);
      }
      seenResourceNames.add(information.name);
    }

    const requestedResource = createYarnResource(
      new Map(getYarnResourceTypes(this.#maximumCapability, resource)
        .map((name) => [name, getYarnResourceValue(resource, name)])),
      this.#maximumCapability,
      resource,
    );
    const overMaximum = getYarnResourceTypes(this.#maximumCapability, requestedResource)
      .find((name) => getYarnResourceValue(requestedResource, name)
        > getYarnResourceValue(this.#maximumCapability, name));
    if (overMaximum !== undefined) {
      throw new YarnInvalidResourceRequestError(
        `Requested ${overMaximum} resource ${getYarnResourceValue(requestedResource, overMaximum)} exceeds the maximum allocation `
          + `${getYarnResourceValue(this.#maximumCapability, overMaximum)}`,
      );
    }
    const normalized = this.#resourceCalculator.normalize(
      requestedResource,
      this.#minimumCapability,
      this.#maximumCapability,
      this.#minimumCapability,
    );
    const normalizedValues = new Map(getYarnResourceTypes(this.#maximumCapability, normalized)
      .map((name) => [name, getYarnResourceValue(normalized, name)]));
    normalizedValues.set('memory-mb', normalizeResourceDimension(
      getYarnResourceValue(requestedResource, 'memory-mb'),
      this.#minimumCapability.memory,
      this.#maximumCapability.memory,
    ));
    normalizedValues.set('vcores', normalizeResourceDimension(
      BigInt(resource.virtualCores),
      BigInt(this.#minimumCapability.virtualCores),
      BigInt(this.#maximumCapability.virtualCores),
    ));
    return createYarnResource(normalizedValues, this.#maximumCapability, requestedResource, normalized);
  }

  private updateBlacklist(
    attempt: StoredApplicationAttempt,
    blacklist: { readonly additions: readonly string[]; readonly removals: readonly string[] },
  ): void {
    for (const location of blacklist.additions) attempt.blacklistedLocations.add(location);
    for (const location of blacklist.removals) attempt.blacklistedLocations.delete(location);
  }

  private releaseApplicationContainer(attempt: StoredApplicationAttempt, containerId: YarnContainerId): void {
    const isPreviousAttempt = attempt.application.keepContainersAcrossApplicationAttempts
      && applicationIdKey(attempt.application.applicationId)
        === applicationIdKey(containerId.applicationAttemptId.applicationId)
      && containerId.applicationAttemptId.attemptId < attempt.attemptId.attemptId;
    if (!sameApplicationAttemptId(attempt.attemptId, containerId.applicationAttemptId) && !isPreviousAttempt) {
      throw new YarnInvalidContainerReleaseError(
        `Cannot release container ${containerIdKey(containerId)} because it does not belong to application attempt `
          + formatApplicationAttemptId(attempt.attemptId),
      );
    }
    const container = this.#containers.get(containerIdKey(containerId));
    if (container === undefined) return;
    if (container.attempt !== attempt) {
      throw new YarnInvalidContainerReleaseError(
        `Cannot release container ${containerIdKey(containerId)} because it is not active for application attempt `
          + formatApplicationAttemptId(attempt.attemptId),
      );
    }
    const status = encodeContainerStatus({
      containerId,
      state: YarnContainerState.COMPLETE,
      diagnostics: 'Container released by application',
      exitStatus: -100,
      capability: container.resource,
    });
    this.completeContainer(container, status, true);
  }

  private processNodeContainerStatuses(nodeKey: string, encodedStatuses: readonly Uint8Array[]): void {
    const node = this.#nodeManagers.get(nodeKey);
    for (const encodedStatus of encodedStatuses) {
      const status = decodeContainerStatus(encodedStatus);
      const key = containerIdKey(status.containerId);
      const container = this.#containers.get(key);
      if (container === undefined || container.nodeKey !== nodeKey) {
        if (status.state === YarnContainerState.RUNNING) node?.containersToCleanup.set(key, status.containerId);
        continue;
      }
      if (status.state === YarnContainerState.RUNNING) {
        node?.containersToCleanup.delete(key);
        container.state = YarnContainerState.RUNNING;
      } else if (status.state === YarnContainerState.COMPLETE) {
        node?.containersToCleanup.delete(key);
        this.completeContainer(container, Buffer.from(encodedStatus));
      }
    }
  }

  private completeContainer(container: StoredContainer, encodedStatus: Buffer, scheduleCleanup = false): void {
    const key = containerIdKey(container.containerId);
    if (!this.#containers.delete(key)) return;
    this.#allocationTags.remove(key);
    if (scheduleCleanup) {
      this.#nodeManagers.get(container.nodeKey)?.containersToCleanup.set(key, container.containerId);
    }
    if (!isFinalState(container.attempt.application.state)) {
      container.attempt.completedContainerStatuses.push(Buffer.from(encodedStatus));
      if (container.applicationMaster && !container.attempt.finished) {
        const status = decodeContainerStatus(encodedStatus);
        const diagnostics = status.diagnostics?.trim()
          || `ApplicationMaster container ${containerIdKey(container.containerId)} completed with exit status `
            + `${status.exitStatus ?? 'unknown'}`;
        this.failApplicationMasterAttempt(container.attempt, diagnostics, status.exitStatus);
      }
    }
  }

  private failApplicationMasterAttempt(
    attempt: StoredApplicationAttempt,
    diagnostics: string,
    exitStatus?: number,
  ): void {
    const application = attempt.application;
    if (isFinalState(application.state) || attempt.finished) return;
    const finishedAt = toTimestamp(this.#clock());
    const countsTowardAttemptLimit = exitStatus === undefined
      || !uncountedApplicationMasterFailureExitStatuses.has(exitStatus);
    attempt.finished = true;
    attempt.finishedAt = finishedAt;
    attempt.countsTowardAttemptLimit = countsTowardAttemptLimit;
    this.#activeAmrmTokenAttempts.delete(formatApplicationAttemptId(attempt.attemptId));

    const attemptFailureCutoff = application.attemptFailuresValidityInterval > 0n
      ? finishedAt - application.attemptFailuresValidityInterval
      : undefined;
    const countedFailures = [...this.#applicationAttempts.values()].filter((candidate) =>
      candidate.application === application
      && candidate.countsTowardAttemptLimit
      && candidate.finishedAt !== undefined
      && (attemptFailureCutoff === undefined || candidate.finishedAt >= attemptFailureCutoff),
    ).length;
    const canRetry = !application.unmanagedApplication
      && application.maximumAttempts > 1
      && countedFailures < application.maximumAttempts;

    if (canRetry) {
      const nextAttemptId = {
        applicationId: application.applicationId,
        attemptId: application.currentApplicationAttemptId.attemptId + 1,
      };
      application.currentApplicationAttemptId = nextAttemptId;
      application.applicationMasterContainerId = undefined;
      application.amHost = defaultApplicationHost;
      application.amRpcPort = -1;
      application.trackingUrl = defaultApplicationHost;
      application.progress = 0;
      application.diagnostics = '';
      application.state = YarnApplicationState.ACCEPTED;
      application.finalStatus = YarnFinalApplicationStatus.UNDEFINED;
      application.finishTime = 0n;
      const nextAttempt = this.createApplicationAttempt(application, nextAttemptId);
      if (application.keepContainersAcrossApplicationAttempts) {
        this.transferContainersToNextAttempt(attempt, nextAttempt);
      }
    } else {
      application.diagnostics = diagnostics;
      application.state = YarnApplicationState.FAILED;
      application.finalStatus = YarnFinalApplicationStatus.FAILED;
      application.finishTime = finishedAt;
    }
    this.releaseAttemptContainers(attempt, diagnostics);
    if (isFinalState(application.state)) {
      this.#capacityScheduler.unregisterApplication(applicationIdKey(application.applicationId));
    }
  }

  private releaseAttemptContainers(attempt: StoredApplicationAttempt, diagnostics: string): void {
    for (const node of this.#nodeManagers.values()) {
      if (node.reservation?.attempt === attempt) this.clearNodeReservation(node);
    }
    for (const container of this.#containers.values()) {
      if (container.attempt !== attempt) continue;
      this.completeContainer(container, encodeContainerStatus({
        containerId: container.containerId,
        state: YarnContainerState.COMPLETE,
        diagnostics,
        exitStatus: -100,
        capability: container.resource,
      }), true);
    }
  }

  private transferContainersToNextAttempt(
    previousAttempt: StoredApplicationAttempt,
    nextAttempt: StoredApplicationAttempt,
  ): void {
    for (const container of this.#containers.values()) {
      if (container.attempt === previousAttempt && !container.applicationMaster) {
        container.attempt = nextAttempt;
      }
    }
  }

  private releaseNodeContainers(
    nodeKey: string,
    diagnostics: string,
    preservedContainerKeys: ReadonlySet<string> = new Set(),
  ): void {
    const node = this.#nodeManagers.get(nodeKey);
    if (node !== undefined) this.clearNodeReservation(node);
    for (const container of this.#containers.values()) {
      if (container.nodeKey !== nodeKey) continue;
      if (preservedContainerKeys.has(containerIdKey(container.containerId))) continue;
      this.completeContainer(container, encodeContainerStatus({
        containerId: container.containerId,
        state: YarnContainerState.COMPLETE,
        diagnostics,
        exitStatus: -100,
        capability: container.resource,
      }));
    }
  }

  private async scheduleNode(node: StoredNodeManager): Promise<void> {
    while (node.state === YarnNodeState.RUNNING) {
      const reservationResult = await this.scheduleReservedContainer(node);
      if (reservationResult === 'waiting') return;
      if (reservationResult === 'allocated') continue;

      let allocated = false;
      const schedulingModes = [false];
      if (node.nodeLabel.length > 0 && !this.#nodeLabelManager.isExclusiveNodeLabel(node.nodeLabel)) {
        schedulingModes.push(true);
      }
      for (const ignorePartitionExclusivity of schedulingModes) {
        const applicationMaster = this.findSchedulableApplicationMaster(
          node,
          ignorePartitionExclusivity,
        );
        if (applicationMaster !== undefined) {
          if (applicationMaster.reservationToRelease !== undefined) {
            this.clearNodeReservation(applicationMaster.reservationToRelease);
          }
          if (applicationMaster.fitsNode) {
            await this.launchApplicationMaster(applicationMaster.attempt, node);
          } else {
            node.reservation = {
              attempt: applicationMaster.attempt,
              applicationMaster: true,
              priority: applicationMaster.attempt.application.priority,
              resource: applicationMaster.attempt.application.applicationMasterResource,
              nodeLabel: node.nodeLabel,
              ignorePartitionExclusivity,
              defaultPartitionRequest:
                applicationMaster.attempt.application.applicationMasterNodeLabelExpression.length === 0,
            };
          }
          allocated = true;
          break;
        }

        const candidates = [...this.#applicationAttempts.values()]
          .filter((attempt) => attempt.registered
            && !attempt.finished
            && attempt.application.state === YarnApplicationState.RUNNING)
          .sort((left, right) => this.compareQueueUsage(
            left,
            right,
            node.nodeLabel,
          ));
        for (const attempt of candidates) {
          this.recordMissedNonPartitionedRequestOpportunities(
            attempt,
            node.nodeLabel,
            ignorePartitionExclusivity,
          );
          if (isNodeBlacklisted(attempt.blacklistedLocations, node)) continue;
          const schedulingRequest = this.#placementConstraintHandler === 'scheduler'
            ? this.findSchedulableSchedulingRequest(attempt, node)
            : undefined;
          const request = this.findSchedulableRequest(
            attempt,
            node,
            ignorePartitionExclusivity,
            { allowReservation: true },
          );
          const shouldScheduleRequest = schedulingRequest !== undefined
            && (request === undefined
              || schedulingRequest.request.priority! <= request.request.priority);
          if (shouldScheduleRequest && schedulingRequest !== undefined) {
            const sizing = schedulingRequest.request.resourceSizing!;
            const resource = sizing.resources!;
            const available = this.getNodeAvailableResource(node);
            const fitsNode = this.#resourceCalculator.fitsIn(resource, available);
            if (fitsNode && this.canAllocateWithinQueueLimits(
              attempt,
              resource,
              node.nodeLabel,
              ignorePartitionExclusivity,
            )) {
              this.allocateSchedulingRequest(attempt, node, schedulingRequest);
              allocated = true;
              break;
            }
            if (!fitsNode) {
              this.recordSchedulingRequestFailure(
                attempt,
                node,
                schedulingRequest,
                YarnSchedulingRequestRejectionReason.COULD_NOT_SCHEDULE_ON_NODE,
              );
            }
          }
          if (request === undefined) continue;

          if (ignorePartitionExclusivity && request.defaultPartitionRequest) {
            const missedOpportunities = attempt.missedNonPartitionedRequestOpportunities.get(
              request.request.priority,
            ) ?? 0;
            if (missedOpportunities < this.getSchedulerNodeCount()) continue;
          }

          const anyRequest = attempt.resourceRequests.get(
            resourceRequestKey(request.request.priority, '*'),
          );
          if (anyRequest === undefined || anyRequest.numContainers <= 0) continue;
          const reservedCount = this.getReservedTaskCount(attempt, request.request.priority);
          const shouldAllocateOrReserve = this.shouldAllocateOrReserveTask(
            attempt,
            request.request.priority,
            request.request.capability,
          );
          if (!this.#reservationsContinueLooking && !shouldAllocateOrReserve) continue;
          if (request.fitsNode) {
            let reservationToRestore: ReleasedNodeReservation | undefined;
            if (this.#reservationsContinueLooking && !shouldAllocateOrReserve && reservedCount > 0) {
              reservationToRestore = this.releaseTaskReservation(attempt, request.request.priority, node);
            }
            let canAllocate = this.canAllocateWithinQueueLimits(
              attempt,
              request.request.capability,
              node.nodeLabel,
              ignorePartitionExclusivity,
            );
            if (!canAllocate && this.#reservationsContinueLooking && reservedCount > 0
              && reservationToRestore === undefined) {
              reservationToRestore = this.releaseTaskReservation(attempt, request.request.priority, node);
              if (reservationToRestore !== undefined) {
                canAllocate = this.canAllocateWithinQueueLimits(
                  attempt,
                  request.request.capability,
                  node.nodeLabel,
                  ignorePartitionExclusivity,
                );
              }
            }
            if (!canAllocate) {
              this.restoreTaskReservation(reservationToRestore);
              continue;
            }
            this.allocateContainer(attempt, node, request);
            attempt.missedNonPartitionedRequestOpportunities.set(request.request.priority, 0);
          } else {
            if (!shouldAllocateOrReserve
              || !this.canAllocateWithinQueueLimits(
                attempt,
                request.request.capability,
                node.nodeLabel,
                ignorePartitionExclusivity,
              )) continue;
            node.reservation = {
              attempt,
              applicationMaster: false,
              priority: request.request.priority,
              resource: request.request.capability,
              nodeLabel: node.nodeLabel,
              ignorePartitionExclusivity,
              defaultPartitionRequest: request.defaultPartitionRequest,
            };
            attempt.reReservationCounts.set(request.request.priority, 0);
            attempt.missedNonPartitionedRequestOpportunities.set(request.request.priority, 0);
          }
          allocated = true;
          break;
        }
        if (allocated) break;
      }
      if (!allocated) return;
    }
  }

  private findSchedulableSchedulingRequest(
    attempt: StoredApplicationAttempt,
    node: StoredNodeManager,
  ): StoredSchedulingRequest | undefined {
    const requests = [...attempt.schedulingRequests.values()]
      .filter((stored) => (stored.request.resourceSizing?.numAllocations ?? 0) > 0);
    if (this.#placementConstraintHandler === 'scheduler') {
      requests.sort((left, right) => left.request.priority! - right.request.priority!);
    }
    for (const stored of requests) {
      stored.schedulingOpportunities++;
      if (!this.#capacityScheduler.isNodeLabelAccessible(attempt.application.queue, node.nodeLabel)) {
        this.recordSchedulingRequestFailure(
          attempt,
          node,
          stored,
          YarnSchedulingRequestRejectionReason.COULD_NOT_SCHEDULE_ON_NODE,
        );
        continue;
      }
      const constraint = this.getSchedulingRequestConstraint(attempt, stored.request);
      if (constraint === undefined || yarnPlacementConstraintMatches(
        constraint,
        this.getPlacementConstraintEvaluationContext(attempt, node, stored),
      )) return stored;
      this.recordSchedulingRequestFailure(
        attempt,
        node,
        stored,
        YarnSchedulingRequestRejectionReason.COULD_NOT_PLACE_ON_NODE,
      );
    }
    return undefined;
  }

  private getSchedulingRequestConstraint(
    attempt: StoredApplicationAttempt,
    request: YarnSchedulingRequest,
  ): YarnPlacementConstraint | undefined {
    const registeredConstraint = attempt.placementConstraintMappings.get(
      placementConstraintSourceKey(request.allocationTags),
    );
    const globalConstraint = this.#globalPlacementConstraintMappings.get(
      placementConstraintSourceKey(request.allocationTags),
    );
    const constraints = [request.placementConstraint, registeredConstraint, globalConstraint]
      .filter((constraint): constraint is YarnPlacementConstraint => constraint !== undefined)
      .filter((constraint, index, all) =>
        all.findIndex((other) => isDeepStrictEqual(other, constraint)) === index);
    if (constraints.length === 0) return undefined;
    if (constraints.length === 1) return constraints[0];
    return {
      kind: 'composite',
      value: {
        compositeType: YarnPlacementConstraintCompositeType.AND,
        childConstraints: constraints,
        timedChildConstraints: [],
      },
    };
  }

  private getPlacementConstraintEvaluationContext(
    attempt: StoredApplicationAttempt,
    node: StoredNodeManager,
    request: StoredSchedulingRequest,
    allocationTags = this.#allocationTags,
  ) {
    const applications: YarnPlacementApplication[] = [...this.#applications.values()].map((application) => ({
      applicationId: formatApplicationId(application.applicationId),
      tags: application.applicationTags,
    }));
    const nodeKey = nodeIdKey(node.nodeId);
    return {
      applicationId: formatApplicationId(attempt.application.applicationId),
      nodeId: nodeKey,
      rackName: node.rackName,
      nodePartition: node.nodeLabel,
      nodeAttributes: node.nodeAttributes,
      applications,
      getAllocationTagCardinalities: (scope: 'node' | 'rack', applicationIds: ReadonlySet<string>, tags: readonly string[]) =>
        allocationTags.getCardinalities(scope, nodeKey, node.rackName, applicationIds, tags),
      submittedAtMs: request.submittedAtMs,
      nowMs: toTimestamp(this.#clock()),
      schedulingOpportunities: request.schedulingOpportunities,
    };
  }

  private recordSchedulingRequestFailure(
    attempt: StoredApplicationAttempt,
    node: StoredNodeManager,
    stored: StoredSchedulingRequest,
    reason: YarnSchedulingRequestRejectionReason,
  ): void {
    stored.failedNodeKeys.add(nodeIdKey(node.nodeId));
    if (reason === YarnSchedulingRequestRejectionReason.COULD_NOT_SCHEDULE_ON_NODE) {
      stored.failureReason = reason;
    } else if (stored.failureReason === undefined) {
      stored.failureReason = reason;
    }
    const activeNodeKeys = [...this.#nodeManagers.values()]
      .filter((candidate) => candidate.state === YarnNodeState.RUNNING
        && candidate.reservation === undefined
        && !isNodeBlacklisted(attempt.blacklistedLocations, candidate))
      .map((candidate) => nodeIdKey(candidate.nodeId));
    if (activeNodeKeys.length === 0 || activeNodeKeys.some((key) => !stored.failedNodeKeys.has(key))) return;
    stored.failedNodeKeys.clear();
    stored.retryCount++;
    const rejectionReason = stored.failureReason ?? reason;
    stored.failureReason = undefined;
    if (stored.retryCount < this.#placementConstraintRetryAttempts) return;
    const request = stored.request;
    attempt.schedulingRequests.delete(schedulingRequestKey(request.priority!, request.allocationRequestId));
    attempt.newlyRejectedSchedulingRequests.push(encodeRejectedSchedulingRequest({
      reason: rejectionReason,
      request,
    }));
  }

  private allocateSchedulingRequest(
    attempt: StoredApplicationAttempt,
    node: StoredNodeManager,
    stored: StoredSchedulingRequest,
  ): void {
    const request = stored.request;
    const sizing = request.resourceSizing!;
    const priority = request.priority!;
    const resourceRequest: YarnResourceRequest = {
      priority,
      resourceName: '*',
      capability: sizing.resources!,
      numContainers: sizing.numAllocations!,
      relaxLocality: true,
      allocationRequestId: request.allocationRequestId,
    };
    this.allocateContainer(
      attempt,
      node,
      { request: resourceRequest, requestKeys: [] },
      request.allocationTags,
      request.executionType?.executionType,
    );
    const remainingAllocations = sizing.numAllocations! - 1;
    const key = schedulingRequestKey(priority, request.allocationRequestId);
    if (remainingAllocations === 0) {
      attempt.schedulingRequests.delete(key);
    } else {
      stored.request = {
        ...request,
        resourceSizing: { ...sizing, numAllocations: remainingAllocations },
      };
      stored.retryCount = 0;
      stored.failureReason = undefined;
      stored.failedNodeKeys.clear();
    }
  }

  private async scheduleReservedContainer(
    node: StoredNodeManager,
  ): Promise<'allocated' | 'waiting' | 'released'> {
    const reservation = node.reservation;
    if (reservation === undefined) return 'released';
    if (reservation.nodeLabel !== node.nodeLabel
      || (reservation.ignorePartitionExclusivity
        && (node.nodeLabel.length === 0 || this.#nodeLabelManager.isExclusiveNodeLabel(node.nodeLabel)))) {
      this.clearNodeReservation(node);
      return 'released';
    }

    if (reservation.applicationMaster) {
      if (!this.isApplicationMasterRequestSchedulable(
        reservation.attempt,
        node,
        reservation.ignorePartitionExclusivity,
      )) {
        this.clearNodeReservation(node);
        return 'released';
      }
      const available = this.getNodeAvailableResource(node);
      if (!this.#resourceCalculator.fitsIn(reservation.resource, available)) return 'waiting';
      node.reservation = undefined;
      if (!this.canAllocateWithinQueueLimits(
        reservation.attempt,
        reservation.resource,
        node.nodeLabel,
        reservation.ignorePartitionExclusivity,
      )) {
        node.reservation = reservation;
        return 'waiting';
      }
      await this.launchApplicationMaster(reservation.attempt, node);
      return 'allocated';
    }

    const attempt = reservation.attempt;
    if (!attempt.registered || attempt.finished
      || attempt.application.state !== YarnApplicationState.RUNNING
      || isNodeBlacklisted(attempt.blacklistedLocations, node)) {
      this.clearNodeReservation(node);
      return 'released';
    }
    const request = this.findSchedulableRequest(
      attempt,
      node,
      reservation.ignorePartitionExclusivity,
      { allowReservation: true, priority: reservation.priority },
    );
    const anyRequest = attempt.resourceRequests.get(resourceRequestKey(reservation.priority, '*'));
    if (request === undefined || anyRequest === undefined
      || this.getReservedTaskCount(attempt, reservation.priority) > anyRequest.numContainers
      || request.defaultPartitionRequest !== reservation.defaultPartitionRequest
      || !isDeepStrictEqual(request.request.capability, reservation.resource)) {
      this.clearNodeReservation(node);
      return 'released';
    }
    if (!request.fitsNode) {
      const reReservationCount = attempt.reReservationCounts.get(reservation.priority) ?? 0;
      attempt.reReservationCounts.set(reservation.priority, Math.min(reReservationCount + 1, 2_147_483_647));
      return 'waiting';
    }
    node.reservation = undefined;
    if (!this.canAllocateWithinQueueLimits(
      attempt,
      request.request.capability,
      node.nodeLabel,
      reservation.ignorePartitionExclusivity,
    )) {
      node.reservation = reservation;
      return 'waiting';
    }
    this.allocateContainer(attempt, node, request);
    if (this.getReservedTaskCount(attempt, reservation.priority) === 0) {
      attempt.reReservationCounts.set(reservation.priority, 0);
    }
    attempt.missedNonPartitionedRequestOpportunities.set(reservation.priority, 0);
    return 'allocated';
  }

  private findSchedulableApplicationMaster(
    node: StoredNodeManager,
    ignorePartitionExclusivity = false,
  ): {
    readonly attempt: StoredApplicationAttempt;
    readonly fitsNode: boolean;
    readonly reservationToRelease?: StoredNodeManager;
  } | undefined {
    const available = this.getNodeAvailableResource(node);
    const candidates = [...this.#applicationAttempts.values()]
      .sort((left, right) => this.compareQueueUsage(
        left,
        right,
        node.nodeLabel,
      ));
    for (const attempt of candidates) {
      if (!this.isApplicationMasterRequestSchedulable(attempt, node, ignorePartitionExclusivity)) continue;
      const resource = attempt.application.applicationMasterResource;
      const fitsNode = this.#resourceCalculator.fitsIn(resource, available);
      if (!fitsNode && !this.#resourceCalculator.fitsIn(resource, node.resources)) continue;

      const existingReservation = this.findApplicationMasterReservation(attempt, nodeIdKey(node.nodeId));
      if (existingReservation !== undefined) {
        if (!fitsNode || !this.#reservationsContinueLooking) continue;
        const reservation = existingReservation.reservation;
        existingReservation.reservation = undefined;
        const canAllocate = this.canAllocateWithinQueueLimits(
          attempt,
          resource,
          node.nodeLabel,
          ignorePartitionExclusivity,
        );
        existingReservation.reservation = reservation;
        if (!canAllocate) continue;
        return { attempt, fitsNode, reservationToRelease: existingReservation };
      }

      if (!this.canAllocateWithinQueueLimits(
        attempt,
        resource,
        node.nodeLabel,
        ignorePartitionExclusivity,
      )) continue;
      return { attempt, fitsNode };
    }
    return undefined;
  }

  private isApplicationMasterRequestSchedulable(
    attempt: StoredApplicationAttempt,
    node: StoredNodeManager,
    ignorePartitionExclusivity: boolean,
  ): boolean {
    if (attempt.application.unmanagedApplication
      || attempt.finished
      || attempt.application.state !== YarnApplicationState.ACCEPTED
      || attempt.application.applicationMasterContainerId !== undefined) return false;
    const allowNonExclusiveNodeLabel = this.#configuration.getBoolean(
      'yarn.resourcemanager.node-labels.am.allow-non-exclusive-allocation',
      false,
    );
    if (ignorePartitionExclusivity && !allowNonExclusiveNodeLabel) return false;
    return nodeLabelExpressionMatches(
      attempt.application.applicationMasterNodeLabelExpression,
      node.nodeLabel,
      ignorePartitionExclusivity && !this.#nodeLabelManager.isExclusiveNodeLabel(node.nodeLabel),
    ) && (ignorePartitionExclusivity
      || this.#capacityScheduler.isNodeLabelAccessible(attempt.application.queue, node.nodeLabel));
  }

  private findApplicationMasterReservation(
    attempt: StoredApplicationAttempt,
    excludedNodeKey?: string,
  ): StoredNodeManager | undefined {
    return [...this.#nodeManagers.entries()].find(([nodeKey, node]) => nodeKey !== excludedNodeKey
      && node.reservation?.attempt === attempt
      && node.reservation.applicationMaster)?.[1];
  }

  private getReservedTaskCount(attempt: StoredApplicationAttempt, priority: number): number {
    let count = 0;
    for (const node of this.#nodeManagers.values()) {
      if (node.reservation?.attempt === attempt
        && !node.reservation.applicationMaster
        && node.reservation.priority === priority) count++;
    }
    return count;
  }

  private shouldAllocateOrReserveTask(
    attempt: StoredApplicationAttempt,
    priority: number,
    requiredResource: YarnResource,
  ): boolean {
    const anyRequest = attempt.resourceRequests.get(resourceRequestKey(priority, '*'));
    if (anyRequest === undefined || anyRequest.numContainers <= 0) return false;
    const reservedCount = this.getReservedTaskCount(attempt, priority);
    let starvation = 0;
    if (reservedCount > 0) {
      const maximumMemory = this.#capacityScheduler.getMaximumAllocationMemory(
        attempt.application.queue,
        this.#maximumCapability.memory,
        this.#minimumCapability.memory,
      );
      const maximumAllocation = createYarnResource(new Map(getYarnResourceTypes(this.#maximumCapability)
        .map((name) => [name, name === 'memory-mb'
          ? maximumMemory
          : getYarnResourceValue(this.#maximumCapability, name)])), this.#maximumCapability);
      const minimumAllocationResource = this.#minimumCapability;
      const nodeFactor = this.#resourceCalculator.ratio(requiredResource, maximumAllocation);
      const minimumAllocationFactor = this.#resourceCalculator.ratio(
        subtractNonNegativeYarnResources(maximumAllocation, minimumAllocationResource),
        maximumAllocation,
      );
      const reReservationCount = attempt.reReservationCounts.get(priority) ?? 0;
      const reservationsPerContainer = Math.fround(reReservationCount / reservedCount);
      const starvationFactor = Math.fround(1 - Math.min(nodeFactor, minimumAllocationFactor));
      starvation = Math.trunc(Math.fround(reservationsPerContainer * starvationFactor));
    }
    return starvation + anyRequest.numContainers > reservedCount;
  }

  private releaseTaskReservation(
    attempt: StoredApplicationAttempt,
    priority: number,
    excludedNode: StoredNodeManager,
  ): ReleasedNodeReservation | undefined {
    for (const node of this.#nodeManagers.values()) {
      const reservation = node.reservation;
      if (node === excludedNode || reservation === undefined
        || reservation.attempt !== attempt
        || reservation.applicationMaster
        || reservation.priority !== priority) continue;
      node.reservation = undefined;
      const reReservationCount = attempt.reReservationCounts.get(priority) ?? 0;
      if (this.getReservedTaskCount(attempt, priority) === 0) {
        attempt.reReservationCounts.set(priority, 0);
      }
      return { node, reservation, reReservationCount };
    }
    return undefined;
  }

  private restoreTaskReservation(released: ReleasedNodeReservation | undefined): void {
    if (released !== undefined && released.node.reservation === undefined) {
      released.node.reservation = released.reservation;
      released.reservation.attempt.reReservationCounts.set(
        released.reservation.priority,
        released.reReservationCount,
      );
    }
  }

  private clearNodeReservation(node: StoredNodeManager): void {
    const reservation = node.reservation;
    if (reservation === undefined) return;
    node.reservation = undefined;
    if (!reservation.applicationMaster
      && this.getReservedTaskCount(reservation.attempt, reservation.priority) === 0) {
      reservation.attempt.reReservationCounts.set(reservation.priority, 0);
    }
  }

  private async launchApplicationMaster(
    attempt: StoredApplicationAttempt,
    node: StoredNodeManager,
  ): Promise<void> {
    const application = attempt.application;
    const container = this.allocateApplicationMasterContainer(attempt, node);
    let client: YarnContainerManagementClient | undefined;
    try {
      const amrmToken = this.createApplicationMasterToken(attempt);
      client = await YarnContainerManagementClient.connect({
        host: node.nodeId.host,
        port: node.nodeId.port,
      });
      const token = container.containerToken;
      if (token === undefined) throw new IOException('ApplicationMaster container is missing its container token');
      const response = await client.startContainers([{
        launchContext: injectYarnAMRMToken(application.applicationMasterContainerSpec, amrmToken, {
          [YARN_APPLICATION_SUBMIT_TIME_ENV]: application.submitTime.toString(),
          [YARN_APPLICATION_WEB_PROXY_BASE_ENV]: `/proxy/${formatApplicationId(application.applicationId)}`,
        }),
        containerToken: token,
      }]);
      const key = containerIdKey(container.id);
      const failure = response.failedRequests.find((request) => containerIdKey(request.containerId) === key);
      const succeeded = response.succeededRequests.some((containerId) => containerIdKey(containerId) === key);
      if (failure !== undefined || !succeeded) {
        this.failApplicationMasterAttempt(
          attempt,
          failure === undefined
            ? `NodeManager ${node.nodeId.host}:${node.nodeId.port} did not start ApplicationMaster container ${key}`
            : `${failure.exceptionClass}: ${failure.message}`,
        );
        return;
      }
      if (application.state === YarnApplicationState.KILLED) {
        return;
      }
      application.amHost = node.nodeId.host;
      const launchTime = toTimestamp(this.#clock());
      if (application.launchTime === 0n) application.launchTime = launchTime;
      attempt.lastHeartbeatAt = launchTime;
    } catch (error) {
      const detail = error instanceof Error ? error.message : String(error);
      this.failApplicationMasterAttempt(attempt, `Unable to launch ApplicationMaster: ${detail}`);
    } finally {
      client?.close();
    }
  }

  private allocateApplicationMasterContainer(
    attempt: StoredApplicationAttempt,
    node: StoredNodeManager,
  ): YarnContainer {
    if (this.#nextContainerId >= 0x7fffffffffffffffn) {
      throw new IOException('ResourceManager container ID counter is exhausted');
    }
    const containerId: YarnContainerId = {
      applicationAttemptId: attempt.attemptId,
      id: ++this.#nextContainerId,
    };
    const application = attempt.application;
    const resource = application.applicationMasterResource;
    const container: YarnContainer = {
      id: containerId,
      nodeId: node.nodeId,
      nodeHttpAddress: formatNodeHttpAddress(node.nodeId.host, node.httpPort),
      resource,
      priority: application.priority,
      containerToken: this.createContainerToken(
        attempt,
        node,
        containerId,
        resource,
        application.priority,
        -1n,
      ),
    };
    this.#containers.set(containerIdKey(containerId), {
      containerId,
      attempt,
      nodeKey: nodeIdKey(node.nodeId),
      nodeId: node.nodeId,
      resource,
      protocolRecord: encodeContainer(container),
      allocationTags: [],
      applicationMaster: true,
      state: YarnContainerState.NEW,
    });
    application.applicationMasterContainerId = containerId;
    return container;
  }

  private findSchedulableRequest(
    attempt: StoredApplicationAttempt,
    node: StoredNodeManager,
    ignorePartitionExclusivity = false,
    options: { readonly allowReservation?: boolean; readonly priority?: number } = {},
  ): {
    readonly request: YarnResourceRequest;
    readonly requestKeys: readonly string[];
    readonly defaultPartitionRequest: boolean;
    readonly fitsNode: boolean;
  } | undefined {
    const priorities = [...new Set([...attempt.resourceRequests.values()].map((request) => request.priority))]
      .sort((left, right) => left - right);
    const available = this.getNodeAvailableResource(node);
    for (const priority of priorities) {
      if (options.priority !== undefined && priority !== options.priority) continue;
      const anyKey = resourceRequestKey(priority, '*');
      const anyRequest = attempt.resourceRequests.get(anyKey);
      if (anyRequest === undefined || anyRequest.numContainers <= 0) continue;

      const hostKey = resourceRequestKey(priority, node.nodeId.host);
      const rackKey = resourceRequestKey(priority, '/default-rack');
      const hostRequest = attempt.resourceRequests.get(hostKey);
      const rackRequest = attempt.resourceRequests.get(rackKey);
      const matchingLocalRequests = [hostRequest, rackRequest]
        .filter((request): request is YarnResourceRequest => request !== undefined && request.numContainers > 0);
      const localRequest = matchingLocalRequests[0];
      const pendingStrictLocality = [...attempt.resourceRequests.values()]
        .some((request) => request.priority === priority
          && request.resourceName !== '*'
          && request.numContainers > 0
          && !request.relaxLocality);
      if (localRequest === undefined && (pendingStrictLocality || !anyRequest.relaxLocality)) continue;

      const request = localRequest ?? anyRequest;
      const requestNodeLabelExpression = request.nodeLabelExpression ?? anyRequest.nodeLabelExpression;
      const nodeLabelExpression = requestNodeLabelExpression === undefined
        ? attempt.application.nodeLabelExpression
        : requestNodeLabelExpression.trim();
      if (!nodeLabelExpressionMatches(
        nodeLabelExpression,
        node.nodeLabel,
        ignorePartitionExclusivity
          && !this.#nodeLabelManager.isExclusiveNodeLabel(node.nodeLabel),
      )
        || (!ignorePartitionExclusivity
          && !this.#capacityScheduler.isNodeLabelAccessible(attempt.application.queue, node.nodeLabel))) continue;
      const fitsNode = this.#resourceCalculator.fitsIn(request.capability, available);
      if (!fitsNode && (!options.allowReservation
        || !this.#resourceCalculator.fitsIn(request.capability, node.resources))) continue;
      const requestKeys = [anyKey];
      if (hostRequest !== undefined && hostRequest.numContainers > 0) requestKeys.push(hostKey);
      if (rackRequest !== undefined && rackRequest.numContainers > 0) requestKeys.push(rackKey);
      return {
        request,
        requestKeys,
        defaultPartitionRequest: nodeLabelExpression.length === 0,
        fitsNode,
      };
    }
    return undefined;
  }

  private allocateContainer(
    attempt: StoredApplicationAttempt,
    node: StoredNodeManager,
    request: { readonly request: YarnResourceRequest; readonly requestKeys: readonly string[] },
    allocationTags: readonly string[] = [],
    executionType?: YarnExecutionType,
  ): void {
    if (this.#nextContainerId >= 0x7fffffffffffffffn) {
      throw new IOException('ResourceManager container ID counter is exhausted');
    }
    const containerId: YarnContainerId = {
      applicationAttemptId: attempt.attemptId,
      id: ++this.#nextContainerId,
    };
    const container: YarnContainer = {
      id: containerId,
      nodeId: node.nodeId,
      nodeHttpAddress: formatNodeHttpAddress(node.nodeId.host, node.httpPort),
      resource: request.request.capability,
      priority: request.request.priority,
      ...(executionType === undefined ? {} : { executionType }),
      containerToken: this.createContainerToken(
        attempt,
        node,
        containerId,
        request.request.capability,
        request.request.priority,
        request.request.allocationRequestId,
      ),
      ...(request.request.allocationRequestId < 0n
        ? {}
        : { allocationRequestId: request.request.allocationRequestId }),
      ...(allocationTags.length === 0 ? {} : { allocationTags }),
    };
    const protocolRecord = encodeContainer(container);
    const stored: StoredContainer = {
      containerId,
      attempt,
      nodeKey: nodeIdKey(node.nodeId),
      nodeId: node.nodeId,
      resource: request.request.capability,
      protocolRecord: Buffer.from(protocolRecord),
      allocationTags: [...allocationTags],
      applicationMaster: false,
      state: YarnContainerState.NEW,
    };
    const key = containerIdKey(containerId);
    this.#containers.set(key, stored);
    if (allocationTags.length > 0) {
      this.#allocationTags.add(
        key,
        formatApplicationId(attempt.application.applicationId),
        nodeIdKey(node.nodeId),
        node.rackName,
        allocationTags,
      );
    }
    attempt.newlyAllocatedContainers.push(protocolRecord);
    const nmToken = this.createNMTokenForContainer(attempt, stored);
    if (nmToken !== undefined) attempt.newlyAllocatedNmTokens.push(nmToken);
    for (const key of request.requestKeys) {
      const current = attempt.resourceRequests.get(key);
      if (current !== undefined && current.numContainers > 0) {
        attempt.resourceRequests.set(key, { ...current, numContainers: current.numContainers - 1 });
      }
    }
  }

  private createContainerToken(
    attempt: StoredApplicationAttempt,
    node: StoredNodeManager,
    containerId: YarnContainerId,
    resource: YarnResource,
    priority: number,
    allocationRequestId: bigint,
  ): YarnContainerToken {
    const now = toTimestamp(this.#clock());
    const identifier = encodeContainerTokenIdentifier({
      containerId,
      nodeAddress: nodeIdKey(node.nodeId),
      appSubmitter: attempt.application.user,
      resource,
      expiryTimeStamp: now + this.#containerTokenExpiryIntervalMs,
      masterKeyId: this.#containerTokenMasterKey.keyId,
      rmIdentifier: this.#clusterTimestamp,
      priority,
      creationTime: now,
      allocationRequestId,
    });
    return {
      identifier,
      password: createHmac('sha1', this.#containerTokenMasterKey.bytes).update(identifier).digest(),
      kind: 'ContainerToken',
      service: nodeIdKey(node.nodeId),
    };
  }

  private createNMTokenForContainer(
    attempt: StoredApplicationAttempt,
    container: StoredContainer,
  ): Buffer | undefined {
    if (attempt.issuedNmTokenNodes.has(container.nodeKey)) return undefined;
    const token = encodeYarnNMToken(createYarnNMToken({
      applicationAttemptId: container.containerId.applicationAttemptId,
      nodeId: container.nodeId,
      appSubmitter: attempt.application.user,
      keyId: this.#nmTokenMasterKey.keyId,
    }, this.#nmTokenMasterKey.bytes));
    attempt.issuedNmTokenNodes.add(container.nodeKey);
    return token;
  }

  private getNodeAvailableResource(node: StoredNodeManager) {
    const nodeKey = nodeIdKey(node.nodeId);
    const usedResources = sumYarnResources([...this.#containers.values()]
      .filter((container) => container.nodeKey === nodeKey)
      .map((container) => container.resource));
    return subtractNonNegativeYarnResources(node.resources, usedResources);
  }

  private compareQueueUsage(
    left: StoredApplicationAttempt,
    right: StoredApplicationAttempt,
    nodeLabel = '',
  ): number {
    const clusterResources = this.getClusterResourcesForNodeLabel(nodeLabel);
    const queueComparison = this.#capacityScheduler.compareForSchedulingResources(
      left.application.queue,
      right.application.queue,
      (queuePath) => this.getQueueUsedResource(queuePath, nodeLabel),
      clusterResources,
      this.#minimumCapability,
      nodeLabel,
    );
    if (queueComparison !== 0) return queueComparison;

    if (left.application.priority !== right.application.priority) {
      return left.application.priority - right.application.priority;
    }
    if (left.application.submitTime < right.application.submitTime) return -1;
    if (left.application.submitTime > right.application.submitTime) return 1;
    return left.attemptId.applicationId.id - right.attemptId.applicationId.id;
  }

  private getClusterResourcesForNodeLabel(nodeLabel: string): YarnResource {
    return sumYarnResources([...this.#nodeManagers.values()]
      .filter((node) => node.state === YarnNodeState.RUNNING && node.nodeLabel === nodeLabel)
      .map((node) => node.resources));
  }

  private getAttemptUsedResource(attempt: StoredApplicationAttempt, nodeLabel?: string): YarnResource {
    const containerResources = [...this.#containers.values()]
      .filter((container) => container.attempt === attempt
        && (nodeLabel === undefined || this.#nodeManagers.get(container.nodeKey)?.nodeLabel === nodeLabel))
      .map((container) => container.resource);
    const reservationResources = [...this.#nodeManagers.values()]
      .filter((node) => node.reservation?.attempt === attempt
        && (nodeLabel === undefined || node.nodeLabel === nodeLabel))
      .map((node) => node.reservation!.resource);
    return sumYarnResources([...containerResources, ...reservationResources]);
  }

  private canAllocateWithinQueueLimits(
    attempt: StoredApplicationAttempt,
    requestedResource: YarnResource,
    nodeLabel = '',
    ignorePartitionExclusivity = false,
  ): boolean {
    if (!this.hasQueueHeadroom(attempt, requestedResource, nodeLabel, ignorePartitionExclusivity)) return false;

    const clusterResources = this.getClusterResourcesForNodeLabel(nodeLabel);
    const queuePath = attempt.application.queue;
    const queueAncestors = this.#capacityScheduler.ancestors(queuePath);
    const leafQueue = queueAncestors[0];
    if (leafQueue === undefined) return false;
    const userUsed = this.getQueueUserUsedResource(queuePath, attempt.application.user, nodeLabel);
    const userLimit = this.#capacityScheduler.getUserLimitResource(
      leafQueue,
      clusterResources,
      this.getQueueUsedResource(queuePath, nodeLabel),
      this.getActiveQueueUserCount(queuePath, nodeLabel),
      this.#minimumCapability,
      nodeLabel,
      ignorePartitionExclusivity,
    );
    return this.#resourceCalculator.fitsIn(addYarnResources(userUsed, requestedResource), userLimit);
  }

  private hasQueueHeadroom(
    attempt: StoredApplicationAttempt,
    requestedResource: YarnResource,
    nodeLabel: string,
    ignorePartitionExclusivity: boolean,
  ): boolean {
    const clusterResources = this.getClusterResourcesForNodeLabel(nodeLabel);
    if (!this.#resourceCalculator.isAnyMajorResourceAboveZero(clusterResources)) return false;
    for (const queue of this.#capacityScheduler.ancestors(attempt.application.queue)) {
      const maximumResources = this.#capacityScheduler.getMaximumCapacityResourceForNodeLabel(
        queue.path,
        clusterResources,
        this.#minimumCapability,
        nodeLabel,
        ignorePartitionExclusivity,
      );
      const projectedUse = addYarnResources(this.getQueueUsedResource(queue.path, nodeLabel), requestedResource);
      if (!this.#resourceCalculator.fitsIn(projectedUse, maximumResources)) return false;
    }
    return true;
  }

  private recordMissedNonPartitionedRequestOpportunities(
    attempt: StoredApplicationAttempt,
    nodeLabel: string,
    ignorePartitionExclusivity: boolean,
  ): void {
    if (nodeLabel.length > 0 && !ignorePartitionExclusivity) return;
    const priorities = new Set([...attempt.resourceRequests.values()].map((request) => request.priority));
    for (const priority of priorities) {
      const anyRequest = attempt.resourceRequests.get(resourceRequestKey(priority, '*'));
      if (anyRequest === undefined || anyRequest.numContainers <= 0) continue;
      const expression = (anyRequest.nodeLabelExpression ?? attempt.application.nodeLabelExpression).trim();
      if (expression.length > 0
        || !this.hasQueueHeadroom(
          attempt,
          anyRequest.capability,
          nodeLabel,
          ignorePartitionExclusivity,
        )) continue;
      const previous = attempt.missedNonPartitionedRequestOpportunities.get(priority) ?? 0;
      attempt.missedNonPartitionedRequestOpportunities.set(
        priority,
        Math.min(previous + 1, Number.MAX_SAFE_INTEGER),
      );
    }
  }

  private getQueueUsedResource(queuePath: string, nodeLabel?: string): YarnResource {
    const containerResources = [...this.#containers.values()]
      .filter((container) => queueIsWithin(container.attempt.application.queue, queuePath)
        && (nodeLabel === undefined || this.#nodeManagers.get(container.nodeKey)?.nodeLabel === nodeLabel))
      .map((container) => container.resource);
    const reservationResources = [...this.#nodeManagers.values()]
      .map((node) => ({ node, reservation: node.reservation }))
      .filter(({ node, reservation }) => reservation !== undefined
        && queueIsWithin(reservation.attempt.application.queue, queuePath)
        && (nodeLabel === undefined || node.nodeLabel === nodeLabel))
      .map(({ reservation }) => reservation!.resource);
    return sumYarnResources([...containerResources, ...reservationResources]);
  }

  private getQueueUserUsedResource(queuePath: string, user: string, nodeLabel?: string): YarnResource {
    const containerResources = [...this.#containers.values()]
      .filter((container) => container.attempt.application.user === user
        && queueIsWithin(container.attempt.application.queue, queuePath)
        && (nodeLabel === undefined || this.#nodeManagers.get(container.nodeKey)?.nodeLabel === nodeLabel))
      .map((container) => container.resource);
    const reservationResources = [...this.#nodeManagers.values()]
      .map((node) => ({ node, reservation: node.reservation }))
      .filter(({ node, reservation }) => reservation !== undefined
        && reservation.attempt.application.user === user
        && queueIsWithin(reservation.attempt.application.queue, queuePath)
        && (nodeLabel === undefined || node.nodeLabel === nodeLabel))
      .map(({ reservation }) => reservation!.resource);
    return sumYarnResources([...containerResources, ...reservationResources]);
  }

  private getActiveQueueUserCount(queuePath: string, nodeLabel?: string): number {
    const users = new Set<string>();
    for (const attempt of this.#applicationAttempts.values()) {
      const application = attempt.application;
      if (!attempt.registered || attempt.finished || application.state !== YarnApplicationState.RUNNING
        || !queueIsWithin(application.queue, queuePath)) continue;
      const hasPendingRequests = [...attempt.resourceRequests.values()]
        .some((request) => request.numContainers > 0
          && (nodeLabel === undefined || this.getRequestNodeLabel(attempt, request) === nodeLabel));
      if (hasPendingRequests || this.#resourceCalculator.isAnyMajorResourceAboveZero(
        this.getAttemptUsedResource(attempt, nodeLabel),
      )) users.add(application.user);
    }
    return users.size;
  }

  private getSchedulerNodeCount(): number {
    let count = 0;
    for (const node of this.#nodeManagers.values()) {
      if (node.state !== YarnNodeState.LOST
        && node.state !== YarnNodeState.SHUTDOWN
        && node.state !== YarnNodeState.DECOMMISSIONED) count++;
    }
    return count;
  }

  private validateApplicationTags(tags: readonly string[]): void {
    if (tags.length > this.#maximumApplicationTags) {
      throw new YarnIllegalArgumentError(
        `Too many applicationTags, a maximum of only ${this.#maximumApplicationTags} are allowed!`,
      );
    }
    for (const tag of tags) {
      if (tag.length > this.#maximumApplicationTagLength) {
        throw new YarnIllegalArgumentError(
          `Tag ${tag} is too long, maximum allowed length of a tag is ${this.#maximumApplicationTagLength}`,
        );
      }
      if (!isAsciiPrintable(tag)) {
        throw new YarnIllegalArgumentError(`A tag can only have ASCII characters! Invalid tag - ${tag}`);
      }
    }
  }

  private getClusterMetrics(): Buffer {
    this.refreshNodeLiveness();
    let decommissionedNodeManagers = 0;
    let activeNodeManagers = 0;
    let lostNodeManagers = 0;
    let unhealthyNodeManagers = 0;
    let rebootedNodeManagers = 0;
    let decommissioningNodeManagers = 0;
    let shutdownNodeManagers = 0;
    for (const node of this.#nodeManagers.values()) {
      if (node.state === YarnNodeState.RUNNING) activeNodeManagers++;
      else if (node.state === YarnNodeState.UNHEALTHY) unhealthyNodeManagers++;
      else if (node.state === YarnNodeState.LOST) lostNodeManagers++;
      else if (node.state === YarnNodeState.REBOOTED) rebootedNodeManagers++;
      else if (node.state === YarnNodeState.DECOMMISSIONED) decommissionedNodeManagers++;
      else if (node.state === YarnNodeState.DECOMMISSIONING) decommissioningNodeManagers++;
      else if (node.state === YarnNodeState.SHUTDOWN) shutdownNodeManagers++;
    }
    const metrics = encodeClusterMetrics({
      nodeManagers: this.#nodeManagers.size,
      decommissionedNodeManagers,
      activeNodeManagers,
      lostNodeManagers,
      unhealthyNodeManagers,
      rebootedNodeManagers,
      decommissioningNodeManagers,
      shutdownNodeManagers,
    });
    return new ProtobufWriter().writeMessage(1, metrics).toBuffer();
  }

  private refreshNodeLiveness(): void {
    const now = this.#clock();
    toTimestamp(now);
    for (const node of this.#nodeManagers.values()) {
      if (node.state !== YarnNodeState.LOST
        && BigInt(now) - BigInt(node.lastHeartbeatAt) >= this.#nodeLivenessExpiryMs) {
        node.state = YarnNodeState.LOST;
        const nodeKey = nodeIdKey(node.nodeId);
        this.#newlyRegisteredNodeLabels.delete(nodeKey);
        this.releaseNodeContainers(nodeKey, 'NodeManager heartbeat expired');
      }
    }
  }

  private expireInactiveApplicationMasterAttempts(): void {
    const now = toTimestamp(this.#clock());
    for (const attempt of this.#applicationAttempts.values()) {
      const lastHeartbeatAt = attempt.lastHeartbeatAt;
      if (attempt.finished || lastHeartbeatAt === undefined
        || now - lastHeartbeatAt < this.#applicationMasterLivenessExpiryMs) continue;
      this.failApplicationMasterAttempt(
        attempt,
        `ApplicationMaster attempt ${formatApplicationAttemptId(attempt.attemptId)} `
          + `did not report within ${this.#applicationMasterLivenessExpiryMs} ms`,
      );
    }
  }
}

class YarnApplicationNotFoundError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.ApplicationNotFoundException';

  constructor(applicationId: YarnApplicationId) {
    super(`Application with id '${formatApplicationId(applicationId)}' doesn't exist in RM.`);
  }
}

class YarnIllegalArgumentError extends Error {
  override readonly name = 'java.lang.IllegalArgumentException';
}

class YarnInvalidQueueError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.YarnException';
}

class YarnQueueAccessControlError extends Error {
  override readonly name = 'org.apache.hadoop.security.AccessControlException';

  constructor(
    user: string,
    queue: string,
    applicationId: YarnApplicationId,
    action: 'submit' | 'administer',
  ) {
    super(action === 'submit'
      ? `User ${user} does not have permission to submit application ${formatApplicationId(applicationId)} to queue ${queue}`
      : `User ${user} does not have permission to administer application ${formatApplicationId(applicationId)} in queue ${queue}`);
  }
}

class YarnReservationAccessControlError extends Error {
  override readonly name = 'org.apache.hadoop.security.AccessControlException';

  constructor(
    user: string,
    queue: string,
    access: CapacitySchedulerReservationAcl,
  ) {
    super(
      'User ' + user + ' cannot perform operation '
        + access.toUpperCase() + '_RESERVATIONS on queue ' + queue,
    );
  }
}

class YarnApplicationAttemptNotFoundError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.ApplicationAttemptNotFoundException';

  constructor(attemptId: YarnApplicationAttemptId) {
    super(`Application attempt ${formatApplicationAttemptId(attemptId)} doesn't exist in ApplicationMasterService cache.`);
  }
}

class YarnApplicationMasterNotRegisteredError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.ApplicationMasterNotRegisteredException';
}

class YarnInvalidApplicationMasterRequestError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.InvalidApplicationMasterRequestException';
}

class YarnInvalidResourceRequestError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.InvalidResourceRequestException';
}

class YarnInvalidContainerReleaseError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.InvalidContainerReleaseException';
}

class YarnPlacementConstraintHandlerError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.YarnException';
}

class YarnReservationSystemDisabledError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.YarnException';

  constructor() {
    super('Reservation is not enabled. Please enable & try again');
  }
}

function decodeApplicationIdRequest(bytes: Uint8Array, messageName: string): YarnApplicationId {
  const reader = new ProtobufReader(bytes);
  let applicationId: YarnApplicationId | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) applicationId = decodeApplicationId(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (applicationId === undefined) throw new IOException(`${messageName} is missing application_id`);
  validateApplicationId(applicationId);
  return applicationId;
}

function decodeSubmissionRequest(bytes: Uint8Array): YarnApplicationSubmissionContext {
  const reader = new ProtobufReader(bytes);
  let submission: YarnApplicationSubmissionContext | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) submission = decodeApplicationSubmissionContext(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (submission === undefined) {
    throw new IOException('SubmitApplicationRequestProto is missing application_submission_context');
  }
  return submission;
}

function decodeKillRequest(bytes: Uint8Array): { readonly applicationId: YarnApplicationId; readonly diagnostics?: string } {
  const reader = new ProtobufReader(bytes);
  let applicationId: YarnApplicationId | undefined;
  let diagnostics: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) applicationId = decodeApplicationId(reader.readBytes(field));
    else if (field.fieldNumber === 2) diagnostics = reader.readString(field);
    else reader.skipField(field);
  }
  if (applicationId === undefined) throw new IOException('KillApplicationRequestProto is missing application_id');
  validateApplicationId(applicationId);
  return { applicationId, ...(diagnostics === undefined ? {} : { diagnostics }) };
}

function validateApplicationId(applicationId: YarnApplicationId): void {
  if (!Number.isSafeInteger(applicationId.id) || applicationId.id < 1 || applicationId.id > maximumApplicationId) {
    throw new IOException(`Invalid YARN application ID: ${applicationId.id}`);
  }
  if (applicationId.clusterTimestamp < 0n) throw new IOException('YARN application cluster timestamp must be non-negative');
}

function cloneResourceUtilization(utilization: YarnResourceUtilization): YarnResourceUtilization {
  return {
    physicalMemoryMb: utilization.physicalMemoryMb,
    virtualMemoryMb: utilization.virtualMemoryMb,
    cpu: utilization.cpu,
    ...(utilization.customResources === undefined
      ? {}
      : { customResources: new Map(utilization.customResources) }),
  };
}

function isFinalState(state: YarnApplicationState): boolean {
  return state === YarnApplicationState.FINISHED
    || state === YarnApplicationState.FAILED
    || state === YarnApplicationState.KILLED;
}

function isYarnFinalApplicationStatus(value: number): value is YarnFinalApplicationStatus {
  return value === YarnFinalApplicationStatus.UNDEFINED
    || value === YarnFinalApplicationStatus.SUCCEEDED
    || value === YarnFinalApplicationStatus.FAILED
    || value === YarnFinalApplicationStatus.KILLED
    || value === YarnFinalApplicationStatus.ENDED;
}

function applicationStateForFinalStatus(status: YarnFinalApplicationStatus): YarnApplicationState {
  if (status === YarnFinalApplicationStatus.FAILED) return YarnApplicationState.FAILED;
  if (status === YarnFinalApplicationStatus.KILLED) return YarnApplicationState.KILLED;
  return YarnApplicationState.FINISHED;
}

function toTimestamp(value: number): bigint {
  if (!Number.isSafeInteger(value) || value < 0) throw new RangeError(`Invalid YARN clock timestamp: ${value}`);
  return BigInt(value);
}

function toShortUserName(user: string): string {
  return user.split(/[\/@]/, 1)[0] ?? user;
}

function queueIsWithin(queuePath: string, parentPath: string): boolean {
  return queuePath === parentPath || queuePath.startsWith(`${parentPath}.`);
}

function isAsciiPrintable(value: string): boolean {
  return /^[\x20-\x7e]*$/.test(value);
}

function nextNodeResponseId(responseId: number): number {
  return (responseId + 1) & 0x7fffffff;
}

function nextApplicationMasterResponseId(responseId: number): number {
  return (responseId + 1) & 0x7fffffff;
}

function normalizeResourceDimension(value: bigint, increment: bigint, maximum: bigint): bigint {
  const requested = value < increment ? increment : value;
  const rounded = ((requested + increment - 1n) / increment) * increment;
  return rounded > maximum ? maximum : rounded;
}

function resourceRequestKey(priority: number, resourceName: string): string {
  return `${priority}\u0000${resourceName}`;
}

function schedulingRequestKey(priority: number, allocationRequestId: bigint): string {
  return `${priority}\u0000${allocationRequestId}`;
}

function placementConstraintSourceKey(allocationTags: readonly string[]): string {
  return JSON.stringify([...new Set(allocationTags)].sort());
}

function orderSchedulingRequestsByTagPopularity(
  requests: readonly (readonly [string, StoredSchedulingRequest])[],
): readonly (readonly [string, StoredSchedulingRequest])[] {
  const tagPopulations = new Map<string, number>();
  for (const [, stored] of requests) {
    for (const tag of stored.request.allocationTags) {
      tagPopulations.set(tag, (tagPopulations.get(tag) ?? 0) + 1);
    }
  }
  const popularity = (stored: StoredSchedulingRequest): number =>
    stored.request.allocationTags.reduce((maximum, tag) => Math.max(maximum, tagPopulations.get(tag) ?? 0), 0);
  return [...requests].sort(([, left], [, right]) => popularity(right) - popularity(left));
}

function sameSchedulingRequestShape(left: YarnSchedulingRequest, right: YarnSchedulingRequest): boolean {
  const withoutAllocationCount = (request: YarnSchedulingRequest): Buffer => encodeSchedulingRequest({
    ...request,
    ...(request.resourceSizing === undefined
      ? {}
      : { resourceSizing: { ...request.resourceSizing, numAllocations: 0 } }),
  });
  return withoutAllocationCount(left).equals(withoutAllocationCount(right));
}

function containerIdKey(containerId: YarnContainerId): string {
  return `${formatApplicationAttemptId(containerId.applicationAttemptId)}#${containerId.id}`;
}

function sameApplicationAttemptId(left: YarnApplicationAttemptId, right: YarnApplicationAttemptId): boolean {
  return left.attemptId === right.attemptId
    && left.applicationId.id === right.applicationId.id
    && left.applicationId.clusterTimestamp === right.applicationId.clusterTimestamp;
}

function isNodeBlacklisted(locations: ReadonlySet<string>, node: StoredNodeManager): boolean {
  return locations.has(node.nodeId.host)
    || locations.has(nodeIdKey(node.nodeId))
    || locations.has('/default-rack');
}

function nodeLabelExpressionMatches(expression: string, nodeLabel: string, allowNonExclusive = false): boolean {
  return expression.length === 0
    ? nodeLabel.length === 0 || allowNonExclusive
    : expression === nodeLabel;
}

function aclAllowsYarnAdmin(
  acl: string,
  user: string,
  realUser: string | undefined,
  groups: readonly string[],
): boolean {
  if (acl.trim() === '*') return true;
  if (acl.trim().length === 0) return false;
  const separator = acl.search(/\s/u);
  const users = (separator < 0 ? acl : acl.slice(0, separator))
    .split(',')
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
  const allowedGroups = (separator < 0 ? '' : acl.slice(separator + 1))
    .split(',')
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
  return users.includes(user)
    || (realUser !== undefined && users.includes(`~${realUser}`))
    || groups.some((group) => allowedGroups.includes(group));
}

function formatNodeHttpAddress(host: string, port: number): string {
  const formattedHost = host.includes(':') && !host.startsWith('[') ? `[${host}]` : host;
  return `${formattedHost}:${port}`;
}

function createEmptyAllocateResponse(responseId: number) {
  return {
    responseId,
    allocatedContainers: [],
    completedContainerStatuses: [],
    updatedNodes: [],
    nmTokens: [],
    updateErrors: [],
    updatedContainers: [],
    containersFromPreviousAttempts: [],
    rejectedSchedulingRequests: [],
  };
}
