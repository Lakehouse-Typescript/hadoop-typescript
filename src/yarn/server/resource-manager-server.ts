import { createHmac, randomBytes } from 'node:crypto';
import type { ServerOptions as HttpsOptions } from 'node:https';
import { userInfo as getSystemUserInfo } from 'node:os';
import { isDeepStrictEqual } from 'node:util';
import { YarnConfiguration, type Configuration } from '../../common/config/index.js';
import { HadoopGroups, type UserGroupResolver } from '../../common/security/index.js';
import { AccessControlException } from '../../common/fs/errors.js';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  HadoopRpcServer, isHadoopRpcSecurityEnabled, getHadoopRpcKerberosServerOptions,
  createHadoopRpcSecurityPolicy, parseHadoopRpcQop,
  type HadoopRpcKerberosServerOptions,
  type HadoopRpcToken,
  type HadoopRpcTokenResolver,
  type HadoopRpcServerOptions,
} from '../../common/ipc/index.js';
import { parseYarnRpcAddress, parseYarnWebAddress } from '../address.js';
import {
  parseYarnApplicationTimeout, yarnApplicationLifetimeExpiry, yarnApplicationTimeout, YarnApplicationTimeoutError,
} from '../application-timeouts.js';
import { YarnContainerManagementClient } from '../client/container-management-client.js';
import { normalizeYarnResourceUnits } from '../resource-units.js';
import {
  APPLICATION_CLIENT_PROTOCOL_NAME,
  APPLICATION_CLIENT_PROTOCOL_VERSION,
  YarnApplicationState,
  YarnApplicationTimeoutType,
  YarnFinalApplicationStatus,
  YarnLogAggregationStatus,
  applicationIdKey,
  decodeApplicationId,
  decodeApplicationAttemptId,
  decodeApplicationSubmissionContext,
  decodeMoveApplicationAcrossQueuesRequest,
  decodeNewApplicationResponse,
  decodeUpdateApplicationPriorityRequest,
  decodeYarnApplicationTimeoutUpdateRequest,
  encodeApplicationId,
  encodeApplicationReport,
  encodeApplicationSubmissionContext,
  encodeClusterMetrics,
  encodePriority,
  encodeResource,
  encodeYarnApplicationTimeoutUpdates,
  encodeYarnApplicationTimeoutUpdateRequest,
  formatApplicationAttemptId,
  formatApplicationId,
  parseApplicationId,
  parseApplicationAttemptId,
  type YarnResource,
  type YarnResourceInformation,
  type YarnApplicationId,
  type YarnApplicationAttemptId,
  type YarnApplicationReport,
  type YarnApplicationResourceUsage,
  type YarnApplicationSubmissionContext,
} from '../protocol/application-client-protocol.js';
import {
  encodeApplicationAttemptReport, encodeContainerReport, YarnApplicationAttemptState,
  type YarnApplicationAttemptReport, type YarnContainerReport,
} from '../protocol/application-history-protocol.js';
import {
  decodeYarnApplicationsRequest, decodeYarnClusterNodesRequest,
  encodeYarnApplicationsResponse, encodeYarnClusterNodesResponse, YarnApplicationsRequestScope,
  type YarnNodeReport,
} from '../protocol/cluster-listing-protocol.js';
import {
  decodeYarnQueueInfoRequest, encodeYarnQueueInfoResponse, encodeYarnQueueUserAclResponse,
  YarnQueueAcl, type YarnQueueUserAclInfo,
} from '../protocol/queue-protocol.js';
import {
  decodeYarnResourceProfileRequest, encodeYarnResourceProfileResponse,
  encodeYarnResourceProfiles, encodeYarnResourceProfilesResponse, encodeYarnResourceTypeInfo,
  encodeYarnResourceTypeInfoResponse, YarnSchedulerResourceType,
} from '../protocol/resource-profile-protocol.js';
import {
  decodeYarnNodeResourceUpdates, type YarnNodeResourceUpdate,
} from '../protocol/node-resource-protocol.js';
import { encodeYarnStrictPreemptionMessage } from '../protocol/preemption-protocol.js';
import {
  decodeYarnGetGroupsForUserRequest, encodeYarnGetGroupsForUserResponse,
} from '../protocol/user-group-protocol.js';
import {
  decodeYarnRefreshNodesRequest, encodeYarnDecommissioningNodes, YarnDecommissionType,
  type YarnRefreshNodesOptions,
} from '../protocol/node-decommission-protocol.js';
import { YarnNodesList } from './nodes-list.js';
import { YarnNodeAttributesManager } from './node-attributes-manager.js';
import { normalizeYarnDistributedNodeAttributes } from './node-attributes-provider.js';
import type { YarnNodeAttribute } from '../protocol/node-attribute-record.js';
import {
  decodeYarnNodeAttributeHosts, decodeYarnNodeAttributeKeys, decodeYarnNodeAttributeMappingRequest,
  encodeYarnAttributesToNodes, encodeYarnNodeAttributeInfos, encodeYarnNodeToAttributesResponse,
  type YarnAttributeToNodes, type YarnNodeAttributeKey, type YarnNodeToAttributes,
} from '../protocol/node-attribute-protocol.js';
import {
  DEFAULT_YARN_RESOURCE_CALCULATOR_CLASS,
  createYarnResourceCalculator,
  createYarnResource,
  addYarnResources,
  componentwiseMinYarnResources,
  getYarnCountableResourceTypes,
  getYarnResourceValue,
  getYarnResourceTypes,
  multiplyYarnResource,
  scaleYarnResource,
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
  YarnContainerExitStatus,
  YarnContainerState,
  YarnPlacementConstraintCompositeType,
  YarnSchedulingRequestRejectionReason,
  decodeContainerId,
  decodeContainer,
  decodeContainerStatus,
  decodeResourceBlacklistRequest,
  decodeResourceRequest,
  decodeSchedulingRequest,
  encodeContainer,
  encodeContainerStatus,
  encodeContainerTokenIdentifier,
  encodeSchedulingRequest,
  encodeRejectedSchedulingRequest,
  formatContainerId,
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
import { YarnResourceProfiles } from './resource-profiles.js';
import { loadDynamicNodeResources } from './dynamic-node-resources.js';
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
  type YarnResourceManagerWebappAddresses,
} from './resource-manager-webapp.js';
import type { YarnWebAuthenticationOptions, YarnWebIdentity } from './resource-manager-web-authentication.js';
import {
  yarnWebScheduler, YarnWebSchedulerHealth, type YarnWebSchedulerOptions,
} from './resource-manager-web-scheduler.js';
import { buildYarnQueueInfo, type YarnQueueApplicationHistory } from './queue-report.js';
import type { YarnSchedulerActivity } from './scheduler-usage.js';
import {
  yarnWebResource, type YarnWebApplication, type YarnWebApplicationDiagnostics, type YarnWebNode,
  type YarnWebNodeLabelMutation, type YarnWebObject,
} from './resource-manager-web-data.js';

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
const defaultContainerAllocationExpiryIntervalMs = 600_000n;
const defaultMaximumCompletedApplications = 1000;
const defaultApplicationType = 'YARN';
const defaultApplicationName = 'N/A';
const defaultQueue = 'default';
const defaultMaximumApplicationAttempts = 2;
const defaultMaximumApplicationTags = 10;
const defaultMaximumApplicationTagLength = 100;
const defaultApplicationHost = 'N/A';
const containerAllocationExpiryKey = 'yarn.resourcemanager.rm.container-allocation.expiry-interval-ms';
const misspeltContainerAllocationExpiryKey = 'yarn.resourcemanager.container-allocation.expiry-interval-ms';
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
    if (typeName !== 'COUNTABLE') throw new RangeError(`Invalid YARN resource type for ${name}: ${typeName}`);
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
        type: 0,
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
  readonly webappHttpsHost?: string;
  readonly webappHttpsPort?: number;
  readonly webappTls?: HttpsOptions;
  readonly webAuthentication?: YarnWebAuthenticationOptions;
  readonly configuration?: YarnConfiguration;
  readonly groupResolver?: UserGroupResolver;
  readonly clock?: () => number;
  readonly maximumRequestLength?: number;
  readonly tokenResolver?: HadoopRpcTokenResolver;
  readonly kerberos?: HadoopRpcKerberosServerOptions;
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
  readonly submissionQueue: string;
  queue: string;
  readonly name: string;
  readonly applicationType: string;
  readonly applicationTags: readonly string[];
  priority: number;
  readonly applicationMasterContainerSpec: Buffer;
  readonly applicationAcls: readonly Buffer[];
  readonly viewAcl: string;
  readonly modifyAcl: string;
  readonly applicationMasterResource: YarnResource;
  readonly nodeLabelExpression: string;
  readonly applicationMasterNodeLabelExpression: string;
  readonly maximumAttempts: number;
  readonly attemptFailuresValidityInterval: bigint;
  readonly keepContainersAcrossApplicationAttempts: boolean;
  readonly startTime: bigint;
  readonly submitTime: bigint;
  readonly resourceMillis: Map<string, bigint>;
  readonly preemptedResourceMillis: Map<string, bigint>;
  preemptedResource: YarnResource;
  numAMContainersPreempted: number;
  numNonAMContainersPreempted: number;
  lifetimeExpiry: bigint | undefined;
  currentApplicationAttemptId: YarnApplicationAttemptId;
  applicationMasterContainerId: YarnContainerId | undefined;
  applicationMasterNodeId: string;
  applicationMasterNodeHttpAddress: string;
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
  readonly startedAt: bigint;
  reportState: YarnApplicationAttemptState;
  reportHost: string;
  reportRpcPort: number;
  reportTrackingUrl: string;
  reportDiagnostics: string;
  masterContainer: { readonly id: YarnContainerId; readonly nodeId: YarnNodeId; readonly httpAddress: string } | undefined;
  registered: boolean;
  schedulerRunning: boolean;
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
  /** Keyed, like the re-reservation counts, by request priority and allocation request ID. */
  readonly missedNonPartitionedRequestOpportunities: Map<string, number>;
  readonly reReservationCounts: Map<string, number>;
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
  resources: YarnResource;
  resourceUpdatePending: boolean;
  overcommitDeadline: bigint | undefined;
  readonly rackName: string;
  nodeAttributes: ReadonlyMap<string, string>;
  providedNodeAttributes: ReadonlyMap<string, string>;
  readonly resolvedNodeAttributes: ReadonlyMap<string, string>;
  readonly version: string;
  readonly physicalResource: YarnResource | undefined;
  nodeLabel: string;
  lastHeartbeatAt: number;
  lastHealthReportTime: bigint;
  lastResponseId: number;
  lastHeartbeatResponse: Buffer;
  readonly containersToCleanup: Map<string, YarnContainerId>;
  readonly runningApplications: Set<string>;
  healthy: boolean;
  decommissionStartedAt: number | undefined;
  decommissionTimeoutSeconds: number | undefined;
  reservation: StoredNodeReservation | undefined;
  state: YarnNodeState;
  healthReport: string;
  containersUtilization: YarnResourceUtilization | undefined;
  nodeUtilization: YarnResourceUtilization | undefined;
}

interface StoredNodeReservation {
  readonly attempt: StoredApplicationAttempt;
  readonly applicationMaster: boolean;
  readonly requestKey: string;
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
  readonly allocatedAt: bigint;
  state: YarnContainerState;
  /** Whether the NodeManager has reported this container; one that nobody starts expires. */
  launched: boolean;
}

interface ApplicationResources {
  readonly containers: ReadonlyMap<StoredApplication, readonly StoredContainer[]>;
  readonly reservations: ReadonlyMap<StoredApplication, readonly YarnResource[]>;
  readonly cluster: YarnResource;
  readonly now: bigint;
}

/** ResourceManager client protocol over Hadoop IPC with Hadoop's default in-memory recovery model. */
export class YarnResourceManagerServer {
  readonly #configuration: YarnConfiguration;
  readonly #resourceCalculator: YarnResourceCalculator;
  readonly #placementConstraintHandler: PlacementConstraintHandler;
  readonly #reservationSystemEnabled: boolean;
  #reservationSystem: CapacityReservationSystem | undefined;
  readonly #placementConstraintRetryAttempts: number;
  readonly #placementConstraintAlgorithmIterator: PlacementConstraintAlgorithmIterator;
  readonly #placementAlgorithm: YarnPlacementAlgorithm | undefined;
  readonly #nodeRackResolver: (nodeId: YarnNodeId) => string;
  readonly #nodeAttributesResolver: (nodeId: YarnNodeId) => Readonly<Record<string, string>>;
  readonly #nodeAttributesManager: YarnNodeAttributesManager;
  readonly #clock: () => number;
  readonly #clusterTimestamp: bigint;
  readonly #maximumCapability: YarnResource;
  readonly #maximumApplicationTags: number;
  readonly #maximumApplicationTagLength: number;
  readonly #minimumCapability: YarnResource;
  readonly #resourceProfiles: YarnResourceProfiles;
  #dynamicNodeResources: ReadonlyMap<string, YarnNodeResourceUpdate>;
  #nodesList: YarnNodesList;
  #nodeListRefresh: Promise<void> = Promise.resolve();
  readonly #schedulerResourceTypes: readonly YarnSchedulerResourceType[];
  #capacityScheduler: CapacitySchedulerQueues;
  readonly #reservationsContinueLooking: boolean;
  readonly #nodeLabelManager: YarnNodeLabelManager;
  readonly #nodeLabelsMappingProvider: YarnNodeLabelsMappingProvider | undefined;
  readonly #nodeLabelsProviderFetchIntervalMs: bigint;
  readonly #nodeLabelsNewNodeUpdateIntervalMs: bigint;
  readonly #groups: HadoopGroups;
  readonly #daemonUser = toShortUserName(getSystemUserInfo().username);
  #adminAcl: string;
  #capacitySchedulerQueueMappings: CapacitySchedulerQueueMappings;
  readonly #nodeHeartbeatIntervalMs: bigint;
  readonly #nodeLivenessExpiryMs: bigint;
  readonly #applicationMasterLivenessExpiryMs: bigint;
  readonly #applicationMasterLivenessMonitorIntervalMs: number;
  readonly #containerAllocationExpiryIntervalMs: bigint;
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
  readonly #applicationMasterLaunchClients = new Set<YarnContainerManagementClient>();
  readonly #completedApplications = new Set<StoredApplication>();
  readonly #evictedApplications = new Map<string, YarnQueueApplicationHistory>();
  readonly #maximumCompletedApplications: number;
  readonly #nodeManagers = new Map<string, StoredNodeManager>();
  readonly #reportedNodeAttributes = new Map<string, readonly YarnNodeAttribute[]>();
  readonly #newlyRegisteredNodeLabels = new Map<string, bigint>();
  readonly #containers = new Map<string, StoredContainer>();
  readonly #webSchedulerHealth = new YarnWebSchedulerHealth();
  readonly #allocationTags = new YarnAllocationTagsManager();
  readonly #globalPlacementConstraintMappings = new Map<string, YarnPlacementConstraint>();
  readonly #amrmTokenMasterKey = randomBytes(32);
  readonly #amrmTokenKeyId = 1;
  #applicationMasterLivenessTimer: ReturnType<typeof setInterval> | undefined;
  #containerAllocationTimer: ReturnType<typeof setInterval> | undefined;
  #applicationTimeoutMonitor: ReturnType<typeof setInterval> | undefined;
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
    this.#adminAcl = this.#configuration.get('yarn.admin.acl', '*');
    const resourceCalculatorClass = this.#configuration.getTrimmed(
      'yarn.scheduler.capacity.resource-calculator',
      DEFAULT_YARN_RESOURCE_CALCULATOR_CLASS,
    ) || DEFAULT_YARN_RESOURCE_CALCULATOR_CLASS;
    this.#resourceCalculator = createYarnResourceCalculator(
      resourceCalculatorClass,
      options.resourceCalculators,
    );
    this.#schedulerResourceTypes = resourceCalculatorClass === DEFAULT_YARN_RESOURCE_CALCULATOR_CLASS
      ? [YarnSchedulerResourceType.MEMORY]
      : [YarnSchedulerResourceType.MEMORY, YarnSchedulerResourceType.CPU];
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
    this.#nodeAttributesManager = new YarnNodeAttributesManager(this.#configuration);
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
    this.#resourceProfiles = new YarnResourceProfiles(
      this.#configuration, this.#minimumCapability, this.#maximumCapability,
    );
    this.#dynamicNodeResources = loadDynamicNodeResources(this.#configuration, this.#maximumCapability);
    this.#nodesList = new YarnNodesList(this.#configuration);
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
    this.#applicationMasterLivenessMonitorIntervalMs = monitorIntervalMs(this.#applicationMasterLivenessExpiryMs);
    // Earlier releases read a misspelt name. It still applies when the real one has only its default value.
    const allocationExpirySources = this.#configuration.getPropertySources(containerAllocationExpiryKey);
    const allocationExpiryConfigured = allocationExpirySources?.some((source) => source !== 'yarn-default.xml') ?? false;
    const containerAllocationExpiryInterval = this.#configuration.getLong(
      !allocationExpiryConfigured && this.#configuration.has(misspeltContainerAllocationExpiryKey)
        ? misspeltContainerAllocationExpiryKey : containerAllocationExpiryKey,
      defaultContainerAllocationExpiryIntervalMs,
    );
    this.#containerAllocationExpiryIntervalMs = containerAllocationExpiryInterval > 0n
      ? containerAllocationExpiryInterval
      : defaultContainerAllocationExpiryIntervalMs;
    this.#maximumCompletedApplications = Math.max(0, this.#configuration.getInt(
      'yarn.resourcemanager.max-completed-applications',
      defaultMaximumCompletedApplications,
    ));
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
    const webappHttpsAddress = parseYarnWebAddress(this.#configuration.getTrimmed(
      'yarn.resourcemanager.webapp.https.address', '0.0.0.0:8090',
    ));
    const webappPolicy = this.#configuration.getTrimmed('yarn.http.policy', 'HTTP_ONLY').toUpperCase();
    if (!['HTTP_ONLY', 'HTTPS_ONLY', 'HTTP_AND_HTTPS'].includes(webappPolicy)) {
      throw new RangeError('Invalid YARN HTTP policy: ' + webappPolicy);
    }
    const configuredBindHost = this.#configuration.getTrimmed('yarn.resourcemanager.bind-host');
    const secureRpc = isHadoopRpcSecurityEnabled(this.#configuration);
    const protection = parseHadoopRpcQop(this.#configuration.getTrimmed('hadoop.rpc.protection', 'authentication'));
    const securityConfiguration = yarnRpcSecurityConfiguration(this.#configuration);
    const securityPolicies: ReturnType<typeof createHadoopRpcSecurityPolicy>[] = [];
    const createSecurityPolicy = (kerberos?: HadoopRpcKerberosServerOptions) => {
      const policy = createHadoopRpcSecurityPolicy(securityConfiguration, kerberos, this.#groups);
      securityPolicies.push(policy);
      return policy;
    };
    const serviceAuthorizationEnabled = securityConfiguration.getBoolean('hadoop.security.authorization', false);
    const refreshSecurityConfiguration = (serviceAcls: boolean): void => {
      if (serviceAcls && !serviceAuthorizationEnabled) throw new IOException('Hadoop service authorization is disabled');
      const next = yarnRpcSecurityConfiguration(this.#configuration.reloaded());
      for (const policy of securityPolicies) {
        if (serviceAcls) policy.refreshServiceAcls(next);
        else policy.refreshProxyUserConfiguration(next);
      }
    };
    const rpcSecurity = (host: string): Partial<HadoopRpcServerOptions> => {
      const kerberos = options.kerberos ?? getHadoopRpcKerberosServerOptions(
        this.#configuration, 'yarn.resourcemanager.principal', 'yarn.resourcemanager.keytab', host,
      );
      return {
        requireSaslAuthentication: secureRpc, protection,
        ...createSecurityPolicy(kerberos),
        ...(kerberos === undefined ? {} : { kerberos }),
      };
    };
    const rpcHost = options.host ?? address.host;
    const resourceTrackerHost = options.resourceTrackerHost ?? options.host ?? resourceTrackerAddress.host;
    const schedulerHost = options.schedulerHost ?? options.host ?? schedulerAddress.host;
    const adminHost = options.adminHost ?? options.host ?? adminAddress.host;
    const rpcOptions: HadoopRpcServerOptions = {
      ...rpcSecurity(rpcHost),
      host: rpcHost,
      port: options.port ?? address.port,
      ...(options.maximumRequestLength === undefined
        ? {}
        : { maximumRequestLength: options.maximumRequestLength }),
      ...(options.tokenResolver === undefined ? {} : { tokenResolver: options.tokenResolver }),
    };
    this.#rpc = new HadoopRpcServer(rpcOptions);
    const resourceTrackerOptions: HadoopRpcServerOptions = {
      ...rpcSecurity(resourceTrackerHost),
      host: resourceTrackerHost,
      port: options.resourceTrackerPort ?? resourceTrackerAddress.port,
      ...(options.maximumRequestLength === undefined
        ? {}
        : { maximumRequestLength: options.maximumRequestLength }),
    };
    this.#resourceTrackerRpc = new HadoopRpcServer(resourceTrackerOptions);
    const applicationMasterOptions: HadoopRpcServerOptions = {
      ...rpcSecurity(schedulerHost),
      host: schedulerHost,
      port: options.schedulerPort ?? schedulerAddress.port,
      ...(options.maximumRequestLength === undefined
        ? {}
        : { maximumRequestLength: options.maximumRequestLength }),
      tokenResolver: (identifier) => options.tokenResolver?.(identifier)
        ?? this.resolveApplicationMasterToken(identifier),
    };
    this.#applicationMasterRpc = new HadoopRpcServer(applicationMasterOptions);
    const adminOptions: HadoopRpcServerOptions = {
      ...rpcSecurity(adminHost),
      host: adminHost,
      port: options.adminPort ?? adminAddress.port,
      ...(options.maximumRequestLength === undefined
        ? {}
        : { maximumRequestLength: options.maximumRequestLength }),
      ...(options.tokenResolver === undefined ? {} : { tokenResolver: options.tokenResolver }),
    };
    this.#adminRpc = new HadoopRpcServer(adminOptions);
    const webappHost = options.webappHost ?? options.host
      ?? (configuredBindHost === undefined || configuredBindHost.length === 0 ? webappAddress.host : configuredBindHost);
    const webappHttpsHost = options.webappHttpsHost ?? options.webappHost ?? options.host
      ?? (configuredBindHost === undefined || configuredBindHost.length === 0 ? webappHttpsAddress.host : configuredBindHost);
    const webappAuthHost = webappPolicy === 'HTTPS_ONLY' ? webappHttpsHost : webappHost;
    const configuredWebPrincipal = this.#configuration.getTrimmed('yarn.resourcemanager.webapp.spnego-principal', '')
      || (this.#configuration.getTrimmed('hadoop.http.authentication.type', 'simple').toLowerCase() === 'kerberos'
        ? this.#configuration.getTrimmed('hadoop.http.authentication.kerberos.principal', '') : '');
    const webPolicyKerberos = options.webAuthentication?.kerberos
      ?? (configuredWebPrincipal.length > 0 ? { principal: configuredWebPrincipal } : options.kerberos
        ?? getHadoopRpcKerberosServerOptions(
          this.#configuration, 'yarn.resourcemanager.principal', 'yarn.resourcemanager.keytab', webappAuthHost,
        ));
    const webGssApi = options.webAuthentication?.kerberos?.gssApi
      ?? options.webAuthentication?.gssApi ?? options.kerberos?.gssApi;
    const webPolicyOptions = webPolicyKerberos === undefined ? undefined : {
      ...webPolicyKerberos, ...(webGssApi === undefined ? {} : { gssApi: webGssApi }),
    };
    this.#webapp = new YarnResourceManagerWebApp({
      host: webappHost,
      port: options.webappPort ?? webappAddress.port,
      httpEnabled: webappPolicy !== 'HTTPS_ONLY',
      ...(webappPolicy === 'HTTP_ONLY' ? {} : {
        httpsAddress: {
          host: webappHttpsHost,
          port: options.webappHttpsPort ?? (webappPolicy === 'HTTPS_ONLY' ? options.webappPort : undefined)
            ?? webappHttpsAddress.port,
        },
      }),
      ...(options.webappTls === undefined ? {} : { tls: options.webappTls }),
      hostname: webappAuthHost,
      configuration: this.#configuration,
      authenticationPolicy: createSecurityPolicy(webPolicyOptions),
      authentication: { ...options.webAuthentication, ...(webGssApi === undefined ? {} : { gssApi: webGssApi }) },
      getNodeLabelPartitions: () => this.getNodeLabelPartitions(),
      getClusterInfo: () => this.getWebClusterInfo(),
      getClusterMetrics: () => this.getWebClusterMetrics(),
      getScheduler: () => this.getWebScheduler(),
      getApplications: (identity) => this.getWebApplications(identity),
      getApplication: (id, identity) => this.getWebApplication(id, identity),
      getApplicationDiagnostics: (id, identity, includeContainers) => this.getWebApplicationDiagnostics(id, identity, includeContainers),
      getNodes: () => this.getWebNodes(),
      getNodeLabels: () => this.#nodeLabelManager.getClusterNodeLabels(),
      getNodeLabelsForNode: (nodeId) => {
        const name = this.#nodeLabelManager.getNodeLabel(nodeId);
        return this.#nodeLabelManager.getClusterNodeLabels().filter((label) => label.name === name);
      },
      getNodeToLabels: () => this.#nodeLabelManager.getNodeToLabels(this.getRegisteredNodeIds()),
      mutateNodeLabels: (mutation, identity) => this.mutateWebNodeLabels(mutation, identity),
      newApplication: () => {
        const result = decodeNewApplicationResponse(this.getNewApplication());
        return { id: formatApplicationId(result.applicationId), maximumCapability: result.maximumCapability };
      },
      submitApplication: async (application, identity) => {
        const request = new ProtobufWriter().writeMessage(1, encodeApplicationSubmissionContext(application)).toBuffer();
        await this.submitApplication(request, identity.user, identity.realUser);
      },
      killApplication: (id, identity, diagnostics) => this.killWebApplication(id, identity, diagnostics),
      moveApplication: (id, queue, identity) => this.moveApplication(
        parseApplicationId(id), queue, identity.user, identity.realUser,
      ),
      updateApplicationPriority: (id, priority, identity) => this.updateApplicationPriority(
        parseApplicationId(id), priority, identity.user, identity.realUser,
      ),
      getApplicationTimeout: (id) => this.getWebApplicationTimeout(id),
      updateApplicationTimeout: async (id, expiry, identity) => {
        const applicationId = parseApplicationId(id);
        const request = encodeYarnApplicationTimeoutUpdateRequest(applicationId, new Map([[YarnApplicationTimeoutType.LIFETIME, expiry]]));
        await this.updateApplicationTimeouts(request, identity.user, identity.realUser);
        return this.getWebApplicationTimeout(id)!;
      },
    });
    this.#rpc.registerProtocol({
      protocolName: APPLICATION_CLIENT_PROTOCOL_NAME,
      protocolVersion: APPLICATION_CLIENT_PROTOCOL_VERSION,
      methods: {
        getClusterNodeAttributes: () => encodeYarnNodeAttributeInfos(
          this.getAttributeToNodes([]).map(({ attribute }) => ({ ...attribute, type: 'STRING' })),
        ),
        getNodesToAttributes: (request) => encodeYarnNodeToAttributesResponse(
          this.getNodeAttributeMappings(decodeYarnNodeAttributeHosts(request)),
        ),
        getAttributesToNodes: (request) => encodeYarnAttributesToNodes(
          this.getAttributeToNodes(decodeYarnNodeAttributeKeys(request)),
        ),
        getNewApplication: () => this.getNewApplication(),
        getNewReservation: () => this.getNewReservation(),
        submitReservation: (request, context) => this.submitReservation(
          request,
          context.shortUserName ?? context.userInfo?.effectiveUser,
          context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        updateReservation: (request, context) => this.updateReservation(
          request,
          context.shortUserName ?? context.userInfo?.effectiveUser,
          context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        deleteReservation: (request, context) => this.deleteReservation(
          request,
          context.shortUserName ?? context.userInfo?.effectiveUser,
          context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        listReservations: (request, context) => this.listReservations(
          request,
          context.shortUserName ?? context.userInfo?.effectiveUser,
          context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        getApplicationReport: (request, context) => this.getApplicationReport(
          request, context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        getApplications: (request, context) => this.getApplications(
          request, context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        getQueueInfo: (request, context) => this.getQueueInfo(
          request, context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        getQueueUserAcls: (_request, context) => this.getQueueUserAcls(
          context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        getResourceProfiles: () => encodeYarnResourceProfilesResponse(this.#resourceProfiles.getProfiles()),
        getResourceProfile: (request) => encodeYarnResourceProfileResponse(
          this.#resourceProfiles.getProfile(decodeYarnResourceProfileRequest(request)),
        ),
        getResourceTypeInfo: () => encodeYarnResourceTypeInfoResponse(this.#resourceProfiles.types),
        getClusterNodes: (request) => this.getClusterNodes(request),
        getApplicationAttemptReport: (request, context) => this.getApplicationAttemptReport(
          request, context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        getApplicationAttempts: (request, context) => this.getApplicationAttempts(
          request, context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        getContainerReport: (request, context) => this.getContainerReport(
          request, context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        getContainers: (request, context) => this.getContainers(
          request, context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        submitApplication: (request, context) => this.submitApplication(
          request,
          context.shortUserName ?? context.userInfo?.effectiveUser,
          context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        forceKillApplication: (request, context) => this.forceKillApplication(
          request,
          context.shortUserName ?? context.userInfo?.effectiveUser,
          context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        moveApplicationAcrossQueues: async (request, context) => {
          const { applicationId, targetQueue } = decodeMoveApplicationAcrossQueuesRequest(request);
          await this.moveApplication(applicationId, targetQueue,
            context.shortUserName ?? context.userInfo?.effectiveUser,
            context.shortRealUserName ?? context.userInfo?.realUser);
          return Buffer.alloc(0);
        },
        updateApplicationPriority: async (request, context) => {
          const { applicationId, priority } = decodeUpdateApplicationPriorityRequest(request);
          const updated = await this.updateApplicationPriority(applicationId, priority,
            context.shortUserName ?? context.userInfo?.effectiveUser,
            context.shortRealUserName ?? context.userInfo?.realUser);
          return new ProtobufWriter().writeMessage(1, encodePriority(updated)).toBuffer();
        },
        updateApplicationTimeouts: (request, context) => this.updateApplicationTimeouts(
          request, context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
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
        mapAttributesToNodes: async (request, context) => {
          await this.authorizeYarnAdmin(
            context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
          );
          const mapping = decodeYarnNodeAttributeMappingRequest(request);
          await this.#nodeAttributesManager.update(mapping, new Set([...this.#nodeManagers.values()].map((node) => node.nodeId.host)));
          for (const node of this.#nodeManagers.values()) {
            node.nodeAttributes = this.#nodeAttributesManager.getAttributes(node.nodeId.host, node.providedNodeAttributes);
          }
          return Buffer.alloc(0);
        },
        refreshSuperUserGroupsConfiguration: async (_request, context) => {
          await this.authorizeYarnAdmin(
            context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
          );
          refreshSecurityConfiguration(false);
          return Buffer.alloc(0);
        },
        refreshServiceAcls: async (_request, context) => {
          await this.authorizeYarnAdmin(
            context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
          );
          refreshSecurityConfiguration(true);
          return Buffer.alloc(0);
        },
        refreshNodes: async (request, context) => {
          await this.authorizeYarnAdmin(
            context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
          );
          await this.refreshNodes(decodeYarnRefreshNodesRequest(request));
          return Buffer.alloc(0);
        },
        checkForDecommissioningNodes: async (_request, context) => {
          await this.authorizeYarnAdmin(
            context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
          );
          return encodeYarnDecommissioningNodes([...this.#nodeManagers.values()]
            .filter((node) => node.state === YarnNodeState.DECOMMISSIONING).map((node) => node.nodeId));
        },
        refreshQueues: async (_request, context) => {
          await this.authorizeYarnAdmin(
            context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
          );
          this.refreshQueues();
          return Buffer.alloc(0);
        },
        refreshAdminAcls: async (_request, context) => {
          await this.authorizeYarnAdmin(
            context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
          );
          this.#adminAcl = this.#configuration.reloaded().get('yarn.admin.acl', '*');
          return Buffer.alloc(0);
        },
        refreshClusterMaxPriority: async (_request, context) => {
          await this.authorizeYarnAdmin(
            context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
          );
          this.#capacityScheduler.refreshClusterMaxPriority(this.#configuration.reloaded());
          return Buffer.alloc(0);
        },
        getGroupsForUser: async (request, context) => {
          await this.authorizeYarnAdmin(
            context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
          );
          const user = decodeYarnGetGroupsForUserRequest(request);
          const shortUser = adminOptions.mapUserName?.(user) ?? toShortUserName(user);
          return encodeYarnGetGroupsForUserResponse(await this.getGroupsForAdminAcl(shortUser));
        },
        refreshUserToGroupsMappings: async (_request, context) => {
          await this.authorizeYarnAdmin(
            context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
          );
          await this.#groups.refresh();
          return Buffer.alloc(0);
        },
        updateNodeResource: async (request, context) => {
          await this.authorizeYarnAdmin(
            context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
          );
          this.applyNodeResourceUpdates(decodeYarnNodeResourceUpdates(request));
          return Buffer.alloc(0);
        },
        refreshNodesResources: async (_request, context) => {
          await this.authorizeYarnAdmin(
            context.shortUserName ?? context.userInfo?.effectiveUser, context.shortRealUserName ?? context.userInfo?.realUser,
          );
          const updates = loadDynamicNodeResources(this.#configuration.reloaded(), this.#maximumCapability);
          this.applyNodeResourceUpdates([...updates.values()]);
          this.#dynamicNodeResources = updates;
          return Buffer.alloc(0);
        },
        addToClusterNodeLabels: (request, context) => this.addToClusterNodeLabels(
          request,
          context.shortUserName ?? context.userInfo?.effectiveUser,
          context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        removeFromClusterNodeLabels: (request, context) => this.removeFromClusterNodeLabels(
          request,
          context.shortUserName ?? context.userInfo?.effectiveUser,
          context.shortRealUserName ?? context.userInfo?.realUser,
        ),
        replaceLabelsOnNodes: (request, context) => this.replaceLabelsOnNodes(
          request,
          context.shortUserName ?? context.userInfo?.effectiveUser,
          context.shortRealUserName ?? context.userInfo?.realUser,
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
      await this.#nodeAttributesManager.initialize();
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
      this.#containerAllocationTimer = setInterval(
        () => this.expireUnusedContainers(),
        monitorIntervalMs(this.#containerAllocationExpiryIntervalMs),
      );
      this.#containerAllocationTimer.unref();
      const configuredTimeoutInterval = this.#configuration.getLong(
        'yarn.resourcemanager.application-timeouts.monitor.interval-ms', 3000n,
      );
      const timeoutInterval = configuredTimeoutInterval <= 0n ? 3000n : configuredTimeoutInterval;
      this.#applicationTimeoutMonitor = setInterval(
        () => this.expireApplicationTimeouts(), Number(timeoutInterval > 2_147_483_647n ? 2_147_483_647n : timeoutInterval),
      );
      this.#applicationTimeoutMonitor.unref();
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
        this.scheduleReservationPlanFollower();
      }
      if (this.#nodeLabelsProviderStarted) this.scheduleNodeLabelsUpdate();
    } catch (error) {
      this.#closed = true;
      if (this.#containerAllocationTimer !== undefined) {
        clearInterval(this.#containerAllocationTimer);
        this.#containerAllocationTimer = undefined;
      }
      if (this.#applicationMasterLivenessTimer !== undefined) {
        clearInterval(this.#applicationMasterLivenessTimer);
        this.#applicationMasterLivenessTimer = undefined;
      }
      if (this.#applicationTimeoutMonitor !== undefined) {
        clearInterval(this.#applicationTimeoutMonitor);
        this.#applicationTimeoutMonitor = undefined;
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
        this.#nodeAttributesManager.close(),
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

  getWebappAddresses(): YarnResourceManagerWebappAddresses {
    return this.#webapp.getAddresses();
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
    for (const client of this.#applicationMasterLaunchClients) client.close();
    if (this.#containerAllocationTimer !== undefined) {
      clearInterval(this.#containerAllocationTimer);
      this.#containerAllocationTimer = undefined;
    }
    if (this.#applicationMasterLivenessTimer !== undefined) {
      clearInterval(this.#applicationMasterLivenessTimer);
      this.#applicationMasterLivenessTimer = undefined;
    }
    if (this.#applicationTimeoutMonitor !== undefined) {
      clearInterval(this.#applicationTimeoutMonitor);
      this.#applicationTimeoutMonitor = undefined;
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
      this.#nodeAttributesManager.close(),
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

  private applyNodeResourceUpdates(updates: readonly YarnNodeResourceUpdate[]): void {
    const validated = updates.map((update) => {
      const key = nodeIdKey(update.nodeId);
      const node = this.#nodeManagers.get(key);
      if (node === undefined || (node.state !== YarnNodeState.RUNNING && node.state !== YarnNodeState.UNHEALTHY
        && node.state !== YarnNodeState.DECOMMISSIONING)) {
        throw new IOException('Resource update failed on an unrecognized node: ' + key);
      }
      const resource = update.resource;
      if (resource.memory < 0n || !Number.isInteger(resource.virtualCores) || resource.virtualCores < 0
        || resource.virtualCores > 2_147_483_647) {
        throw new IOException('Invalid resource capacity for node ' + key);
      }
      const known = new Set(getYarnResourceTypes(this.#maximumCapability));
      const seen = new Set<string>();
      for (const information of resource.resourceValueMap ?? []) {
        if (!known.has(information.name) || seen.has(information.name) || information.value < 0n
          || (information.name === 'memory-mb' && information.value !== resource.memory)
          || (information.name === 'vcores' && information.value !== BigInt(resource.virtualCores))) {
          throw new IOException('Invalid resource type for node ' + key + ': ' + information.name);
        }
        seen.add(information.name);
      }
      const canonical = this.normalizeNodeResourceUnits(resource, key);
      const normalized = createYarnResource(new Map([...known].map((name) => [name, getYarnResourceValue(canonical, name)])),
        this.#maximumCapability, canonical);
      return { node, resource: normalized, timeout: update.overCommitTimeoutMs ?? -1 };
    });
    const now = toTimestamp(this.#clock());
    for (const { node, resource, timeout } of validated) {
      const changed = getYarnResourceTypes(node.resources, resource)
        .some((name) => getYarnResourceValue(node.resources, name) !== getYarnResourceValue(resource, name));
      if (!changed) continue;
      node.resources = resource;
      node.resourceUpdatePending = true;
      node.overcommitDeadline = timeout < 0 ? undefined : now + BigInt(timeout);
      if (node.reservation !== undefined && !this.#resourceCalculator.fitsIn(node.reservation.resource, resource)) {
        this.clearNodeReservation(node);
      }
      if (timeout === 0) this.enforceNodeOvercommit(node);
    }
  }

  private normalizeNodeResourceUnits(resource: YarnResource, node: string): YarnResource {
    try {
      return normalizeYarnResourceUnits(resource, this.#maximumCapability);
    } catch (error) {
      throw new IOException('Invalid resource units for node ' + node + ': ' + (error instanceof Error ? error.message : String(error)), { cause: error });
    }
  }

  private nodeOvercommitCandidates(node: StoredNodeManager): StoredContainer[] {
    const key = nodeIdKey(node.nodeId);
    // Reverse insertion order so the stable sort prefers newer allocations on ties.
    const containers = [...this.#containers.values()].filter((container) => container.nodeKey === key).reverse()
      .sort((left, right) => Number(left.applicationMaster) - Number(right.applicationMaster)
        || (left.allocatedAt > right.allocatedAt ? -1 : left.allocatedAt < right.allocatedAt ? 1 : 0));
    let used = sumYarnResources(containers.map((container) => container.resource));
    const candidates: StoredContainer[] = [];
    for (const container of containers) {
      if (this.#resourceCalculator.fitsIn(used, node.resources)) break;
      candidates.push(container);
      used = subtractNonNegativeYarnResources(used, container.resource);
    }
    return candidates;
  }

  private enforceNodeOvercommit(node: StoredNodeManager): void {
    if (node.overcommitDeadline === undefined || node.overcommitDeadline > toTimestamp(this.#clock())) return;
    for (const container of this.nodeOvercommitCandidates(node)) {
      const status = encodeContainerStatus({
        containerId: container.containerId, state: YarnContainerState.COMPLETE,
        diagnostics: 'Container preempted after node resource capacity was reduced',
        exitStatus: YarnContainerExitStatus.PREEMPTED, capability: container.resource,
      });
      this.completeContainer(container, status, true);
    }
  }

  private strictPreemptions(attempt: StoredApplicationAttempt): YarnContainerId[] {
    const now = toTimestamp(this.#clock());
    const containers: YarnContainerId[] = [];
    for (const node of this.#nodeManagers.values()) {
      if (node.overcommitDeadline === undefined || node.overcommitDeadline <= now) continue;
      for (const container of this.nodeOvercommitCandidates(node)) {
        if (container.attempt === attempt) containers.push(container.containerId);
      }
    }
    return containers;
  }

  private async authorizeYarnAdmin(effectiveUser: string | undefined, realUser: string | undefined): Promise<void> {
    const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const proxyUser = realUser === undefined ? undefined : toShortUserName(realUser);
    if (user === this.#daemonUser) return;
    const acl = this.#adminAcl;
    if (aclAllowsYarnAdmin(acl, user, proxyUser, [])) return;
    if (aclAllowsYarnAdmin(acl, user, proxyUser, await this.getGroupsForAdminAcl(user))) return;
    throw new AccessControlException(`User ${user} is not authorized to administer the YARN ResourceManager`);
  }

  private getProvidedNodeAttributes(host: string, resolved: ReadonlyMap<string, string>): ReadonlyMap<string, string> {
    const attributes = new Map(resolved);
    for (const attribute of this.#reportedNodeAttributes.get(host) ?? []) {
      attributes.set(attribute.prefix + '/' + attribute.name, attribute.value);
    }
    return attributes;
  }

  private updateReportedNodeAttributes(host: string, attributes: readonly YarnNodeAttribute[]): void {
    const normalized = normalizeYarnDistributedNodeAttributes(attributes);
    this.#reportedNodeAttributes.set(host, normalized);
    for (const node of this.#nodeManagers.values()) {
      if (node.nodeId.host !== host) continue;
      node.providedNodeAttributes = this.getProvidedNodeAttributes(host, node.resolvedNodeAttributes);
      node.nodeAttributes = this.#nodeAttributesManager.getAttributes(host, node.providedNodeAttributes);
    }
  }

  private getNodeAttributeMappings(hosts: readonly string[] = []): YarnNodeToAttributes[] {
    const mappings = new Map<string, ReadonlyMap<string, string>>();
    for (const host of this.#nodeAttributesManager.getHosts()) {
      mappings.set(host, this.#nodeAttributesManager.getAttributes(host, new Map()));
    }
    for (const node of this.#nodeManagers.values()) mappings.set(node.nodeId.host, node.nodeAttributes);
    const filter = new Set(hosts);
    return [...mappings].filter(([host]) => filter.size === 0 || filter.has(host))
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([node, attributes]) => ({
        node,
        attributes: [...attributes].map(([key, value]) => {
          const separator = key.indexOf('/');
          return {
            prefix: separator < 0 ? 'rm.yarn.io' : key.slice(0, separator),
            name: separator < 0 ? key : key.slice(separator + 1),
            value,
          };
        }),
      }));
  }

  private getAttributeToNodes(keys: readonly YarnNodeAttributeKey[]): YarnAttributeToNodes[] {
    const filter = new Set(keys.map((key) => key.prefix + '/' + key.name));
    const mappings = new Map<string, { attribute: YarnNodeAttributeKey; nodes: Array<{ host: string; value: string }> }>();
    for (const { node, attributes } of this.getNodeAttributeMappings()) {
      for (const { prefix, name, value } of attributes) {
        const key = prefix + '/' + name;
        if (filter.size > 0 && !filter.has(key)) continue;
        const mapping = mappings.get(key) ?? { attribute: { prefix, name }, nodes: [] };
        mapping.nodes.push({ host: node, value });
        mappings.set(key, mapping);
      }
    }
    return [...mappings.values()];
  }

  private refreshQueues(): void {
    const configuration = this.#configuration.reloaded();
    const applications = [...this.#applications.entries()]
      .filter(([, application]) => !isFinalState(application.state))
      .map(([applicationKey, application]) => ({
        applicationKey, queuePath: application.queue, submitTime: application.submitTime,
      }));
    const scheduler = this.#capacityScheduler.reconfigured(configuration, applications);
    const mappings = new CapacitySchedulerQueueMappings(configuration, scheduler, this.#groups);
    const reservations = this.#reservationSystem?.reconfigured(configuration, scheduler);
    const moves: Array<readonly [string, string, readonly string[]]> = [];
    reservations?.synchronizePlanQueues((from, to, keys) => {
      for (const key of keys) scheduler.unregisterApplication(key);
      moves.push([from, to, keys]);
    });

    this.#capacityScheduler = scheduler;
    this.#capacitySchedulerQueueMappings = mappings;
    this.#reservationSystem = reservations;
    for (const [from, to, keys] of moves) this.moveReservationApplicationsOnExpiry(from, to, keys);
    this.#lastReservationPlanFollowerError = undefined;
    if (this.#reservationSystemPlanFollowerTimer !== undefined) this.scheduleReservationPlanFollower();
  }

  private refreshNodes(options: YarnRefreshNodesOptions): Promise<void> {
    const refresh = this.#nodeListRefresh.then(async () => {
      const mode = options.decommissionType ?? YarnDecommissionType.NORMAL;
      if (mode === YarnDecommissionType.FORCEFUL) {
        for (const node of this.#nodeManagers.values()) {
          if (node.state === YarnNodeState.DECOMMISSIONING) this.decommissionNode(node, 'Forced decommission');
        }
        return;
      }
      const next = new YarnNodesList(this.#configuration.reloaded());
      const addresses = new Map<string, string>();
      for (;;) {
        const hosts = [...new Set([...this.#nodeManagers.values()].map((node) => node.nodeId.host))]
          .filter((host) => !addresses.has(host));
        if (hosts.length === 0) break;
        await Promise.all(hosts.map(async (host) => { addresses.set(host, await next.resolve(host)); }));
      }
      this.#nodesList = next;
      const now = this.#clock();
      toTimestamp(now);
      for (const node of this.#nodeManagers.values()) {
        const host = node.nodeId.host;
        const valid = next.isValid(host, addresses.get(host) ?? host);
        if (valid) {
          if (node.state === YarnNodeState.DECOMMISSIONING) {
            node.state = node.healthy ? YarnNodeState.RUNNING : YarnNodeState.UNHEALTHY;
            node.decommissionStartedAt = undefined;
            node.decommissionTimeoutSeconds = undefined;
          }
          continue;
        }
        if (node.state !== YarnNodeState.RUNNING && node.state !== YarnNodeState.UNHEALTHY
          && node.state !== YarnNodeState.DECOMMISSIONING) continue;
        if (mode === YarnDecommissionType.NORMAL) {
          this.decommissionNode(node, 'Node excluded by ResourceManager');
        } else {
          if (node.state !== YarnNodeState.DECOMMISSIONING) node.decommissionStartedAt = now;
          node.state = YarnNodeState.DECOMMISSIONING;
          node.decommissionTimeoutSeconds = next.timeoutFor(
            host, options.decommissionTimeoutSeconds ?? next.defaultTimeoutSeconds,
          );
          this.clearNodeReservation(node);
        }
      }
    });
    this.#nodeListRefresh = refresh.catch(() => undefined);
    return refresh;
  }

  private nodeReadyForDecommission(node: StoredNodeManager, now: number): boolean {
    const timeout = node.decommissionTimeoutSeconds;
    if (timeout !== undefined && timeout >= 0 && node.decommissionStartedAt !== undefined
      && now - node.decommissionStartedAt >= timeout * 1000) return true;
    for (const key of node.runningApplications) {
      const application = this.#applications.get(key);
      if (application === undefined || isFinalState(application.state)) node.runningApplications.delete(key);
    }
    if (node.runningApplications.size > 0) return false;
    const key = nodeIdKey(node.nodeId);
    return ![...this.#containers.values()].some((container) => container.nodeKey === key);
  }

  private decommissionNode(node: StoredNodeManager, diagnostics: string): void {
    node.state = YarnNodeState.DECOMMISSIONED;
    node.decommissionStartedAt = undefined;
    node.decommissionTimeoutSeconds = undefined;
    const key = nodeIdKey(node.nodeId);
    this.#newlyRegisteredNodeLabels.delete(key);
    this.releaseNodeContainers(key, diagnostics);
  }

  private scheduleReservationPlanFollower(): void {
    if (this.#reservationSystemPlanFollowerTimer !== undefined) clearInterval(this.#reservationSystemPlanFollowerTimer);
    this.#reservationSystemPlanFollowerTimer = undefined;
    if (this.#reservationSystem === undefined) return;
    const step = this.#reservationSystem.planFollowerStepMs;
    const interval = Number(step > 2_147_483_647n ? 2_147_483_647n : step);
    this.#reservationSystemPlanFollowerTimer = setInterval(() => this.synchronizeReservationPlanQueues(), interval);
    this.#reservationSystemPlanFollowerTimer.unref();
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
      if (node.state === YarnNodeState.RUNNING) this.scheduleNode(node);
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

  private getWebClusterInfo(): YarnWebObject {
    return {
      id: this.#clusterTimestamp,
      startedOn: this.#clusterTimestamp,
      state: 'STARTED',
      haState: 'ACTIVE',
      rmStateStoreName: 'org.apache.hadoop.yarn.server.resourcemanager.recovery.NullRMStateStore',
      resourceManagerVersion: YARN_PROTOCOL_VERSION,
      resourceManagerBuildVersion: YARN_PROTOCOL_VERSION,
      resourceManagerVersionBuiltOn: '',
      hadoopVersion: YARN_PROTOCOL_VERSION,
      hadoopBuildVersion: YARN_PROTOCOL_VERSION,
      hadoopVersionBuiltOn: '',
      haZooKeeperConnectionState: 'ResourceManager HA is not enabled.',
    };
  }

  private async mutateWebNodeLabels(mutation: YarnWebNodeLabelMutation, identity: YarnWebIdentity): Promise<void> {
    await this.authorizeYarnAdmin(identity.user, identity.realUser);
    if (mutation.kind === 'add') {
      await this.#nodeLabelManager.addToClusterNodeLabels(mutation.labels);
    } else if (mutation.kind === 'remove') {
      await this.#nodeLabelManager.removeFromClusterNodeLabels(mutation.labels);
      await this.refreshNodeLabelAssignments();
    } else {
      await this.#nodeLabelManager.replaceLabelsOnNodes(mutation.mappings, new Set(this.#nodeManagers.keys()), false);
      await this.refreshNodeLabelAssignments();
    }
  }

  private async authorizeApplicationModification(
    application: StoredApplication, effectiveUser: string | undefined, realUser: string | undefined,
  ): Promise<{ readonly identity: YarnWebIdentity; readonly groups: readonly string[] }> {
    const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const identity = { user, ...(realUser === undefined ? {} : { realUser: toShortUserName(realUser) }) };
    const groups = await this.getUserGroupsForAcl(user);
    if (!this.canAccessApplication(application, 'modify', identity, groups)) {
      throw new AccessControlException(`User ${user} cannot modify ${formatApplicationId(application.applicationId)}`);
    }
    return { identity, groups };
  }

  private async moveApplication(
    applicationId: YarnApplicationId, targetQueue: string, effectiveUser: string | undefined, realUser: string | undefined,
  ): Promise<string> {
    validateApplicationId(applicationId);
    const key = applicationIdKey(applicationId);
    const application = this.#applications.get(key);
    if (application === undefined) throw new YarnApplicationNotFoundError(applicationId);
    const { identity, groups } = await this.authorizeApplicationModification(application, effectiveUser, realUser);
    if (targetQueue.length === 0 || targetQueue.length > 1024 || /[\x00-\x1f\x7f]/.test(targetQueue)) {
      throw new AccessControlException('Invalid target queue');
    }
    let queue: string;
    try {
      queue = this.#capacityScheduler.resolveSubmissionQueue(targetQueue).path;
    } catch (error) {
      if (error instanceof CapacitySchedulerQueueError) throw new AccessControlException('Target queue is unavailable: ' + targetQueue);
      throw error;
    }
    if (!this.#capacityScheduler.isAccessAllowed(queue, 'submit', identity.user, groups, identity.realUser)
      && !this.#capacityScheduler.isAccessAllowed(queue, 'administer', identity.user, groups, identity.realUser)) {
      throw new AccessControlException(`User ${identity.user} cannot move ${formatApplicationId(applicationId)} to ${queue}`);
    }
    if (application.state !== YarnApplicationState.ACCEPTED && application.state !== YarnApplicationState.RUNNING) {
      throw new IOException('Application in ' + YarnApplicationState[application.state] + ' state cannot be moved');
    }
    if (queue === application.queue) return queue;
    const attempt = this.#applicationAttempts.get(formatApplicationAttemptId(application.currentApplicationAttemptId));
    const labels = new Set([
      application.nodeLabelExpression,
      ...(application.unmanagedApplication ? [] : [application.applicationMasterNodeLabelExpression]),
      ...[...(attempt?.resourceRequests.values() ?? [])].map((request) => request.nodeLabelExpression ?? ''),
    ]);
    for (const label of labels) this.validateNodeLabelExpression(label, queue, 'application move');
    this.#capacityScheduler.unregisterApplication(key);
    application.queue = queue;
    this.#capacityScheduler.registerApplication(queue, key, application.submitTime);
    return queue;
  }

  private async updateApplicationPriority(
    applicationId: YarnApplicationId, requested: number, effectiveUser: string | undefined, realUser: string | undefined,
  ): Promise<number> {
    validateApplicationId(applicationId);
    const application = this.#applications.get(applicationIdKey(applicationId));
    if (application === undefined) throw new YarnApplicationNotFoundError(applicationId);
    const { identity, groups } = await this.authorizeApplicationModification(application, effectiveUser, realUser);
    if (isFinalState(application.state)) return application.priority;
    if (application.state !== YarnApplicationState.ACCEPTED && application.state !== YarnApplicationState.RUNNING) {
      throw new IOException('Application in ' + YarnApplicationState[application.state] + ' state cannot update priority');
    }
    const priority = this.#capacityScheduler.resolveApplicationPriority(
      application.queue, requested, identity.user, groups, identity.realUser,
    );
    if (priority === undefined) {
      throw new AccessControlException(`User ${identity.user} cannot update ${formatApplicationId(applicationId)} to the requested priority`);
    }
    application.priority = priority;
    return priority;
  }

  private async killWebApplication(
    id: string, identity: YarnWebIdentity, diagnostics?: string,
  ): Promise<{ readonly state: string; readonly completed: boolean }> {
    const applicationId = parseApplicationId(id);
    const request = new ProtobufWriter().writeMessage(1, encodeApplicationId(applicationId));
    if (diagnostics !== undefined) request.writeString(2, diagnostics);
    const response = new ProtobufReader(await this.forceKillApplication(request.toBuffer(), identity.user, identity.realUser));
    let completed = false;
    for (let field = response.nextField(); field !== null; field = response.nextField()) {
      if (field.fieldNumber === 1) completed = response.readBool(field);
      else response.skipField(field);
    }
    const application = this.#applications.get(applicationIdKey(applicationId));
    if (application === undefined) throw new YarnApplicationNotFoundError(applicationId);
    return { state: YarnApplicationState[application.state]!, completed };
  }

  private getWebScheduler(): YarnWebObject {
    return yarnWebScheduler(this.getSchedulerSnapshot());
  }

  private getSchedulerSnapshot(): YarnWebSchedulerOptions {
    this.refreshNodeLiveness();
    const cluster = new Map<string, YarnResource>();
    for (const name of ['', ...this.#nodeLabelManager.getClusterNodeLabels().map((label) => label.name)]) {
      cluster.set(name, this.getClusterResourcesForNodeLabel(name));
    }
    const applications = [...this.#applications.values()]
      .filter((application) => !isFinalState(application.state))
      .map((application) => ({
        queue: application.queue, user: application.user,
        active: application.state === YarnApplicationState.RUNNING || application.unmanagedApplication
          || application.applicationMasterContainerId !== undefined,
      }));
    const activities: YarnSchedulerActivity[] = [];
    for (const container of this.#containers.values()) {
      const node = this.#nodeManagers.get(container.nodeKey);
      if (node === undefined) continue;
      const { queue, user } = container.attempt.application;
      activities.push({
        queue, user, partition: node.nodeLabel, kind: 'used', resource: container.resource,
        count: 1, applicationMaster: container.applicationMaster,
      });
    }
    for (const node of this.#nodeManagers.values()) {
      const reservation = node.reservation;
      if (reservation === undefined) continue;
      const { queue, user } = reservation.attempt.application;
      activities.push({ queue, user, partition: node.nodeLabel, kind: 'reserved', resource: reservation.resource, count: 1 });
    }
    for (const attempt of this.#applicationAttempts.values()) {
      const application = attempt.application;
      if (attempt.finished || isFinalState(application.state)) continue;
      const { queue, user } = application;
      for (const request of attempt.resourceRequests.values()) {
        if (request.resourceName !== '*' || request.numContainers <= 0) continue;
        activities.push({
          queue, user, partition: this.getRequestNodeLabel(attempt, request), kind: 'pending',
          resource: multiplyYarnResource(request.capability, request.numContainers), count: request.numContainers,
        });
      }
      for (const { request } of attempt.schedulingRequests.values()) {
        const count = request.resourceSizing?.numAllocations ?? 0;
        const resource = request.resourceSizing?.resources;
        if (count <= 0 || resource === undefined) continue;
        activities.push({
          queue, user, partition: application.nodeLabelExpression, kind: 'pending',
          resource: multiplyYarnResource(resource, count), count,
        });
      }
      if (application.state === YarnApplicationState.ACCEPTED && !application.unmanagedApplication
        && application.applicationMasterContainerId === undefined) {
        activities.push({
          queue, user, partition: application.applicationMasterNodeLabelExpression, kind: 'pending',
          resource: application.applicationMasterResource, count: 1,
        });
      }
    }
    return {
      configuration: this.#configuration, queues: this.#capacityScheduler, calculator: this.#resourceCalculator,
      minimumAllocation: this.#minimumCapability, maximumAllocation: this.#maximumCapability,
      cluster, applications, activities, health: this.#webSchedulerHealth.snapshot(this.#maximumCapability),
    };
  }

  private getWebClusterMetrics(): YarnWebObject {
    this.refreshNodeLiveness();
    const nodes = [...this.#nodeManagers.values()];
    const applications = [...this.#applications.values()];
    const containers = [...this.#containers.values()];
    const runningNodes = nodes.filter((node) => node.state === YarnNodeState.RUNNING);
    const total = sumYarnResources(runningNodes.map((node) => node.resources));
    const allocated = sumYarnResources(containers.map((container) => container.resource));
    const available = subtractNonNegativeYarnResources(total, allocated);
    const reservations = nodes.flatMap((node) => node.reservation === undefined ? [] : [node.reservation.resource]);
    const reserved = sumYarnResources(reservations);
    const pendingResources: YarnResource[] = [];
    let containersPending = 0;
    for (const attempt of this.#applicationAttempts.values()) {
      if (attempt.finished) continue;
      for (const request of attempt.resourceRequests.values()) {
        if (request.resourceName !== '*' || request.numContainers <= 0) continue;
        containersPending += request.numContainers;
        pendingResources.push(multiplyYarnResource(request.capability, request.numContainers));
      }
      for (const { request } of attempt.schedulingRequests.values()) {
        const count = request.resourceSizing?.numAllocations ?? 0;
        const resource = request.resourceSizing?.resources;
        if (count <= 0 || resource === undefined) continue;
        containersPending += count;
        pendingResources.push(multiplyYarnResource(resource, count));
      }
      if (attempt.application.state === YarnApplicationState.ACCEPTED
        && !attempt.application.unmanagedApplication
        && attempt.application.applicationMasterContainerId === undefined) {
        containersPending++;
        pendingResources.push(attempt.application.applicationMasterResource);
      }
    }
    const pending = sumYarnResources(pendingResources);
    const utilizedMemory = nodes.reduce((sum, node) => sum + BigInt(node.nodeUtilization?.physicalMemoryMb ?? 0), 0n);
    const utilizedCores = nodes.reduce((sum, node) => sum + Math.max(0, node.nodeUtilization?.cpu ?? 0), 0);
    const nodeCount = (state: YarnNodeState): number => nodes.filter((node) => node.state === state).length;
    const evicted = [...this.#evictedApplications.values()];
    const appCount = (state: YarnApplicationState): number => applications.filter((app) => app.state === state).length
      + evicted.reduce((sum, history) => sum + (history.state === state ? history.count : 0), 0);
    return {
      appsSubmitted: evicted.reduce((sum, history) => sum + history.count, applications.length),
      appsCompleted: appCount(YarnApplicationState.FINISHED),
      appsPending: applications.filter((app) => app.state === YarnApplicationState.NEW
        || app.state === YarnApplicationState.NEW_SAVING || app.state === YarnApplicationState.SUBMITTED
        || app.state === YarnApplicationState.ACCEPTED).length,
      appsRunning: appCount(YarnApplicationState.RUNNING),
      appsFailed: appCount(YarnApplicationState.FAILED),
      appsKilled: appCount(YarnApplicationState.KILLED),
      reservedMB: reserved.memory,
      availableMB: available.memory,
      allocatedMB: allocated.memory,
      pendingMB: pending.memory,
      reservedVirtualCores: reserved.virtualCores,
      availableVirtualCores: available.virtualCores,
      allocatedVirtualCores: allocated.virtualCores,
      pendingVirtualCores: pending.virtualCores,
      containersAllocated: containers.length,
      containersReserved: reservations.length,
      containersPending,
      totalMB: total.memory,
      utilizedMB: utilizedMemory,
      totalVirtualCores: total.virtualCores,
      utilizedVirtualCores: Math.floor(utilizedCores),
      utilizedMBPercent: total.memory === 0n ? 0 : Number(utilizedMemory * 100n / total.memory),
      utilizedVirtualCoresPercent: total.virtualCores === 0 ? 0 : Math.floor(utilizedCores * 100 / total.virtualCores),
      rmSchedulerBusyPercent: -1,
      totalNodes: nodes.length,
      lostNodes: nodeCount(YarnNodeState.LOST),
      unhealthyNodes: nodeCount(YarnNodeState.UNHEALTHY),
      decommissioningNodes: nodeCount(YarnNodeState.DECOMMISSIONING),
      decommissionedNodes: nodeCount(YarnNodeState.DECOMMISSIONED),
      rebootedNodes: nodeCount(YarnNodeState.REBOOTED),
      activeNodes: runningNodes.length,
      shutdownNodes: nodeCount(YarnNodeState.SHUTDOWN),
      totalUsedResourcesAcrossPartition: yarnWebResource(allocated),
      totalClusterResourcesAcrossPartition: yarnWebResource(total),
      totalReservedResourcesAcrossPartition: yarnWebResource(reserved),
      totalAllocatedContainersAcrossPartition: containers.length,
      crossPartitionMetricsAvailable: true,
    };
  }

  private async getWebApplications(identity: YarnWebIdentity | null): Promise<readonly YarnWebApplication[]> {
    const groups = identity === null ? [] : await this.getUserGroupsForAcl(identity.user);
    const resources = this.getApplicationResources();
    return [...this.#applications.values()]
      .sort((left, right) => right.applicationId.id - left.applicationId.id)
      .map((application) => this.getWebApplicationInfo(application, identity, groups, resources));
  }

  private async getWebApplication(id: string, identity: YarnWebIdentity | null): Promise<YarnWebApplication | undefined> {
    const application = this.#applications.get(applicationIdKey(parseApplicationId(id)));
    if (application === undefined) return undefined;
    const groups = identity === null ? [] : await this.getUserGroupsForAcl(identity.user);
    return this.getWebApplicationInfo(application, identity, groups, this.getApplicationResources());
  }

  private getWebApplicationTimeout(id: string): YarnWebObject | undefined {
    const application = this.#applications.get(applicationIdKey(parseApplicationId(id)));
    return application === undefined ? undefined : this.webApplicationTimeout(application, toTimestamp(this.#clock()), false);
  }

  private async getWebApplicationDiagnostics(
    id: string, identity: YarnWebIdentity | null, includeContainers: boolean,
  ): Promise<YarnWebApplicationDiagnostics | undefined> {
    this.refreshNodeLiveness();
    const application = this.#applications.get(applicationIdKey(parseApplicationId(id)));
    if (application === undefined) return undefined;
    const groups = identity === null ? [] : await this.getUserGroupsForAcl(identity.user);
    const canView = this.canAccessApplication(application, 'view', identity, groups);
    const scheme = this.#configuration.getTrimmed('yarn.http.policy', 'HTTP_ONLY').toUpperCase() === 'HTTPS_ONLY'
      ? 'https://' : 'http://';
    const logServer = this.#configuration.getTrimmed('yarn.log.server.url', '');
    const now = toTimestamp(this.#clock());
    const attempts = [...this.#applicationAttempts.values()].filter((attempt) => attempt.application === application)
      .map((attempt) => {
        const report = this.applicationAttemptReport(attempt);
        const master = canView ? attempt.masterContainer : undefined;
        const containerId = master === undefined ? '' : formatContainerId(master.id);
        const nodeId = master === undefined ? '' : nodeIdKey(master.nodeId);
        const final = attempt.finished;
        const logsLink = master === undefined ? '' : final && logServer.length > 0
          ? [logServer.replace(/\/+$/, ''), nodeId, containerId, containerId, application.user].join('/')
          : scheme + master.httpAddress + '/node/containerlogs/' + containerId + '/' + application.user;
        const summary: YarnWebObject = {
          id: attempt.attemptId.attemptId, appAttemptId: formatApplicationAttemptId(attempt.attemptId),
          startTime: report.startTime, finishedTime: report.finishTime,
          appAttemptState: YarnApplicationAttemptState[report.state]!,
          containerId, nodeId, nodeHttpAddress: master?.httpAddress ?? '', logsLink,
          blacklistedNodes: canView ? [...attempt.blacklistedLocations].join(', ') : '',
          exportPorts: master === undefined ? '' : 'null',
        };
        const detail: YarnWebObject = {
          appAttemptId: formatApplicationAttemptId(report.attemptId), host: report.host, rpcPort: report.rpcPort,
          trackingUrl: report.trackingUrl, originalTrackingUrl: report.originalTrackingUrl,
          diagnosticsInfo: report.diagnostics, appAttemptState: YarnApplicationAttemptState[report.state]!,
          amContainerId: report.amContainerId === undefined ? undefined : formatContainerId(report.amContainerId),
          startedTime: report.startTime, finishedTime: report.finishTime,
        };
        const containers = !canView || !includeContainers ? [] : [...this.#containers.values()]
          .filter((container) => container.attempt === attempt
            || sameApplicationAttemptId(container.containerId.applicationAttemptId, attempt.attemptId))
          .map((container) => {
            const value = this.containerReport(container);
            const id = formatContainerId(value.containerId);
            const node = value.nodeId === undefined ? undefined : nodeIdKey(value.nodeId);
            const resource = value.resource;
            const info: YarnWebObject = {
              containerId: id, allocatedMB: resource?.memory ?? 0n, allocatedVCores: resource?.virtualCores ?? 0,
              assignedNodeId: node, priority: value.priority, startedTime: value.creationTime,
              finishedTime: value.finishTime, elapsedTime: now > value.creationTime ? now - value.creationTime : 0n,
              logUrl: value.logUrl, containerExitStatus: value.exitStatus, containerState: YarnContainerState[value.state]!,
              nodeHttpAddress: value.nodeHttpAddress, nodeId: node,
              allocatedResources: resource === undefined ? undefined : getYarnResourceTypes(resource).map((name) => ({
                key: name, value: getYarnResourceValue(resource, name).toString(),
              })),
              exposedPorts: value.exposedPorts,
            };
            return { id, info, listed: container.attempt === attempt };
          });
        return { id: formatApplicationAttemptId(attempt.attemptId), summary, ...(canView ? { detail } : {}), containers };
      });
    return { canView, attempts };
  }

  private getApplicationResources(): ApplicationResources {
    this.refreshNodeLiveness();
    const containers = new Map<StoredApplication, StoredContainer[]>();
    const reservations = new Map<StoredApplication, YarnResource[]>();
    for (const container of this.#containers.values()) {
      const application = container.attempt.application;
      const entries = containers.get(application) ?? [];
      entries.push(container);
      containers.set(application, entries);
    }
    for (const node of this.#nodeManagers.values()) {
      if (node.reservation === undefined) continue;
      const application = node.reservation.attempt.application;
      const entries = reservations.get(application) ?? [];
      entries.push(node.reservation.resource);
      reservations.set(application, entries);
    }
    const cluster = sumYarnResources([...this.#nodeManagers.values()]
      .filter((node) => node.state === YarnNodeState.RUNNING).map((node) => node.resources));
    return { containers, reservations, cluster, now: toTimestamp(this.#clock()) };
  }

  private canAccessApplication(
    application: StoredApplication, access: 'view' | 'modify', identity: YarnWebIdentity | null, groups: readonly string[],
  ): boolean {
    if (!this.#configuration.getBoolean('yarn.acl.enable', false)) return true;
    if (identity === null) return false;
    if (identity.user === application.user) return true;
    if (aclAllowsYarnAdmin(this.#configuration.get('yarn.admin.acl', '*'), identity.user, identity.realUser, groups)) return true;
    if (this.#capacityScheduler.isAccessAllowed(application.queue, 'administer', identity.user, groups, identity.realUser)) return true;
    return aclAllowsYarnAdmin(access === 'view' ? application.viewAcl : application.modifyAcl, identity.user, identity.realUser, groups);
  }

  private getWebApplicationInfo(
    application: StoredApplication, identity: YarnWebIdentity | null, groups: readonly string[], resources: ApplicationResources,
  ): YarnWebApplication {
    const id = formatApplicationId(application.applicationId);
    const state = YarnApplicationState[application.state]!;
    const finalStatus = YarnFinalApplicationStatus[application.finalStatus]!;
    const canView = this.canAccessApplication(application, 'view', identity, groups);
    const attempt = this.#applicationAttempts.get(formatApplicationAttemptId(application.currentApplicationAttemptId));
    const containers = resources.containers.get(application) ?? [];
    const allocated = sumYarnResources(containers.map((container) => container.resource));
    const reservations = resources.reservations.get(application) ?? [];
    const reserved = sumYarnResources(reservations);
    let memoryMillis = application.resourceMillis.get('memory-mb') ?? 0n;
    let vcoreMillis = application.resourceMillis.get('vcores') ?? 0n;
    const now = resources.now;
    for (const container of containers) {
      const elapsed = now > container.allocatedAt ? now - container.allocatedAt : 0n;
      memoryMillis += container.resource.memory * elapsed;
      vcoreMillis += BigInt(container.resource.virtualCores) * elapsed;
    }
    const cluster = resources.cluster;
    const queueCapacity = scaleYarnResource(cluster, (this.#capacityScheduler.getConfiguredQueue(application.queue)?.capacity ?? 0) / 100);
    const percentage = (denominator: YarnResource): number => {
      if (this.#resourceCalculator.isAllInvalidDivisor(cluster)) return 0;
      const result = this.#resourceCalculator.divide(cluster, allocated, denominator) * 100;
      return Number.isFinite(result) ? result : 0;
    };
    const ready = canView && application.trackingUrl !== defaultApplicationHost && application.trackingUrl.length > 0
      && application.state !== YarnApplicationState.NEW && application.state !== YarnApplicationState.NEW_SAVING
      && application.state !== YarnApplicationState.SUBMITTED && application.state !== YarnApplicationState.ACCEPTED;
    const scheme = this.#configuration.getTrimmed('yarn.http.policy', 'HTTP_ONLY') === 'HTTPS_ONLY' ? 'https://' : 'http://';
    const trackingUrl = ready
      ? (/^[a-z][a-z\d+.-]*:\/\//i.test(application.trackingUrl) ? application.trackingUrl : scheme + application.trackingUrl)
      : undefined;
    const elapsedTime = application.finishTime > 0n ? application.finishTime - application.startTime : now - application.startTime;
    const requests = [...(attempt?.resourceRequests.values() ?? [])].map((request) => ({
      capability: { memory: request.capability.memory, virtualCores: request.capability.virtualCores },
      nodeLabelExpression: request.nodeLabelExpression ?? '',
      numContainers: request.numContainers,
      priority: { priority: request.priority },
      relaxLocality: request.relaxLocality,
      resourceName: request.resourceName,
      allocationRequestId: request.allocationRequestId,
    }));
    const masterId = application.applicationMasterContainerId;
    const masterHttp = application.applicationMasterNodeHttpAddress;
    const info: YarnWebObject = {
      id, user: application.user, name: application.name, queue: application.queue, state, finalStatus,
      progress: canView ? application.progress * 100 : 0,
      trackingUI: ready ? (application.finishTime === 0n ? 'ApplicationMaster' : 'History') : 'UNASSIGNED',
      trackingUrl,
      diagnostics: canView ? application.diagnostics : 'N/A',
      clusterId: application.applicationId.clusterTimestamp,
      applicationType: application.applicationType,
      applicationTags: application.applicationTags.join(','),
      priority: application.priority,
      startedTime: canView ? application.startTime : 0n,
      launchTime: canView ? application.launchTime : 0n,
      finishedTime: canView ? application.finishTime : 0n,
      elapsedTime: canView && elapsedTime > 0n ? elapsedTime : 0n,
      amContainerLogs: canView && masterId !== undefined && masterHttp.length > 0
        ? scheme + masterHttp + '/node/containerlogs/' + formatContainerId(masterId) + '/' + encodeURIComponent(application.user)
        : undefined,
      amHostHttpAddress: canView && masterHttp.length > 0 ? masterHttp : undefined,
      amRPCAddress: canView && application.amHost !== defaultApplicationHost && application.amRpcPort >= 0
        ? formatNodeHttpAddress(application.amHost, application.amRpcPort) : undefined,
      masterNodeId: canView ? application.applicationMasterNodeId : undefined,
      allocatedMB: canView ? allocated.memory : 0n,
      allocatedVCores: canView ? allocated.virtualCores : 0,
      reservedMB: canView ? reserved.memory : 0n,
      reservedVCores: canView ? reserved.virtualCores : 0,
      runningContainers: canView ? containers.length : 0,
      memorySeconds: canView ? memoryMillis / 1000n : 0n,
      vcoreSeconds: canView ? vcoreMillis / 1000n : 0n,
      queueUsagePercentage: canView ? percentage(queueCapacity) : 0,
      clusterUsagePercentage: canView ? percentage(cluster) : 0,
      preemptedResourceMB: canView ? application.preemptedResource.memory : 0n,
      preemptedResourceVCores: canView ? application.preemptedResource.virtualCores : 0,
      numNonAMContainerPreempted: canView ? application.numNonAMContainersPreempted : 0,
      numAMContainerPreempted: canView ? application.numAMContainersPreempted : 0,
      preemptedMemorySeconds: canView ? (application.preemptedResourceMillis.get('memory-mb') ?? 0n) / 1000n : 0n,
      preemptedVcoreSeconds: canView ? (application.preemptedResourceMillis.get('vcores') ?? 0n) / 1000n : 0n,
      resourceRequests: canView ? requests : undefined,
      logAggregationStatus: canView ? (this.#configuration.getBoolean('yarn.log-aggregation-enable', false) ? 'NOT_START' : 'DISABLED') : undefined,
      unmanagedApplication: canView ? application.unmanagedApplication : false,
      appNodeLabelExpression: canView ? application.nodeLabelExpression : undefined,
      amNodeLabelExpression: canView && !application.unmanagedApplication ? application.applicationMasterNodeLabelExpression : undefined,
      timeouts: canView ? { timeout: [this.webApplicationTimeout(application, now)] } : undefined,
    };
    return {
      id, state, finalStatus, user: application.user, queue: application.queue, name: application.name,
      applicationType: application.applicationType, tags: application.applicationTags,
      startedTime: application.startTime, finishedTime: application.finishTime, canView, info,
    };
  }

  private getWebNodes(): readonly YarnWebNode[] {
    this.refreshNodeLiveness();
    const containersByNode = new Map<string, StoredContainer[]>();
    for (const container of this.#containers.values()) {
      const entries = containersByNode.get(container.nodeKey) ?? [];
      entries.push(container);
      containersByNode.set(container.nodeKey, entries);
    }
    return [...this.#nodeManagers.values()].map((node) => {
      const id = nodeIdKey(node.nodeId);
      const state = YarnNodeState[node.state]!;
      const active = node.state === YarnNodeState.RUNNING || node.state === YarnNodeState.UNHEALTHY
        || node.state === YarnNodeState.DECOMMISSIONING;
      const containers = containersByNode.get(id) ?? [];
      const used = sumYarnResources(containers.map((container) => container.resource));
      const available = active ? subtractNonNegativeYarnResources(node.resources, used) : sumYarnResources([]);
      const utilization = node.nodeUtilization;
      const containerUtilization = node.containersUtilization;
      const physicalMemory = node.physicalResource?.memory ?? node.resources.memory;
      const physicalCores = node.physicalResource?.virtualCores ?? 1;
      const nodeAttributeInfo = [...node.nodeAttributes].map(([key, value]) => {
        const separator = key.indexOf('/');
        return {
          prefix: separator < 0 ? 'rm.yarn.io' : key.slice(0, separator),
          name: separator < 0 ? key : key.slice(separator + 1), type: 'STRING', value,
        };
      });
      return {
        id, state,
        info: {
          rack: node.rackName, state, id, nodeHostName: node.nodeId.host,
          nodeHTTPAddress: active ? formatNodeHttpAddress(node.nodeId.host, node.httpPort) : '',
          lastHealthUpdate: node.lastHealthReportTime, version: node.version, healthReport: node.healthReport,
          numContainers: containers.length, usedMemoryMB: used.memory, availMemoryMB: available.memory,
          usedVirtualCores: used.virtualCores, availableVirtualCores: available.virtualCores,
          memUtilization: physicalMemory > 0n ? (utilization?.physicalMemoryMb ?? 0) * 100 / Number(physicalMemory) : 0,
          cpuUtilization: physicalCores > 0 ? (utilization?.cpu ?? 0) * 100 / physicalCores : 0,
          numRunningOpportContainers: 0, usedMemoryOpportGB: 0, usedVirtualCoresOpport: 0, numQueuedContainers: 0,
          nodeLabels: node.nodeLabel.length === 0 ? [] : [node.nodeLabel],
          decommissioningTimeout: node.decommissionTimeoutSeconds,
          resourceUtilization: {
            nodePhysicalMemoryMB: utilization?.physicalMemoryMb ?? 0,
            nodeVirtualMemoryMB: utilization?.virtualMemoryMb ?? 0,
            nodeCPUUsage: utilization?.cpu ?? 0,
            aggregatedContainersPhysicalMemoryMB: containerUtilization?.physicalMemoryMb ?? 0,
            aggregatedContainersVirtualMemoryMB: containerUtilization?.virtualMemoryMb ?? 0,
            containersCPUUsage: containerUtilization?.cpu ?? 0,
          },
          usedResource: active ? yarnWebResource(used) : undefined,
          availableResource: active ? yarnWebResource(available) : undefined,
          nodeAttributesInfo: { nodeAttributeInfo },
          totalResource: yarnWebResource(node.resources),
        },
      };
    });
  }

  private async getApplicationReport(
    request: Uint8Array, effectiveUser: string | undefined, realUser: string | undefined,
  ): Promise<Buffer> {
    const applicationId = decodeApplicationIdRequest(request, 'GetApplicationReportRequestProto');
    const application = this.#applications.get(applicationIdKey(applicationId));
    if (application === undefined) throw new YarnApplicationNotFoundError(applicationId);
    const requester = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const identity = {
      user: requester, ...(realUser === undefined ? {} : { realUser: toShortUserName(realUser) }),
    };
    const canView = this.canAccessApplication(application, 'view', identity, await this.getUserGroupsForAcl(requester));
    const report = this.applicationReport(application, requester, canView, this.getApplicationResources());
    return new ProtobufWriter().writeMessage(1, encodeApplicationReport(report)).toBuffer();
  }

  private applicationReport(
    application: StoredApplication, requester: string, canView: boolean, resources: ApplicationResources,
  ): YarnApplicationReport {
    const attempt = this.#applicationAttempts.get(formatApplicationAttemptId(application.currentApplicationAttemptId));
    const amrmToken = canView && application.unmanagedApplication
      && application.user === requester
      && attempt !== undefined
      && attempt.reportState === YarnApplicationAttemptState.LAUNCHED
      ? attempt.amrmToken
      : undefined;
    return {
      applicationId: application.applicationId,
      user: application.user,
      queue: application.queue,
      name: application.name,
      host: canView ? application.amHost : defaultApplicationHost,
      rpcPort: canView ? application.amRpcPort : -1,
      state: application.state,
      trackingUrl: canView ? application.trackingUrl : defaultApplicationHost,
      originalTrackingUrl: canView ? application.trackingUrl : defaultApplicationHost,
      diagnostics: canView ? application.diagnostics : defaultApplicationHost,
      startTime: application.startTime,
      finishTime: application.finishTime,
      finalStatus: application.finalStatus,
      progress: canView ? application.progress : 0,
      applicationType: application.applicationType,
      submitTime: application.submitTime,
      launchTime: application.launchTime,
      currentApplicationAttemptId: canView ? application.currentApplicationAttemptId : { applicationId: application.applicationId, attemptId: -1 },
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
      resourceUsage: this.applicationResourceUsage(application, canView, resources),
      ...(canView && attempt !== undefined ? { logAggregationStatus: this.#configuration.getBoolean('yarn.log-aggregation-enable', false)
        ? YarnLogAggregationStatus.NOT_START : YarnLogAggregationStatus.DISABLED } : {}),
      applicationNodeLabelExpression: application.nodeLabelExpression,
      applicationTimeouts: new Map([[
        YarnApplicationTimeoutType.LIFETIME, yarnApplicationTimeout(application.lifetimeExpiry, resources.now, isFinalState(application.state)),
      ]]),
      ...(application.unmanagedApplication ? {} : { applicationMasterNodeLabelExpression: application.applicationMasterNodeLabelExpression }),
    };
  }

  private webApplicationTimeout(application: StoredApplication, now: bigint, useFinalState = true): YarnWebObject {
    const timeout = yarnApplicationTimeout(application.lifetimeExpiry, now, useFinalState && isFinalState(application.state));
    return { type: YarnApplicationTimeoutType[timeout.type]!, expiryTime: timeout.expiryTime, remainingTimeInSeconds: timeout.remainingTime };
  }

  private applicationResourceUsage(
    application: StoredApplication, canView: boolean, resources: ApplicationResources,
  ): YarnApplicationResourceUsage {
    if (!canView) {
      const unavailable = { memory: -1n, virtualCores: -1 };
      return { numUsedContainers: -1, numReservedContainers: -1, used: unavailable, reserved: unavailable, needed: unavailable,
        resourceSeconds: new Map([['memory-mb', 0n], ['vcores', 0n]]), preemptedResourceSeconds: new Map([['memory-mb', 0n], ['vcores', 0n]]),
        queueUsagePercentage: 0, clusterUsagePercentage: 0 };
    }
    const containers = resources.containers.get(application) ?? [];
    const reservations = resources.reservations.get(application) ?? [];
    const used = sumYarnResources(containers.map((container) => container.resource));
    const reserved = sumYarnResources(reservations);
    const millis = new Map(application.resourceMillis);
    if (!millis.has('memory-mb')) millis.set('memory-mb', 0n);
    if (!millis.has('vcores')) millis.set('vcores', 0n);
    for (const container of containers) {
      const elapsed = resources.now > container.allocatedAt ? resources.now - container.allocatedAt : 0n;
      for (const name of getYarnCountableResourceTypes(container.resource)) {
        millis.set(name, (millis.get(name) ?? 0n) + getYarnResourceValue(container.resource, name) * elapsed);
      }
    }
    const resourceSeconds = new Map([...millis].map(([name, value]) => [name, value / 1000n]));
    const percentage = (denominator: YarnResource): number => {
      if (this.#resourceCalculator.isAllInvalidDivisor(resources.cluster)) return 0;
      const value = this.#resourceCalculator.divide(resources.cluster, used, denominator) * 100;
      return Number.isFinite(value) ? value : 0;
    };
    return {
      numUsedContainers: containers.length, numReservedContainers: reservations.length,
      used, reserved, needed: addYarnResources(used, reserved), resourceSeconds,
      preemptedResourceSeconds: new Map([
        ['memory-mb', 0n], ['vcores', 0n],
        ...[...application.preemptedResourceMillis].map(([name, millis]): [string, bigint] => [name, millis / 1000n]),
      ]),
      queueUsagePercentage: percentage(scaleYarnResource(resources.cluster, (this.#capacityScheduler.getConfiguredQueue(application.queue)?.capacity ?? 0) / 100)),
      clusterUsagePercentage: percentage(resources.cluster),
    };
  }

  private async getApplications(
    bytes: Uint8Array, effectiveUser: string | undefined, realUser: string | undefined,
  ): Promise<Buffer> {
    const request = decodeYarnApplicationsRequest(bytes);
    const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const identity = { user, ...(realUser === undefined ? {} : { realUser: toShortUserName(realUser) }) };
    const groups = await this.getUserGroupsForAcl(user);
    const resources = this.getApplicationResources();
    const types = new Set(request.applicationTypes?.map((type) => type.toLowerCase()));
    const states = new Set(request.applicationStates), users = new Set(request.users), tags = new Set(request.applicationTags);
    const queues = (request.queues ?? []).map((name) => this.#capacityScheduler.getConfiguredQueue(name)?.path ?? name);
    const filterByUser = this.#configuration.getBoolean('yarn.webapp.filter-entity-list-by-user', false);
    const reports: YarnApplicationReport[] = [];
    const applications = [...this.#applications.values()].sort((left, right) =>
      right.applicationId.clusterTimestamp > left.applicationId.clusterTimestamp ? 1
        : right.applicationId.clusterTimestamp < left.applicationId.clusterTimestamp ? -1 : right.applicationId.id - left.applicationId.id);
    for (const application of applications) {
      if (BigInt(reports.length) >= (request.limit ?? 0x7fff_ffff_ffff_ffffn)) break;
      if (request.scope === YarnApplicationsRequestScope.OWN && application.user !== user) continue;
      if (queues.length > 0 && !queues.some((path) => application.queue === path
        || !isFinalState(application.state) && application.queue.startsWith(path + '.'))) continue;
      if (types.size > 0 && !types.has(application.applicationType.toLowerCase())) continue;
      if (states.size > 0 && !states.has(application.state)) continue;
      if (users.size > 0 && !users.has(application.user)) continue;
      if (request.name !== undefined && request.name !== application.name) continue;
      if (tags.size > 0 && !application.applicationTags.some((tag) => tags.has(tag))) continue;
      if (request.startRange !== undefined && (application.startTime < (request.startRange.begin ?? 0n)
        || application.startTime > (request.startRange.end ?? 0x7fff_ffff_ffff_ffffn))) continue;
      if (request.finishRange !== undefined && (application.finishTime < (request.finishRange.begin ?? 0n)
        || application.finishTime > (request.finishRange.end ?? 0x7fff_ffff_ffff_ffffn))) continue;
      const canView = this.canAccessApplication(application, 'view', identity, groups);
      if (!canView && (filterByUser || request.scope === YarnApplicationsRequestScope.VIEWABLE)) continue;
      reports.push(this.applicationReport(application, user, canView, resources));
    }
    return encodeYarnApplicationsResponse(reports);
  }

  private async getQueueInfo(
    bytes: Uint8Array, effectiveUser: string | undefined, realUser: string | undefined,
  ): Promise<Buffer> {
    const request = decodeYarnQueueInfoRequest(bytes);
    const queue = this.#capacityScheduler.getConfiguredQueue(request.queueName);
    if (queue === undefined) return encodeYarnQueueInfoResponse(undefined);
    const snapshot = this.getSchedulerSnapshot();
    const history = [...this.#evictedApplications.values(),
      ...[...this.#applications.values()].map((application) => this.applicationHistory(application))];
    const applicationReports: YarnApplicationReport[] = [];
    if (request.includeApplications) {
      const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
      const identity = { user, ...(realUser === undefined ? {} : { realUser: toShortUserName(realUser) }) };
      const groups = await this.getUserGroupsForAcl(user);
      const resources = this.getApplicationResources();
      for (const application of this.#applications.values()) {
        if (isFinalState(application.state) || !queueIsWithin(application.queue, queue.path)) continue;
        if (this.canAccessApplication(application, 'view', identity, groups)) {
          applicationReports.push(this.applicationReport(application, user, true, resources));
        }
      }
    }
    return encodeYarnQueueInfoResponse(buildYarnQueueInfo(queue, request, { ...snapshot, history, applicationReports }));
  }

  private async getQueueUserAcls(effectiveUser: string | undefined, realUser: string | undefined): Promise<Buffer> {
    const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const real = realUser === undefined ? undefined : toShortUserName(realUser);
    const groups = await this.getUserGroupsForAcl(user);
    const entries: YarnQueueUserAclInfo[] = [];
    const visit = (queue: ReturnType<CapacitySchedulerQueues['getRootQueue']>): void => {
      const userAcls: YarnQueueAcl[] = [];
      if (this.#capacityScheduler.isAccessAllowed(queue.path, 'submit', user, groups, real)) {
        userAcls.push(YarnQueueAcl.SUBMIT_APPLICATIONS);
      }
      if (this.#capacityScheduler.isAccessAllowed(queue.path, 'administer', user, groups, real)) {
        userAcls.push(YarnQueueAcl.ADMINISTER_QUEUE);
      }
      entries.push({ queueName: queue.path, userAcls });
      for (const child of queue.children) visit(child);
    };
    visit(this.#capacityScheduler.getRootQueue());
    return encodeYarnQueueUserAclResponse(entries);
  }

  private getClusterNodes(bytes: Uint8Array): Buffer {
    const states = new Set(decodeYarnClusterNodesRequest(bytes));
    this.refreshNodeLiveness();
    const containersByNode = new Map<string, StoredContainer[]>();
    for (const container of this.#containers.values()) {
      const entries = containersByNode.get(container.nodeKey) ?? [];
      entries.push(container);
      containersByNode.set(container.nodeKey, entries);
    }
    const reports: YarnNodeReport[] = [];
    for (const node of this.#nodeManagers.values()) {
      if (states.size > 0 && !states.has(node.state)) continue;
      const containers = containersByNode.get(nodeIdKey(node.nodeId)) ?? [];
      reports.push({
        nodeId: node.nodeId, httpAddress: formatNodeHttpAddress(node.nodeId.host, node.httpPort), rackName: node.rackName,
        used: sumYarnResources(containers.map((container) => container.resource)), capability: node.resources,
        numContainers: containers.length, state: node.state, healthReport: node.healthReport,
        lastHealthReportTime: node.lastHealthReportTime, nodeLabels: node.nodeLabel.length === 0 ? [] : [node.nodeLabel],
        ...(node.decommissionTimeoutSeconds === undefined ? {} : { decommissioningTimeout: node.decommissionTimeoutSeconds }),
        nodeAttributes: [...node.nodeAttributes].map(([key, value]) => {
          const separator = key.indexOf('/');
          return { prefix: separator < 0 ? 'rm.yarn.io' : key.slice(0, separator), name: separator < 0 ? key : key.slice(separator + 1), value };
        }),
        ...(node.containersUtilization === undefined ? {} : { containersUtilization: node.containersUtilization }),
        ...(node.nodeUtilization === undefined ? {} : { nodeUtilization: node.nodeUtilization }),
      });
    }
    return encodeYarnClusterNodesResponse(reports);
  }

  private async requireReportApplication(
    applicationId: YarnApplicationId, effectiveUser: string | undefined, realUser: string | undefined,
  ): Promise<StoredApplication> {
    const application = this.#applications.get(applicationIdKey(applicationId));
    if (application === undefined) throw new YarnApplicationNotFoundError(applicationId);
    const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const identity = { user, ...(realUser === undefined ? {} : { realUser: toShortUserName(realUser) }) };
    if (!this.canAccessApplication(application, 'view', identity, await this.getUserGroupsForAcl(user))) {
      throw new AccessControlException('User ' + user + ' does not have privilege to view ' + formatApplicationId(applicationId));
    }
    return application;
  }

  private requireReportAttempt(attemptId: YarnApplicationAttemptId): StoredApplicationAttempt {
    const attempt = this.#applicationAttempts.get(formatApplicationAttemptId(attemptId));
    if (attempt === undefined) throw new YarnApplicationAttemptNotFoundError(attemptId);
    return attempt;
  }

  private applicationAttemptReport(attempt: StoredApplicationAttempt): YarnApplicationAttemptReport {
    return {
      attemptId: attempt.attemptId, host: attempt.reportHost, rpcPort: attempt.reportRpcPort,
      trackingUrl: attempt.reportTrackingUrl, originalTrackingUrl: attempt.reportTrackingUrl,
      diagnostics: attempt.reportDiagnostics, state: attempt.reportState,
      startTime: attempt.startedAt, finishTime: attempt.finishedAt ?? 0n,
      ...(attempt.masterContainer === undefined ? {} : { amContainerId: attempt.masterContainer.id }),
    };
  }

  private containerReport(container: StoredContainer): YarnContainerReport {
    const record = decodeContainer(container.protocolRecord);
    const scheme = this.#configuration.getTrimmed('yarn.http.policy', 'HTTP_ONLY').toUpperCase() === 'HTTPS_ONLY'
      ? 'https://' : 'http://';
    const address = scheme + record.nodeHttpAddress;
    return {
      containerId: container.containerId, resource: container.resource, nodeId: container.nodeId,
      priority: record.priority, creationTime: container.allocatedAt, finishTime: 0n,
      diagnostics: 'N/A', exitStatus: 0, state: YarnContainerState.RUNNING,
      nodeHttpAddress: address,
      logUrl: address + '/node/containerlogs/' + formatContainerId(container.containerId) + '/' + container.attempt.application.user,
      executionType: record.executionType ?? YarnExecutionType.GUARANTEED,
    };
  }

  private async getApplicationAttempts(
    request: Uint8Array, effectiveUser: string | undefined, realUser: string | undefined,
  ): Promise<Buffer> {
    const applicationId = decodeApplicationIdRequest(request, 'GetApplicationAttemptsRequestProto');
    const application = await this.requireReportApplication(applicationId, effectiveUser, realUser);
    const response = new ProtobufWriter();
    for (const attempt of this.#applicationAttempts.values()) {
      if (attempt.application === application) response.writeMessage(1, encodeApplicationAttemptReport(this.applicationAttemptReport(attempt)));
    }
    return response.toBuffer();
  }

  private async getApplicationAttemptReport(
    request: Uint8Array, effectiveUser: string | undefined, realUser: string | undefined,
  ): Promise<Buffer> {
    const attemptId = decodeRequiredMessage(request, 'GetApplicationAttemptReportRequestProto', decodeApplicationAttemptId);
    await this.requireReportApplication(attemptId.applicationId, effectiveUser, realUser);
    const attempt = this.requireReportAttempt(attemptId);
    return new ProtobufWriter().writeMessage(1, encodeApplicationAttemptReport(this.applicationAttemptReport(attempt))).toBuffer();
  }

  private async getContainers(
    request: Uint8Array, effectiveUser: string | undefined, realUser: string | undefined,
  ): Promise<Buffer> {
    const attemptId = decodeRequiredMessage(request, 'GetContainersRequestProto', decodeApplicationAttemptId);
    await this.requireReportApplication(attemptId.applicationId, effectiveUser, realUser);
    const attempt = this.requireReportAttempt(attemptId);
    const response = new ProtobufWriter();
    for (const container of this.#containers.values()) {
      if (container.attempt === attempt) response.writeMessage(1, encodeContainerReport(this.containerReport(container)));
    }
    return response.toBuffer();
  }

  private async getContainerReport(
    request: Uint8Array, effectiveUser: string | undefined, realUser: string | undefined,
  ): Promise<Buffer> {
    const containerId = decodeRequiredMessage(request, 'GetContainerReportRequestProto', decodeContainerId);
    await this.requireReportApplication(containerId.applicationAttemptId.applicationId, effectiveUser, realUser);
    this.requireReportAttempt(containerId.applicationAttemptId);
    const container = this.#containers.get(containerIdKey(containerId));
    if (container === undefined) throw new YarnContainerNotFoundError(containerId);
    return new ProtobufWriter().writeMessage(1, encodeContainerReport(this.containerReport(container))).toBuffer();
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
    const requestedLifetime = submission.applicationTimeouts?.get(YarnApplicationTimeoutType.LIFETIME);
    if (requestedLifetime !== undefined && requestedLifetime <= 0n) {
      throw new YarnApplicationTimeoutError('Application lifetime must be positive');
    }
    const applicationMasterContainerSpec = submission.applicationMasterContainerSpec
      ?? (submission.unmanagedApplication ? Buffer.alloc(0) : undefined);
    if (applicationMasterContainerSpec === undefined) {
      throw new IOException('ApplicationSubmissionContextProto is missing am_container_spec');
    }
    const applicationAcls = decodeApplicationAcls(applicationMasterContainerSpec);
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
    const priority = this.#capacityScheduler.resolveApplicationPriority(queue, submission.priority, user, userGroups, proxyUser);
    if (priority === undefined) {
      throw new AccessControlException(`User ${user} cannot submit ${formatApplicationId(applicationId)} at the requested priority`);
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
    const lifetimeLimits = this.#capacityScheduler.getApplicationLifetimeLimits(queue);
    let lifetime = requestedLifetime ?? lifetimeLimits.defaultLifetime;
    if (lifetimeLimits.maximum > 0n && lifetime > lifetimeLimits.maximum) lifetime = lifetimeLimits.maximum;
    const lifetimeExpiry = lifetime > 0n ? yarnApplicationLifetimeExpiry(now, lifetime) : undefined;
    const currentApplicationAttemptId: YarnApplicationAttemptId = { applicationId, attemptId: 1 };
    const application: StoredApplication = {
      applicationId,
      user,
      submissionQueue: queue,
      queue,
      name,
      applicationType,
      applicationTags,
      priority,
      applicationMasterContainerSpec: Buffer.from(applicationMasterContainerSpec),
      applicationAcls: applicationAcls.records,
      viewAcl: applicationAcls.view,
      modifyAcl: applicationAcls.modify,
      applicationMasterResource,
      nodeLabelExpression,
      applicationMasterNodeLabelExpression,
      maximumAttempts: this.getMaximumApplicationAttempts(submission.maxAppAttempts),
      attemptFailuresValidityInterval: submission.attemptFailuresValidityInterval ?? -1n,
      keepContainersAcrossApplicationAttempts: submission.keepContainersAcrossApplicationAttempts ?? false,
      startTime: now,
      submitTime: now,
      resourceMillis: new Map(),
      preemptedResourceMillis: new Map(),
      preemptedResource: sumYarnResources([]),
      numAMContainersPreempted: 0,
      numNonAMContainersPreempted: 0,
      lifetimeExpiry,
      currentApplicationAttemptId,
      applicationMasterContainerId: undefined,
      applicationMasterNodeId: '',
      applicationMasterNodeHttpAddress: '',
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
    // Another submission of the same ID may have finished while this one waited for groups or placement.
    if (this.#applications.has(key)) return Buffer.alloc(0);
    this.#applications.set(key, application);
    this.#capacityScheduler.registerApplication(queue, key, application.submitTime);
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
      startedAt: toTimestamp(this.#clock()),
      reportState: application.unmanagedApplication ? YarnApplicationAttemptState.LAUNCHED : YarnApplicationAttemptState.SCHEDULED,
      reportHost: defaultApplicationHost, reportRpcPort: -1, reportTrackingUrl: defaultApplicationHost,
      reportDiagnostics: '', masterContainer: undefined,
      registered: false,
      schedulerRunning: false,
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
        if (!this.canAccessApplication(application, 'modify', {
          user, ...(proxyUser === undefined ? {} : { realUser: proxyUser }),
        }, userGroups)) {
          throw new YarnQueueAccessControlError(user, application.queue, application.applicationId, 'administer');
        }
      }
      const diagnostics = parsed.diagnostics?.trim();
      this.killStoredApplication(application,
        `Application ${formatApplicationId(application.applicationId)} was killed by user ${user}`
        + (diagnostics === undefined || diagnostics.length === 0 ? '' : ` with diagnostic message: ${diagnostics}`));
      isKillCompleted = application.unmanagedApplication;
    }
    return new ProtobufWriter().writeBool(1, isKillCompleted).toBuffer();
  }

  private killStoredApplication(application: StoredApplication, diagnostics: string): void {
    if (isFinalState(application.state)) return;
    application.diagnostics = diagnostics;
    application.state = YarnApplicationState.KILLED;
    application.finishTime = toTimestamp(this.#clock());
    application.finalStatus = YarnFinalApplicationStatus.KILLED;
    const attempt = this.#applicationAttempts.get(formatApplicationAttemptId(application.currentApplicationAttemptId));
    if (attempt !== undefined) {
      attempt.finished = true;
      attempt.finishedAt = application.finishTime;
      attempt.reportState = YarnApplicationAttemptState.KILLED;
      attempt.reportDiagnostics = diagnostics;
      this.#activeAmrmTokenAttempts.delete(formatApplicationAttemptId(attempt.attemptId));
      this.releaseAttemptContainers(attempt, diagnostics);
    }
    this.completeApplication(application);
  }

  /** Removes a finished application from the scheduler and forgets the oldest ones beyond the configured limit. */
  private completeApplication(application: StoredApplication): void {
    const key = applicationIdKey(application.applicationId);
    if (this.#applications.get(key) !== application) return;
    this.#capacityScheduler.unregisterApplication(key);
    this.#completedApplications.add(application);
    for (const oldest of this.#completedApplications) {
      if (this.#completedApplications.size <= this.#maximumCompletedApplications) break;
      this.evictApplication(oldest);
    }
  }

  private evictApplication(application: StoredApplication): void {
    const key = applicationIdKey(application.applicationId);
    const history = this.applicationHistory(application);
    const historyKey = [history.queue, history.submissionQueue, history.state].join('\u0000');
    this.#evictedApplications.set(historyKey, {
      ...history, count: (this.#evictedApplications.get(historyKey)?.count ?? 0) + 1,
    });
    this.#completedApplications.delete(application);
    this.#applications.delete(key);
    for (let attemptId = 1; attemptId <= application.currentApplicationAttemptId.attemptId; attemptId++) {
      this.#applicationAttempts.delete(formatApplicationAttemptId({ applicationId: application.applicationId, attemptId }));
    }
    for (const node of this.#nodeManagers.values()) node.runningApplications.delete(key);
  }

  private applicationHistory(application: StoredApplication): YarnQueueApplicationHistory {
    return {
      queue: application.queue, submissionQueue: application.submissionQueue, state: application.state,
      schedulerRunning: this.#applicationAttempts.get(formatApplicationAttemptId(application.currentApplicationAttemptId))
        ?.schedulerRunning ?? false,
      count: 1,
    };
  }

  private async updateApplicationTimeouts(
    bytes: Uint8Array, effectiveUser: string | undefined, realUser: string | undefined,
  ): Promise<Buffer> {
    const { applicationId, timeouts } = decodeYarnApplicationTimeoutUpdateRequest(bytes);
    const application = this.#applications.get(applicationIdKey(applicationId));
    if (application === undefined) throw new YarnApplicationNotFoundError(applicationId);
    const user = toShortUserName(effectiveUser ?? getSystemUserInfo().username);
    const identity = { user, ...(realUser === undefined ? {} : { realUser: toShortUserName(realUser) }) };
    if (!this.canAccessApplication(application, 'modify', identity, await this.getUserGroupsForAcl(user))) {
      throw new AccessControlException('User ' + user + ' does not have privilege to modify ' + formatApplicationId(applicationId));
    }
    if (timeouts.size === 0) throw new YarnApplicationTimeoutError('At least one application timeout must be configured');
    if (isFinalState(application.state)) return encodeYarnApplicationTimeoutUpdates(timeouts);
    const now = toTimestamp(this.#clock());
    const requested = timeouts.get(YarnApplicationTimeoutType.LIFETIME)!;
    let expiry = parseYarnApplicationTimeout(requested);
    if (expiry < now) throw new YarnApplicationTimeoutError('Application timeout is earlier than the current time');
    const maximum = this.#capacityScheduler.getApplicationLifetimeLimits(application.queue).maximum;
    const limit = application.submitTime + maximum * 1000n;
    if (maximum > 0n && expiry > limit) {
      expiry = limit;
      timeouts.set(YarnApplicationTimeoutType.LIFETIME, yarnApplicationTimeout(expiry, now, false).expiryTime);
    }
    application.lifetimeExpiry = expiry;
    return encodeYarnApplicationTimeoutUpdates(timeouts);
  }

  private async getUserGroupsForAcl(user: string): Promise<readonly string[]> {
    if (!this.#configuration.getBoolean('yarn.acl.enable', false)) return [];
    try {
      return await this.#groups.getGroups(user);
    } catch {
      return [];
    }
  }

  private async registerNodeManager(request: Uint8Array): Promise<Buffer> {
    const registration = decodeNodeRegistration(request);
    const { nodeId, httpPort } = registration;
    let nodesList: YarnNodesList;
    let address: string;
    do {
      nodesList = this.#nodesList;
      address = await nodesList.resolve(nodeId.host);
    } while (nodesList !== this.#nodesList);
    if (!nodesList.isValid(nodeId.host, address)) {
      return encodeNodeRegistrationResponse({
        action: YarnNodeAction.SHUTDOWN, diagnosticsMessage: 'NodeManager is excluded: ' + nodeIdKey(nodeId),
      });
    }
    const dynamicResource = this.#dynamicNodeResources.get(nodeIdKey(nodeId));
    const reportedResource = dynamicResource?.resource ?? registration.resource;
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
    const canonicalResource = this.normalizeNodeResourceUnits(reportedResource, nodeIdKey(nodeId));
    const resource = createYarnResource(
      new Map(getYarnResourceTypes(this.#maximumCapability, canonicalResource)
        .map((name) => [name, getYarnResourceValue(canonicalResource, name)])),
      this.#maximumCapability,
      canonicalResource,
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
    const resolvedNodeAttributes = new Map(Object.entries(this.#nodeAttributesResolver(nodeId)));
    let areNodeAttributesAcceptedByRM = false;
    let nodeAttributeDiagnostics: string | undefined;
    if (registration.nodeAttributes !== undefined) {
      try {
        this.updateReportedNodeAttributes(nodeId.host, registration.nodeAttributes);
        areNodeAttributesAcceptedByRM = true;
      } catch (error) {
        nodeAttributeDiagnostics = error instanceof Error ? error.message : String(error);
      }
    }
    const providedNodeAttributes = this.getProvidedNodeAttributes(nodeId.host, resolvedNodeAttributes);
    const nodeAttributes = this.#nodeAttributesManager.getAttributes(nodeId.host, providedNodeAttributes);
    const nodeKey = nodeIdKey(nodeId);
    const node: StoredNodeManager = {
      nodeId,
      httpPort,
      resources: resource,
      resourceUpdatePending: false,
      overcommitDeadline: undefined,
      rackName,
      nodeAttributes,
      providedNodeAttributes,
      resolvedNodeAttributes,
      version: registration.version ?? '',
      physicalResource: registration.physicalResource,
      nodeLabel: this.#nodeLabelManager.getNodeLabel(nodeId),
      lastHeartbeatAt: now,
      lastHealthReportTime: registration.nodeStatus?.lastHealthReportTime ?? BigInt(now),
      lastResponseId: 0,
      lastHeartbeatResponse: encodeNodeHeartbeatResponse({
        action: YarnNodeAction.NORMAL,
        responseId: 0,
        nextHeartbeatIntervalMs: this.#nodeHeartbeatIntervalMs,
      }),
      containersToCleanup: new Map(),
      runningApplications: new Set(this.#nodeManagers.get(nodeKey)?.runningApplications ?? []),
      healthy: registration.healthy !== false,
      decommissionStartedAt: undefined,
      decommissionTimeoutSeconds: undefined,
      reservation: undefined,
      state: registration.healthy === false ? YarnNodeState.UNHEALTHY : YarnNodeState.RUNNING,
      healthReport: registration.nodeStatus?.healthReport ?? '',
      containersUtilization: registration.nodeStatus?.containersUtilization,
      nodeUtilization: registration.nodeStatus?.nodeUtilization,
    };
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
    if (node.state === YarnNodeState.UNHEALTHY) this.releaseUnhealthyNodeContainers(nodeKey);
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
      ...(dynamicResource === undefined ? {} : { resource }),
      ...(registration.nodeLabels === undefined ? {} : { areNodeLabelsAcceptedByRM }),
      ...(registration.nodeAttributes === undefined ? {} : { areNodeAttributesAcceptedByRM }),
      ...([nodeLabelDiagnostics, nodeAttributeDiagnostics].some((message) => message !== undefined)
        ? { diagnosticsMessage: [nodeLabelDiagnostics, nodeAttributeDiagnostics].filter((message) => message !== undefined).join('\n') }
        : {}),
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
    if (node.state === YarnNodeState.DECOMMISSIONED) {
      return encodeNodeHeartbeatResponse({
        action: YarnNodeAction.SHUTDOWN, diagnosticsMessage: 'NodeManager was decommissioned: ' + key,
      });
    }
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

    let areNodeAttributesAcceptedByRM = false;
    let nodeAttributeDiagnostics: string | undefined;
    if (status.nodeAttributes !== undefined) {
      try {
        this.updateReportedNodeAttributes(status.nodeId.host, status.nodeAttributes);
        areNodeAttributesAcceptedByRM = true;
      } catch (error) {
        nodeAttributeDiagnostics = error instanceof Error ? error.message : String(error);
      }
    }

    node.healthy = status.healthy;
    if (node.state !== YarnNodeState.DECOMMISSIONING) {
      node.state = status.healthy ? YarnNodeState.RUNNING : YarnNodeState.UNHEALTHY;
    }
    node.healthReport = status.healthReport ?? '';
    node.lastHealthReportTime = status.lastHealthReportTime ?? BigInt(now);
    if (status.containersUtilization !== undefined) {
      node.containersUtilization = status.containersUtilization;
    }
    if (status.nodeUtilization !== undefined) node.nodeUtilization = status.nodeUtilization;
    this.processNodeContainerStatuses(key, status.containersStatuses ?? []);
    if (node.state === YarnNodeState.UNHEALTHY) this.releaseUnhealthyNodeContainers(key);
    if (node.state === YarnNodeState.DECOMMISSIONING && this.nodeReadyForDecommission(node, now)) {
      this.decommissionNode(node, 'Graceful decommission completed');
      return encodeNodeHeartbeatResponse({
        action: YarnNodeAction.SHUTDOWN, diagnosticsMessage: 'NodeManager decommission completed: ' + key,
      });
    }
    this.enforceNodeOvercommit(node);
    if (node.state === YarnNodeState.RUNNING && node.containersToCleanup.size === 0) {
      this.scheduleNode(node);
    }
    const response = encodeNodeHeartbeatResponse({
      action: YarnNodeAction.NORMAL,
      responseId: nextNodeResponseId(node.lastResponseId),
      containersToCleanup: [...node.containersToCleanup.values()],
      ...(node.resourceUpdatePending || this.#dynamicNodeResources.has(key) ? { resource: node.resources } : {}),
      nextHeartbeatIntervalMs: this.#nodeHeartbeatIntervalMs,
      ...([nodeLabelDiagnostics, nodeAttributeDiagnostics].some((message) => message !== undefined)
        ? { diagnosticsMessage: [nodeLabelDiagnostics, nodeAttributeDiagnostics].filter((message) => message !== undefined).join('\n') }
        : {}),
      ...(status.lastKnownContainerTokenMasterKey?.keyId === this.#containerTokenMasterKey.keyId
        ? {}
        : { containerTokenMasterKey: this.#containerTokenMasterKey }),
      ...(status.lastKnownNmTokenMasterKey?.keyId === this.#nmTokenMasterKey.keyId
        ? {}
        : { nmTokenMasterKey: this.#nmTokenMasterKey }),
      ...(status.nodeLabels === undefined ? {} : { areNodeLabelsAcceptedByRM }),
      ...(status.nodeAttributes === undefined ? {} : { areNodeAttributesAcceptedByRM }),
    });
    node.resourceUpdatePending = false;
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
    const application = attempt.application;
    if (isFinalState(application.state)) {
      throw new YarnInvalidApplicationMasterRequestError(
        `Application ${formatApplicationId(application.applicationId)} is already in a final state`,
      );
    }
    requireActiveAttempt(attempt);
    attempt.lastHeartbeatAt = toTimestamp(this.#clock());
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
    attempt.reportHost = application.amHost;
    attempt.reportRpcPort = application.amRpcPort;
    attempt.reportTrackingUrl = application.trackingUrl || defaultApplicationHost;
    attempt.reportState = YarnApplicationAttemptState.RUNNING;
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
      applicationAcls: application.applicationAcls,
      containersFromPreviousAttempts: transferredContainers.map((container) => container.protocolRecord),
      queue: application.queue,
      nmTokensFromPreviousAttempts: [...transferredNodeTokens.values()],
      schedulerResourceTypes: this.#schedulerResourceTypes,
      ...(this.#resourceProfiles.enabled
        ? { resourceProfiles: encodeYarnResourceProfiles(this.#resourceProfiles.getProfiles()) } : {}),
      resourceTypes: this.#resourceProfiles.types.map(encodeYarnResourceTypeInfo),
    });
  }

  private allocate(request: Uint8Array, authenticatedUser: string | undefined): Buffer {
    const attempt = this.requireApplicationAttempt(authenticatedUser);
    requireActiveAttempt(attempt);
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
      attempt.reportTrackingUrl = allocationRequest.trackingUrl || defaultApplicationHost;
    }
    for (const encodedRequest of asks) {
      this.updateResourceRequest(attempt, decodeResourceRequest(encodedRequest));
    }
    if (asks.length > 0) removeSatisfiedRequests(attempt);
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
    const strictPreemptions = this.strictPreemptions(attempt);
    const response = encodeAllocateResponse({
      ...createEmptyAllocateResponse(responseId),
      allocatedContainers: [...attempt.newlyAllocatedContainers],
      completedContainerStatuses: [...attempt.completedContainerStatuses],
      rejectedSchedulingRequests: [...attempt.newlyRejectedSchedulingRequests],
      nmTokens: [...attempt.newlyAllocatedNmTokens],
      limit: this.getApplicationHeadroom(attempt),
      numClusterNodes: this.getSchedulerNodeCount(),
      ...(strictPreemptions.length === 0 ? {} : { preemptionMessage: encodeYarnStrictPreemptionMessage(strictPreemptions) }),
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
    const application = attempt.application;
    if (isFinalState(application.state)) {
      return encodeFinishApplicationMasterResponse({ isUnregistered: true });
    }
    requireActiveAttempt(attempt);
    attempt.lastHeartbeatAt = toTimestamp(this.#clock());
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
    application.state = YarnApplicationState.FINISHED;
    attempt.finished = true;
    attempt.finishedAt = application.finishTime;
    attempt.reportState = YarnApplicationAttemptState.FINISHED;
    if (finish.diagnostics !== undefined) attempt.reportDiagnostics = finish.diagnostics;
    if (finish.trackingUrl !== undefined) attempt.reportTrackingUrl = finish.trackingUrl || defaultApplicationHost;
    this.#activeAmrmTokenAttempts.delete(formatApplicationAttemptId(attempt.attemptId));
    this.releaseAttemptContainers(attempt, 'Application completed', true);
    // The master may still be cleaning up. The application completes when the node reports its container done.
    if (![...this.#containers.values()].some((container) => container.attempt === attempt)) {
      this.completeApplication(application);
    }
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

  /** What the application can still obtain in the partitions it asks for, within its user and queue limits. */
  private getApplicationHeadroom(attempt: StoredApplicationAttempt): YarnResource {
    const nodeLabels = new Set([...attempt.resourceRequests.values()]
      .map((request) => this.getRequestNodeLabel(attempt, request)));
    if (attempt.schedulingRequests.size > 0) nodeLabels.add(attempt.application.nodeLabelExpression);
    if (nodeLabels.size === 0) nodeLabels.add('');
    return sumYarnResources([...nodeLabels].map((nodeLabel) => this.getPartitionHeadroom(attempt, nodeLabel)));
  }

  /** Follows AbstractLeafQueue.getHeadroom, including how the resource calculator rounds and compares. */
  private getPartitionHeadroom(attempt: StoredApplicationAttempt, nodeLabel: string): YarnResource {
    const { queue: queuePath, user } = attempt.application;
    const clusterResources = this.getClusterResourcesForNodeLabel(nodeLabel);
    let headroom = subtractNonNegativeYarnResources(
      this.getUserLimitResource(queuePath, nodeLabel),
      this.getQueueUserUsedResource(queuePath, user, nodeLabel),
    );
    for (const queue of this.#capacityScheduler.ancestors(queuePath)) {
      const maximumResources = this.#capacityScheduler.getMaximumCapacityResourceForNodeLabel(
        queue.path, clusterResources, this.#minimumCapability, nodeLabel,
      );
      headroom = componentwiseMinYarnResources(headroom, subtractNonNegativeYarnResources(
        maximumResources, this.getQueueUsedResource(queue.path, nodeLabel),
      ));
    }
    headroom = this.#resourceCalculator.roundDown(headroom, this.#minimumCapability);
    const available = sumYarnResources([...this.#nodeManagers.values()]
      .filter((node) => node.state === YarnNodeState.RUNNING && node.nodeLabel === nodeLabel)
      .map((node) => this.getNodeAvailableResource(node)));
    return this.#resourceCalculator.compare(clusterResources, available, headroom, false) <= 0 ? available : headroom;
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
    const requestKey = schedulingRequestKey(request.priority, request.allocationRequestId);
    attempt.resourceRequests.set(resourceRequestKey(requestKey, request.resourceName), normalizedRequest);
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

    let canonicalResource: YarnResource;
    try {
      canonicalResource = normalizeYarnResourceUnits(resource, this.#maximumCapability);
    } catch (error) {
      throw new YarnInvalidResourceRequestError(error instanceof Error ? error.message : String(error));
    }
    const requestedResource = createYarnResource(
      new Map(getYarnResourceTypes(this.#maximumCapability, canonicalResource)
        .map((name) => [name, getYarnResourceValue(canonicalResource, name)])),
      this.#maximumCapability,
      canonicalResource,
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
    this.releaseContainer(container, 'Container released by application', true);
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
      container.launched = true;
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
    const now = toTimestamp(this.#clock());
    this.#webSchedulerHealth.record('release', now, nodeIdKey(container.nodeId),
      formatContainerId(container.containerId), container.attempt.application.queue, container.resource);
    const elapsed = now - container.allocatedAt;
    const status = decodeContainerStatus(encodedStatus);
    const application = container.attempt.application;
    if (status.exitStatus === YarnContainerExitStatus.PREEMPTED) {
      application.preemptedResource = addYarnResources(application.preemptedResource, container.resource);
      if (container.applicationMaster) application.numAMContainersPreempted++;
      else application.numNonAMContainersPreempted++;
      if (elapsed > 0n) {
        for (const name of getYarnCountableResourceTypes(container.resource)) {
          application.preemptedResourceMillis.set(name, (application.preemptedResourceMillis.get(name) ?? 0n)
            + getYarnResourceValue(container.resource, name) * elapsed);
        }
      }
    }
    if (elapsed > 0n) {
      const millis = container.attempt.application.resourceMillis;
      for (const name of getYarnCountableResourceTypes(container.resource)) {
        millis.set(name, (millis.get(name) ?? 0n) + getYarnResourceValue(container.resource, name) * elapsed);
      }
    }
    this.#allocationTags.remove(key);
    if (scheduleCleanup) {
      this.#nodeManagers.get(container.nodeKey)?.containersToCleanup.set(key, container.containerId);
    }
    if (isFinalState(application.state)) {
      if (container.applicationMaster) this.completeApplication(application);
    } else if (!container.applicationMaster) {
      container.attempt.completedContainerStatuses.push(Buffer.from(encodedStatus));
    } else if (!container.attempt.finished) {
      const diagnostics = status.diagnostics?.trim()
        || `ApplicationMaster container ${containerIdKey(container.containerId)} completed with exit status `
          + `${status.exitStatus ?? 'unknown'}`;
      this.failApplicationMasterAttempt(container.attempt, diagnostics, status.exitStatus);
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
    attempt.reportState = YarnApplicationAttemptState.FAILED;
    attempt.reportDiagnostics = diagnostics;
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
      application.applicationMasterNodeId = '';
      application.applicationMasterNodeHttpAddress = '';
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
    if (isFinalState(application.state)) this.completeApplication(application);
  }

  private releaseAttemptContainers(
    attempt: StoredApplicationAttempt,
    diagnostics: string,
    keepApplicationMaster = false,
  ): void {
    for (const node of this.#nodeManagers.values()) {
      if (node.reservation?.attempt === attempt) this.clearNodeReservation(node);
    }
    for (const container of this.#containers.values()) {
      if (container.attempt !== attempt || (keepApplicationMaster && container.applicationMaster)) continue;
      this.releaseContainer(container, diagnostics, true);
    }
  }

  private releaseContainer(container: StoredContainer, diagnostics: string, scheduleCleanup: boolean): void {
    this.completeContainer(container, encodeContainerStatus({
      containerId: container.containerId,
      state: YarnContainerState.COMPLETE,
      diagnostics,
      exitStatus: YarnContainerExitStatus.ABORTED,
      capability: container.resource,
    }), scheduleCleanup);
  }

  private transferContainersToNextAttempt(
    previousAttempt: StoredApplicationAttempt,
    nextAttempt: StoredApplicationAttempt,
  ): void {
    for (const container of this.#containers.values()) {
      if (container.attempt === previousAttempt && !container.applicationMaster) {
        container.attempt = nextAttempt;
        nextAttempt.schedulerRunning = true;
      }
    }
    // The failed master never saw these completions, so the next one must hear about them.
    nextAttempt.completedContainerStatuses.push(...previousAttempt.completedContainerStatuses.splice(0));
  }

  private releaseNodeContainers(
    nodeKey: string,
    diagnostics: string,
    preservedContainerKeys: ReadonlySet<string> = new Set(),
    scheduleCleanup = false,
  ): void {
    const node = this.#nodeManagers.get(nodeKey);
    if (node !== undefined) this.clearNodeReservation(node);
    for (const container of this.#containers.values()) {
      if (container.nodeKey !== nodeKey) continue;
      if (preservedContainerKeys.has(containerIdKey(container.containerId))) continue;
      this.releaseContainer(container, diagnostics, scheduleCleanup);
    }
  }

  /** An unhealthy node leaves the scheduler, so its containers must run somewhere else. */
  private releaseUnhealthyNodeContainers(nodeKey: string): void {
    this.releaseNodeContainers(nodeKey, 'Container released on an unhealthy node', new Set(), true);
  }

  private scheduleNode(node: StoredNodeManager): void {
    while (node.state === YarnNodeState.RUNNING) {
      const reservationResult = this.scheduleReservedContainer(node);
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
            this.launchApplicationMaster(applicationMaster.attempt, node);
          } else {
            node.reservation = {
              attempt: applicationMaster.attempt,
              applicationMaster: true,
              requestKey: schedulingRequestKey(applicationMaster.attempt.application.priority, -1n),
              resource: applicationMaster.attempt.application.applicationMasterResource,
              nodeLabel: node.nodeLabel,
              ignorePartitionExclusivity,
              defaultPartitionRequest:
                applicationMaster.attempt.application.applicationMasterNodeLabelExpression.length === 0,
            };
            this.#webSchedulerHealth.record('reservation', toTimestamp(this.#clock()), nodeIdKey(node.nodeId),
              undefined, applicationMaster.attempt.application.queue, node.reservation.resource);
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
          const requestKey = schedulingRequestKey(request.request.priority, request.request.allocationRequestId);

          if (ignorePartitionExclusivity && request.defaultPartitionRequest) {
            const missedOpportunities = attempt.missedNonPartitionedRequestOpportunities.get(requestKey) ?? 0;
            if (missedOpportunities < this.getSchedulerNodeCount()) continue;
          }

          const anyRequest = attempt.resourceRequests.get(resourceRequestKey(requestKey, '*'));
          if (anyRequest === undefined || anyRequest.numContainers <= 0) continue;
          const reservedCount = this.getReservedTaskCount(attempt, requestKey);
          const shouldAllocateOrReserve = this.shouldAllocateOrReserveTask(
            attempt,
            requestKey,
            request.request.capability,
          );
          if (!this.#reservationsContinueLooking && !shouldAllocateOrReserve) continue;
          if (request.fitsNode) {
            let reservationToRestore: ReleasedNodeReservation | undefined;
            if (this.#reservationsContinueLooking && !shouldAllocateOrReserve && reservedCount > 0) {
              reservationToRestore = this.releaseTaskReservation(attempt, requestKey, node);
            }
            let canAllocate = this.canAllocateWithinQueueLimits(
              attempt,
              request.request.capability,
              node.nodeLabel,
              ignorePartitionExclusivity,
            );
            if (!canAllocate && this.#reservationsContinueLooking && reservedCount > 0
              && reservationToRestore === undefined) {
              reservationToRestore = this.releaseTaskReservation(attempt, requestKey, node);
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
            attempt.missedNonPartitionedRequestOpportunities.set(requestKey, 0);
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
              requestKey,
              resource: request.request.capability,
              nodeLabel: node.nodeLabel,
              ignorePartitionExclusivity,
              defaultPartitionRequest: request.defaultPartitionRequest,
            };
            this.#webSchedulerHealth.record('reservation', toTimestamp(this.#clock()), nodeIdKey(node.nodeId),
              undefined, attempt.application.queue, node.reservation.resource);
            attempt.reReservationCounts.set(requestKey, 0);
            attempt.missedNonPartitionedRequestOpportunities.set(requestKey, 0);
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

  private scheduleReservedContainer(node: StoredNodeManager): 'allocated' | 'waiting' | 'released' {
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
      this.launchApplicationMaster(reservation.attempt, node);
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
      { allowReservation: true, requestKey: reservation.requestKey },
    );
    const anyRequest = attempt.resourceRequests.get(resourceRequestKey(reservation.requestKey, '*'));
    if (request === undefined || anyRequest === undefined
      || this.getReservedTaskCount(attempt, reservation.requestKey) > anyRequest.numContainers
      || request.defaultPartitionRequest !== reservation.defaultPartitionRequest
      || !isDeepStrictEqual(request.request.capability, reservation.resource)) {
      this.clearNodeReservation(node);
      return 'released';
    }
    if (!request.fitsNode) {
      const reReservationCount = attempt.reReservationCounts.get(reservation.requestKey) ?? 0;
      attempt.reReservationCounts.set(reservation.requestKey, Math.min(reReservationCount + 1, 2_147_483_647));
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
    if (this.getReservedTaskCount(attempt, reservation.requestKey) === 0) {
      attempt.reReservationCounts.set(reservation.requestKey, 0);
    }
    attempt.missedNonPartitionedRequestOpportunities.set(reservation.requestKey, 0);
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
      .filter((attempt) => this.isApplicationMasterRequestSchedulable(attempt, node, ignorePartitionExclusivity))
      .sort((left, right) => this.compareQueueUsage(
        left,
        right,
        node.nodeLabel,
      ));
    for (const attempt of candidates) {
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

  private getReservedTaskCount(attempt: StoredApplicationAttempt, requestKey: string): number {
    let count = 0;
    for (const node of this.#nodeManagers.values()) {
      if (node.reservation?.attempt === attempt
        && !node.reservation.applicationMaster
        && node.reservation.requestKey === requestKey) count++;
    }
    return count;
  }

  private shouldAllocateOrReserveTask(
    attempt: StoredApplicationAttempt,
    requestKey: string,
    requiredResource: YarnResource,
  ): boolean {
    const anyRequest = attempt.resourceRequests.get(resourceRequestKey(requestKey, '*'));
    if (anyRequest === undefined || anyRequest.numContainers <= 0) return false;
    const reservedCount = this.getReservedTaskCount(attempt, requestKey);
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
      const reReservationCount = attempt.reReservationCounts.get(requestKey) ?? 0;
      const reservationsPerContainer = Math.fround(reReservationCount / reservedCount);
      const starvationFactor = Math.fround(1 - Math.min(nodeFactor, minimumAllocationFactor));
      starvation = Math.trunc(Math.fround(reservationsPerContainer * starvationFactor));
    }
    return starvation + anyRequest.numContainers > reservedCount;
  }

  private releaseTaskReservation(
    attempt: StoredApplicationAttempt,
    requestKey: string,
    excludedNode: StoredNodeManager,
  ): ReleasedNodeReservation | undefined {
    for (const node of this.#nodeManagers.values()) {
      const reservation = node.reservation;
      if (node === excludedNode || reservation === undefined
        || reservation.attempt !== attempt
        || reservation.applicationMaster
        || reservation.requestKey !== requestKey) continue;
      node.reservation = undefined;
      const reReservationCount = attempt.reReservationCounts.get(requestKey) ?? 0;
      if (this.getReservedTaskCount(attempt, requestKey) === 0) {
        attempt.reReservationCounts.set(requestKey, 0);
      }
      return { node, reservation, reReservationCount };
    }
    return undefined;
  }

  private restoreTaskReservation(released: ReleasedNodeReservation | undefined): void {
    if (released !== undefined && released.node.reservation === undefined) {
      released.node.reservation = released.reservation;
      released.reservation.attempt.reReservationCounts.set(
        released.reservation.requestKey,
        released.reReservationCount,
      );
    }
  }

  private clearNodeReservation(node: StoredNodeManager): void {
    const reservation = node.reservation;
    if (reservation === undefined) return;
    node.reservation = undefined;
    if (!reservation.applicationMaster
      && this.getReservedTaskCount(reservation.attempt, reservation.requestKey) === 0) {
      reservation.attempt.reReservationCounts.set(reservation.requestKey, 0);
    }
  }

  /** Allocates the container now and starts it in the background, so that no heartbeat waits for a slow launch. */
  private launchApplicationMaster(attempt: StoredApplicationAttempt, node: StoredNodeManager): void {
    const container = this.allocateApplicationMasterContainer(attempt, node);
    void this.startApplicationMaster(attempt, node, container).catch(() => undefined);
  }

  private async startApplicationMaster(
    attempt: StoredApplicationAttempt,
    node: StoredNodeManager,
    container: YarnContainer,
  ): Promise<void> {
    const application = attempt.application;
    let client: YarnContainerManagementClient | undefined;
    try {
      const amrmToken = this.createApplicationMasterToken(attempt);
      client = await YarnContainerManagementClient.connect({
        host: node.nodeId.host,
        port: node.nodeId.port,
        configuration: this.#configuration,
        token: this.createApplicationMasterNMToken(attempt, node),
      });
      this.#applicationMasterLaunchClients.add(client);
      if (this.#closed) return;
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
      if (attempt.finished || application.state === YarnApplicationState.KILLED) {
        return;
      }
      if (!attempt.registered) application.amHost = node.nodeId.host;
      const launchTime = toTimestamp(this.#clock());
      if (!attempt.finished && !attempt.registered) attempt.reportState = YarnApplicationAttemptState.LAUNCHED;
      if (application.launchTime === 0n) application.launchTime = launchTime;
      attempt.lastHeartbeatAt = launchTime;
    } catch (error) {
      if (this.#closed) return;
      const detail = error instanceof Error ? error.message : String(error);
      this.failApplicationMasterAttempt(attempt, `Unable to launch ApplicationMaster: ${detail}`);
    } finally {
      if (client !== undefined) {
        this.#applicationMasterLaunchClients.delete(client);
        client.close();
      }
    }
  }

  private createApplicationMasterNMToken(attempt: StoredApplicationAttempt, node: StoredNodeManager): HadoopRpcToken {
    const { token } = createYarnNMToken({
      applicationAttemptId: attempt.attemptId,
      nodeId: node.nodeId,
      appSubmitter: attempt.application.user,
      keyId: this.#nmTokenMasterKey.keyId,
    }, this.#nmTokenMasterKey.bytes);
    return {
      identifier: token.identifier,
      password: token.password,
      effectiveUser: formatApplicationAttemptId(attempt.attemptId),
    };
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
    const allocatedAt = toTimestamp(this.#clock());
    attempt.reportState = YarnApplicationAttemptState.ALLOCATED;
    attempt.masterContainer = { id: containerId, nodeId: node.nodeId, httpAddress: formatNodeHttpAddress(node.nodeId.host, node.httpPort) };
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
      allocatedAt,
      state: YarnContainerState.NEW,
      launched: false,
    });
    node.runningApplications.add(applicationIdKey(application.applicationId));
    attempt.schedulerRunning = true;
    this.#webSchedulerHealth.record('allocation', allocatedAt, nodeIdKey(node.nodeId),
      formatContainerId(containerId), application.queue, resource);
    application.applicationMasterContainerId = containerId;
    application.applicationMasterNodeId = nodeIdKey(node.nodeId);
    application.applicationMasterNodeHttpAddress = formatNodeHttpAddress(node.nodeId.host, node.httpPort);
    return container;
  }

  private findSchedulableRequest(
    attempt: StoredApplicationAttempt,
    node: StoredNodeManager,
    ignorePartitionExclusivity = false,
    options: { readonly allowReservation?: boolean; readonly requestKey?: string } = {},
  ): {
    readonly request: YarnResourceRequest;
    readonly requestKeys: readonly string[];
    readonly defaultPartitionRequest: boolean;
    readonly fitsNode: boolean;
  } | undefined {
    const available = this.getNodeAvailableResource(node);
    const strictLocalityKeys = new Set([...attempt.resourceRequests.values()]
      .filter((request) => request.resourceName !== '*' && request.numContainers > 0 && !request.relaxLocality)
      .map((request) => schedulingRequestKey(request.priority, request.allocationRequestId)));
    for (const requestKey of pendingRequestKeys(attempt)) {
      if (options.requestKey !== undefined && requestKey !== options.requestKey) continue;
      const anyKey = resourceRequestKey(requestKey, '*');
      const anyRequest = attempt.resourceRequests.get(anyKey);
      if (anyRequest === undefined || anyRequest.numContainers <= 0) continue;

      const hostKey = resourceRequestKey(requestKey, node.nodeId.host);
      const rackKey = resourceRequestKey(requestKey, '/default-rack');
      const hostRequest = attempt.resourceRequests.get(hostKey);
      const rackRequest = attempt.resourceRequests.get(rackKey);
      const matchingLocalRequests = [hostRequest, rackRequest]
        .filter((request): request is YarnResourceRequest => request !== undefined && request.numContainers > 0);
      const localRequest = matchingLocalRequests[0];
      if (localRequest === undefined && (strictLocalityKeys.has(requestKey) || !anyRequest.relaxLocality)) continue;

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
      allocatedAt: toTimestamp(this.#clock()),
      state: YarnContainerState.NEW,
      launched: false,
    };
    const key = containerIdKey(containerId);
    this.#containers.set(key, stored);
    node.runningApplications.add(applicationIdKey(attempt.application.applicationId));
    attempt.schedulerRunning = true;
    this.#webSchedulerHealth.record('allocation', stored.allocatedAt, nodeIdKey(node.nodeId),
      formatContainerId(containerId), attempt.application.queue, stored.resource);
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
      expiryTimeStamp: now + this.#containerAllocationExpiryIntervalMs,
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
      applicationAttemptId: attempt.attemptId,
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
      return right.application.priority - left.application.priority;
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

    const queuePath = attempt.application.queue;
    if (this.#capacityScheduler.ancestors(queuePath).length === 0) return false;
    const userUsed = this.getQueueUserUsedResource(queuePath, attempt.application.user, nodeLabel);
    return this.#resourceCalculator.fitsIn(
      addYarnResources(userUsed, requestedResource),
      this.getUserLimitResource(queuePath, nodeLabel, ignorePartitionExclusivity),
    );
  }

  private getUserLimitResource(queuePath: string, nodeLabel: string, ignorePartitionExclusivity = false): YarnResource {
    const leafQueue = this.#capacityScheduler.ancestors(queuePath)[0];
    if (leafQueue === undefined) return sumYarnResources([]);
    return this.#capacityScheduler.getUserLimitResource(
      leafQueue,
      this.getClusterResourcesForNodeLabel(nodeLabel),
      this.getQueueUsedResource(queuePath, nodeLabel),
      this.getActiveQueueUserCount(queuePath, nodeLabel),
      this.#minimumCapability,
      nodeLabel,
      ignorePartitionExclusivity,
    );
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
    for (const requestKey of pendingRequestKeys(attempt)) {
      const anyRequest = attempt.resourceRequests.get(resourceRequestKey(requestKey, '*'));
      if (anyRequest === undefined || anyRequest.numContainers <= 0) continue;
      const expression = (anyRequest.nodeLabelExpression ?? attempt.application.nodeLabelExpression).trim();
      if (expression.length > 0
        || !this.hasQueueHeadroom(
          attempt,
          anyRequest.capability,
          nodeLabel,
          ignorePartitionExclusivity,
        )) continue;
      const previous = attempt.missedNonPartitionedRequestOpportunities.get(requestKey) ?? 0;
      attempt.missedNonPartitionedRequestOpportunities.set(
        requestKey,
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
        && node.state !== YarnNodeState.UNHEALTHY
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
      numNodeManagers: this.#nodeManagers.size,
      numDecommissionedNodeManagers: decommissionedNodeManagers,
      numActiveNodeManagers: activeNodeManagers,
      numLostNodeManagers: lostNodeManagers,
      numUnhealthyNodeManagers: unhealthyNodeManagers,
      numRebootedNodeManagers: rebootedNodeManagers,
      numDecommissioningNodeManagers: decommissioningNodeManagers,
      numShutdownNodeManagers: shutdownNodeManagers,
    });
    return new ProtobufWriter().writeMessage(1, metrics).toBuffer();
  }

  private refreshNodeLiveness(): void {
    const now = this.#clock();
    toTimestamp(now);
    for (const node of this.#nodeManagers.values()) {
      if (node.state !== YarnNodeState.LOST && node.state !== YarnNodeState.DECOMMISSIONED
        && node.state !== YarnNodeState.SHUTDOWN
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
    this.releaseUnregisteredApplicationMasters(now);
  }

  /** Stops waiting for a master that unregistered but whose container never completed. */
  private releaseUnregisteredApplicationMasters(now: bigint): void {
    for (const container of this.#containers.values()) {
      const { application, finishedAt } = container.attempt;
      if (!container.applicationMaster || finishedAt === undefined || !isFinalState(application.state)
        || now - finishedAt < this.#applicationMasterLivenessExpiryMs) continue;
      this.releaseContainer(container, 'Container of a completed application', true);
    }
  }

  private expireUnusedContainers(): void {
    const now = toTimestamp(this.#clock());
    for (const container of this.#containers.values()) {
      if (container.launched || now - container.allocatedAt < this.#containerAllocationExpiryIntervalMs) continue;
      this.releaseContainer(container, 'Container expired since it was unused', true);
    }
  }

  private expireApplicationTimeouts(): void {
    const now = toTimestamp(this.#clock());
    for (const application of this.#applications.values()) {
      if (application.lifetimeExpiry === undefined || application.lifetimeExpiry > now || isFinalState(application.state)) continue;
      this.killStoredApplication(application, 'Application is killed by ResourceManager as it has exceeded the lifetime period.');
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

class YarnContainerNotFoundError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.ContainerNotFoundException';

  constructor(containerId: YarnContainerId) {
    super('Container with id ' + formatContainerId(containerId) + " doesn't exist in RM.");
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

/** Rejects a master whose attempt has ended, even if its connection still authenticates. */
function requireActiveAttempt(attempt: StoredApplicationAttempt): void {
  if (attempt.finished
    || !sameApplicationAttemptId(attempt.attemptId, attempt.application.currentApplicationAttemptId)) {
    throw new YarnApplicationAttemptNotFoundError(attempt.attemptId);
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

function decodeRequiredMessage<T>(bytes: Uint8Array, messageName: string, decode: (value: Uint8Array) => T): T {
  const reader = new ProtobufReader(bytes);
  let value: T | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) value = decode(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (value === undefined) throw new IOException(messageName + ' is missing its required identifier');
  return value;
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

function decodeApplicationAcls(bytes: Uint8Array): {
  readonly records: readonly Buffer[]; readonly view: string; readonly modify: string;
} {
  const reader = new ProtobufReader(bytes);
  const records: Buffer[] = [];
  let view = ' ';
  let modify = ' ';
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber !== 6) { reader.skipField(field); continue; }
    const record = reader.readBytes(field);
    records.push(record);
    const acl = new ProtobufReader(record);
    let accessType = 1;
    let value = ' ';
    for (let entry = acl.nextField(); entry !== null; entry = acl.nextField()) {
      if (entry.fieldNumber === 1) accessType = acl.readEnum(entry);
      else if (entry.fieldNumber === 2) value = acl.readString(entry);
      else acl.skipField(entry);
    }
    if (accessType === 1) view = value;
    else if (accessType === 2) modify = value;
  }
  return { records, view, modify };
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

/** Checks a liveness limit three times per interval, as Hadoop's liveness monitors do. */
function monitorIntervalMs(expiryIntervalMs: bigint): number {
  const interval = expiryIntervalMs / 3n;
  return Number(interval > 2_147_483_647n ? 2_147_483_647n : interval > 0n ? interval : 1n);
}

function toTimestamp(value: number): bigint {
  if (!Number.isSafeInteger(value) || value < 0) throw new RangeError(`Invalid YARN clock timestamp: ${value}`);
  return BigInt(value);
}

function toShortUserName(user: string): string {
  return user.split(/[\/@]/, 1)[0] ?? user;
}

function yarnRpcSecurityConfiguration(configuration: Configuration): Configuration {
  const result = configuration.clone();
  const prefix = 'yarn.resourcemanager.proxyuser.';
  for (const entry of configuration) {
    if (entry.name.startsWith(prefix)) {
      result.set('hadoop.proxyuser.' + entry.name.slice(prefix.length), entry.value);
    }
  }
  return result;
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

function resourceRequestKey(requestKey: string, resourceName: string): string {
  return `${requestKey}\u0000${resourceName}`;
}

/** Lists the request keys that still need containers in scheduling order: by priority, then allocation request ID. */
function pendingRequestKeys(attempt: StoredApplicationAttempt): string[] {
  return [...attempt.resourceRequests.values()]
    .filter((request) => request.resourceName === '*' && request.numContainers > 0)
    .sort((left, right) => left.priority - right.priority
      || (left.allocationRequestId < right.allocationRequestId ? -1
        : left.allocationRequestId > right.allocationRequestId ? 1 : 0))
    .map((request) => schedulingRequestKey(request.priority, request.allocationRequestId));
}

/**
 * Forgets satisfied allocation request IDs, because a master may use a new one for every container.
 * The newest ID of each priority stays, so that its request is still reported.
 */
function removeSatisfiedRequests(attempt: StoredApplicationAttempt): void {
  const pending = new Set<string>();
  const newest = new Map<number, string>();
  for (const request of attempt.resourceRequests.values()) {
    const key = schedulingRequestKey(request.priority, request.allocationRequestId);
    if (request.numContainers > 0) pending.add(key);
    newest.set(request.priority, key);
  }
  for (const [mapKey, request] of attempt.resourceRequests) {
    const key = schedulingRequestKey(request.priority, request.allocationRequestId);
    if (pending.has(key) || newest.get(request.priority) === key) continue;
    attempt.resourceRequests.delete(mapKey);
    attempt.missedNonPartitionedRequestOpportunities.delete(key);
    attempt.reReservationCounts.delete(key);
  }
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
