import { randomBytes, randomInt, randomUUID } from 'node:crypto';
import { lookup } from 'node:dns/promises';
import { link, open, readFile, rm } from 'node:fs/promises';
import { dirname, posix, resolve } from 'node:path';
import { performance } from 'node:perf_hooks';
import { userInfo as getSystemUserInfo } from 'node:os';
import { HdfsConfiguration } from '../../common/config/index.js';
import {
  AccessControlException,
  FileNotFoundException,
  IllegalArgumentException,
  ParentNotDirectoryException,
  SafeModeException,
  UnsupportedOperationException,
} from '../../common/fs/errors.js';
import { HadoopUri, Path } from '../../common/fs/path.js';
import { FsAction, isFsAction } from '../../common/fs/fs-permission.js';
import type { AclEntry } from '../../common/fs/acl.js';
import { XAttrSetFlag, type XAttrName } from '../../common/fs/xattr.js';
import { HadoopGroups, type UserGroupResolver } from '../../common/security/index.js';
import { ChecksumException, ChecksumType, IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import type { CompressionCodec } from '../../common/io/compression-codec.js';
import {
  HadoopRpcServer, isHadoopRpcSecurityEnabled, getHadoopRpcKerberosServerOptions,
  createHadoopRpcSecurityPolicy, parseHadoopRpcQop,
  type HadoopRpcCallContext,
  type HadoopRpcMethodHandler,
  type HadoopRpcProtocol,
  type HadoopRpcKerberosServerOptions,
  type HadoopRpcServerOptions,
} from '../../common/ipc/index.js';
import {
  decodeHdfsDelegationToken, encodeHdfsDelegationToken, type HdfsDelegationToken,
} from '../protocol/delegation-token.js';
import {
  decodeHdfsCacheDirectiveListRequest, decodeHdfsCacheDirectiveRequest, decodeHdfsCachePoolRequest,
  encodeHdfsCacheDirectivePage, encodeHdfsCachePoolPage,
} from '../protocol/cache-directives.js';
import { CLIENT_NAMENODE_PROTOCOL_NAME, CLIENT_NAMENODE_PROTOCOL_VERSION, HdfsNameNodeClient } from '../client/name-node-client.js';
import { HdfsFileSystem } from '../client/hdfs-file-system.js';
import { HdfsWebHdfsServer, type HdfsWebHdfsAddresses, type HdfsWebHdfsServerOptions } from './webhdfs-server.js';
import type { HdfsWebHdfsIdentity } from './webhdfs-authentication.js';
import {
  encodeHaServiceStatus, HA_SERVICE_PROTOCOL_NAME, HA_SERVICE_PROTOCOL_VERSION,
  NAMENODE_PROTOCOL_NAME, NAMENODE_PROTOCOL_VERSION,
} from '../protocol/ha-service-protocol.js';
import { HdfsStorageType, decodeDatanodeInfo, decodeLocatedBlock, encodeBlockToken, type HdfsLocatedBlock } from '../protocol/block-locations.js';
import {
  HdfsBlockAccessMode, HdfsBlockTokenManager, encodeHdfsDataTransferEncryptionKey, encodeHdfsExportedBlockKeys,
} from '../protocol/block-token.js';
import {
  decodeDataNodeReportRequest, encodeDataNodeReports, encodeDataNodeStorageReports,
  HdfsDataNodeAdminState, HdfsDataNodeReportType, type HdfsDataNodeStorageReportInfo,
} from '../protocol/data-node-report.js';
import {
  chooseHdfsExcessStorageTypes,
  chooseHdfsStorageTypes,
  encodeBlockStoragePolicyProto,
  getHdfsBlockStoragePolicy,
  getHdfsBlockStoragePolicyByName,
  type HdfsBlockStoragePolicy,
} from '../protocol/storage-policy.js';
import type { HdfsDataNodeInfo } from '../protocol/block-locations.js';
import {
  DATA_NODE_PROTOCOL_NAME,
  DATA_NODE_PROTOCOL_VERSION,
  DATA_NODE_LIFELINE_PROTOCOL_NAME,
  DATA_NODE_LIFELINE_PROTOCOL_VERSION,
  HDFS_NAMENODE_LAYOUT_VERSION,
  HDFS_SOFTWARE_VERSION,
  type HdfsDataNodeBlockTransfer,
  type HdfsDataNodeErasureCodingReconstruction,
  type HdfsDataNodeTransferBlock,
  type HdfsDataNodeFullBlockReport,
  type HdfsDataNodeStorageBlockReport,
  HdfsDataNodeReplicaState,
  HdfsDataNodeErrorCode,
  HdfsReceivedDeletedBlockStatus,
  HdfsDataNodeStorageState,
  decodeBlockReportRequest,
  decodeBlockReceivedAndDeletedRequest,
  decodeDataNodeCacheReportRequest,
  decodeDataNodeErrorReportRequest,
  decodeRegisterDatanodeRequest,
  decodeSendHeartbeatRequest,
  encodeBlockReportResponse,
  encodeRegisterDatanodeResponse,
  encodeSendHeartbeatResponse,
  encodeVersionResponse,
  type HdfsDataNodeBlockReport,
  type HdfsDataNodeCacheCommand,
  type HdfsDataNodeHeartbeat,
  type HdfsDataNodeStorageReport,
  type HdfsNamespaceInfo,
  type HdfsStorageInfo,
} from '../protocol/data-node-protocol.js';
import { HdfsDataNodeServer } from './data-node-server.js';
import { getHdfsCacheCommands, planHdfsCachePlacement, type HdfsCachePlacementNode } from './cache-placement.js';
import type { HdfsCacheBlockRequirement } from './cache-manager.js';
import { HdfsRpcRetryCache, isHdfsRetryableMutation } from './rpc-retry-cache.js';
import { HdfsRackResolver } from './rack-resolver.js';
import { decodeBatchedListingKey, encodeBatchedListingKey, getBatchedListingException } from '../protocol/batched-listing.js';
import type { HdfsRecoveringBlock } from '../protocol/inter-datanode-protocol.js';
import { SafeModeAction, isSafeModeAction } from '../protocol/safe-mode.js';
import {
  decodeAclEntryProtoReader,
  encodeAclStatusProto,
} from '../protocol/acl.js';
import { decodeXAttrProtoReader, encodeXAttrProto } from '../protocol/xattr.js';
import { encodeContentSummaryProto } from '../protocol/content-summary.js';
import { encodeQuotaUsageProto } from '../protocol/quota-usage.js';
import { encodeHdfsEncryptionZoneProto, type HdfsEncryptionZone } from '../protocol/encryption-zone.js';
import { encodeHdfsFileEncryptionInfo, type HdfsFileEncryptionInfo } from '../protocol/file-encryption-info.js';
import {
  generateHdfsEncryptedKey, getHdfsKmsCipherSuite, HdfsKmsUnavailableException, reencryptHdfsEncryptedKey,
} from '../kms-client.js';
import { encodeHdfsZoneReencryptionStatus, HdfsReencryptAction } from '../protocol/reencryption.js';
import {
  decodeSnapshotDiffCursor, encodeSnapshotDiffListing, encodeSnapshotDiffReport,
  type HdfsSnapshotDiffCursor,
} from '../protocol/snapshot-diff.js';
import {
  decodeHdfsErasureCodingPolicyProto,
  encodeHdfsErasureCodingPolicyProto,
  getHdfsErasureCodingPolicyById,
  HdfsErasureCodingPolicyState,
  type HdfsAddErasureCodingPolicyResult,
  type HdfsErasureCodingPolicy,
} from '../protocol/erasure-coding-policy.js';
import {
  HDFS_ERASURE_CODING_CODERS,
  getHdfsErasureCodingReconstructionXmits,
  getHdfsStripedInternalBlockId,
  getHdfsStripedInternalBlockLength,
} from '../protocol/erasure-coding-codec.js';
import {
  HdfsNamespace,
  type HdfsNamespaceBlock,
  type HdfsNamespaceBlockReplicationRequirement,
  type HdfsNamespaceErasureCodingBlockRecoveryRequirement,
  type HdfsNamespaceEntry,
  type HdfsNamespacePathLookup,
  type HdfsNamespaceReencryptionUpdate,
  type HdfsNamespaceSnapshotStatus,
  type HdfsNamespaceSnapshottableDirectoryStatus,
  type HdfsNamespaceSymlinkResolution,
  type HdfsNamespaceUser,
} from './namespace.js';

const maximumListingEntries = 1000;
const maximumInvalidationsPerHeartbeat = 1000;
const defaultHeartbeatRecheckIntervalMs = 5 * 60 * 1000;
const defaultHeartbeatIntervalSeconds = 3;
const defaultMaximumReplicationStreams = 2;
const defaultMaximumReplicationStreamsHardLimit = 4;
const defaultReplicationWorkMultiplierPerIteration = 2;
const defaultRedundancyIntervalSeconds = 3;
const defaultPendingReconstructionTimeoutSeconds = 300;
const defaultSafeModeThreshold = 0.999;
const defaultSafeModeMinimumDataNodes = 0;
const defaultSafeModeExtensionMs = 30_000;
const defaultSafeModeRecheckIntervalMs = 1_000;
const defaultLeaseRecheckIntervalMs = 2_500;
const erasureCodingRecoveryRetryDelayMs = 30_000;

interface PendingNameNodeReplicaTransferTarget {
  readonly targetInfo: HdfsDataNodeInfo;
  readonly targetStorageUuid: string;
  readonly targetStorageType: HdfsStorageType;
}

interface PendingNameNodeReplicaTransfer {
  readonly sourceDatanodeUuid: string;
  readonly targets: Map<string, PendingNameNodeReplicaTransferTarget>;
  readonly block: HdfsDataNodeBlockReport;
  commandDelivered: boolean;
  readonly expiresAt: number;
}

interface NameNodeReconstructionWorkItem {
  readonly priority: number;
  readonly schedule: () => void;
}

interface PendingNameNodeErasureCodingRepair {
  readonly blockGroupId: bigint;
  readonly generationStamp: bigint;
  readonly internalBlockIndex: number;
  readonly numBytes: bigint;
  readonly target: DataNodeCandidate;
  readonly reconstruction: HdfsDataNodeErasureCodingReconstruction;
  readonly expiresAt: number;
  commandDelivered: boolean;
  localRunning: boolean;
}

type HdfsBlockPlacementStrategy =
  | 'default'
  | 'rack-fault-tolerant'
  | 'available-space'
  | 'available-space-rack-fault-tolerant'
  | 'upgrade-domain'
  | 'node-group';

interface HdfsAvailableSpacePlacementOptions {
  readonly balancedPreference: number;
  readonly balancedSpaceTolerance: number;
  readonly balancedSpaceToleranceLimit?: number;
  readonly balanceLocalNode: boolean;
}

interface PersistedNameNodeNamespaceIdentity {
  readonly formatVersion: 1;
  readonly namespaceId: number;
  readonly clusterId: string;
  readonly blockPoolId: string;
  readonly cTime: string;
}

export interface HdfsDataNodeStatus extends HdfsDataNodeInfo {
  readonly storageUuid?: string;
  readonly registeredAt: number;
  readonly lastHeartbeatAt: number;
  readonly lastHeartbeatMonotonic: number;
  readonly live: boolean;
  readonly adminState: HdfsDataNodeAdminState;
  readonly xceiverCount: number;
  readonly xmitsInProgress: number;
  readonly cacheCapacity: bigint;
  readonly cacheUsed: bigint;
  readonly softwareVersion: string;
  readonly storageReports: readonly HdfsDataNodeStorageReport[];
  readonly blocks: readonly HdfsDataNodeBlockReport[];
  readonly lastBlockReportAt?: number;
  readonly lastBlockReportMonotonic?: number;
  readonly lastIncrementalBlockReportAt?: number;
}

export interface HdfsNameNodeServerOptions {
  readonly namespaceDirectory: string;
  readonly blockPoolId?: string;
  readonly dataNode?: HdfsDataNodeServer;
  readonly dataNodes?: readonly HdfsDataNodeServer[];
  readonly configuration?: HdfsConfiguration;
  readonly compressionCodecs?: readonly CompressionCodec[];
  readonly host?: string;
  readonly port?: number;
  readonly maximumRequestLength?: number;
  readonly maximumListingEntries?: number;
  readonly dataNodeHeartbeatExpirationMs?: number;
  /** Resolves groups for users absent from static mappings, with the primary group first. */
  readonly resolveUserGroups?: UserGroupResolver;
  readonly kerberos?: HadoopRpcKerberosServerOptions;
  /** Enables the WebHDFS HTTP service using the configured HTTP policy. */
  readonly web?: HdfsWebHdfsServerOptions;
}

/** Serves HDFS client and DataNode protocols for a durable NameNode namespace. */
export class HdfsNameNodeServer {
  readonly #namespace: HdfsNamespace;
  readonly #rpcRetryCache: HdfsRpcRetryCache;
  readonly #namespaceInfoPath: string;
  readonly #dataNodes: readonly HdfsDataNodeServer[];
  readonly #blockPoolId: string;
  readonly #configuration: HdfsConfiguration;
  readonly #blockTokens: HdfsBlockTokenManager;
  readonly #pendingBlockKeyUpdates = new Set<string>();
  readonly #rackResolver: HdfsRackResolver;
  readonly #nodeGroupAware: boolean;
  readonly #upgradeDomainFactor: number;
  readonly #upgradeDomainsByHostPort = new Map<string, string>();
  readonly #replicatedBlockPlacementStrategy: HdfsBlockPlacementStrategy;
  readonly #erasureCodingPlacementStrategy: HdfsBlockPlacementStrategy;
  readonly #preferLocalWriterNode: boolean;
  readonly #rpc: HadoopRpcServer;
  readonly #clientMethods: Readonly<Record<string, HadoopRpcMethodHandler>>;
  readonly #web: HdfsWebHdfsServer | undefined;
  readonly #lifelineRpc: HadoopRpcServer | undefined;
  readonly #maximumListingEntries: number;
  readonly #maximumBatchedListingPaths: number;
  readonly #filesystemOwner: string;
  readonly #superuserGroup: string;
  readonly #permissionsEnabled: boolean;
  readonly #groups: HadoopGroups;
  readonly #dataNodeHeartbeatExpirationMs: number;
  readonly #maximumReplicationStreams: number;
  readonly #maximumReplicationStreamsHardLimit: number;
  readonly #erasureCodingXmitWeight: number;
  readonly #replicationWorkMultiplierPerIteration: number;
  readonly #replicationWorkIterationIntervalMs: number;
  readonly #pendingReconstructionTimeoutMs: number;
  readonly #reencryptionBatchSize: number;
  readonly #reencryptionThreads: number;
  readonly #reencryptionIntervalMs: number;
  readonly #safeModeThreshold: number;
  readonly #safeModeMinimumDataNodes: number;
  readonly #safeModeMinimumReplication: number;
  readonly #safeModeExtensionMs: number;
  readonly #safeModeRecheckIntervalMs: number;
  readonly #leaseRecoveryRecheckIntervalMs: number;
  readonly #registeredDataNodes = new Map<string, HdfsDataNodeStatus>();
  readonly #dataNodeBlocksByStorage = new Map<string, Map<string, readonly HdfsDataNodeBlockReport[]>>();
  readonly #cacheReports = new Map<string, ReadonlySet<bigint>>();
  readonly #pendingCacheCommands = new Map<string, Map<bigint, { readonly action: 'CACHE' | 'UNCACHE'; readonly sentAt: number }>>();
  readonly #cachingEnabled: boolean;
  readonly #cacheCommandRetryIntervalMs: number;
  #cachePlan: {
    readonly requirements: ReadonlyMap<bigint, HdfsCacheBlockRequirement>;
    readonly at: number;
    readonly placement: ReadonlyMap<string, ReadonlySet<bigint>>;
  } | undefined;
  #localCacheMonitor: NodeJS.Timeout | undefined;
  #localCacheWork: Promise<void> | undefined;
  readonly #blockReportOperations = new Map<string, Promise<void>>();
  readonly #pendingInvalidations = new Map<string, Map<bigint, HdfsDataNodeBlockReport>>();
  readonly #preferredReplicaDeletions = new Map<bigint, {
    readonly generationStamp: bigint; readonly source: string; readonly target: string; readonly expiresAt: number;
  }>();
  readonly #corruptReplicas = new Map<bigint, Map<string, {
    readonly storageUuid: string;
    readonly block: HdfsDataNodeBlockReport;
  }>>();
  readonly #pendingReplicaTransfers = new Map<string, PendingNameNodeReplicaTransfer>();
  readonly #localReplicaTransferTasks = new Map<string, Promise<void>>();
  readonly #localReplicaTransferFailures = new Map<string, { readonly attempts: number; readonly retryAt: number }>();
  #nextReplicaTransferTaskId = 0n;
  readonly #pendingErasureCodingRepairs = new Map<string, PendingNameNodeErasureCodingRepair>();
  readonly #erasureCodingRepairRetryAfter = new Map<string, number>();
  readonly #pendingLeaseRecoveries = new Map<string, { readonly clientName: string; readonly user: HdfsNamespaceUser }>();
  readonly #pendingBlockRecoveries = new Map<string, {
    readonly primaryDatanodeUuid: string;
    readonly recovery: HdfsRecoveringBlock;
  }>();
  readonly #blockRecoveryStarts = new Map<string, Promise<void>>();
  readonly #committedBlockRecoveries = new Set<string>();
  #namespaceInfo: HdfsNamespaceInfo | undefined;
  #namespaceInfoPromise: Promise<void> | undefined;
  #listening = false;
  #localDataNodesReady = false;
  #closed = false;
  #reconstructionWorkScheduling = false;
  #reconstructionWorkScheduledAgain = false;
  #replicationWorkIterationStartedAt = performance.now();
  #replicationWorkScheduledInIteration = 0;
  #manualSafeMode = false;
  #startupSafeMode = false;
  #safeModeExtensionStartedAt: number | undefined;
  #safeModeRequirements: readonly HdfsNamespaceBlockReplicationRequirement[] | undefined;
  #safeModeErasureCodingRequirements: readonly HdfsNamespaceErasureCodingBlockRecoveryRequirement[] | undefined;
  #safeModeMonitor: NodeJS.Timeout | undefined;
  #safeModeCheck = Promise.resolve();
  #leaseRecoveryMonitor: NodeJS.Timeout | undefined;
  #reconstructionMonitor: NodeJS.Timeout | undefined;
  #delegationTokenMonitor: NodeJS.Timeout | undefined;
  #delegationTokenMaintenance: Promise<void> | undefined;
  #leaseRecoveryCheck = Promise.resolve();
  readonly #reencryptionController = new AbortController();
  #reencryptionMonitor: NodeJS.Timeout | undefined;
  #reencryptionWork: Promise<void> | undefined;
  #reencryptionPending = false;
  #lastReencryptionWarning = 0;

  constructor(options: HdfsNameNodeServerOptions) {
    const listingLimit = options.maximumListingEntries
      ?? options.configuration?.getInt('dfs.ls.limit', maximumListingEntries) ?? maximumListingEntries;
    if (!Number.isSafeInteger(listingLimit) || listingLimit < 1 || listingLimit > 0x7fffffff) {
      throw new RangeError(`Invalid HDFS directory listing limit: ${listingLimit}`);
    }
    if (options.dataNode !== undefined && options.dataNodes !== undefined) {
      throw new RangeError('Configure HDFS DataNodes with either dataNode or dataNodes');
    }
    const dataNodes = options.dataNodes ?? (options.dataNode === undefined ? [] : [options.dataNode]);
    if (new Set(dataNodes).size !== dataNodes.length) {
      throw new RangeError('HDFS NameNode requires unique DataNode servers');
    }
    const blockPoolId = options.blockPoolId ?? dataNodes[0]?.getBlockPoolId();
    if (blockPoolId === undefined || blockPoolId.length === 0) {
      throw new RangeError('HDFS NameNode requires a block pool ID when no DataNodes are configured');
    }
    if (dataNodes.some((dataNode) => dataNode.getBlockPoolId() !== blockPoolId)) {
      throw new RangeError('All HDFS DataNodes in a NameNode must use the same block pool');
    }
    this.#dataNodes = [...dataNodes];
    this.#blockPoolId = blockPoolId;
    this.#configuration = options.configuration ?? new HdfsConfiguration();
    this.#groups = new HadoopGroups(this.#configuration, options.resolveUserGroups);
    const configuredRpcAddress = getNameNodeRpcAddress(this.#configuration);
    const bindHost = this.#configuration.getTrimmed('dfs.namenode.rpc-bind-host', '');
    const rpcHost = options.host ?? (bindHost || configuredRpcAddress?.host || '127.0.0.1');
    const principalHost = configuredRpcAddress?.host ?? rpcHost;
    const kerberos = options.kerberos ?? getHadoopRpcKerberosServerOptions(
      this.#configuration, 'dfs.namenode.kerberos.principal', 'dfs.namenode.keytab.file', principalHost,
    );
    const rpcSecurityPolicy = createHadoopRpcSecurityPolicy(this.#configuration, kerberos, this.#groups);
    this.#blockTokens = new HdfsBlockTokenManager(this.#configuration, blockPoolId, true);
    if (this.#configuration.getBoolean('dfs.encrypt.data.transfer', false) && !this.#blockTokens.enabled) {
      throw new RangeError('HDFS data transfer encryption requires block access tokens');
    }
    this.#erasureCodingXmitWeight = this.#configuration.getFloat('dfs.datanode.ec.reconstruction.xmits.weight', 0.5);
    if (!Number.isFinite(this.#erasureCodingXmitWeight) || this.#erasureCodingXmitWeight < 0) {
      throw new RangeError('Invalid HDFS erasure coding transfer weight');
    }
    this.#maximumBatchedListingPaths = this.#configuration.getInt('dfs.batched.ls.limit', 100);
    if (!Number.isSafeInteger(this.#maximumBatchedListingPaths) || this.#maximumBatchedListingPaths < 1) {
      throw new RangeError(`Invalid HDFS batched listing path limit: ${this.#maximumBatchedListingPaths}`);
    }
    this.#reencryptionBatchSize = this.#configuration.getInt('dfs.namenode.reencrypt.batch.size', 1000);
    this.#reencryptionThreads = this.#configuration.getInt('dfs.namenode.reencrypt.edek.threads', 10);
    this.#reencryptionIntervalMs = parseDurationMs(
      this.#configuration.getTrimmed('dfs.namenode.reencrypt.sleep.interval', '1m'),
      'dfs.namenode.reencrypt.sleep.interval',
    );
    if (!Number.isSafeInteger(this.#reencryptionBatchSize) || this.#reencryptionBatchSize < 1
      || !Number.isSafeInteger(this.#reencryptionThreads) || this.#reencryptionThreads < 1
      || this.#reencryptionIntervalMs < 1 || this.#reencryptionIntervalMs > 2_147_483_647) {
      throw new RangeError('HDFS re-encryption batch size, thread count, and interval must be positive');
    }
    this.#rackResolver = new HdfsRackResolver(this.#configuration);
    this.#upgradeDomainFactor = this.#configuration.getInt(
      'dfs.namenode.upgrade.domain.factor',
      this.#configuration.getInt('dfs.replication', 3),
    );
    this.#replicatedBlockPlacementStrategy = getBlockPlacementStrategy(
      this.#configuration.getTrimmed(
        'dfs.block.replicator.classname',
        'org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyDefault',
      ),
    );
    this.#erasureCodingPlacementStrategy = getBlockPlacementStrategy(
      this.#configuration.getTrimmed(
        'dfs.block.placement.ec.classname',
        'org.apache.hadoop.hdfs.server.blockmanagement.BlockPlacementPolicyRackFaultTolerant',
      ),
    );
    this.#nodeGroupAware = isNodeGroupTopologyEnabled(this.#configuration);
    if (!this.#nodeGroupAware
      && (this.#replicatedBlockPlacementStrategy === 'node-group'
        || this.#erasureCodingPlacementStrategy === 'node-group')) {
      throw new IOException(
        'BlockPlacementPolicyWithNodeGroup requires NetworkTopologyWithNodeGroup topology',
      );
    }
    this.#preferLocalWriterNode = this.#configuration.getBoolean(
      'dfs.namenode.block-placement-policy.default.prefer-local-node',
      true,
    );
    this.#leaseRecoveryRecheckIntervalMs = this.#configuration.getInt(
      'dfs.namenode.lease-recheck-interval-ms',
      defaultLeaseRecheckIntervalMs,
    );
    if (!Number.isSafeInteger(this.#leaseRecoveryRecheckIntervalMs) || this.#leaseRecoveryRecheckIntervalMs < 1) {
      throw new RangeError(`Invalid HDFS lease recovery recheck interval: ${this.#leaseRecoveryRecheckIntervalMs}`);
    }
    this.#filesystemOwner = currentNameNodeUser();
    this.#superuserGroup = this.#configuration.getTrimmed('dfs.permissions.superusergroup', 'supergroup');
    this.#permissionsEnabled = this.#configuration.getBoolean('dfs.permissions.enabled', true);
    this.#rpcRetryCache = new HdfsRpcRetryCache(this.#configuration);
    this.#namespace = new HdfsNamespace(options.namespaceDirectory, {
      filesystemOwner: this.#filesystemOwner,
      superuserGroup: this.#superuserGroup,
      configuration: this.#configuration,
      mapUserName: rpcSecurityPolicy.mapUserName,
      ...(options.compressionCodecs === undefined ? {} : { compressionCodecs: options.compressionCodecs }),
      aclsEnabled: this.#configuration.getBoolean('dfs.namenode.acls.enabled', true),
      posixAclInheritanceEnabled: this.#configuration.getBoolean('dfs.namenode.posix.acl.inheritance.enabled', true),
    });
    this.#namespaceInfoPath = resolve(options.namespaceDirectory, 'namespace.info.json');
    this.#maximumListingEntries = listingLimit;
    const heartbeatExpirationMs = options.dataNodeHeartbeatExpirationMs
      ?? getHeartbeatExpirationMs(this.#configuration);
    if (!Number.isSafeInteger(heartbeatExpirationMs) || heartbeatExpirationMs < 1) {
      throw new RangeError(`Invalid DataNode heartbeat expiration: ${heartbeatExpirationMs}`);
    }
    this.#dataNodeHeartbeatExpirationMs = heartbeatExpirationMs;
    this.#cachingEnabled = this.#configuration.getBoolean('dfs.namenode.caching.enabled', true);
    this.#cacheCommandRetryIntervalMs = Number(this.#configuration.getLong('dfs.namenode.path.based.cache.retry.interval.ms', 30_000n));
    if (!Number.isSafeInteger(this.#cacheCommandRetryIntervalMs) || this.#cacheCommandRetryIntervalMs < 0) {
      throw new RangeError('Invalid HDFS cache command retry interval');
    }
    const safeModeThresholdValue = this.#configuration.getTrimmed(
      'dfs.namenode.safemode.threshold-pct',
      String(defaultSafeModeThreshold),
    );
    if (safeModeThresholdValue.length === 0) {
      throw new RangeError('Invalid dfs.namenode.safemode.threshold-pct value: empty string');
    }
    const safeModeThreshold = Number(safeModeThresholdValue.replace(/[fF]$/, ''));
    if (Number.isNaN(safeModeThreshold)) {
      throw new RangeError(`Invalid dfs.namenode.safemode.threshold-pct value: ${safeModeThresholdValue}`);
    }
    this.#safeModeThreshold = safeModeThreshold;
    this.#safeModeMinimumDataNodes = this.#configuration.getInt(
      'dfs.namenode.safemode.min.datanodes',
      defaultSafeModeMinimumDataNodes,
    );
    const configuredSafeModeReplication = this.#configuration.getTrimmed('dfs.namenode.safemode.replication.min');
    this.#safeModeMinimumReplication = configuredSafeModeReplication === undefined || configuredSafeModeReplication.length === 0
      ? this.#configuration.getInt('dfs.namenode.replication.min', 1)
      : this.#configuration.getInt('dfs.namenode.safemode.replication.min', 1);
    if (!Number.isSafeInteger(this.#safeModeMinimumReplication) || this.#safeModeMinimumReplication < 1) {
      throw new RangeError(`Invalid HDFS safe mode minimum replication: ${this.#safeModeMinimumReplication}`);
    }
    this.#safeModeExtensionMs = parseDurationMs(
      this.#configuration.getTrimmed('dfs.namenode.safemode.extension', String(defaultSafeModeExtensionMs)),
      'dfs.namenode.safemode.extension',
    );
    const safeModeRecheckIntervalMs = parseDurationMs(
      this.#configuration.getTrimmed('dfs.namenode.safemode.recheck.interval', String(defaultSafeModeRecheckIntervalMs)),
      'dfs.namenode.safemode.recheck.interval',
    );
    this.#safeModeRecheckIntervalMs = safeModeRecheckIntervalMs < 1
      ? defaultSafeModeRecheckIntervalMs
      : safeModeRecheckIntervalMs;
    this.#maximumReplicationStreams = this.#configuration.getInt(
      'dfs.namenode.replication.max-streams',
      defaultMaximumReplicationStreams,
    );
    if (!Number.isSafeInteger(this.#maximumReplicationStreams) || this.#maximumReplicationStreams < 1) {
      throw new RangeError(`Invalid maximum HDFS replication streams: ${this.#maximumReplicationStreams}`);
    }
    this.#maximumReplicationStreamsHardLimit = this.#configuration.getInt(
      'dfs.namenode.replication.max-streams-hard-limit',
      defaultMaximumReplicationStreamsHardLimit,
    );
    if (!Number.isSafeInteger(this.#maximumReplicationStreamsHardLimit)
      || this.#maximumReplicationStreamsHardLimit < 1) {
      throw new RangeError(
        `Invalid hard limit for HDFS replication streams: ${this.#maximumReplicationStreamsHardLimit}`,
      );
    }
    this.#replicationWorkMultiplierPerIteration = this.#configuration.getInt(
      'dfs.namenode.replication.work.multiplier.per.iteration',
      defaultReplicationWorkMultiplierPerIteration,
    );
    if (!Number.isSafeInteger(this.#replicationWorkMultiplierPerIteration)
      || this.#replicationWorkMultiplierPerIteration < 1) {
      throw new RangeError(
        `Invalid HDFS replication work multiplier: ${this.#replicationWorkMultiplierPerIteration}`,
      );
    }
    this.#replicationWorkIterationIntervalMs = parseHeartbeatIntervalMs(
      this.#configuration.getTrimmed(
        'dfs.namenode.redundancy.interval.seconds',
        String(defaultRedundancyIntervalSeconds),
      ),
      'dfs.namenode.redundancy.interval.seconds',
    );
    const pendingReconstructionTimeoutSeconds = this.#configuration.getInt(
      'dfs.namenode.reconstruction.pending.timeout-sec',
      defaultPendingReconstructionTimeoutSeconds,
    );
    const effectivePendingReconstructionTimeoutSeconds = pendingReconstructionTimeoutSeconds <= 0
      ? defaultPendingReconstructionTimeoutSeconds
      : pendingReconstructionTimeoutSeconds;
    this.#pendingReconstructionTimeoutMs = effectivePendingReconstructionTimeoutSeconds * 1000;
    if (!Number.isSafeInteger(this.#pendingReconstructionTimeoutMs)) {
      throw new RangeError(
        `Invalid pending HDFS reconstruction timeout: ${pendingReconstructionTimeoutSeconds} seconds`,
      );
    }
    const secureRpc = isHadoopRpcSecurityEnabled(this.#configuration);
    const delegationTokensEnabled = secureRpc
      || this.#configuration.getBoolean('dfs.namenode.delegation.token.always-use', false);
    const rpcOptions: HadoopRpcServerOptions = {
      host: rpcHost,
      port: options.port ?? configuredRpcAddress?.port ?? 0,
      ...(options.maximumRequestLength === undefined ? {} : { maximumRequestLength: options.maximumRequestLength }),
      requireSaslAuthentication: secureRpc,
      protection: parseHadoopRpcQop(this.#configuration.getTrimmed('hadoop.rpc.protection', 'authentication')),
      ...rpcSecurityPolicy,
      ...(kerberos === undefined ? {} : { kerberos }),
      ...(delegationTokensEnabled ? { tokenResolver: (identifier: Buffer) => this.#namespace.resolveDelegationToken(identifier) } : {}),
    };
    this.#rpc = new HadoopRpcServer(rpcOptions);
    const lifelineOptions = getLifelineRpcOptions(this.#configuration, options.maximumRequestLength);
    this.#lifelineRpc = lifelineOptions === undefined ? undefined : new HadoopRpcServer({
      ...lifelineOptions,
      requireSaslAuthentication: secureRpc,
      ...(rpcOptions.kerberos === undefined ? {} : { kerberos: rpcOptions.kerberos }),
      ...(rpcOptions.protection === undefined ? {} : { protection: rpcOptions.protection }),
      ...(rpcOptions.authorizeProxyUser === undefined ? {} : { authorizeProxyUser: rpcOptions.authorizeProxyUser }),
      ...(rpcOptions.authorizeConnection === undefined ? {} : { authorizeConnection: rpcOptions.authorizeConnection }),
      ...(rpcOptions.mapUserName === undefined ? {} : { mapUserName: rpcOptions.mapUserName }),
      ...(rpcOptions.tokenResolver === undefined ? {} : { tokenResolver: rpcOptions.tokenResolver }),
    });
    const clientProtocol: HadoopRpcProtocol = {
      protocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
      protocolVersion: CLIENT_NAMENODE_PROTOCOL_VERSION,
      methods: {
        getDelegationToken: (request, context) => this.getDelegationToken(request, context),
        renewDelegationToken: (request, context) => this.renewDelegationToken(request, context),
        cancelDelegationToken: (request, context) => this.cancelDelegationToken(request, context),
        getFileInfo: (request, context) => this.getFileInfo(request, context),
        getLocatedFileInfo: (request, context) => this.getLocatedFileInfo(request, context),
        getPreferredBlockSize: (request, context) => this.getPreferredBlockSize(request, context),
        getEnclosingRoot: (request, context) => this.getEnclosingRoot(request, context),
        getCurrentEditLogTxid: async (_request, context) => new ProtobufWriter()
          .writeInt64(1, await this.#namespace.getCurrentEditLogTxid(await this.getNamespaceUser(context))).toBuffer(),
        msync: async () => { await this.#namespace.sync(); return Buffer.alloc(0); },
        getHAServiceState: () => encodeHaServiceStatus('active'),
        getFsStats: () => this.getFsStats(),
        getDataEncryptionKey: () => this.getDataTransferEncryptionKey(),
        getDatanodeReport: (request, context) => this.getDatanodeReport(request, context, false),
        getDatanodeStorageReport: (request, context) => this.getDatanodeReport(request, context, true),
        reportBadBlocks: (request) => this.reportBadBlocks(request),
        getEZForPath: (request, context) => this.getEZForPath(request, context),
        createEncryptionZone: (request, context) => this.createEncryptionZone(request, context),
        reencryptEncryptionZone: (request, context) => this.reencryptEncryptionZone(request, context),
        listReencryptionStatus: (request, context) => this.listReencryptionStatus(request, context),
        listEncryptionZones: (request, context) => this.listEncryptionZones(request, context),
        getContentSummary: (request, context) => this.getContentSummary(request, context),
        getQuotaUsage: (request, context) => this.getQuotaUsage(request, context),
        setQuota: (request, context) => this.setQuota(request, context),
        setStoragePolicy: (request, context) => this.setStoragePolicy(request, context),
        unsetStoragePolicy: (request, context) => this.unsetStoragePolicy(request, context),
        satisfyStoragePolicy: (request, context) => this.satisfyStoragePolicy(request, context),
        getStoragePolicy: (request, context) => this.getStoragePolicy(request, context),
        getStoragePolicies: () => this.getStoragePolicies(),
        setErasureCodingPolicy: (request, context) => this.setErasureCodingPolicy(request, context),
        unsetErasureCodingPolicy: (request, context) => this.unsetErasureCodingPolicy(request, context),
        getErasureCodingPolicy: (request, context) => this.getErasureCodingPolicy(request, context),
        getErasureCodingPolicies: () => this.getErasureCodingPolicies(),
        getErasureCodingCodecs: () => this.getErasureCodingCodecs(),
        addErasureCodingPolicies: (request) => this.addErasureCodingPolicies(request),
        enableErasureCodingPolicy: (request) => this.updateErasureCodingPolicy(request, 'enable'),
        disableErasureCodingPolicy: (request) => this.updateErasureCodingPolicy(request, 'disable'),
        removeErasureCodingPolicy: (request) => this.updateErasureCodingPolicy(request, 'remove'),
        getECTopologyResultForPolicies: (request, context) => this.getECTopologyResultForPolicies(request, context),
        isFileClosed: (request, context) => this.isFileClosed(request, context),
        recoverLease: (request, context) => this.recoverLease(request, context),
        renewLease: (request) => this.renewLease(request),
        checkAccess: (request, context) => this.checkAccess(request, context),
        setSafeMode: (request, context) => this.setSafeMode(request, context),
        saveNamespace: (request, context) => this.saveNamespace(request, context),
        getFileLinkInfo: (request, context) => this.getFileLinkInfo(request, context),
        getLinkTarget: (request, context) => this.getLinkTarget(request, context),
        getServerDefaults: () => encodeGetServerDefaultsResponse(this.#configuration),
        getBlockLocations: (request, context) => this.getBlockLocations(request, context),
        getListing: (request, context) => this.getListing(request, context),
        getBatchedListing: (request, context) => this.getBatchedListing(request, context),
        mkdirs: (request, context) => this.mkdirs(request, context),
        createSymlink: (request, context) => this.createSymlink(request, context),
        create: (request, context) => this.create(request, context),
        append: (request, context) => this.append(request, context),
        updateBlockForPipeline: (request, context) => this.updateBlockForPipeline(request, context),
        getAdditionalDatanode: (request, context) => this.getAdditionalDatanode(request, context),
        updatePipeline: (request, context) => this.updatePipeline(request, context),
        addBlock: (request, context) => this.addBlock(request, context),
        abandonBlock: (request, context) => this.abandonBlock(request, context),
        fsync: (request, context) => this.fsync(request, context),
        complete: (request, context) => this.complete(request, context),
        delete: (request, context) => this.delete(request, context),
        rename2: (request, context) => this.rename2(request, context),
        createSnapshot: (request, context) => this.createSnapshot(request, context),
        renameSnapshot: (request, context) => this.renameSnapshot(request, context),
        allowSnapshot: (request, context) => this.allowSnapshot(request, context),
        disallowSnapshot: (request, context) => this.disallowSnapshot(request, context),
        getSnapshottableDirListing: (_request, context) => this.getSnapshottableDirListing(context),
        getSnapshotListing: (request, context) => this.getSnapshotListing(request, context),
        getSnapshotDiffReport: (request, context) => this.getSnapshotDiffReport(request, context, false),
        getSnapshotDiffReportListing: (request, context) => this.getSnapshotDiffReport(request, context, true),
        deleteSnapshot: (request, context) => this.deleteSnapshot(request, context),
        rename: (request, context) => this.rename(request, context),
        concat: (request, context) => this.concat(request, context),
        truncate: (request, context) => this.truncate(request, context),
        setReplication: (request, context) => this.setReplication(request, context),
        setPermission: (request, context) => this.setPermission(request, context),
        addCacheDirective: (request, context) => this.addCacheDirective(request, context),
        modifyCacheDirective: (request, context) => this.modifyCacheDirective(request, context),
        removeCacheDirective: (request, context) => this.removeCacheDirective(request, context),
        listCacheDirectives: (request, context) => this.listCacheDirectives(request, context),
        addCachePool: (request, context) => this.addCachePool(request, context),
        modifyCachePool: (request, context) => this.modifyCachePool(request, context),
        removeCachePool: (request, context) => this.removeCachePool(request, context),
        listCachePools: (request, context) => this.listCachePools(request, context),
        modifyAclEntries: (request, context) => this.modifyAclEntries(request, context),
        removeAclEntries: (request, context) => this.removeAclEntries(request, context),
        removeDefaultAcl: (request, context) => this.removeDefaultAcl(request, context),
        removeAcl: (request, context) => this.removeAcl(request, context),
        setAcl: (request, context) => this.setAcl(request, context),
        getAclStatus: (request, context) => this.getAclStatus(request, context),
        setXAttr: (request, context) => this.setXAttr(request, context),
        getXAttrs: (request, context) => this.getXAttrs(request, context),
        listXAttrs: (request, context) => this.listXAttrs(request, context),
        removeXAttr: (request, context) => this.removeXAttr(request, context),
        setOwner: (request, context) => this.setOwner(request, context),
        setTimes: (request, context) => this.setTimes(request, context),
      },
    };
    const clientMethods: Record<string, HadoopRpcMethodHandler> = {};
    for (const [method, handler] of Object.entries(clientProtocol.methods)) {
      clientMethods[method] = !isHdfsRetryableMutation(method) ? handler : async (request, context) => {
        const user = await this.getNamespaceUser(context);
        if ((method === 'addErasureCodingPolicies' || method === 'enableErasureCodingPolicy'
          || method === 'disableErasureCodingPolicy' || method === 'removeErasureCodingPolicy') && !user.isSuperuser) {
          throw new AccessControlException('Managing erasure coding policies requires a superuser');
        }
        return this.#rpcRetryCache.execute(context, method, (rpc) => this.#namespace.withRpcRetry(rpc, method, async () => (
          Buffer.from(await handler(request, context))
        )), request);
      };
    }
    this.#clientMethods = clientMethods;
    this.#rpc.registerProtocol({ ...clientProtocol, methods: clientMethods });
    this.#rpc.registerProtocol({
      protocolName: DATA_NODE_PROTOCOL_NAME,
      protocolVersion: DATA_NODE_PROTOCOL_VERSION,
      methods: {
        versionRequest: () => this.versionRequest(),
        registerDatanode: (request) => this.registerDatanode(request),
        sendHeartbeat: (request) => this.sendHeartbeat(request),
        errorReport: (request) => this.errorReport(request),
        blockReport: (request) => this.blockReport(request),
        cacheReport: (request) => this.cacheReport(request),
        blockReceivedAndDeleted: (request) => this.blockReceivedAndDeleted(request),
        reportBadBlocks: (request) => this.reportBadBlocks(request),
        commitBlockSynchronization: (request) => this.commitBlockSynchronization(request),
      },
    });
    (this.#lifelineRpc ?? this.#rpc).registerProtocol({
      protocolName: DATA_NODE_LIFELINE_PROTOCOL_NAME,
      protocolVersion: DATA_NODE_LIFELINE_PROTOCOL_VERSION,
      methods: { sendLifeline: (request) => this.sendLifeline(request) },
    });
    this.#rpc.registerProtocol({
      protocolName: NAMENODE_PROTOCOL_NAME,
      protocolVersion: NAMENODE_PROTOCOL_VERSION,
      methods: {
        versionRequest: () => this.versionRequest(),
        getBlockKeys: async (_request, context) => {
          if (!(await this.getNamespaceUser(context)).isSuperuser) {
            throw new AccessControlException('Fetching HDFS block keys requires a superuser');
          }
          return new ProtobufWriter().writeMessage(1, encodeHdfsExportedBlockKeys(this.#blockTokens.exportKeys())).toBuffer();
        },
        getNextSPSPath: async (_request, context) => {
          const id = await this.#namespace.getNextSPSPath(await this.getNamespaceUser(context));
          return id === undefined ? Buffer.alloc(0) : new ProtobufWriter().writeUInt64(1, id).toBuffer();
        },
      },
    });
    // This NameNode runs as a standalone active service.
    this.#rpc.registerProtocol({
      protocolName: HA_SERVICE_PROTOCOL_NAME,
      protocolVersion: HA_SERVICE_PROTOCOL_VERSION,
      methods: {
        getServiceStatus: () => encodeHaServiceStatus('active'),
        monitorHealth: () => Buffer.alloc(0),
      },
    });
    if (options.web === undefined) this.#web = undefined;
    else {
      const webConfiguration = new HdfsConfiguration({ loadDefaults: false });
      for (const entry of this.#configuration) webConfiguration.set(entry.name, entry.value, entry.sources.join(', '));
      webConfiguration.set('fs.permissions.umask-mode', '000', 'WebHDFS request permissions');
      const clientHost = rpcHost === '0.0.0.0' || rpcHost === '::' ? '127.0.0.1' : rpcHost;
      this.#web = new HdfsWebHdfsServer(
        this.#configuration, rpcSecurityPolicy, (identifier) => this.#namespace.resolveDelegationToken(identifier),
        (identity, remoteAddress, readEncryptedDataAsIs) => this.createWebFileSystem(
          identity, remoteAddress, webConfiguration, clientHost, readEncryptedDataAsIs,
        ), options.web,
      );
    }
  }

  async listen(): Promise<void> {
    if (this.#closed) throw new IOException('HDFS NameNode server is closed');
    if (this.#listening) return;
    await this.loadUpgradeDomainHostConfiguration();
    await this.#namespace.initialize();
    for (const entry of this.#namespace.takeRecoveredRpcEntries()) {
      if ('policiesBefore' in entry) {
        this.#rpcRetryCache.restore(entry.id, entry.method, async (_context, request) => encodeAddErasureCodingPoliciesResponse(
          this.#namespace.previewErasureCodingPolicies(decodeAddErasureCodingPoliciesRequest(request), entry.policiesBefore),
        ));
        continue;
      }
      if ('newBlock' in entry) {
        this.#rpcRetryCache.restore(entry.id, entry.method, async (context) => {
          const response = new ProtobufWriter();
          const last = entry.status.blocks.at(-1);
          if (last !== undefined && (entry.newBlock || !last.complete)) {
            response.writeMessage(1, await this.encodeLocatedBlock(
              last, last.fileOffset, effectiveUser(context), entry.newBlock ? [] : undefined, undefined, HdfsBlockAccessMode.WRITE,
            ));
          }
          return response.writeMessage(2, encodeFileStatus(entry.status, undefined, entry.encryption)).toBuffer();
        });
        continue;
      }
      const response = 'status' in entry
        ? new ProtobufWriter().writeMessage(1, encodeFileStatus(entry.status, undefined, entry.encryption)).toBuffer()
        : entry.response;
      this.#rpcRetryCache.restore(entry.id, entry.method, response);
    }
    await this.initializeNamespaceInfo();
    this.#startupSafeMode = true;
    this.syncNamespaceSafeMode();
    await this.checkStartupSafeMode();
    try {
      for (const dataNode of this.#dataNodes) dataNode.updateBlockTokenKeys(this.#blockTokens.exportKeys());
      await Promise.all(this.#dataNodes.map((dataNode) => dataNode.listen()));
      this.#localDataNodesReady = true;
      await this.checkStartupSafeMode();
      await Promise.all([this.#rpc.listen(), this.#lifelineRpc?.listen()]);
      await this.#web?.listen();
    } catch (error) {
      this.#localDataNodesReady = false;
      await Promise.allSettled([
        this.#rpc.close(), this.#lifelineRpc?.close(), this.#web?.close(), ...this.#dataNodes.map((dataNode) => dataNode.close()),
      ]);
      throw error;
    }
    this.#listening = true;
    this.startSafeModeMonitor();
    this.startLeaseRecoveryMonitor();
    this.startLocalCacheMonitor();
    if (this.#dataNodes.length > 0) {
      this.#reconstructionMonitor = setInterval(() => this.scheduleErasureCodingRecovery(), this.#replicationWorkIterationIntervalMs);
      this.#reconstructionMonitor.unref();
      this.scheduleErasureCodingRecovery();
    }
    this.startReencryptionMonitor();
    const tokenMaintenanceInterval = this.#namespace.getDelegationTokenMaintenanceInterval();
    if (tokenMaintenanceInterval !== undefined) {
      this.#delegationTokenMonitor = setInterval(() => {
        if (this.#closed || this.#delegationTokenMaintenance !== undefined) return;
        const work = this.#namespace.maintainDelegationTokens().catch((error: unknown) => {
          console.warn('HDFS delegation token maintenance failed', error);
        }).finally(() => {
          if (this.#delegationTokenMaintenance === work) this.#delegationTokenMaintenance = undefined;
        });
        this.#delegationTokenMaintenance = work;
      }, tokenMaintenanceInterval);
      this.#delegationTokenMonitor.unref();
    }
  }

  private async loadUpgradeDomainHostConfiguration(): Promise<void> {
    const provider = this.#configuration.getTrimmed(
      'dfs.namenode.hosts.provider.classname',
      'org.apache.hadoop.hdfs.server.blockmanagement.HostFileManager',
    );
    if (!provider.endsWith('CombinedHostFileManager')) return;
    const hostsFile = this.#configuration.getTrimmed('dfs.hosts', '');
    if (hostsFile.length === 0) return;

    let data: string;
    try {
      data = await readFile(hostsFile, 'utf8');
    } catch (error) {
      throw new IOException(`Could not read HDFS DataNode host configuration ${hostsFile}`, { cause: error });
    }

    let entries: unknown;
    try {
      entries = JSON.parse(data);
    } catch (error) {
      throw new IOException(`HDFS DataNode host configuration is not valid JSON: ${hostsFile}`, { cause: error });
    }
    if (!Array.isArray(entries)) {
      throw new IOException(`HDFS DataNode host configuration must be a JSON array: ${hostsFile}`);
    }

    const upgradeDomains = new Map<string, string>();
    for (const [index, value] of entries.entries()) {
      if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        throw new IOException(`HDFS DataNode host entry ${index} must be an object`);
      }
      const entry = value as Record<string, unknown>;
      const hostName = entry.hostName;
      const upgradeDomain = entry.upgradeDomain;
      const port = entry.port === undefined ? 0 : entry.port;
      if (typeof hostName !== 'string' || hostName.length === 0) {
        throw new IOException(`HDFS DataNode host entry ${index} is missing hostName`);
      }
      if (typeof port !== 'number' || !Number.isInteger(port) || port < 0 || port > 0xffff) {
        throw new IOException(`HDFS DataNode host entry ${index} has an invalid port: ${String(port)}`);
      }
      if (upgradeDomain !== undefined && typeof upgradeDomain !== 'string') {
        throw new IOException(`HDFS DataNode host entry ${index} has an invalid upgradeDomain`);
      }
      if (upgradeDomain === undefined) continue;

      const hosts = await resolveUpgradeDomainHostAddresses(hostName);
      for (const host of hosts) {
        const key = upgradeDomainHostKey(host, port);
        if (!upgradeDomains.has(key)) upgradeDomains.set(key, upgradeDomain);
      }
    }

    this.#upgradeDomainsByHostPort.clear();
    for (const [key, upgradeDomain] of upgradeDomains) this.#upgradeDomainsByHostPort.set(key, upgradeDomain);
  }

  getAddress(): ReturnType<HadoopRpcServer['getAddress']> {
    return this.#rpc.getAddress();
  }

  getLifelineAddress(): ReturnType<HadoopRpcServer['getAddress']> | undefined {
    return this.#lifelineRpc?.getAddress();
  }

  getWebAddresses(): HdfsWebHdfsAddresses | undefined {
    return this.#web?.getAddresses();
  }

  private createWebFileSystem(
    identity: HdfsWebHdfsIdentity, remoteAddress: string | undefined, configuration: HdfsConfiguration, host: string,
    readEncryptedDataAsIs: boolean,
  ): HdfsFileSystem {
    const port = this.#rpc.getAddress().port;
    const clientId = randomBytes(16);
    let callId = 0;
    const context: Omit<HadoopRpcCallContext, 'callId'> = {
      protocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
      userInfo: { effectiveUser: identity.effectiveUser, ...(identity.realUser === undefined ? {} : { realUser: identity.realUser }) },
      clientId, retryCount: -1, remoteAddress, authenticatedUser: identity.effectiveUser,
      shortUserName: identity.shortUserName,
      ...(identity.shortRealUserName === undefined ? {} : { shortRealUserName: identity.shortRealUserName }),
      ...(identity.tokenIdentifier === undefined ? {} : { authenticatedTokenIdentifier: identity.tokenIdentifier }),
    };
    const client = HdfsNameNodeClient.fromTransport({
      configuration, effectiveUser: identity.shortUserName, tokenEndpoint: { host, port },
      transport: {
        callProtobuf: async (header, request) => {
          if (header.declaringClassProtocolName !== CLIENT_NAMENODE_PROTOCOL_NAME
            || BigInt(header.clientProtocolVersion) !== CLIENT_NAMENODE_PROTOCOL_VERSION
            || !Object.hasOwn(this.#clientMethods, header.methodName)) {
            throw new UnsupportedOperationException(`Unknown HDFS operation: ${header.methodName}`);
          }
          const handler = this.#clientMethods[header.methodName]!;
          const payload = await handler(Buffer.from(request), { ...context, callId: callId++ });
          return { payload: Buffer.from(payload) };
        },
        close: () => {},
      },
    });
    const authority = `${host.includes(':') ? `[${host}]` : host}:${port}`;
    return new HdfsFileSystem(configuration, new HadoopUri('hdfs', authority, '/'), {
      client, allowCrossFileSystemLinks: false, readEncryptedDataAsIs,
    });
  }

  getDataNodeInfo(): HdfsDataNodeInfo {
    const infos = this.getDataNodeInfos();
    if (infos.length === 0) throw new IOException('No HDFS DataNodes are available');
    return infos[0]!;
  }

  getDataNodeInfos(): readonly HdfsDataNodeInfo[] {
    const infos = new Map<string, HdfsDataNodeInfo>();
    for (const dataNode of this.#dataNodes) {
      const info = this.withConfiguredUpgradeDomain(dataNode.getInfo());
      infos.set(info.datanodeUuid, info);
    }
    for (const dataNode of this.getDataNodeStatuses()) {
      if (dataNode.live) infos.set(dataNode.datanodeUuid, dataNode);
    }
    return [...infos.values()];
  }

  getDataNodeStatuses(): readonly HdfsDataNodeStatus[] {
    const now = performance.now();
    return [...this.#registeredDataNodes.values()].map((dataNode) => ({
      ...dataNode,
      live: this.isDataNodeLive(dataNode, now),
    }));
  }

  private isDataNodeLive(dataNode: HdfsDataNodeStatus, now = performance.now()): boolean {
    return dataNode.live && now - dataNode.lastHeartbeatMonotonic <= this.#dataNodeHeartbeatExpirationMs;
  }

  private withConfiguredUpgradeDomain(info: HdfsDataNodeInfo): HdfsDataNodeInfo {
    if (info.upgradeDomain !== undefined) return info;
    const hosts = [info.hostName, info.ipAddress];
    for (const host of hosts) {
      const normalizedHost = normalizeDataNodeHost(host);
      const upgradeDomain = this.#upgradeDomainsByHostPort.get(upgradeDomainHostKey(normalizedHost, info.xferPort))
        ?? this.#upgradeDomainsByHostPort.get(upgradeDomainHostKey(normalizedHost, 0));
      if (upgradeDomain !== undefined) return { ...info, upgradeDomain };
    }
    return info;
  }

  private getUpgradeDomainForPlacement(info: HdfsDataNodeInfo): string {
    return this.withConfiguredUpgradeDomain(info).upgradeDomain ?? `${info.ipAddress}:${info.xferPort}`;
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.stopSafeModeMonitor();
    this.stopLeaseRecoveryMonitor();
    if (this.#localCacheMonitor !== undefined) clearInterval(this.#localCacheMonitor);
    this.#localCacheMonitor = undefined;
    await this.#localCacheWork?.catch(() => undefined);
    if (this.#reconstructionMonitor !== undefined) clearInterval(this.#reconstructionMonitor);
    this.#reconstructionMonitor = undefined;
    if (this.#delegationTokenMonitor !== undefined) clearInterval(this.#delegationTokenMonitor);
    this.#delegationTokenMonitor = undefined;
    await this.#delegationTokenMaintenance;
    if (this.#reencryptionMonitor !== undefined) clearInterval(this.#reencryptionMonitor);
    this.#reencryptionMonitor = undefined;
    this.#reencryptionController.abort();
    await this.#reencryptionWork?.catch(() => undefined);
    await this.#leaseRecoveryCheck.catch(() => undefined);
    const webResults = await Promise.allSettled([this.#web?.close()]);
    const results = [...webResults, ...await Promise.allSettled([
      this.#rpc.close(), this.#lifelineRpc?.close(), ...this.#dataNodes.map((dataNode) => dataNode.close()),
    ])];
    await Promise.allSettled(this.#localReplicaTransferTasks.values());
    const failure = results.find((result): result is PromiseRejectedResult => result.status === 'rejected');
    if (failure !== undefined) throw failure.reason;
    this.#listening = false;
  }

  private async registerDatanode(request: Buffer): Promise<Buffer> {
    this.refreshBlockKeys();
    const registration = decodeRegisterDatanodeRequest(request);
    validateRegisteredDataNodeInfo(registration.info);
    this.validateDataNodeStorageInfo(registration.storageInfo);
    const info = this.withConfiguredUpgradeDomain(registration.info);
    await this.runBlockReportOperation(info.datanodeUuid, async () => {
      const now = Date.now();
      const previous = this.#registeredDataNodes.get(info.datanodeUuid);
      this.#cacheReports.delete(info.datanodeUuid);
      this.#pendingCacheCommands.delete(info.datanodeUuid);
      await this.#namespace.forgetCachedDataNode(info.datanodeUuid);
      this.#dataNodeBlocksByStorage.delete(info.datanodeUuid);
      this.#registeredDataNodes.set(info.datanodeUuid, {
        ...info,
        registeredAt: previous?.registeredAt ?? now,
        lastHeartbeatAt: now,
        lastHeartbeatMonotonic: performance.now(),
        live: true,
        adminState: previous?.adminState ?? HdfsDataNodeAdminState.NORMAL,
        xceiverCount: 0,
        xmitsInProgress: 0,
        cacheCapacity: 0n,
        cacheUsed: 0n,
        softwareVersion: registration.softwareVersion,
        storageReports: [],
        blocks: [],
      });
    });
    await this.checkStartupSafeMode();
    this.#pendingBlockKeyUpdates.delete(info.datanodeUuid);
    return encodeRegisterDatanodeResponse(request, this.#blockTokens.exportKeys());
  }

  private async sendHeartbeat(request: Buffer): Promise<Buffer> {
    this.refreshBlockKeys();
    const heartbeat = decodeSendHeartbeatRequest(request);
    const previous = this.#registeredDataNodes.get(heartbeat.info.datanodeUuid);
    validateRegisteredDataNodeInfo(heartbeat.info);
    this.validateDataNodeStorageInfo(heartbeat.storageInfo);
    if (previous === undefined || !this.isDataNodeLive(previous)) {
      return encodeSendHeartbeatResponse([], [], [], true);
    }
    this.updateDataNodeHeartbeat(heartbeat, previous);
    await this.checkStartupSafeMode();
    await this.processPendingTruncationRecoveries();
    const safeMode = this.isInSafeMode();
    const transferLoad = { count: heartbeat.xmitsInProgress };
    const transfers = safeMode ? [] : await this.scheduleBlockTransfers(heartbeat.info.datanodeUuid, transferLoad);
    const pendingBlocks = this.#pendingInvalidations.get(heartbeat.info.datanodeUuid);
    const invalidations = safeMode || pendingBlocks === undefined || pendingBlocks.size === 0
      ? []
      : [{
        blockPoolId: this.#blockPoolId,
        blocks: [...pendingBlocks.values()].slice(0, maximumInvalidationsPerHeartbeat),
      }];
    const recoveries = safeMode ? [] : [...this.#pendingBlockRecoveries.values()]
      .filter((pending) => pending.primaryDatanodeUuid === heartbeat.info.datanodeUuid)
      .map((pending) => pending.recovery);
    const reconstructions = safeMode ? [] : await this.takeErasureCodingReconstructions(heartbeat.info.datanodeUuid, transferLoad);
    const keys = this.#pendingBlockKeyUpdates.delete(heartbeat.info.datanodeUuid)
      ? this.#blockTokens.exportKeys() : undefined;
    const cacheCommands = safeMode ? [] : await this.getCacheCommandsForDataNode(heartbeat.info.datanodeUuid);
    return encodeSendHeartbeatResponse(invalidations, transfers, recoveries, false, reconstructions, keys, cacheCommands);
  }

  private async getCacheCommandsForDataNode(uuid: string): Promise<readonly HdfsDataNodeCacheCommand[]> {
    if (!this.#cachingEnabled) return [];
    const node = this.#registeredDataNodes.get(uuid);
    const local = this.#dataNodes.find((dataNode) => dataNode.getInfo().datanodeUuid === uuid);
    if ((local?.getCacheState().capacity ?? node?.cacheCapacity ?? 0n) === 0n
      && !this.#cacheReports.has(uuid) && !this.#pendingCacheCommands.has(uuid)) return [];
    const desired = (await this.getCachePlacement()).get(uuid);
    if (desired === undefined) return [];
    const pending = this.#pendingCacheCommands.get(uuid) ?? new Map();
    const now = performance.now();
    const commands = getHdfsCacheCommands(
      this.#blockPoolId, desired, this.#cacheReports.get(uuid) ?? new Set(), pending, now, this.#cacheCommandRetryIntervalMs, 1000,
    );
    for (const command of commands) {
      for (const id of command.blockIds) pending.set(id, { action: command.action, sentAt: now });
    }
    if (pending.size > 0) this.#pendingCacheCommands.set(uuid, pending);
    return commands;
  }

  private async getCachePlacement(): Promise<ReadonlyMap<string, ReadonlySet<bigint>>> {
    const requirements = await this.#namespace.getCacheRequirements();
    const now = performance.now();
    if (this.#cachePlan?.requirements === requirements && now - this.#cachePlan.at < 1000) return this.#cachePlan.placement;
    const live = this.getDataNodeStatuses().filter((node) => node.live);
    const nodes = new Map<string, HdfsCachePlacementNode>();
    for (const node of live) {
      nodes.set(node.datanodeUuid, {
        uuid: node.datanodeUuid, capacity: node.adminState === HdfsDataNodeAdminState.NORMAL ? node.cacheCapacity : 0n,
        used: node.cacheUsed,
        blocks: requirements.size === 0 ? [] : node.blocks.filter((block) => (
          !this.isCorruptReplica(block.blockId, block.generationStamp, node.datanodeUuid)
        )),
      });
    }
    if (this.#localDataNodesReady) {
      for (const local of this.#dataNodes) {
        const uuid = local.getInfo().datanodeUuid;
        const state = local.getCacheState();
        const status = live.find((node) => node.datanodeUuid === uuid);
        const blocks = state.capacity === 0n || requirements.size === 0 ? [] : (await local.listStoredBlocks())
          .filter((block) => !this.isCorruptReplica(block.blockId, block.generationStamp, uuid));
        nodes.set(uuid, {
          uuid, capacity: status === undefined || status.adminState === HdfsDataNodeAdminState.NORMAL ? state.capacity : 0n,
          used: state.used, blocks,
        });
      }
    }
    for (const id of new Set([...this.#cacheReports.keys(), ...this.#pendingCacheCommands.keys()])) {
      if (nodes.has(id)) continue;
      this.#cacheReports.delete(id);
      this.#pendingCacheCommands.delete(id);
      await this.#namespace.forgetCachedDataNode(id);
    }
    const placement = planHdfsCachePlacement(requirements, [...nodes.values()], this.#cacheReports, this.#pendingCacheCommands);
    this.#cachePlan = { requirements, at: now, placement };
    return placement;
  }

  private async forgetExpiredCacheReports(): Promise<void> {
    if (this.#cacheReports.size === 0 && this.#pendingCacheCommands.size === 0) return;
    const local = new Set(this.#localDataNodesReady ? this.#dataNodes.map((node) => node.getInfo().datanodeUuid) : []);
    const now = performance.now();
    for (const uuid of new Set([...this.#cacheReports.keys(), ...this.#pendingCacheCommands.keys()])) {
      const node = this.#registeredDataNodes.get(uuid);
      if (local.has(uuid) || node !== undefined && this.isDataNodeLive(node, now)) continue;
      this.#cacheReports.delete(uuid);
      this.#pendingCacheCommands.delete(uuid);
      this.#cachePlan = undefined;
      await this.#namespace.forgetCachedDataNode(uuid);
    }
  }

  private async recordCacheReport(uuid: string, blockIds: readonly bigint[]): Promise<void> {
    const reported = new Set(blockIds);
    const previous = this.#cacheReports.get(uuid);
    const changed = (previous?.size ?? 0) !== reported.size || [...reported].some((id) => !previous?.has(id));
    if (changed) {
      if (reported.size === 0) this.#cacheReports.delete(uuid);
      else this.#cacheReports.set(uuid, reported);
      this.#cachePlan = undefined;
      await this.#namespace.processCacheReport(uuid, blockIds);
    }
    const pending = this.#pendingCacheCommands.get(uuid);
    if (pending === undefined) return;
    for (const [id, command] of pending) {
      if (command.action === 'CACHE' ? reported.has(id) : !reported.has(id)) pending.delete(id);
    }
    if (pending.size === 0) this.#pendingCacheCommands.delete(uuid);
  }

  private startLocalCacheMonitor(): void {
    if (!this.#cachingEnabled || this.#localCacheMonitor !== undefined
      || !this.#dataNodes.some((node) => node.getCacheState().capacity > 0n)) return;
    const run = (): void => {
      if (this.#closed || this.#localCacheWork !== undefined || this.isInSafeMode()) return;
      const work = (async () => {
        for (const node of this.#dataNodes) {
          const uuid = node.getInfo().datanodeUuid;
          await this.recordCacheReport(uuid, node.getCacheState().blockIds);
        }
        for (const node of this.#dataNodes) {
          const commands = await this.getCacheCommandsForDataNode(node.getInfo().datanodeUuid);
          for (const command of commands) node.applyCacheCommand(command);
        }
      })().catch((error: unknown) => {
        if (!this.#closed) console.warn('HDFS local cache management failed', error);
      }).finally(() => {
        if (this.#localCacheWork === work) this.#localCacheWork = undefined;
      });
      this.#localCacheWork = work;
    };
    run();
    this.#localCacheMonitor = setInterval(run, 1000);
    this.#localCacheMonitor.unref();
  }

  private async cacheReport(request: Buffer): Promise<Buffer> {
    const { registration, blockPoolId, blockIds } = decodeDataNodeCacheReportRequest(request);
    const uuid = registration.info.datanodeUuid;
    await this.runBlockReportOperation(uuid, async () => {
      validateRegisteredDataNodeInfo(registration.info);
      this.validateDataNodeStorageInfo(registration.storageInfo);
      if (blockPoolId !== this.#blockPoolId) throw new IOException(`Cache report belongs to another HDFS block pool: ${blockPoolId}`);
      const node = this.#registeredDataNodes.get(uuid);
      if (node === undefined || !this.isDataNodeLive(node)) throw new IOException('Cache report requires a live registered DataNode');
      if (!this.#cachingEnabled) return;
      await this.recordCacheReport(uuid, blockIds);
    });
    return Buffer.alloc(0);
  }

  private refreshBlockKeys(): void {
    if (!this.#blockTokens.rotateIfDue()) return;
    for (const uuid of this.#registeredDataNodes.keys()) this.#pendingBlockKeyUpdates.add(uuid);
    const keys = this.#blockTokens.exportKeys();
    for (const dataNode of this.#dataNodes) dataNode.updateBlockTokenKeys(keys);
  }

  private async getDelegationToken(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    this.requireDelegationTokenManagementAuthentication(context);
    const renewer = readRequiredString(request, 1, 'GetDelegationTokenRequestProto.renewer');
    const owner = fullRpcUser(context);
    const token = await this.#namespace.getDelegationToken(owner, renewer, context.userInfo?.realUser ?? '');
    const response = new ProtobufWriter();
    if (token !== undefined) response.writeMessage(1, encodeHdfsDelegationToken(token));
    return response.toBuffer();
  }

  private async renewDelegationToken(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    this.requireDelegationTokenManagementAuthentication(context);
    const expiry = await this.#namespace.renewDelegationToken(readDelegationTokenRequest(request), fullRpcUser(context));
    return new ProtobufWriter().writeUInt64(1, expiry).toBuffer();
  }

  private async cancelDelegationToken(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    await this.#namespace.cancelDelegationToken(readDelegationTokenRequest(request), fullRpcUser(context));
    return Buffer.alloc(0);
  }

  private requireDelegationTokenManagementAuthentication(context: HadoopRpcCallContext): void {
    if (isHadoopRpcSecurityEnabled(this.#configuration)
      && (context.authenticatedUser === undefined || context.authenticatedTokenIdentifier !== undefined)) {
      throw new AccessControlException('Kerberos authentication is required to issue or renew HDFS delegation tokens');
    }
  }

  private getDataTransferEncryptionKey(): Buffer {
    if (!this.#configuration.getBoolean('dfs.encrypt.data.transfer', false) || !this.#blockTokens.enabled) {
      return Buffer.alloc(0);
    }
    this.refreshBlockKeys();
    return new ProtobufWriter().writeMessage(
      1, encodeHdfsDataTransferEncryptionKey(this.#blockTokens.generateDataEncryptionKey()),
    ).toBuffer();
  }

  private async takeErasureCodingReconstructions(
    uuid: string, transferLoad: { count: number },
  ): Promise<HdfsDataNodeErasureCodingReconstruction[]> {
    const pendingForNode = [...this.#pendingErasureCodingRepairs.entries()].filter(([, pending]) => (
      pending.target.info.datanodeUuid === uuid && !pending.commandDelivered
    ));
    if (pendingForNode.length === 0) return [];
    const requirements = new Map((await this.#namespace.getErasureCodingBlockRecoveryRequirements())
      .map((requirement) => [requirement.block.blockId, requirement] as const));
    const commands: HdfsDataNodeErasureCodingReconstruction[] = [];
    for (const [key, pending] of pendingForNode) {
      if (transferLoad.count >= this.#maximumReplicationStreams) break;
      const requirement = requirements.get(pending.blockGroupId);
      if (requirement === undefined || requirement.block.generationStamp !== pending.generationStamp
        || requirement.block.numBytes !== pending.reconstruction.numBytes
        || requirement.erasureCodingPolicyId !== pending.reconstruction.policy.id) {
        if (this.#pendingErasureCodingRepairs.get(key) === pending) this.#pendingErasureCodingRepairs.delete(key);
        continue;
      }
      const replicas = await this.getStripedBlockReplicaTargets(requirement.block, pending.reconstruction.policy);
      if (this.#pendingErasureCodingRepairs.get(key) !== pending || pending.commandDelivered) continue;
      if (replicas.indexes.includes(pending.internalBlockIndex)) {
        this.#pendingErasureCodingRepairs.delete(key);
        continue;
      }
      pending.commandDelivered = true;
      transferLoad.count += getHdfsErasureCodingReconstructionXmits(
        pending.reconstruction.numBytes, pending.reconstruction.policy, pending.reconstruction.targets.length, this.#erasureCodingXmitWeight,
      );
      commands.push(pending.reconstruction);
    }
    return commands;
  }

  private async sendLifeline(request: Buffer): Promise<Buffer> {
    const heartbeat = decodeSendHeartbeatRequest(request);
    validateRegisteredDataNodeInfo(heartbeat.info);
    this.validateDataNodeStorageInfo(heartbeat.storageInfo);
    const previous = this.#registeredDataNodes.get(heartbeat.info.datanodeUuid);
    // Lifelines cannot request registration or deliver commands to a dead node.
    if (previous !== undefined && this.isDataNodeLive(previous)) {
      this.updateDataNodeHeartbeat(heartbeat, previous);
    }
    return Buffer.alloc(0);
  }

  private updateDataNodeHeartbeat(heartbeat: HdfsDataNodeHeartbeat, previous: HdfsDataNodeStatus): void {
    const info = this.withConfiguredUpgradeDomain({
      ...heartbeat.info,
      ...(previous.upgradeDomain === undefined ? {} : { upgradeDomain: previous.upgradeDomain }),
    });
    const now = Date.now();
    this.#registeredDataNodes.set(info.datanodeUuid, {
      ...previous,
      ...info,
      lastHeartbeatAt: now,
      lastHeartbeatMonotonic: performance.now(),
      live: true,
      xceiverCount: heartbeat.xceiverCount,
      xmitsInProgress: heartbeat.xmitsInProgress,
      cacheCapacity: heartbeat.cacheCapacity,
      cacheUsed: heartbeat.cacheUsed,
      storageReports: heartbeat.reports,
    });
  }

  private async errorReport(request: Buffer): Promise<Buffer> {
    const { registration, errorCode, message } = decodeDataNodeErrorReportRequest(request);
    const uuid = registration.info.datanodeUuid;
    if (errorCode !== HdfsDataNodeErrorCode.NOTIFY) {
      validateRegisteredDataNodeInfo(registration.info);
      this.validateDataNodeStorageInfo(registration.storageInfo);
    }
    if (errorCode === HdfsDataNodeErrorCode.DISK_ERROR || errorCode === HdfsDataNodeErrorCode.FATAL_DISK_ERROR) {
      console.warn(`HDFS DataNode ${uuid} reported a disk error`, message);
    } else {
      console.info(`HDFS DataNode ${uuid} reported`, message);
    }
    if (errorCode === HdfsDataNodeErrorCode.FATAL_DISK_ERROR) {
      await this.runBlockReportOperation(uuid, async () => {
        const node = this.#registeredDataNodes.get(uuid);
        if (node === undefined) return;
        this.#registeredDataNodes.set(uuid, { ...node, live: false, blocks: [] });
        this.#cacheReports.delete(uuid);
        this.#pendingCacheCommands.delete(uuid);
        await this.#namespace.forgetCachedDataNode(uuid);
        this.#dataNodeBlocksByStorage.delete(uuid);
        this.#pendingInvalidations.delete(uuid);
        for (const [blockId, replicas] of this.#corruptReplicas) {
          replicas.delete(uuid);
          if (replicas.size === 0) this.#corruptReplicas.delete(blockId);
        }
        for (const [key, pending] of this.#pendingBlockRecoveries) {
          if (pending.primaryDatanodeUuid === uuid) this.#pendingBlockRecoveries.delete(key);
        }
      });
      await this.checkStartupSafeMode();
      this.scheduleErasureCodingRecovery();
    }
    return Buffer.alloc(0);
  }

  private async blockReport(request: Buffer): Promise<Buffer> {
    const decoded = decodeBlockReportRequest(request);
    await this.runBlockReportOperation(decoded.info.datanodeUuid, async () => {
      for (const storage of decoded.reports) {
        await this.processStorageBlockReport({ ...decoded, ...storage });
      }
    });
    return encodeBlockReportResponse();
  }

  private async blockReceivedAndDeleted(request: Buffer): Promise<Buffer> {
    const decoded = decodeBlockReceivedAndDeletedRequest(request);
    await this.runBlockReportOperation(decoded.info.datanodeUuid, async () => {
      this.validateDataNodeStorageInfo(decoded.storageInfo);
      if (decoded.blockPoolId !== this.#blockPoolId) {
        throw new IOException(`Incremental report belongs to another HDFS block pool: ${decoded.blockPoolId}`);
      }
      validateRegisteredDataNodeInfo(decoded.info);
      const node = this.getDataNodeStatuses().find((status) => status.datanodeUuid === decoded.info.datanodeUuid && status.live);
      if (node === undefined) throw new IOException('Incremental block report requires a live registered DataNode');
      for (const storage of decoded.reports) {
        const existing = this.#dataNodeBlocksByStorage.get(node.datanodeUuid)?.get(storage.storageUuid) ?? [];
        const blocks = new Map(existing.map((block) => [block.blockId, block] as const));
        const changedIds = new Set<bigint>();
        for (const entry of storage.blocks) {
          const previous = blocks.get(entry.block.blockId);
          if (entry.status === HdfsReceivedDeletedBlockStatus.DELETED) {
            if (previous?.generationStamp === entry.block.generationStamp) {
              blocks.delete(entry.block.blockId);
              changedIds.delete(entry.block.blockId);
            }
            continue;
          }
          if (previous !== undefined && (previous.generationStamp > entry.block.generationStamp
            || (previous.generationStamp === entry.block.generationStamp
              && (previous.state === undefined || previous.state === HdfsDataNodeReplicaState.FINALIZED)
              && entry.status === HdfsReceivedDeletedBlockStatus.RECEIVING))) continue;
          const block: HdfsDataNodeBlockReport = {
            ...entry.block,
            state: entry.status === HdfsReceivedDeletedBlockStatus.RECEIVED
              ? HdfsDataNodeReplicaState.FINALIZED : HdfsDataNodeReplicaState.RBW,
          };
          blocks.set(block.blockId, block);
          changedIds.add(block.blockId);
          if (entry.status === HdfsReceivedDeletedBlockStatus.RECEIVED && entry.deleteHint
            && entry.deleteHint !== node.datanodeUuid) {
            this.#preferredReplicaDeletions.set(block.blockId, {
              generationStamp: block.generationStamp, source: entry.deleteHint, target: node.datanodeUuid,
              expiresAt: Date.now() + this.#pendingReconstructionTimeoutMs,
            });
          }
        }
        const storageType = storage.storageType
          ?? this.#registeredDataNodes.get(node.datanodeUuid)?.storageReports
            .find((report) => report.storageUuid === storage.storageUuid)?.storageType
          ?? HdfsStorageType.DISK;
        await this.processStorageBlockReport({
          info: decoded.info, storageInfo: decoded.storageInfo, blockPoolId: decoded.blockPoolId,
          storageUuid: storage.storageUuid, storageType, blocks: [...blocks.values()],
          ...(storage.storageState === undefined ? {} : { storageState: storage.storageState }),
        }, true, [...changedIds].map((blockId) => blocks.get(blockId)!));
      }
    });
    return Buffer.alloc(0);
  }

  private runBlockReportOperation(uuid: string, operation: () => Promise<void>): Promise<void> {
    const previous = this.#blockReportOperations.get(uuid) ?? Promise.resolve();
    const result = previous.then(operation);
    const settled = result.catch(() => undefined);
    this.#blockReportOperations.set(uuid, settled);
    void settled.then(() => {
      if (this.#blockReportOperations.get(uuid) === settled) this.#blockReportOperations.delete(uuid);
    });
    return result;
  }

  private async processStorageBlockReport(
    report: Omit<HdfsDataNodeFullBlockReport, 'reports'> & HdfsDataNodeStorageBlockReport,
    incremental = false,
    changedBlocks: readonly HdfsDataNodeBlockReport[] = report.blocks,
  ): Promise<void> {
    this.validateDataNodeStorageInfo(report.storageInfo);
    const expectedBlockPoolId = this.#blockPoolId;
    if (report.blockPoolId !== expectedBlockPoolId) {
      throw new IOException(`Block report belongs to another HDFS block pool: ${report.blockPoolId}`);
    }
    const previous = this.#registeredDataNodes.get(report.info.datanodeUuid);
    if (previous === undefined || !this.isDataNodeLive(previous)) {
      throw new IOException(`DataNode ${report.info.datanodeUuid} must register before sending a block report`);
    }
    validateRegisteredDataNodeInfo(report.info);
    const blockIds = new Set<bigint>();
    for (const block of report.blocks) {
      if (blockIds.has(block.blockId)) throw new IOException(`Block report repeats block ${block.blockId}`);
      blockIds.add(block.blockId);
    }
    let storageBlocks = this.#dataNodeBlocksByStorage.get(report.info.datanodeUuid);
    if (storageBlocks === undefined) {
      storageBlocks = new Map();
      this.#dataNodeBlocksByStorage.set(report.info.datanodeUuid, storageBlocks);
    }
    storageBlocks.set(report.storageUuid, [...report.blocks]);
    for (const [blockId, replicas] of this.#corruptReplicas) {
      const corrupt = replicas.get(report.info.datanodeUuid);
      if (corrupt?.storageUuid !== report.storageUuid) continue;
      const current = report.blocks.find((block) => block.blockId === blockId
        && block.generationStamp === corrupt.block.generationStamp);
      if (current === undefined) {
        replicas.delete(report.info.datanodeUuid);
        if (replicas.size === 0) this.#corruptReplicas.delete(blockId);
      } else {
        replicas.set(report.info.datanodeUuid, { storageUuid: report.storageUuid, block: current });
      }
    }
    const allReportedBlocks = new Map<string, HdfsDataNodeBlockReport>();
    for (const blocks of storageBlocks.values()) {
      for (const block of blocks) allReportedBlocks.set(blockIdentity(block), block);
    }
    const reportedBlocks = [...allReportedBlocks.values()];
    const storageReports = previous.storageReports.some((storage) => storage.storageUuid === report.storageUuid)
      ? previous.storageReports.map((storage) => storage.storageUuid === report.storageUuid
        ? { ...storage, storageType: report.storageType,
          ...(report.storageState === undefined ? {} : { storageState: report.storageState }) }
        : storage)
      : [...previous.storageReports, {
        storageUuid: report.storageUuid,
        storageType: report.storageType,
        ...(report.storageState === undefined ? {} : { storageState: report.storageState }),
        capacity: 0n,
        dfsUsed: 0n,
        remaining: 0n,
        blockPoolUsed: 0n,
      }];
    this.#registeredDataNodes.set(report.info.datanodeUuid, {
      ...previous,
      ...report.info,
      storageUuid: report.storageUuid,
      storageReports,
      blocks: reportedBlocks,
      ...(incremental ? { lastIncrementalBlockReportAt: Date.now() } : {
        lastBlockReportAt: Date.now(), lastBlockReportMonotonic: performance.now(),
      }),
    });
    for (const [key, pending] of this.#pendingErasureCodingRepairs) {
      if (pending.target.info.datanodeUuid !== report.info.datanodeUuid || pending.localRunning) continue;
      const blockId = pending.blockGroupId + BigInt(pending.internalBlockIndex);
      if (changedBlocks.some((block) => block.blockId === blockId
        && block.generationStamp === pending.generationStamp && block.numBytes === pending.numBytes
        && (block.state === undefined || block.state === HdfsDataNodeReplicaState.FINALIZED))) {
        this.#pendingErasureCodingRepairs.delete(key);
        this.#erasureCodingRepairRetryAfter.delete(key);
      }
    }
    for (const [key, transfer] of this.#pendingReplicaTransfers) {
      if (transfer.targets.has(report.info.datanodeUuid)
        && reportedBlocks.some((block) => isFinalizedMatchingReplica(block, transfer.block))) {
        transfer.targets.delete(report.info.datanodeUuid);
        if (transfer.targets.size === 0) this.#pendingReplicaTransfers.delete(key);
      }
    }
    const pending = this.#pendingInvalidations.get(report.info.datanodeUuid);
    if (pending !== undefined) {
      for (const [blockId, block] of pending) {
        if (!reportedBlocks.some((reported) => (
          reported.blockId === blockId && reported.generationStamp === block.generationStamp
        ))) pending.delete(blockId);
      }
      if (pending.size === 0) this.#pendingInvalidations.delete(report.info.datanodeUuid);
    }
    const snapshot = await this.#namespace.getBlockReportSnapshot();
    const namespaceBlocks = snapshot.blocks;
    const pendingTruncationBlockIds = new Set(snapshot.pendingTruncations.map(blockIdentity));
    for (const block of changedBlocks) {
      if (block.state !== undefined && block.state !== HdfsDataNodeReplicaState.FINALIZED) continue;
      let expected = namespaceBlocks.get(block.blockId);
      const blockGroupId = block.blockId & ~0xfn;
      const blockGroup = namespaceBlocks.get(blockGroupId);
      if (blockGroup?.erasureCodingPolicyId !== undefined) {
        const policy = getHdfsErasureCodingPolicyById(
          blockGroup.erasureCodingPolicyId,
          this.#namespace.getErasureCodingPolicies(),
        );
        const internalBlockIndex = Number(block.blockId & 0xfn);
        if (policy === undefined
          || internalBlockIndex >= policy.schema.dataUnits + policy.schema.parityUnits) {
          expected = undefined;
        } else {
          expected = {
            ...blockGroup,
            blockId: block.blockId,
            numBytes: getHdfsStripedInternalBlockLength(blockGroup.numBytes, policy, internalBlockIndex),
          };
        }
      }
      if (!this.isPendingRecoveredReplica(block)
        && !pendingTruncationBlockIds.has(blockIdentity(block))
        && (expected === undefined
        || (expected.complete
          && (expected.generationStamp !== block.generationStamp || expected.numBytes !== block.numBytes)))) {
        this.queueBlockInvalidation({
          blockId: block.blockId,
          generationStamp: block.generationStamp,
          numBytes: block.numBytes,
          fileOffset: 0n,
          complete: false,
        });
      }
    }
    await this.checkStartupSafeMode();
    void this.processPendingLeaseRecoveries().catch(() => undefined);
    void this.processPendingTruncationRecoveries().catch(() => undefined);
    this.scheduleErasureCodingRecovery();
  }

  private async reportBadBlocks(request: Buffer): Promise<Buffer> {
    if (this.isInSafeMode()) throw new SafeModeException('Cannot report corrupt blocks while the NameNode is in safe mode');
    const reader = new ProtobufReader(request);
    const blocks: HdfsLocatedBlock[] = [];
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) blocks.push(decodeLocatedBlock(reader.readBytes(field)));
      else reader.skipField(field);
    }
    if (blocks.length === 0) return Buffer.alloc(0);
    const namespaceBlocks = (await this.#namespace.getBlockReportSnapshot()).blocks;
    for (const block of blocks) {
      if (block.blockPoolId !== this.#blockPoolId) throw new IOException(`Unknown HDFS block pool: ${block.blockPoolId}`);
      if (block.storageIds.length !== 0 && block.storageIds.length !== block.locations.length) {
        throw new IOException('Reported corrupt block has inconsistent storage IDs');
      }
      for (let index = 0; index < block.locations.length; index += 1) {
        const blockId = block.blockIndices === undefined ? block.blockId : block.blockId + BigInt(block.blockIndices[index]!);
        const exact = namespaceBlocks.get(blockId);
        const group = namespaceBlocks.get(blockId & ~0xfn);
        const expected = exact ?? (group?.erasureCodingPolicyId === undefined ? undefined : group);
        if (expected === undefined || expected.generationStamp !== block.generationStamp) continue;
        if (expected.erasureCodingPolicyId !== undefined) {
          const policy = getHdfsErasureCodingPolicyById(expected.erasureCodingPolicyId, this.#namespace.getErasureCodingPolicies());
          if (policy === undefined || Number(blockId & 0xfn) >= policy.schema.dataUnits + policy.schema.parityUnits) continue;
        }
        const uuid = block.locations[index]!.datanodeUuid;
        const registered = this.#registeredDataNodes.get(uuid);
        const local = this.#dataNodes.find((node) => node.getInfo().datanodeUuid === uuid);
        if (registered === undefined && local === undefined) {
          throw new IOException(`Cannot mark HDFS block ${blockId} corrupt on unknown DataNode ${uuid}`);
        }
        const requestedStorage = block.storageIds[index];
        let storageUuid: string | undefined;
        let replica: HdfsDataNodeBlockReport | undefined;
        for (const [storage, reported] of this.#dataNodeBlocksByStorage.get(uuid) ?? []) {
          if (requestedStorage !== undefined && requestedStorage !== storage) continue;
          const found = reported.find((value) => value.blockId === blockId && value.generationStamp === block.generationStamp);
          if (found !== undefined) {
            storageUuid = storage;
            replica = found;
            break;
          }
        }
        if (local !== undefined) {
          const stored = await local.getStorageVolumeForBlock(blockId);
          if (stored !== undefined && stored.block.generationStamp === block.generationStamp
            && (requestedStorage === undefined || requestedStorage === stored.storageUuid)) {
            storageUuid = stored.storageUuid;
            replica = { blockId, generationStamp: stored.block.generationStamp, numBytes: stored.block.numBytes, state: stored.block.state };
          }
        }
        if (storageUuid === undefined || replica === undefined) continue;
        this.markReplicaCorrupt(uuid, storageUuid, replica);
      }
    }
    this.scheduleErasureCodingRecovery();
    return Buffer.alloc(0);
  }

  private markReplicaCorrupt(uuid: string, storageUuid: string, block: HdfsDataNodeBlockReport): void {
    let corrupt = this.#corruptReplicas.get(block.blockId);
    if (corrupt === undefined) {
      corrupt = new Map();
      this.#corruptReplicas.set(block.blockId, corrupt);
    }
    corrupt.set(uuid, { storageUuid, block });
    for (const [dataNodeUuid, pending] of this.#pendingInvalidations) {
      if (pending.get(block.blockId)?.generationStamp === block.generationStamp) pending.delete(block.blockId);
      if (pending.size === 0) this.#pendingInvalidations.delete(dataNodeUuid);
    }
  }

  private async commitBlockSynchronization(request: Buffer): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.block = decodeExtendedBlock(reader.readMessage(tag));
      else if (tag.fieldNumber === 2) values.newGenerationStamp = reader.readUInt64(tag);
      else if (tag.fieldNumber === 3) values.newLength = reader.readUInt64(tag);
      else if (tag.fieldNumber === 4) values.closeFile = reader.readBool(tag);
      else if (tag.fieldNumber === 5) values.deleteBlock = reader.readBool(tag);
      else if (tag.fieldNumber === 6) values.targets.push(decodeDatanodeInfo(reader.readMessage(tag)));
      else if (tag.fieldNumber === 7) values.targetStorageUuids.push(reader.readString(tag));
      else reader.skipField(tag);
    }, {
      block: undefined as DecodedExtendedBlock | undefined,
      newGenerationStamp: undefined as bigint | undefined,
      newLength: undefined as bigint | undefined,
      closeFile: undefined as boolean | undefined,
      deleteBlock: undefined as boolean | undefined,
      targets: [] as HdfsDataNodeInfo[],
      targetStorageUuids: [] as string[],
    });
    if (parsed.block === undefined || parsed.newGenerationStamp === undefined || parsed.newLength === undefined
      || parsed.closeFile === undefined || parsed.deleteBlock === undefined) {
      throw new IOException('CommitBlockSynchronizationRequestProto is missing a required field');
    }
    if (parsed.block.blockPoolId !== this.#blockPoolId) {
      throw new IOException(`Block synchronization belongs to another block pool: ${parsed.block.blockPoolId}`);
    }
    if (parsed.targets.length !== parsed.targetStorageUuids.length) {
      throw new IOException('Block synchronization has a different number of targets and storage UUIDs');
    }
    if (parsed.deleteBlock && parsed.targets.length > 0) {
      throw new IOException('Deleted block synchronization must not include replica targets');
    }
    const recoveryKey = `${parsed.block.blockId}:${parsed.block.generationStamp}:${parsed.newGenerationStamp}`;
    if (this.#committedBlockRecoveries.has(recoveryKey)) return Buffer.alloc(0);

    const targets = parsed.targets.map((info, index) => ({
      info,
      storageUuid: parsed.targetStorageUuids[index]!,
    }));
    const result = await this.#namespace.commitBlockSynchronization(
      parsed.block.blockId,
      parsed.block.generationStamp,
      parsed.newGenerationStamp,
      parsed.newLength,
      parsed.closeFile,
      parsed.deleteBlock,
    );
    if (!result.result && !parsed.deleteBlock) {
      throw new IOException(`HDFS block ${parsed.block.blockId} is unavailable for synchronization`);
    }

    const targetUuids = new Set(targets.map((target) => target.info.datanodeUuid));
    const staleBlock: HdfsNamespaceBlock = {
      blockId: parsed.block.blockId,
      generationStamp: parsed.block.generationStamp,
      numBytes: parsed.block.numBytes,
      fileOffset: 0n,
      complete: false,
    };
    if (result.block !== undefined) {
      for (const target of targets) {
        this.clearBlockInvalidationForDataNode(
          target.info.datanodeUuid,
          result.block.blockId,
          result.block.generationStamp,
        );
      }
    }
    if (result.copyOnTruncate) {
      await this.invalidateBlockIfUnreferenced(staleBlock);
    } else {
      for (const dataNode of this.getDataNodeStatuses()) {
        for (const replica of dataNode.blocks) {
          if (replica.blockId !== staleBlock.blockId) continue;
          if (parsed.deleteBlock
            || !targetUuids.has(dataNode.datanodeUuid)
            || replica.generationStamp !== parsed.newGenerationStamp
            || replica.numBytes !== parsed.newLength) {
            this.queueBlockInvalidationForDataNode(dataNode.datanodeUuid, {
              ...staleBlock,
              generationStamp: replica.generationStamp,
              numBytes: replica.numBytes,
            });
          }
        }
      }
      for (const dataNode of this.#dataNodes) {
        const uuid = dataNode.getInfo().datanodeUuid;
        const stored = await dataNode.getStoredBlock(parsed.block.blockId);
        if (stored !== undefined
          && (parsed.deleteBlock
            || !targetUuids.has(uuid)
            || stored.generationStamp !== parsed.newGenerationStamp
            || stored.numBytes !== parsed.newLength)) {
          await dataNode.deleteStoredBlock(parsed.block.blockId);
        }
      }
    }
    for (const [key, pending] of this.#pendingBlockRecoveries) {
      if (pending.recovery.blockId === parsed.block.blockId
        && pending.recovery.generationStamp === parsed.block.generationStamp) {
        this.#pendingBlockRecoveries.delete(key);
      }
    }
    this.#committedBlockRecoveries.add(recoveryKey);
    return Buffer.alloc(0);
  }

  private async scheduleBlockTransfers(
    sourceDatanodeUuid: string, transferLoad: { count: number },
  ): Promise<readonly HdfsDataNodeBlockTransfer[]> {
    return await this.scheduleReconstructionWork()
      ? this.deliverPendingReplicaTransfers(sourceDatanodeUuid, transferLoad)
      : [];
  }

  private deliverPendingReplicaTransfers(
    sourceDatanodeUuid: string, transferLoad: { count: number },
  ): readonly HdfsDataNodeBlockTransfer[] {
    const blocks: HdfsDataNodeTransferBlock[] = [];
    const liveDataNodes = new Set(this.getDataNodeStatuses()
      .filter((node) => node.live)
      .map((node) => node.datanodeUuid));
    for (const node of this.#dataNodes) liveDataNodes.add(node.getInfo().datanodeUuid);
    for (const [key, transfer] of this.#pendingReplicaTransfers) {
      if (transferLoad.count >= this.#maximumReplicationStreams) break;
      if (transfer.sourceDatanodeUuid !== sourceDatanodeUuid || transfer.commandDelivered) continue;
      for (const targetDatanodeUuid of transfer.targets.keys()) {
        if (!liveDataNodes.has(targetDatanodeUuid)) transfer.targets.delete(targetDatanodeUuid);
      }
      if (transfer.targets.size === 0) {
        this.#pendingReplicaTransfers.delete(key);
        continue;
      }
      transfer.commandDelivered = true;
      transferLoad.count += 1;
      blocks.push({
        block: transfer.block,
        targets: [...transfer.targets.values()].map((target) => ({
          info: target.targetInfo,
          storageUuid: target.targetStorageUuid,
          storageType: target.targetStorageType,
        })),
      });
    }
    return blocks.length === 0 ? [] : [{ blockPoolId: this.#blockPoolId, blocks }];
  }

  private async scheduleBlockTransfersExclusively(): Promise<void> {
    const now = Date.now();
    for (const [blockId, hint] of this.#preferredReplicaDeletions) {
      if (hint.expiresAt <= now) this.#preferredReplicaDeletions.delete(blockId);
    }
    const requirements = await this.#namespace.getBlockReplicationRequirements();
    const requirementsByBlock = new Map(requirements.map((requirement) => [requirement.block.blockId, requirement] as const));
    const statuses = this.getDataNodeStatuses().filter((node) => node.live);
    const statusesByUuid = new Map(statuses.map((node) => [node.datanodeUuid, node] as const));
    const localNodes = new Map(this.#dataNodes.map((node) => [node.getInfo().datanodeUuid, node] as const));
    const liveDataNodeCount = new Set([...statusesByUuid.keys(), ...localNodes.keys()]).size;
    const candidates = await this.getDataNodeCandidates();
    const reportedReplicaIndex = this.getReportedBlockReplicaTargetIndex(statuses, candidates);
    for (const [key, failure] of this.#localReplicaTransferFailures) {
      if (failure.retryAt + 60_000 < now) this.#localReplicaTransferFailures.delete(key);
    }
    for (const [key, transfer] of this.#pendingReplicaTransfers) {
      const requirement = requirementsByBlock.get(transfer.block.blockId);
      const source = statusesByUuid.get(transfer.sourceDatanodeUuid);
      const localSource = localNodes.get(transfer.sourceDatanodeUuid);
      const localTransferRunning = this.#localReplicaTransferTasks.has(localReplicaTransferKey(transfer.sourceDatanodeUuid, transfer.block));
      if ((transfer.expiresAt <= now && !localTransferRunning) || requirement === undefined
        || requirement.block.generationStamp !== transfer.block.generationStamp
        || requirement.block.numBytes !== transfer.block.numBytes
        || (source === undefined && localSource === undefined)
        || this.isCorruptReplica(transfer.block.blockId, transfer.block.generationStamp, transfer.sourceDatanodeUuid)) {
        this.#pendingReplicaTransfers.delete(key);
        continue;
      }
      const storedSource = localSource === undefined ? undefined : await localSource.getStorageVolumeForBlock(transfer.block.blockId);
      const sourceMatches = localSource === undefined
        ? source!.blocks.some((block) => isFinalizedMatchingReplica(block, transfer.block))
        : storedSource !== undefined && storedSource.block.blockPoolId === this.#blockPoolId
          && isFinalizedMatchingReplica({ blockId: transfer.block.blockId, ...storedSource.block }, transfer.block);
      if (!sourceMatches) {
        this.#pendingReplicaTransfers.delete(key);
        continue;
      }
      for (const [targetUuid, pendingTarget] of transfer.targets) {
        const target = statusesByUuid.get(targetUuid);
        const localTarget = localNodes.get(targetUuid);
        const storedTarget = localTarget === undefined ? undefined : await localTarget.getStorageVolumeForBlock(transfer.block.blockId);
        const targetStorage = candidates.find((candidate) => candidate.info.datanodeUuid === targetUuid
          && candidate.storageUuid === pendingTarget.targetStorageUuid
          && candidate.storageType === pendingTarget.targetStorageType && candidate.writable);
        const targetComplete = localTarget === undefined
          ? target?.blocks.some((block) => isFinalizedMatchingReplica(block, transfer.block)) === true
          : storedTarget !== undefined && storedTarget.storageUuid === pendingTarget.targetStorageUuid
            && storedTarget.block.blockPoolId === this.#blockPoolId
            && isFinalizedMatchingReplica({ blockId: transfer.block.blockId, ...storedTarget.block }, transfer.block);
        if (targetStorage === undefined
          || this.isCorruptReplica(transfer.block.blockId, transfer.block.generationStamp, targetUuid)
          || targetComplete) {
          transfer.targets.delete(targetUuid);
        }
      }
      if (transfer.targets.size === 0) this.#pendingReplicaTransfers.delete(key);
    }

    const reservedBytesByStorage = new Map<string, bigint>();
    for (const transfer of this.#pendingReplicaTransfers.values()) {
      for (const target of transfer.targets.values()) {
        const key = storageCandidateKey(target.targetInfo.datanodeUuid, target.targetStorageUuid);
        reservedBytesByStorage.set(key, (reservedBytesByStorage.get(key) ?? 0n) + transfer.block.numBytes);
      }
    }

    const nodeLoads = this.getDataNodeReconstructionLoads(statuses, localNodes, now);
    const canScheduleTransfer = (sourceDatanodeUuid: string, highestPriority: boolean, block: HdfsDataNodeBlockReport): boolean => {
      if (!this.hasReplicationWorkBudget(liveDataNodeCount)) return false;
      const localTransferKey = localReplicaTransferKey(sourceDatanodeUuid, block);
      if (this.#localReplicaTransferTasks.has(localTransferKey)
        || (this.#localReplicaTransferFailures.get(localTransferKey)?.retryAt ?? 0) > now) {
        return false;
      }
      const load = nodeLoads.get(sourceDatanodeUuid) ?? 0;
      return load < this.#maximumReplicationStreamsHardLimit
        && (highestPriority || load < this.#maximumReplicationStreams);
    };
    const getReplicationSources = (
      replicas: readonly DataNodeCandidate[],
      highestPriority: boolean,
      block: HdfsDataNodeBlockReport,
    ): string[] => [...new Set(replicas
      .filter((replica) => statusesByUuid.has(replica.info.datanodeUuid) || localNodes.has(replica.info.datanodeUuid))
      .filter((replica) => this.#pendingInvalidations.get(replica.info.datanodeUuid)?.get(block.blockId)?.generationStamp
        !== block.generationStamp)
      .map((replica) => replica.info.datanodeUuid))]
      .sort((first, second) => {
        const firstCount = nodeLoads.get(first) ?? 0;
        const secondCount = nodeLoads.get(second) ?? 0;
        return firstCount - secondCount || first.localeCompare(second);
      })
      .filter((source) => canScheduleTransfer(source, highestPriority, block));

    const prioritizedRequirements: {
      readonly requirement: HdfsNamespaceBlockReplicationRequirement;
      readonly block: HdfsDataNodeBlockReport;
      readonly replicas: DataNodeCandidate[];
      readonly priority: number;
    }[] = [];
    for (const requirement of requirements) {
      const block: HdfsDataNodeBlockReport = {
        blockId: requirement.block.blockId,
        generationStamp: requirement.block.generationStamp,
        numBytes: requirement.block.numBytes,
      };
      const replicas = await this.getBlockReplicaTargetsFromIndex(
        requirement.block,
        candidates,
        reportedReplicaIndex,
      );
      const retainedReplicas = replicas.filter((replica) => (
        this.#pendingInvalidations.get(replica.info.datanodeUuid)?.get(block.blockId)?.generationStamp !== block.generationStamp
      ));
      if (retainedReplicas.length >= requirement.replication) {
        await this.invalidateReplacedCorruptReplicas(block);
      }
      if (replicas.length === 0) continue;
      prioritizedRequirements.push({
        requirement,
        block,
        replicas,
        priority: getBlockReplicationPriority(replicas.length, requirement.replication),
      });
    }
    const invalidationsScheduled = { count: 0 };
    const replicationWorkItems: NameNodeReconstructionWorkItem[] = prioritizedRequirements.map((item) => ({
      priority: item.priority,
      schedule: () => this.scheduleReplicationRequirement(
        item.requirement,
        item.block,
        item.replicas,
        item.priority,
        liveDataNodeCount,
        candidates,
        reservedBytesByStorage,
        nodeLoads,
        getReplicationSources,
        invalidationsScheduled,
      ),
    }));
    const erasureCodingWorkItems = await this.getErasureCodingReconstructionWorkItems(
      candidates,
      reservedBytesByStorage,
      nodeLoads,
      now,
      liveDataNodeCount,
    );
    const workItems = [...replicationWorkItems, ...erasureCodingWorkItems]
      .sort((first, second) => first.priority - second.priority);
    for (const workItem of workItems) workItem.schedule();
    if (this.#closed || this.isInSafeMode()) return;
    this.startLocalReplicaTransfers(localNodes);
    await this.processLocalBlockInvalidations(localNodes);
  }

  private getDataNodeReconstructionLoads(
    statuses: readonly HdfsDataNodeStatus[], localNodes: ReadonlyMap<string, HdfsDataNodeServer>, now: number,
  ): Map<string, number> {
    const loads = new Map(statuses.map((node) => [node.datanodeUuid, node.xmitsInProgress] as const));
    for (const [uuid, node] of localNodes) loads.set(uuid, node.getXmitsInProgress());
    const delivered = new Map<string, number>();
    const queued = new Map<string, number>();
    const add = (counts: Map<string, number>, uuid: string, count: number): void => {
      counts.set(uuid, (counts.get(uuid) ?? 0) + count);
    };
    for (const transfer of this.#pendingReplicaTransfers.values()) {
      add(transfer.commandDelivered ? delivered : queued, transfer.sourceDatanodeUuid, 1);
    }
    for (const pending of this.#pendingErasureCodingRepairs.values()) {
      if (!pending.localRunning && pending.expiresAt <= now) continue;
      const { numBytes, policy, targets } = pending.reconstruction;
      const xmits = getHdfsErasureCodingReconstructionXmits(numBytes, policy, targets.length, this.#erasureCodingXmitWeight);
      add(pending.commandDelivered ? delivered : queued, pending.target.info.datanodeUuid, xmits);
    }
    for (const [uuid, count] of delivered) loads.set(uuid, Math.max(loads.get(uuid) ?? 0, count));
    for (const [uuid, count] of queued) add(loads, uuid, count);
    return loads;
  }

  private startLocalReplicaTransfers(localNodes: ReadonlyMap<string, HdfsDataNodeServer>): void {
    for (const [key, transfer] of this.#pendingReplicaTransfers) {
      const source = localNodes.get(transfer.sourceDatanodeUuid);
      const failureKey = localReplicaTransferKey(transfer.sourceDatanodeUuid, transfer.block);
      if (source === undefined || transfer.commandDelivered || this.#localReplicaTransferTasks.has(failureKey)) continue;
      transfer.commandDelivered = true;
      const targets = [...transfer.targets.values()].map((target) => ({
        info: target.targetInfo,
        storageUuid: target.targetStorageUuid,
        storageType: target.targetStorageType,
      }));
      const task = source.transferBlock(transfer.block, targets).then(
        () => { this.#localReplicaTransferFailures.delete(failureKey); },
        async (error: unknown) => {
          if (this.#pendingReplicaTransfers.get(key) === transfer) this.#pendingReplicaTransfers.delete(key);
          if (this.#closed) return;
          const attempts = (this.#localReplicaTransferFailures.get(failureKey)?.attempts ?? 0) + 1;
          const retryDelay = Math.min(60_000, 1000 * 2 ** Math.min(attempts - 1, 6));
          this.#localReplicaTransferFailures.set(failureKey, { attempts, retryAt: Date.now() + retryDelay });
          if (error instanceof ChecksumException) {
            const stored = await source.getStorageVolumeForBlock(transfer.block.blockId);
            if (stored !== undefined && stored.block.generationStamp === transfer.block.generationStamp
              && stored.block.numBytes === transfer.block.numBytes) {
              this.markReplicaCorrupt(transfer.sourceDatanodeUuid, stored.storageUuid, {
                blockId: transfer.block.blockId,
                ...stored.block,
              });
            }
          }
          console.warn(`HDFS local replica transfer failed for block ${transfer.block.blockId}`, error);
        },
      ).catch((error: unknown) => {
        console.warn(`HDFS local replica transfer handling failed for block ${transfer.block.blockId}`, error);
      }).finally(() => {
        this.#localReplicaTransferTasks.delete(failureKey);
        if (!this.#closed) this.scheduleErasureCodingRecovery();
      });
      this.#localReplicaTransferTasks.set(failureKey, task);
    }
  }

  private async processLocalBlockInvalidations(localNodes: ReadonlyMap<string, HdfsDataNodeServer>): Promise<void> {
    for (const [uuid, node] of localNodes) {
      const pending = this.#pendingInvalidations.get(uuid);
      if (pending === undefined) continue;
      for (const [blockId, block] of [...pending].slice(0, maximumInvalidationsPerHeartbeat)) {
        if (this.#closed || this.isInSafeMode()) return;
        if (pending.get(blockId) !== block) continue;
        try {
          await node.deleteStoredBlock(blockId, block.generationStamp);
          if (pending.get(blockId) === block) pending.delete(blockId);
          const corrupt = this.#corruptReplicas.get(blockId);
          if (corrupt?.get(uuid)?.block.generationStamp === block.generationStamp) {
            corrupt.delete(uuid);
            if (corrupt.size === 0) this.#corruptReplicas.delete(blockId);
          }
        } catch (error) {
          console.warn(`HDFS local block invalidation failed for block ${blockId}`, error);
        }
      }
      if (pending.size === 0 && this.#pendingInvalidations.get(uuid) === pending) this.#pendingInvalidations.delete(uuid);
    }
  }

  private scheduleReplicationRequirement(
    requirement: HdfsNamespaceBlockReplicationRequirement,
    block: HdfsDataNodeBlockReport,
    replicas: readonly DataNodeCandidate[],
    priority: number,
    liveDataNodeCount: number,
    candidates: readonly DataNodeCandidate[],
    reservedBytesByStorage: Map<string, bigint>,
    nodeLoads: Map<string, number>,
    getReplicationSources: (
      replicas: readonly DataNodeCandidate[],
      highestPriority: boolean,
      block: HdfsDataNodeBlockReport,
    ) => string[],
    invalidationsScheduled: { count: number },
  ): void {
    const policy = getHdfsBlockStoragePolicy(requirement.storagePolicyId);
    if (policy === undefined) throw new IOException(`Unknown HDFS storage policy ID ${requirement.storagePolicyId}`);
    const pendingTargets = [...this.#pendingReplicaTransfers.values()]
      .filter((transfer) => transfer.block.blockId === block.blockId
        && transfer.block.generationStamp === block.generationStamp
        && transfer.block.numBytes === block.numBytes)
      .flatMap((transfer) => [...transfer.targets.values()]);
    const pendingReplicaCandidates = pendingTargets.flatMap((pendingTarget) => {
      const candidate = candidates.find((value) => (
        value.info.datanodeUuid === pendingTarget.targetInfo.datanodeUuid
        && value.storageUuid === pendingTarget.targetStorageUuid
      ));
      return candidate === undefined ? [] : [candidate];
    });
    const chosenTargets = [...replicas, ...pendingReplicaCandidates];
    const potentialTargets = this.selectBlockTargets(
      policy,
      requirement.replication,
      block.numBytes,
      candidates,
      chosenTargets,
      false,
      reservedBytesByStorage,
      this.#replicatedBlockPlacementStrategy,
      undefined,
      this.getCorruptDataNodes(block.blockId, block.generationStamp),
    );
    const excessTypes = chooseHdfsExcessStorageTypes(
      policy,
      requirement.replication,
      replicas.map((replica) => replica.storageType),
    );
    const overReplicated = replicas.length > requirement.replication;
    const deletionHint = this.#preferredReplicaDeletions.get(block.blockId);
    if (deletionHint !== undefined && (deletionHint.generationStamp !== block.generationStamp
      || deletionHint.expiresAt <= Date.now())) this.#preferredReplicaDeletions.delete(block.blockId);
    const preferredSource = deletionHint?.generationStamp === block.generationStamp && deletionHint.expiresAt > Date.now()
      && replicas.some((replica) => replica.info.datanodeUuid === deletionHint.target) ? deletionHint.source : undefined;
    const queuedForBlock = replicas.filter((node) => {
      const pending = this.#pendingInvalidations.get(node.info.datanodeUuid)?.get(block.blockId);
      return pending?.generationStamp === block.generationStamp;
    }).length;
    const scheduleTargets = (
      targets: readonly DataNodeCandidate[],
      sourceDatanodeUuid: string,
    ): boolean => {
      if (targets.length === 0 || !this.reserveReplicationWork(liveDataNodeCount)) return false;
      const pendingKey = this.#nextReplicaTransferTaskId.toString();
      this.#nextReplicaTransferTaskId += 1n;
      this.#pendingReplicaTransfers.set(pendingKey, {
        sourceDatanodeUuid,
        targets: new Map(targets.map((target) => [target.info.datanodeUuid, {
          targetInfo: target.info,
          targetStorageUuid: target.storageUuid,
          targetStorageType: target.storageType,
        }] as const)),
        block,
        commandDelivered: false,
        expiresAt: Date.now() + this.#pendingReconstructionTimeoutMs,
      });
      nodeLoads.set(sourceDatanodeUuid, (nodeLoads.get(sourceDatanodeUuid) ?? 0) + 1);
      for (const target of targets) {
        const storageKey = storageCandidateKey(target.info.datanodeUuid, target.storageUuid);
        reservedBytesByStorage.set(
          storageKey,
          (reservedBytesByStorage.get(storageKey) ?? 0n) + block.numBytes,
        );
      }
      return true;
    };
    if (overReplicated) {
      const needsOverReplicationTrim = replicas.length - requirement.replication > queuedForBlock;
      if (needsOverReplicationTrim
        && invalidationsScheduled.count < maximumInvalidationsPerHeartbeat) {
        const targetToTrim = replicas
          .filter((node) => {
            const pending = this.#pendingInvalidations.get(node.info.datanodeUuid)?.get(block.blockId);
            return pending?.generationStamp !== block.generationStamp
              && ![...this.#pendingReplicaTransfers.values()].some((transfer) => (
                transfer.sourceDatanodeUuid === node.info.datanodeUuid
                && transfer.block.blockId === block.blockId
                && transfer.block.generationStamp === block.generationStamp
              ))
              && (excessTypes.length === 0 || excessTypes.includes(node.storageType));
          })
          .map((node) => ({
            node,
            placementDeficit: this.getBlockPlacementDeficit(
              replicas.filter((replica) => replica.info.datanodeUuid !== node.info.datanodeUuid),
              requirement.replication,
              candidates,
              this.#replicatedBlockPlacementStrategy,
            ),
          }))
          .sort((first, second) => first.placementDeficit - second.placementDeficit
            || Number(second.node.info.datanodeUuid === preferredSource) - Number(first.node.info.datanodeUuid === preferredSource))[0]?.node;
        if (targetToTrim !== undefined) {
          this.queueBlockInvalidationForDataNode(targetToTrim.info.datanodeUuid, requirement.block);
          this.#preferredReplicaDeletions.delete(block.blockId);
          invalidationsScheduled.count += 1;
        }
      }
      return;
    }
    if (replicas.length === requirement.replication
      && pendingTargets.length === 0
      && queuedForBlock === 0
      && this.getBlockPlacementDeficit(
        replicas,
        requirement.replication,
        candidates,
        this.#replicatedBlockPlacementStrategy,
      ) > 0) {
      for (const source of getReplicationSources(replicas, false, block)) {
        const target = this.findPlacementRepairTarget(
          policy,
          requirement.replication,
          block.numBytes,
          replicas,
          candidates,
          source,
          reservedBytesByStorage,
          this.#replicatedBlockPlacementStrategy,
          this.getCorruptDataNodes(block.blockId, block.generationStamp),
        );
        if (target !== undefined) {
          scheduleTargets([target], source);
          break;
        }
      }
      return;
    }
    if (replicas.length + pendingTargets.length >= requirement.replication || potentialTargets.length === 0) return;
    const highestPriority = priority === 0;
    const source = getReplicationSources(replicas, highestPriority, block)[0];
    if (source === undefined) return;
    const additionalReplicasNeeded = Math.max(
      0,
      requirement.replication - replicas.length - pendingTargets.length,
    );
    scheduleTargets(potentialTargets.slice(0, additionalReplicasNeeded), source);
  }

  private scheduleErasureCodingRecovery(): void {
    void this.scheduleReconstructionWork().catch((error: unknown) => {
      console.warn('HDFS NameNode reconstruction work scheduling failed', error);
    });
  }

  private async scheduleReconstructionWork(): Promise<boolean> {
    if (this.#closed || this.isInSafeMode()) return false;
    if (this.#reconstructionWorkScheduling) {
      this.#reconstructionWorkScheduledAgain = true;
      return false;
    }
    this.#reconstructionWorkScheduling = true;
    try {
      await this.scheduleBlockTransfersExclusively();
      return true;
    } finally {
      this.#reconstructionWorkScheduling = false;
      if (this.#reconstructionWorkScheduledAgain) {
        this.#reconstructionWorkScheduledAgain = false;
        void this.scheduleReconstructionWork().catch((error: unknown) => {
          console.warn('HDFS NameNode reconstruction work scheduling failed', error);
        });
      }
    }
  }

  private async getErasureCodingReconstructionWorkItems(
    candidates: readonly DataNodeCandidate[],
    reservedBytesByStorage: Map<string, bigint>,
    nodeLoads: Map<string, number>,
    now: number,
    liveDataNodeCount: number,
  ): Promise<NameNodeReconstructionWorkItem[]> {
    const liveNodes = new Set(this.getDataNodeStatuses().filter((node) => node.live).map((node) => node.datanodeUuid));
    for (const node of this.#dataNodes) liveNodes.add(node.getInfo().datanodeUuid);
    for (const [key, pending] of this.#pendingErasureCodingRepairs) {
      if (!pending.localRunning && (pending.expiresAt <= now || !liveNodes.has(pending.target.info.datanodeUuid))) {
        this.#pendingErasureCodingRepairs.delete(key);
      }
    }
    const requirements = await this.#namespace.getErasureCodingBlockRecoveryRequirements();
    if (requirements.length === 0 || candidates.length === 0) return [];
    const candidatesByStorage = new Map(candidates.map((candidate) => [
      storageCandidateKey(candidate.info.datanodeUuid, candidate.storageUuid), candidate,
    ] as const));
    for (const pending of this.#pendingErasureCodingRepairs.values()) {
      const key = storageCandidateKey(pending.target.info.datanodeUuid, pending.target.storageUuid);
      reservedBytesByStorage.set(key, (reservedBytesByStorage.get(key) ?? 0n) + pending.numBytes);
    }

    const workItems: NameNodeReconstructionWorkItem[] = [];
    let invalidationsScheduled = 0;
    for (const requirement of requirements) {
      const erasureCodingPolicy = getHdfsErasureCodingPolicyById(
        requirement.erasureCodingPolicyId,
        this.#namespace.getErasureCodingPolicies(),
      );
      if (erasureCodingPolicy === undefined) {
        throw new IOException(`Unknown HDFS erasure coding policy ID ${requirement.erasureCodingPolicyId}`);
      }
      const storagePolicy = getHdfsBlockStoragePolicy(requirement.storagePolicyId);
      if (storagePolicy === undefined) {
        throw new IOException(`Unknown HDFS storage policy ID ${requirement.storagePolicyId}`);
      }

      const totalUnits = erasureCodingPolicy.schema.dataUnits + erasureCodingPolicy.schema.parityUnits;
      const internalLengths = Array.from({ length: totalUnits }, (_, index) => (
        getHdfsStripedInternalBlockLength(requirement.block.numBytes, erasureCodingPolicy, index)
      ));
      const { targets: reportedTargets, indexes } = await this.getStripedBlockReplicaTargets(
        requirement.block,
        erasureCodingPolicy,
      );
      const sourcesByIndex: DataNodeCandidate[][] = Array.from({ length: totalUnits }, () => []);
      const existingCandidatesByDataNode = new Map<string, DataNodeCandidate>();
      for (let targetIndex = 0; targetIndex < reportedTargets.length; targetIndex += 1) {
        const index = indexes[targetIndex]!;
        if (internalLengths[index] === 0n) continue;
        const reportedTarget = reportedTargets[targetIndex]!;
        const candidate = candidatesByStorage.get(storageCandidateKey(
          reportedTarget.info.datanodeUuid,
          reportedTarget.storageUuid,
        )) ?? reportedTarget;
        sourcesByIndex[index]!.push(candidate);
        if (!existingCandidatesByDataNode.has(candidate.info.datanodeUuid)) {
          existingCandidatesByDataNode.set(candidate.info.datanodeUuid, candidate);
        }
      }

      const realDataUnitCount = internalLengths
        .slice(0, erasureCodingPolicy.schema.dataUnits)
        .filter((length) => length > 0n)
        .length;
      const realInternalBlockCount = internalLengths.filter((length) => length > 0n).length;
      const survivingSources = sourcesByIndex.map((sources, index) => {
        const blockId = getHdfsStripedInternalBlockId(requirement.block.blockId, index, erasureCodingPolicy);
        return sources.filter((source) => (
          this.#pendingInvalidations.get(source.info.datanodeUuid)?.get(blockId)?.generationStamp !== requirement.block.generationStamp
        ));
      });
      for (let index = 0; index < survivingSources.length && invalidationsScheduled < maximumInvalidationsPerHeartbeat; index += 1) {
        const sources = survivingSources[index]!;
        if (sources.length < 2) continue;
        const blockId = getHdfsStripedInternalBlockId(requirement.block.blockId, index, erasureCodingPolicy);
        const allSources = survivingSources.flat();
        const excessTypes = chooseHdfsExcessStorageTypes(storagePolicy, realInternalBlockCount,
          allSources.map((source) => source.storageType));
        const hint = this.#preferredReplicaDeletions.get(blockId);
        const preferred = hint?.generationStamp === requirement.block.generationStamp && hint.expiresAt > now
          && sources.some((source) => source.info.datanodeUuid === hint.target) ? hint.source : undefined;
        const eligible = sources.filter((source) => excessTypes.includes(source.storageType));
        const chosen = (eligible.length === 0 ? sources : eligible).map((source) => ({
          source,
          deficit: this.getBlockPlacementDeficit(allSources.filter((candidate) => candidate !== source),
            realInternalBlockCount, candidates, this.#erasureCodingPlacementStrategy),
        })).sort((first, second) => first.deficit - second.deficit
          || Number(second.source.info.datanodeUuid === preferred) - Number(first.source.info.datanodeUuid === preferred))[0]?.source;
        if (chosen === undefined) continue;
        this.queueBlockReportInvalidationForDataNode(chosen.info.datanodeUuid, {
          blockId, generationStamp: requirement.block.generationStamp, numBytes: internalLengths[index]!,
        });
        sources.splice(sources.indexOf(chosen), 1);
        this.#preferredReplicaDeletions.delete(blockId);
        invalidationsScheduled += 1;
      }
      const liveReplicaCount = sourcesByIndex.filter((sources) => sources.length > 0).length;
      for (let index = 0; index < sourcesByIndex.length; index += 1) {
        const blockId = getHdfsStripedInternalBlockId(requirement.block.blockId, index, erasureCodingPolicy);
        if (!sourcesByIndex[index]!.some((source) => (
          this.#pendingInvalidations.get(source.info.datanodeUuid)?.get(blockId)?.generationStamp !== requirement.block.generationStamp
        ))) continue;
        await this.invalidateReplacedCorruptReplicas({
          blockId,
          generationStamp: requirement.block.generationStamp,
        });
      }
      const availableShardCount = sourcesByIndex.filter((sources, index) => (
        sources.length > 0 || (index < erasureCodingPolicy.schema.dataUnits && internalLengths[index] === 0n)
      )).length;
      if (availableShardCount < erasureCodingPolicy.schema.dataUnits) continue;
      const priority = getErasureCodingRepairPriority(
        liveReplicaCount,
        realDataUnitCount,
        erasureCodingPolicy.schema.parityUnits,
      );

      const pendingForGroup = [...this.#pendingErasureCodingRepairs.entries()].filter(([, pending]) => (
        pending.blockGroupId === requirement.block.blockId
      ));
      const pendingIndexes = new Set(pendingForGroup
        .filter(([, pending]) => pending.generationStamp === requirement.block.generationStamp)
        .map(([, pending]) => pending.internalBlockIndex));
      const chosenTargetsByDataNode = new Map(existingCandidatesByDataNode);
      for (const [, pending] of pendingForGroup) {
        if (!chosenTargetsByDataNode.has(pending.target.info.datanodeUuid)) {
          chosenTargetsByDataNode.set(pending.target.info.datanodeUuid, pending.target);
        }
      }
      const internalBlockIds = new Set(internalLengths.map((_, index) => (
        getHdfsStripedInternalBlockId(requirement.block.blockId, index, erasureCodingPolicy)
      )));
      for (const [dataNodeUuid, invalidations] of this.#pendingInvalidations) {
        if (![...invalidations.keys()].some((blockId) => internalBlockIds.has(blockId))) continue;
        const candidate = candidates.find((value) => value.info.datanodeUuid === dataNodeUuid);
        if (candidate !== undefined && !chosenTargetsByDataNode.has(dataNodeUuid)) {
          chosenTargetsByDataNode.set(dataNodeUuid, candidate);
        }
      }

      for (let internalBlockIndex = 0; internalBlockIndex < totalUnits; internalBlockIndex += 1) {
        if (internalLengths[internalBlockIndex] === 0n || sourcesByIndex[internalBlockIndex]!.length > 0
          || pendingIndexes.has(internalBlockIndex)) continue;
        const repairKey = erasureCodingRepairKey(
          requirement.block.blockId,
          requirement.block.generationStamp,
          internalBlockIndex,
        );
        if ((this.#erasureCodingRepairRetryAfter.get(repairKey) ?? 0) > now) continue;
        workItems.push({
          priority,
          schedule: () => this.scheduleErasureCodingRepairWorkItem(
            requirement,
            erasureCodingPolicy,
            storagePolicy,
            internalBlockIndex,
            internalLengths[internalBlockIndex]!,
            realInternalBlockCount,
            sourcesByIndex,
            chosenTargetsByDataNode,
            candidates,
            reservedBytesByStorage,
            nodeLoads,
            liveDataNodeCount,
          ),
        });
      }
    }
    return workItems;
  }

  private scheduleErasureCodingRepairWorkItem(
    requirement: HdfsNamespaceErasureCodingBlockRecoveryRequirement,
    erasureCodingPolicy: HdfsErasureCodingPolicy,
    storagePolicy: HdfsBlockStoragePolicy,
    internalBlockIndex: number,
    numBytes: bigint,
    realInternalBlockCount: number,
    sourcesByIndex: readonly (readonly DataNodeCandidate[])[],
    chosenTargetsByDataNode: Map<string, DataNodeCandidate>,
    candidates: readonly DataNodeCandidate[],
    reservedBytesByStorage: Map<string, bigint>,
    nodeLoads: Map<string, number>,
    liveDataNodeCount: number,
  ): void {
    if (!this.hasReplicationWorkBudget(liveDataNodeCount)) return;
    const repairKey = erasureCodingRepairKey(
      requirement.block.blockId,
      requirement.block.generationStamp,
      internalBlockIndex,
    );
    const excluded = new Set<string>();
    for (const [uuid, load] of nodeLoads) {
      if (load >= this.#maximumReplicationStreams) excluded.add(uuid);
    }
    const units = erasureCodingPolicy.schema.dataUnits + erasureCodingPolicy.schema.parityUnits;
    for (let index = 0; index < units; index += 1) {
      const blockId = getHdfsStripedInternalBlockId(requirement.block.blockId, index, erasureCodingPolicy);
      for (const uuid of this.getCorruptDataNodes(blockId, requirement.block.generationStamp)) excluded.add(uuid);
    }
    const targets = this.selectBlockTargets(
      storagePolicy,
      realInternalBlockCount,
      numBytes,
      candidates,
      [...chosenTargetsByDataNode.values()],
      false,
      reservedBytesByStorage,
      this.#erasureCodingPlacementStrategy,
      undefined,
      excluded,
    );
    const target = targets[0];
    if (target === undefined || !this.reserveReplicationWork(liveDataNodeCount)) return;
    const xmits = getHdfsErasureCodingReconstructionXmits(
      requirement.block.numBytes, erasureCodingPolicy, 1, this.#erasureCodingXmitWeight,
    );
    nodeLoads.set(target.info.datanodeUuid, (nodeLoads.get(target.info.datanodeUuid) ?? 0) + xmits);
    chosenTargetsByDataNode.set(target.info.datanodeUuid, target);
    const reconstruction: HdfsDataNodeErasureCodingReconstruction = {
      blockPoolId: this.#blockPoolId,
      blockId: requirement.block.blockId,
      generationStamp: requirement.block.generationStamp,
      numBytes: requirement.block.numBytes,
      policy: erasureCodingPolicy,
      sources: sourcesByIndex.flatMap((sources, index) => {
        const source = chooseRandomDataNodeCandidate(sources);
        return source === undefined ? [] : [{ index, info: source.info }];
      }),
      targets: [{ index: internalBlockIndex, info: target.info, storageUuid: target.storageUuid, storageType: target.storageType }],
    };
    const localTarget = this.#dataNodes.find((node) => node.getInfo().datanodeUuid === target.info.datanodeUuid);
    const pending: PendingNameNodeErasureCodingRepair = {
      blockGroupId: requirement.block.blockId,
      generationStamp: requirement.block.generationStamp,
      internalBlockIndex,
      numBytes,
      target,
      reconstruction,
      expiresAt: Date.now() + this.#pendingReconstructionTimeoutMs,
      commandDelivered: localTarget !== undefined,
      localRunning: localTarget !== undefined,
    };
    this.#pendingErasureCodingRepairs.set(repairKey, pending);
    const targetStorageKey = storageCandidateKey(target.info.datanodeUuid, target.storageUuid);
    reservedBytesByStorage.set(
      targetStorageKey,
      (reservedBytesByStorage.get(targetStorageKey) ?? 0n) + pending.numBytes,
    );
    if (localTarget === undefined) return;
    void localTarget.reconstructErasureCodingBlocks(reconstruction).catch((error: unknown) => {
      this.#erasureCodingRepairRetryAfter.set(repairKey, Date.now() + erasureCodingRecoveryRetryDelayMs);
      console.warn(
        `HDFS NameNode could not reconstruct block group ${requirement.block.blockId} internal block ${internalBlockIndex}`,
        error,
      );
    }).finally(() => {
      if (this.#pendingErasureCodingRepairs.get(repairKey) === pending) {
        this.#pendingErasureCodingRepairs.delete(repairKey);
      }
      this.scheduleErasureCodingRecovery();
    });
  }

  private hasReplicationWorkBudget(liveDataNodeCount: number): boolean {
    this.resetReplicationWorkIteration(performance.now());
    return this.#replicationWorkScheduledInIteration < this.getReplicationWorkIterationLimit(liveDataNodeCount);
  }

  private reserveReplicationWork(liveDataNodeCount: number): boolean {
    this.resetReplicationWorkIteration(performance.now());
    if (this.#replicationWorkScheduledInIteration >= this.getReplicationWorkIterationLimit(liveDataNodeCount)) {
      return false;
    }
    this.#replicationWorkScheduledInIteration += 1;
    return true;
  }

  private resetReplicationWorkIteration(now: number): void {
    const elapsed = now - this.#replicationWorkIterationStartedAt;
    if (elapsed < this.#replicationWorkIterationIntervalMs) return;
    const elapsedIterations = Math.floor(elapsed / this.#replicationWorkIterationIntervalMs);
    this.#replicationWorkIterationStartedAt += elapsedIterations * this.#replicationWorkIterationIntervalMs;
    this.#replicationWorkScheduledInIteration = 0;
  }

  private getReplicationWorkIterationLimit(liveDataNodeCount: number): number {
    const limit = liveDataNodeCount * this.#replicationWorkMultiplierPerIteration;
    return Number.isSafeInteger(limit) ? limit : Number.MAX_SAFE_INTEGER;
  }

  private versionRequest(): Buffer {
    return encodeVersionResponse(this.getNamespaceInfo());
  }

  private getNamespaceInfo(): HdfsNamespaceInfo {
    if (this.#namespaceInfo === undefined) throw new IOException('HDFS NameNode namespace identity is not initialized');
    return this.#namespaceInfo;
  }

  private initializeNamespaceInfo(): Promise<void> {
    if (this.#namespaceInfo !== undefined) return Promise.resolve();
    if (this.#namespaceInfoPromise !== undefined) return this.#namespaceInfoPromise;
    const task = this.loadNamespaceInfo();
    this.#namespaceInfoPromise = task;
    return task.catch((error: unknown) => {
      if (this.#namespaceInfoPromise === task) this.#namespaceInfoPromise = undefined;
      throw error;
    });
  }

  private async loadNamespaceInfo(): Promise<void> {
    const namespaceId = this.#namespace.getNamespaceId();
    const persisted = await readNameNodeNamespaceIdentity(this.#namespaceInfoPath);
    let identity = persisted ?? {
      formatVersion: 1 as const,
      namespaceId,
      clusterId: `CID-${randomUUID()}`,
      blockPoolId: this.#blockPoolId,
      cTime: BigInt(Date.now()).toString(),
    };
    if (persisted === undefined && !await writeNameNodeNamespaceIdentity(this.#namespaceInfoPath, identity)) {
      const concurrentIdentity = await readNameNodeNamespaceIdentity(this.#namespaceInfoPath);
      if (concurrentIdentity === undefined) throw new IOException('NameNode namespace identity was not created');
      identity = concurrentIdentity;
    }
    if (identity.namespaceId !== namespaceId) {
      throw new IOException(`NameNode namespace ID ${namespaceId} does not match persisted identity ${identity.namespaceId}`);
    }
    if (identity.blockPoolId !== this.#blockPoolId) {
      throw new IOException(`Configured block pool ${this.#blockPoolId} does not match persisted block pool ${identity.blockPoolId}`);
    }
    const storageInfo: HdfsStorageInfo = {
      layoutVersion: HDFS_NAMENODE_LAYOUT_VERSION,
      namespaceId: identity.namespaceId,
      clusterId: identity.clusterId,
      cTime: BigInt(identity.cTime),
    };
    this.#namespaceInfo = {
      buildVersion: HDFS_SOFTWARE_VERSION,
      blockPoolId: identity.blockPoolId,
      storageInfo,
      softwareVersion: HDFS_SOFTWARE_VERSION,
      capabilities: 0n,
      state: 0,
    };
  }

  private validateDataNodeStorageInfo(storageInfo: HdfsStorageInfo): void {
    const expected = this.getNamespaceInfo().storageInfo;
    if (storageInfo.namespaceId !== expected.namespaceId) {
      throw new IOException(`DataNode namespace ID ${storageInfo.namespaceId} does not match NameNode namespace ID ${expected.namespaceId}`);
    }
    if (storageInfo.clusterId !== expected.clusterId) {
      throw new IOException('DataNode cluster ID does not match the NameNode cluster ID');
    }
    if (storageInfo.cTime !== expected.cTime) {
      throw new IOException(`DataNode creation time ${storageInfo.cTime} does not match NameNode creation time ${expected.cTime}`);
    }
  }

  private async invalidateBlockIfUnreferenced(block: HdfsNamespaceBlock): Promise<void> {
    if (await this.#namespace.hasBlockReference(block.blockId)) return;
    await Promise.all(this.#dataNodes.map((dataNode) => dataNode.deleteStoredBlock(block.blockId)));
    this.queueBlockInvalidation(block);
  }

  private async hasFinalizedBlockReplica(
    blockId: bigint,
    generationStamp: bigint,
    numBytes: bigint,
    blockPoolId = this.#blockPoolId,
  ): Promise<boolean> {
    const stored = await Promise.all(this.#dataNodes.map((dataNode) => dataNode.getStoredBlock(blockId)));
    const staticReplica = stored.some((replica) => replica !== undefined
      && replica.state === HdfsDataNodeReplicaState.FINALIZED
      && replica.blockPoolId === blockPoolId
      && replica.generationStamp === generationStamp
      && replica.numBytes === numBytes);
    if (staticReplica) return true;
    return this.getDataNodeStatuses().some((dataNode) => dataNode.blocks.some((replica) => (
      replica.blockId === blockId
      && replica.generationStamp === generationStamp
      && replica.numBytes === numBytes
      && (replica.state === undefined || replica.state === HdfsDataNodeReplicaState.FINALIZED)
    )));
  }

  private queueBlockInvalidation(block: HdfsNamespaceBlock): void {
    for (const dataNodeUuid of this.#registeredDataNodes.keys()) {
      this.queueBlockInvalidationForDataNode(dataNodeUuid, block);
    }
  }

  private queueBlockInvalidationForDataNode(dataNodeUuid: string, block: HdfsNamespaceBlock): void {
    const dataNode = this.#registeredDataNodes.get(dataNodeUuid);
    const reportedReplica = dataNode?.blocks.find((reported) => (
      reported.blockId === block.blockId && reported.generationStamp === block.generationStamp
    ));
    const replica = reportedReplica ?? (this.#dataNodes.some((node) => node.getInfo().datanodeUuid === dataNodeUuid)
      ? { blockId: block.blockId, generationStamp: block.generationStamp, numBytes: block.numBytes }
      : undefined);
    if (replica === undefined) return;
    let pending = this.#pendingInvalidations.get(dataNodeUuid);
    if (pending === undefined) {
      pending = new Map();
      this.#pendingInvalidations.set(dataNodeUuid, pending);
    }
    pending.set(block.blockId, replica);
  }

  private queueBlockReportInvalidationForDataNode(dataNodeUuid: string, block: HdfsDataNodeBlockReport): void {
    let pending = this.#pendingInvalidations.get(dataNodeUuid);
    if (pending === undefined) {
      pending = new Map();
      this.#pendingInvalidations.set(dataNodeUuid, pending);
    }
    pending.set(block.blockId, block);
  }

  private clearBlockInvalidationForDataNode(
    dataNodeUuid: string,
    blockId: bigint,
    generationStamp: bigint,
  ): void {
    const pending = this.#pendingInvalidations.get(dataNodeUuid);
    if (pending?.get(blockId)?.generationStamp !== generationStamp) return;
    pending.delete(blockId);
    if (pending.size === 0) this.#pendingInvalidations.delete(dataNodeUuid);
  }

  private isPendingRecoveredReplica(block: HdfsDataNodeBlockReport): boolean {
    return [...this.#pendingBlockRecoveries.values()].some(({ recovery }) => {
      const truncateBlock = recovery.truncateBlock;
      return block.blockId === (truncateBlock?.blockId ?? recovery.blockId)
        && block.generationStamp === recovery.newGenerationStamp
        && (truncateBlock === undefined
          ? block.numBytes <= recovery.numBytes
          : block.numBytes === truncateBlock.numBytes);
    });
  }

  private async getNamespaceUser(context: HadoopRpcCallContext): Promise<HdfsNamespaceUser> {
    const name = effectiveUser(context);
    const groups = await this.#groups.getGroups(name);
    return {
      name,
      groups,
      isSuperuser: name === this.#filesystemOwner || groups.includes(this.#superuserGroup),
      permissionsEnabled: this.#permissionsEnabled,
    };
  }

  private async getFileInfo(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'GetFileInfoRequestProto.src');
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(path, user);
    const lookup = await this.#namespace.getEntryWithSymlinkResolution(
      resolved.path,
      user,
    );
    if (lookup.symlink !== undefined) throw unresolvedPathError(lookup.symlink);
    const response = new ProtobufWriter();
    if (lookup.entry !== undefined) {
      const encryption = resolved.raw ? undefined : await this.#namespace.getFileEncryptionInfo(resolved.path);
      response.writeMessage(1, encodeFileStatus(lookup.entry, undefined, encryption));
    }
    return response.toBuffer();
  }

  private async getPreferredBlockSize(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'GetPreferredBlockSizeRequestProto.filename');
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(path, user);
    const lookup = await this.#namespace.getEntryWithSymlinkResolution(resolved.path, user, true, true);
    if (lookup.symlink !== undefined) throw unresolvedPathError(lookup.symlink);
    if (lookup.entry === undefined) throw new FileNotFoundException(`File does not exist: ${resolved.path}`);
    if (lookup.entry.directory || lookup.entry.symlink !== undefined) {
      throw new FileNotFoundException(`Path is not a file: ${resolved.path}`);
    }
    return new ProtobufWriter().writeUInt64(1, lookup.entry.blockSize).toBuffer();
  }

  private async getEnclosingRoot(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'GetEnclosingRootRequestProto.filename');
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(path, user);
    const result = await this.#namespace.getEncryptionZoneForPath(resolved.path, user);
    if (result.symlink !== undefined) throw unresolvedPathError(result.symlink);
    return new ProtobufWriter().writeString(1, result.zone?.path ?? '/').toBuffer();
  }

  private async getEZForPath(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'GetEZForPathRequestProto.src');
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(path, user);
    const result = await this.#namespace.getEncryptionZoneForPath(resolved.path, user);
    if (result.symlink !== undefined) throw unresolvedPathError(result.symlink);
    return result.zone === undefined ? Buffer.alloc(0)
      : new ProtobufWriter().writeMessage(1, encodeHdfsEncryptionZoneProto(result.zone)).toBuffer();
  }

  private async createEncryptionZone(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, field, values) => {
      if (field.fieldNumber === 1) values.path = reader.readString(field);
      else if (field.fieldNumber === 2) values.keyName = reader.readString(field);
      else reader.skipField(field);
    }, { path: undefined as string | undefined, keyName: undefined as string | undefined });
    if (parsed.path === undefined || parsed.keyName === undefined || parsed.keyName.length === 0) {
      throw new IOException('CreateEncryptionZoneRequestProto requires a path and key name');
    }
    const user = await this.getNamespaceUser(context);
    if (!user.isSuperuser) throw new AccessControlException('Creating an encryption zone requires a superuser');
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const cipherSuite = await getHdfsKmsCipherSuite(
      this.getKeyProviderUri(), this.#configuration, this.#filesystemOwner, parsed.keyName,
    );
    await this.#namespace.createEncryptionZone(resolved.path, parsed.keyName, cipherSuite, user);
    return Buffer.alloc(0);
  }

  private getKeyProviderUri(): string {
    const uri = this.#configuration.getTrimmed('hadoop.security.key.provider.path');
    if (uri === undefined || uri.length === 0) throw new IOException('The NameNode requires a configured KMS key provider');
    return uri;
  }

  private async reencryptEncryptionZone(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, field, values) => {
      if (field.fieldNumber === 1) values.action = reader.readEnum(field);
      else if (field.fieldNumber === 2) values.path = reader.readString(field);
      else reader.skipField(field);
    }, { action: undefined as number | undefined, path: undefined as string | undefined });
    if (parsed.path === undefined || (parsed.action !== HdfsReencryptAction.START && parsed.action !== HdfsReencryptAction.CANCEL)) {
      throw new IOException('ReencryptEncryptionZoneRequestProto requires a valid action and zone');
    }
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const zone = await this.#namespace.getReencryptionZone(resolved.path, user);
    if (parsed.action === HdfsReencryptAction.CANCEL) {
      await this.#namespace.cancelZoneReencryption(resolved.path, user);
    } else {
      const current = await generateHdfsEncryptedKey(
        this.getKeyProviderUri(), this.#configuration, this.#filesystemOwner,
        zone.keyName, zone.cipherSuite, this.#reencryptionController.signal,
      );
      await this.#namespace.startZoneReencryption(resolved.path, current.ezKeyVersionName, zone, user);
      this.scheduleReencryption();
    }
    return Buffer.alloc(0);
  }

  private async listReencryptionStatus(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, field, values) => {
      if (field.fieldNumber === 1) values.id = reader.readInt64(field);
      else reader.skipField(field);
    }, { id: undefined as bigint | undefined });
    if (parsed.id === undefined) throw new IOException('ListReencryptionStatusRequestProto is missing id');
    const limit = this.#configuration.getInt('dfs.namenode.list.reencryption.status.num.responses', 100);
    if (!Number.isSafeInteger(limit) || limit < 1) throw new IOException('HDFS re-encryption status listing limit must be positive');
    const statuses = (await this.#namespace.listZoneReencryptionStatus(await this.getNamespaceUser(context)))
      .filter((status) => status.id > parsed.id!);
    const response = new ProtobufWriter();
    for (const status of statuses.slice(0, limit)) response.writeMessage(1, encodeHdfsZoneReencryptionStatus(status));
    return response.writeBool(2, statuses.length > limit).toBuffer();
  }

  private startReencryptionMonitor(): void {
    if (this.#reencryptionMonitor !== undefined) return;
    this.#reencryptionMonitor = setInterval(() => this.scheduleReencryption(), this.#reencryptionIntervalMs);
    this.#reencryptionMonitor.unref();
    this.scheduleReencryption();
  }

  private scheduleReencryption(): void {
    if (this.#closed || !this.#listening || this.isInSafeMode()) return;
    if (this.#reencryptionWork !== undefined) {
      this.#reencryptionPending = true;
      return;
    }
    let more = false;
    const work = this.processZoneReencryptions().then((remaining) => { more = remaining; }).catch((error: unknown) => {
      if (!this.#reencryptionController.signal.aborted && Date.now() - this.#lastReencryptionWarning > 60_000) {
        this.#lastReencryptionWarning = Date.now();
        console.warn('HDFS encryption zone re-encryption paused', error);
      }
    }).finally(() => {
      if (this.#reencryptionWork === work) this.#reencryptionWork = undefined;
      const pending = this.#reencryptionPending;
      this.#reencryptionPending = false;
      if ((more || pending) && !this.#closed) setImmediate(() => this.scheduleReencryption());
    });
    this.#reencryptionWork = work;
  }

  private async processZoneReencryptions(): Promise<boolean> {
    const signal = this.#reencryptionController.signal;
    const statuses = await this.#namespace.getActiveZoneReencryptions();
    if (statuses.length === 0) return false;
    const provider = this.getKeyProviderUri();
    let more = false;
    for (const status of statuses) {
      signal.throwIfAborted();
      if (this.isInSafeMode()) return false;
      const files = await this.#namespace.getZoneReencryptionBatch(status.id, this.#reencryptionBatchSize);
      if (files === undefined) continue;
      if (files.length === 0) {
        await this.#namespace.finishZoneReencryption(status.id, status.submissionTime);
        continue;
      }
      const updates: HdfsNamespaceReencryptionUpdate[] = [];
      for (let start = 0; start < files.length; start += this.#reencryptionThreads) {
        const results = await Promise.allSettled(files.slice(start, start + this.#reencryptionThreads).map(async (file) => {
          if (file.info === undefined) return { ...file, failed: true };
          if (file.info.ezKeyVersionName === status.ezKeyVersionName) return file;
          try {
            const updated = await reencryptHdfsEncryptedKey(file.info, provider, this.#configuration, this.#filesystemOwner, signal);
            return { ...file, updated };
          } catch (error) {
            if (signal.aborted || error instanceof HdfsKmsUnavailableException) throw error;
            return { ...file, failed: true };
          }
        }));
        const rejected = results.find((result): result is PromiseRejectedResult => result.status === 'rejected');
        if (rejected !== undefined) throw rejected.reason;
        for (const result of results) if (result.status === 'fulfilled') updates.push(result.value);
      }
      await this.#namespace.commitZoneReencryptionBatch(status.id, status.submissionTime, updates);
      more = true;
    }
    return more;
  }

  private async listEncryptionZones(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, field, value) => {
      if (field.fieldNumber === 1) value.id = reader.readInt64(field);
      else reader.skipField(field);
    }, { id: undefined as bigint | undefined });
    if (parsed.id === undefined) throw new IOException('ListEncryptionZonesRequestProto is missing id');
    const zones = (await this.#namespace.getEncryptionZones(await this.getNamespaceUser(context)))
      .filter((zone) => zone.id > parsed.id!);
    const limit = this.#configuration.getInt('dfs.namenode.list.encryption.zones.num.responses', 100);
    if (limit < 1) throw new IOException('Encryption zone listing limit must be positive');
    const response = new ProtobufWriter();
    for (const zone of zones.slice(0, limit)) response.writeMessage(1, encodeHdfsEncryptionZoneProto(zone));
    return response.writeBool(2, zones.length > limit).toBuffer();
  }

  private async getDatanodeReport(request: Buffer, context: HadoopRpcCallContext, includeStorage: boolean): Promise<Buffer> {
    if (!(await this.getNamespaceUser(context)).isSuperuser) {
      throw new AccessControlException('DataNode reports require a superuser');
    }
    const type = decodeDataNodeReportRequest(request);
    const nodes = new Map(this.getDataNodeStatuses().map((status) => [
      status.datanodeUuid, { status, numBlocks: status.blocks.length },
    ]));
    for (const dataNode of this.#dataNodes) {
      const info = this.withConfiguredUpgradeDomain(dataNode.getInfo());
      const [storageReports, metrics] = await Promise.all([dataNode.getStorageReports(), dataNode.getReportMetrics()]);
      const previous = nodes.get(info.datanodeUuid)?.status;
      const now = Date.now();
      const monotonic = performance.now();
      const status: HdfsDataNodeStatus = {
        ...info, registeredAt: previous?.registeredAt ?? now, lastHeartbeatAt: now,
        lastHeartbeatMonotonic: monotonic, live: true, adminState: previous?.adminState ?? HdfsDataNodeAdminState.NORMAL,
        softwareVersion: HDFS_SOFTWARE_VERSION, xceiverCount: metrics.xceiverCount, xmitsInProgress: metrics.xmitsInProgress,
        cacheCapacity: 0n, cacheUsed: 0n, storageReports, blocks: previous?.blocks ?? [],
        lastBlockReportAt: now, lastBlockReportMonotonic: monotonic,
      };
      nodes.set(info.datanodeUuid, { status, numBlocks: metrics.numBlocks });
    }
    const selected = [...nodes.values()].filter(({ status }) => {
      switch (type) {
        case HdfsDataNodeReportType.ALL: return true;
        case HdfsDataNodeReportType.LIVE: return status.live;
        case HdfsDataNodeReportType.DEAD: return !status.live;
        case HdfsDataNodeReportType.DECOMMISSIONING: return status.adminState === HdfsDataNodeAdminState.DECOMMISSION_INPROGRESS;
        case HdfsDataNodeReportType.ENTERING_MAINTENANCE: return status.adminState === HdfsDataNodeAdminState.ENTERING_MAINTENANCE;
        case HdfsDataNodeReportType.IN_MAINTENANCE: return status.adminState === HdfsDataNodeAdminState.IN_MAINTENANCE;
      }
    });
    const racks = await this.#rackResolver.resolve(selected.map(({ status }) => status));
    const reports: HdfsDataNodeStorageReportInfo[] = selected.map(({ status, numBlocks }) => {
      let capacity = 0n;
      let dfsUsed = 0n;
      let remaining = 0n;
      let blockPoolUsed = 0n;
      let nonDfsUsed = 0n;
      for (const storage of status.storageReports) {
        capacity += storage.capacity;
        dfsUsed += storage.dfsUsed;
        remaining += storage.remaining;
        blockPoolUsed += storage.blockPoolUsed;
        const other = storage.capacity - storage.dfsUsed - storage.remaining;
        nonDfsUsed += storage.nonDfsUsed ?? (other > 0n ? other : 0n);
      }
      return {
        dataNode: {
          ipAddress: status.ipAddress, hostName: status.hostName, datanodeUuid: status.datanodeUuid,
          xferPort: status.xferPort, infoPort: status.infoPort, ipcPort: status.ipcPort,
          networkLocation: racks.get(status.datanodeUuid) ?? '/default-rack',
          ...(status.upgradeDomain === undefined ? {} : { upgradeDomain: status.upgradeDomain }),
          capacity, dfsUsed, remaining, blockPoolUsed, nonDfsUsed, adminState: status.adminState,
          lastUpdate: BigInt(status.lastHeartbeatAt), lastUpdateMonotonic: BigInt(Math.floor(status.lastHeartbeatMonotonic)),
          lastBlockReportTime: BigInt(status.lastBlockReportAt ?? 0),
          lastBlockReportMonotonic: BigInt(Math.floor(status.lastBlockReportMonotonic ?? 0)),
          xceiverCount: status.xceiverCount, cacheCapacity: status.cacheCapacity, cacheUsed: status.cacheUsed,
          numBlocks, softwareVersion: status.softwareVersion,
        },
        storageReports: status.storageReports,
      };
    });
    return includeStorage ? encodeDataNodeStorageReports(reports) : encodeDataNodeReports(reports.map((report) => report.dataNode));
  }

  private async getFsStats(): Promise<Buffer> {
    const reports = new Map(this.getDataNodeStatuses()
      .filter((node) => node.live)
      .map((node) => [node.datanodeUuid, node.storageReports] as const));
    for (const node of this.#dataNodes) reports.set(node.getInfo().datanodeUuid, await node.getStorageReports());
    let capacity = 0n;
    let used = 0n;
    let remaining = 0n;
    for (const volumes of reports.values()) {
      for (const volume of volumes) {
        capacity += volume.capacity;
        used += volume.dfsUsed;
        remaining += volume.remaining;
      }
    }

    const replicated = await this.#namespace.getBlockReplicationRequirements();
    const striped = await this.#namespace.getErasureCodingBlockRecoveryRequirements();
    let lowRedundancy = 0n;
    let missing = 0n;
    let missingReplicationOne = 0n;
    if (replicated.length > 0 || striped.length > 0) {
      const statuses = this.getDataNodeStatuses().filter((node) => node.live);
      const candidates = await this.getDataNodeCandidates();
      const index = this.getReportedBlockReplicaTargetIndex(statuses, candidates);
      for (const requirement of replicated) {
        const replicas = await this.getBlockReplicaTargetsFromIndex(requirement.block, candidates, index);
        if (replicas.length === 0) {
          missing += 1n;
          if (requirement.replication === 1) missingReplicationOne += 1n;
        } else if (replicas.length < requirement.replication) {
          lowRedundancy += 1n;
        }
      }
      for (const requirement of striped) {
        const policy = getHdfsErasureCodingPolicyById(
          requirement.erasureCodingPolicyId, this.#namespace.getErasureCodingPolicies(),
        );
        if (policy === undefined) throw new IOException(`Unknown HDFS erasure coding policy ID ${requirement.erasureCodingPolicyId}`);
        const { indexes } = await this.getStripedBlockReplicaTargets(requirement.block, policy, candidates);
        const present = new Set(indexes);
        let expected = 0;
        let available = 0;
        const units = policy.schema.dataUnits + policy.schema.parityUnits;
        for (let index = 0; index < units; index += 1) {
          const hasData = getHdfsStripedInternalBlockLength(requirement.block.numBytes, policy, index) > 0n;
          if (hasData) expected += 1;
          if (hasData && present.has(index)) available += 1;
        }
        const implicitData = units - expected;
        if (available + implicitData < policy.schema.dataUnits) missing += 1n;
        else if (available < expected) lowRedundancy += 1n;
      }
    }
    const pendingDeletion = [...this.#pendingInvalidations.values()]
      .reduce((total, blocks) => total + BigInt(blocks.size), 0n);
    return new ProtobufWriter()
      .writeUInt64(1, capacity).writeUInt64(2, used).writeUInt64(3, remaining)
      .writeUInt64(4, lowRedundancy).writeUInt64(5, 0n).writeUInt64(6, missing)
      .writeUInt64(7, missingReplicationOne).writeUInt64(8, 0n).writeUInt64(9, pendingDeletion)
      .toBuffer();
  }

  private async getContentSummary(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'GetContentSummaryRequestProto.path');
    const summary = await this.#namespace.getContentSummary(path, await this.getNamespaceUser(context));
    return new ProtobufWriter().writeMessage(1, encodeContentSummaryProto(summary)).toBuffer();
  }

  private async getQuotaUsage(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'GetQuotaUsageRequestProto.path');
    const usage = await this.#namespace.getQuotaUsage(path, await this.getNamespaceUser(context));
    return new ProtobufWriter().writeMessage(1, encodeQuotaUsageProto(usage)).toBuffer();
  }

  private async setQuota(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.namespaceQuota = reader.readUInt64(tag);
      else if (tag.fieldNumber === 3) values.spaceQuota = reader.readUInt64(tag);
      else if (tag.fieldNumber === 4) values.storageType = reader.readEnum(tag);
      else reader.skipField(tag);
    }, {
      path: undefined as string | undefined,
      namespaceQuota: undefined as bigint | undefined,
      spaceQuota: undefined as bigint | undefined,
      storageType: undefined as number | undefined,
    });
    if (parsed.path === undefined || parsed.namespaceQuota === undefined || parsed.spaceQuota === undefined) {
      throw new IOException('SetQuotaRequestProto is missing a required field');
    }
    await this.#namespace.setQuota(
      parsed.path,
      BigInt.asIntN(64, parsed.namespaceQuota),
      BigInt.asIntN(64, parsed.spaceQuota),
      await this.getNamespaceUser(context),
      parsed.storageType,
    );
    return Buffer.alloc(0);
  }

  private async setStoragePolicy(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.policyName = reader.readString(tag);
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, policyName: undefined as string | undefined });
    if (parsed.path === undefined || parsed.policyName === undefined) {
      throw new IOException('SetStoragePolicyRequestProto is missing src or policyName');
    }
    const policy = getHdfsBlockStoragePolicyByName(parsed.policyName);
    if (policy === undefined) throw new IllegalArgumentException(`Cannot find a block policy with the name ${parsed.policyName}`);
    await this.#namespace.setStoragePolicy(parsed.path, policy.id, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async unsetStoragePolicy(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'UnsetStoragePolicyRequestProto.src');
    await this.#namespace.setStoragePolicy(path, 0, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async satisfyStoragePolicy(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'SatisfyStoragePolicyRequestProto.src');
    await this.#namespace.satisfyStoragePolicy(path, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async getStoragePolicy(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'GetStoragePolicyRequestProto.path');
    const policy = await this.#namespace.getStoragePolicy(path, await this.getNamespaceUser(context));
    return new ProtobufWriter().writeMessage(1, encodeBlockStoragePolicyProto(policy)).toBuffer();
  }

  private getStoragePolicies(): Buffer {
    const response = new ProtobufWriter();
    for (const policy of this.#namespace.getStoragePolicies()) {
      response.writeMessage(1, encodeBlockStoragePolicyProto(policy));
    }
    return response.toBuffer();
  }

  private async setErasureCodingPolicy(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.policyName = reader.readString(tag);
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, policyName: undefined as string | undefined });
    if (parsed.path === undefined) throw new IOException('SetErasureCodingPolicyRequestProto is missing src');
    const policyName = parsed.policyName
      ?? this.#configuration.getTrimmed('dfs.namenode.ec.system.default.policy', 'RS-6-3-1024k');
    if (policyName.length === 0) throw new IOException('SetErasureCodingPolicyRequestProto is missing ecPolicyName');
    await this.#namespace.setErasureCodingPolicy(parsed.path, policyName, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async unsetErasureCodingPolicy(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'UnsetErasureCodingPolicyRequestProto.src');
    await this.#namespace.unsetErasureCodingPolicy(path, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async getErasureCodingPolicy(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'GetErasureCodingPolicyRequestProto.src');
    const policy = await this.#namespace.getErasureCodingPolicy(path, await this.getNamespaceUser(context));
    return policy === undefined
      ? Buffer.alloc(0)
      : new ProtobufWriter().writeMessage(1, encodeHdfsErasureCodingPolicyProto(policy)).toBuffer();
  }

  private getErasureCodingPolicies(): Buffer {
    const response = new ProtobufWriter();
    for (const policy of this.#namespace.getErasureCodingPolicies()) {
      response.writeMessage(1, encodeHdfsErasureCodingPolicyProto(policy));
    }
    return response.toBuffer();
  }

  private getErasureCodingCodecs(): Buffer {
    const response = new ProtobufWriter();
    for (const [codec, coders] of Object.entries(HDFS_ERASURE_CODING_CODERS)) {
      response.writeMessage(1, new ProtobufWriter().writeString(1, codec).writeString(2, coders).toBuffer());
    }
    return response.toBuffer();
  }

  private async addErasureCodingPolicies(request: Buffer): Promise<Buffer> {
    const results = await this.#namespace.addErasureCodingPolicies(decodeAddErasureCodingPoliciesRequest(request));
    return encodeAddErasureCodingPoliciesResponse(results);
  }

  private async updateErasureCodingPolicy(request: Buffer, action: 'enable' | 'disable' | 'remove'): Promise<Buffer> {
    const name = readRequiredString(request, 1, 'ErasureCodingPolicyRequestProto.ecPolicyName');
    await this.#namespace.updateErasureCodingPolicy(name, action);
    return Buffer.alloc(0);
  }

  private async getECTopologyResultForPolicies(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    if (!(await this.getNamespaceUser(context)).isSuperuser) {
      throw new AccessControlException('Verifying erasure coding topology requires a superuser');
    }
    const reader = new ProtobufReader(request);
    const names: string[] = [];
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) names.push(reader.readString(field));
      else reader.skipField(field);
    }
    const available = this.#namespace.getErasureCodingPolicies();
    const policies = names.length === 0 ? available.filter((policy) => policy.state === HdfsErasureCodingPolicyState.ENABLED)
      : names.map((name) => {
        const policy = available.find((entry) => entry.name === name);
        if (policy === undefined) throw new IllegalArgumentException(`Erasure coding policy does not exist: ${name}`);
        return policy;
      });
    const nodes = this.getDataNodeStatuses().filter((node) => node.live);
    const racks = new Set(nodes.map((node) => node.networkLocation ?? '/default-rack')).size;
    const minNodes = Math.max(0, ...policies.map((policy) => policy.schema.dataUnits + policy.schema.parityUnits));
    const minRacks = Math.max(0, ...policies.map((policy) => Math.ceil(
      (policy.schema.dataUnits + policy.schema.parityUnits) / policy.schema.parityUnits,
    )));
    const readable = policies.map((policy) => policy.name).join(', ');
    const supported = nodes.length >= minNodes && racks >= minRacks;
    const message = policies.length === 0 ? 'No erasure coding policy is given.'
      : nodes.length < minNodes ? `${minNodes} DataNodes are required for the erasure coding policies: ${readable}. The number of DataNodes is only ${nodes.length}.`
        : racks < minRacks ? `${minRacks} racks are required for the erasure coding policies: ${readable}. The number of racks is only ${racks}.`
          : `The cluster setup can support EC policies: ${readable}`;
    return new ProtobufWriter().writeMessage(1, new ProtobufWriter().writeString(1, message).writeBool(2, supported)).toBuffer();
  }

  private async isFileClosed(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'IsFileClosedRequestProto.src');
    let lookup: HdfsNamespacePathLookup;
    try {
      lookup = await this.#namespace.getEntryWithSymlinkResolution(
        path,
        await this.getNamespaceUser(context),
        false,
        true,
      );
    } catch (error) {
      if (error instanceof ParentNotDirectoryException) {
        throw new AccessControlException(error.message);
      }
      throw error;
    }
    if (lookup.symlink !== undefined) throw unresolvedPathError(lookup.symlink);
    const entry = lookup.entry;
    if (entry === undefined) throw new FileNotFoundException(`File does not exist: ${path}`);
    if (entry.directory || entry.symlink !== undefined) {
      throw new FileNotFoundException(`Path is not a file: ${path}`);
    }
    return new ProtobufWriter().writeBool(1, !entry.underConstruction).toBuffer();
  }

  private async recoverLease(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.clientName = reader.readString(tag);
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, clientName: undefined as string | undefined });
    if (parsed.path === undefined || parsed.clientName === undefined) {
      throw new IOException('RecoverLeaseRequestProto is missing src or clientName');
    }
    const user = await this.getNamespaceUser(context);
    const minimumReplication = this.#configuration.getInt('dfs.namenode.replication.min', 1);
    const preliminary = await this.#namespace.recoverLease(
      parsed.path,
      user,
      undefined,
      minimumReplication,
      parsed.clientName,
    );
    if (preliminary.symlink !== undefined) throw unresolvedPathError(preliminary.symlink);
    if (preliminary.result) {
      return new ProtobufWriter().writeBool(1, true).toBuffer();
    }

    let lookup: HdfsNamespacePathLookup;
    try {
      lookup = await this.#namespace.getEntryWithSymlinkResolution(parsed.path, user, false, true);
    } catch (error) {
      if (error instanceof ParentNotDirectoryException) throw new AccessControlException(error.message);
      throw error;
    }
    if (lookup.symlink !== undefined) throw unresolvedPathError(lookup.symlink);
    const entry = lookup.entry;
    if (entry === undefined) throw new FileNotFoundException(`File does not exist: ${parsed.path}`);
    const finalizedBlock = entry.underConstruction
      ? await this.findFinalizedLastBlock(entry, minimumReplication)
      : undefined;
    const result = await this.#namespace.recoverLease(
      parsed.path,
      user,
      finalizedBlock,
      minimumReplication,
      parsed.clientName,
    );
    if (result.symlink !== undefined) throw unresolvedPathError(result.symlink);
    if (result.result) this.#pendingLeaseRecoveries.delete(entry.path);
    else {
      this.#pendingLeaseRecoveries.set(entry.path, { clientName: parsed.clientName, user });
      if (entry.underConstruction && finalizedBlock === undefined) {
        void this.startBlockRecovery(entry.path, entry).catch(() => undefined);
      }
    }
    return new ProtobufWriter().writeBool(1, result.result).toBuffer();
  }

  private async findFinalizedLastBlock(
    entry: HdfsNamespaceEntry,
    minimumReplication: number,
  ): Promise<{
    readonly blockId: bigint;
    readonly generationStamp: bigint;
    readonly numBytes: bigint;
    readonly replicaCount: number;
  } | undefined> {
    const lastBlock = entry.blocks.at(-1);
    if (lastBlock === undefined || lastBlock.complete
      || entry.blocks.slice(0, -1).some((block) => !block.complete)) return undefined;
    const replicas = new Map<string, HdfsDataNodeBlockReport>();
    for (const dataNode of this.getDataNodeStatuses()) {
      if (!dataNode.live) continue;
      const replica = dataNode.blocks.find((block) => (
        block.blockId === lastBlock.blockId
        && block.generationStamp === lastBlock.generationStamp
        && (block.state === undefined || block.state === HdfsDataNodeReplicaState.FINALIZED)
      ));
      if (replica !== undefined) replicas.set(dataNode.datanodeUuid, replica);
    }
    for (const dataNode of this.#dataNodes) {
      const replica = await dataNode.getStoredBlock(lastBlock.blockId);
      const info = dataNode.getInfo();
      if (replica !== undefined && replica.blockPoolId === this.#blockPoolId
        && replica.generationStamp === lastBlock.generationStamp
        && replica.state === HdfsDataNodeReplicaState.FINALIZED) {
        replicas.set(info.datanodeUuid, {
          blockId: replica.blockId,
          generationStamp: replica.generationStamp,
          numBytes: replica.numBytes,
        });
      }
    }
    const available = [...replicas.values()];
    if (available.length < minimumReplication) return undefined;
    const lengths = new Set(available.map((replica) => replica.numBytes));
    if (lengths.size !== 1) return undefined;
    const numBytes = available[0]!.numBytes;
    if (numBytes > entry.blockSize) return undefined;
    return {
      blockId: lastBlock.blockId,
      generationStamp: lastBlock.generationStamp,
      numBytes,
      replicaCount: available.length,
    };
  }

  private async renewLease(request: Buffer): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.clientName = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.namespaces.push(reader.readString(tag));
      else reader.skipField(tag);
    }, { clientName: undefined as string | undefined, namespaces: [] as string[] });
    if (parsed.clientName === undefined) throw new IOException('RenewLeaseRequestProto is missing clientName');
    if (parsed.namespaces.length > 0) {
      throw new IOException('NameNode renewLease requests must not contain namespaces');
    }
    await this.#namespace.renewLease(parsed.clientName);
    return Buffer.alloc(0);
  }

  private async checkAccess(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.action = reader.readEnum(tag);
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, action: undefined as number | undefined });
    if (parsed.path === undefined || parsed.action === undefined || !isFsAction(parsed.action)) {
      throw new IOException('CheckAccessRequestProto is missing a path or valid mode');
    }
    await this.#namespace.checkAccess(parsed.path, parsed.action, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async setSafeMode(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.action = reader.readEnum(tag);
      else if (tag.fieldNumber === 2) reader.skipField(tag);
      else reader.skipField(tag);
    }, { action: undefined as number | undefined });
    if (parsed.action === undefined || !isSafeModeAction(parsed.action)) {
      throw new IOException('SetSafeModeRequestProto is missing a valid action');
    }
    const action = parsed.action;
    const user = await this.getNamespaceUser(context);
    if (action !== SafeModeAction.SAFEMODE_GET && !user.isSuperuser) {
      throw new AccessControlException(
        `Access denied for user ${user.name}. Superuser privilege is required to change NameNode safe mode.`,
      );
    }
    switch (action) {
      case SafeModeAction.SAFEMODE_ENTER:
        this.#manualSafeMode = true;
        this.syncNamespaceSafeMode();
        break;
      case SafeModeAction.SAFEMODE_LEAVE:
      case SafeModeAction.SAFEMODE_FORCE_EXIT:
        this.#manualSafeMode = false;
        this.#startupSafeMode = false;
        this.#safeModeExtensionStartedAt = undefined;
        this.#safeModeRequirements = undefined;
        this.#safeModeErasureCodingRequirements = undefined;
        this.syncNamespaceSafeMode();
        this.stopSafeModeMonitor();
        break;
      case SafeModeAction.SAFEMODE_GET:
        await this.checkStartupSafeMode();
        break;
    }
    return new ProtobufWriter().writeBool(1, this.isInSafeMode()).toBuffer();
  }

  private async saveNamespace(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.timeWindow = reader.readUInt64(tag);
      else if (tag.fieldNumber === 2) values.txGap = reader.readUInt64(tag);
      else reader.skipField(tag);
    }, { timeWindow: 0n, txGap: 0n });
    const user = await this.getNamespaceUser(context);
    if (!user.isSuperuser) {
      throw new AccessControlException(
        `Access denied for user ${user.name}. Superuser privilege is required to save the NameNode namespace.`,
      );
    }
    const saved = await this.#namespace.saveNamespace(parsed.timeWindow, parsed.txGap);
    return new ProtobufWriter().writeBool(1, saved).toBuffer();
  }

  private isInSafeMode(): boolean {
    return this.#manualSafeMode || this.#startupSafeMode;
  }

  private syncNamespaceSafeMode(): void {
    this.#namespace.setInSafeMode(this.isInSafeMode());
    if (!this.isInSafeMode() && this.#listening) this.scheduleReencryption();
  }

  private checkStartupSafeMode(): Promise<void> {
    const check = this.#safeModeCheck.then(() => this.updateStartupSafeMode());
    this.#safeModeCheck = check.catch(() => undefined);
    return check;
  }

  private async updateStartupSafeMode(): Promise<void> {
    if (!this.#startupSafeMode) return;
    this.#safeModeRequirements ??= await this.#namespace.getBlockReplicationRequirements();
    this.#safeModeErasureCodingRequirements ??= await this.#namespace.getErasureCodingBlockRecoveryRequirements();
    const requirements = this.#safeModeRequirements;
    const stripedRequirements = this.#safeModeErasureCodingRequirements;
    const liveDataNodes = this.getDataNodeStatuses().filter((dataNode) => dataNode.live);
    const liveNodeUuids = new Set(liveDataNodes.map((node) => node.datanodeUuid));
    const replicasByBlock = new Map<string, Set<string>>();
    const addReplica = (uuid: string, block: HdfsDataNodeBlockReport): void => {
      if ((block.state !== undefined && block.state !== HdfsDataNodeReplicaState.FINALIZED)
        || this.isCorruptReplica(block.blockId, block.generationStamp, uuid)) return;
      const identity = blockIdentity(block);
      let replicas = replicasByBlock.get(identity);
      if (replicas === undefined) {
        replicas = new Set();
        replicasByBlock.set(identity, replicas);
      }
      replicas.add(uuid);
    };
    const localUuids = new Set<string>();
    if (this.#localDataNodesReady) {
      for (const node of this.#dataNodes) {
        const uuid = node.getInfo().datanodeUuid;
        localUuids.add(uuid);
        liveNodeUuids.add(uuid);
        for (const block of await node.listStoredBlocks()) addReplica(uuid, block);
      }
    }
    for (const dataNode of liveDataNodes) {
      if (localUuids.has(dataNode.datanodeUuid)) continue;
      for (const block of dataNode.blocks) addReplica(dataNode.datanodeUuid, block);
    }
    let safeBlockCount = requirements.reduce((count, requirement) => (
      (replicasByBlock.get(blockIdentity(requirement.block))?.size ?? 0) >= this.#safeModeMinimumReplication
        ? count + 1
        : count
    ), 0);
    for (const requirement of stripedRequirements) {
      const policy = getHdfsErasureCodingPolicyById(requirement.erasureCodingPolicyId, this.#namespace.getErasureCodingPolicies());
      if (policy === undefined) continue;
      const cells = (requirement.block.numBytes + BigInt(policy.cellSize) - 1n) / BigInt(policy.cellSize);
      const realDataUnits = Number(cells < BigInt(policy.schema.dataUnits) ? cells : BigInt(policy.schema.dataUnits));
      let availableUnits = 0;
      for (let index = 0; index < policy.schema.dataUnits + policy.schema.parityUnits; index += 1) {
        const numBytes = getHdfsStripedInternalBlockLength(requirement.block.numBytes, policy, index);
        if (numBytes === 0n) continue;
        const identity = blockIdentity({
          blockId: getHdfsStripedInternalBlockId(requirement.block.blockId, index, policy),
          generationStamp: requirement.block.generationStamp,
          numBytes,
        });
        if (replicasByBlock.has(identity)) availableUnits += 1;
      }
      if (availableUnits >= realDataUnits) safeBlockCount += 1;
    }
    const totalBlocks = requirements.length + stripedRequirements.length;
    const blockThreshold = this.#safeModeThreshold <= 0
      ? 0
      : Math.floor(totalBlocks * this.#safeModeThreshold);
    const blockThresholdMet = safeBlockCount >= blockThreshold;
    const dataNodeThresholdMet = this.#safeModeMinimumDataNodes <= 0
      || liveNodeUuids.size >= this.#safeModeMinimumDataNodes;
    if (!blockThresholdMet || !dataNodeThresholdMet) {
      this.#safeModeExtensionStartedAt = undefined;
      return;
    }
    if (totalBlocks === 0 || this.#safeModeExtensionMs <= 0) {
      this.#startupSafeMode = false;
      this.#safeModeRequirements = undefined;
      this.#safeModeErasureCodingRequirements = undefined;
      this.syncNamespaceSafeMode();
      this.stopSafeModeMonitor();
      return;
    }
    if (this.#safeModeExtensionStartedAt === undefined) {
      this.#safeModeExtensionStartedAt = performance.now();
      return;
    }
    if (performance.now() - this.#safeModeExtensionStartedAt >= this.#safeModeExtensionMs) {
      this.#startupSafeMode = false;
      this.#safeModeRequirements = undefined;
      this.#safeModeErasureCodingRequirements = undefined;
      this.syncNamespaceSafeMode();
      this.stopSafeModeMonitor();
    }
  }

  private startSafeModeMonitor(): void {
    if (!this.#startupSafeMode || this.#safeModeMonitor !== undefined) return;
    this.#safeModeMonitor = setInterval(() => {
      void this.checkStartupSafeMode().catch(() => undefined);
    }, this.#safeModeRecheckIntervalMs);
    this.#safeModeMonitor.unref();
  }

  private stopSafeModeMonitor(): void {
    if (this.#safeModeMonitor === undefined) return;
    clearInterval(this.#safeModeMonitor);
    this.#safeModeMonitor = undefined;
  }

  private startLeaseRecoveryMonitor(): void {
    if (this.#leaseRecoveryMonitor !== undefined) return;
    this.#leaseRecoveryMonitor = setInterval(() => {
      void this.processPendingLeaseRecoveries().catch(() => undefined);
    }, this.#leaseRecoveryRecheckIntervalMs);
    this.#leaseRecoveryMonitor.unref();
  }

  private stopLeaseRecoveryMonitor(): void {
    if (this.#leaseRecoveryMonitor === undefined) return;
    clearInterval(this.#leaseRecoveryMonitor);
    this.#leaseRecoveryMonitor = undefined;
  }

  private startBlockRecovery(path: string, entry: HdfsNamespaceEntry): Promise<void> {
    const lastBlock = entry.blocks.at(-1);
    if (lastBlock === undefined || lastBlock.complete) return Promise.resolve();
    const key = entry.truncateRecovery === undefined
      ? `${lastBlock.blockId}:${lastBlock.generationStamp}`
      : `${entry.truncateRecovery.blockId}:${entry.truncateRecovery.sourceGenerationStamp}`;
    const existing = this.#blockRecoveryStarts.get(key);
    if (existing !== undefined) return existing;
    const starting = this.startBlockRecoveryOnce(path, entry).finally(() => {
      if (this.#blockRecoveryStarts.get(key) === starting) this.#blockRecoveryStarts.delete(key);
    });
    this.#blockRecoveryStarts.set(key, starting);
    return starting;
  }

  private async startBlockRecoveryOnce(path: string, entry: HdfsNamespaceEntry): Promise<void> {
    const lastBlock = entry.blocks.at(-1);
    if (lastBlock === undefined || lastBlock.complete
      || entry.blocks.slice(0, -1).some((block) => !block.complete)) return;
    const recoveryBlock = entry.truncateRecovery === undefined
      ? lastBlock
      : {
        blockId: entry.truncateRecovery.blockId,
        generationStamp: entry.truncateRecovery.sourceGenerationStamp,
        fileOffset: lastBlock.fileOffset,
        numBytes: entry.truncateRecovery.sourceLength,
        complete: true,
      };
    const recoveryKey = `${recoveryBlock.blockId}:${recoveryBlock.generationStamp}`;
    if (this.#pendingBlockRecoveries.has(recoveryKey)) return;

    const locations = new Map<string, HdfsDataNodeInfo>();
    for (const dataNode of this.getDataNodeStatuses()) {
      if (!dataNode.live || dataNode.ipcPort === 0) continue;
      const replica = dataNode.blocks.find((block) => (
        block.blockId === recoveryBlock.blockId
        && block.generationStamp === recoveryBlock.generationStamp
        && (block.state === undefined || block.state <= HdfsDataNodeReplicaState.RUR)
      ));
      if (replica !== undefined) locations.set(dataNode.datanodeUuid, dataNode);
    }
    for (const dataNode of this.#dataNodes) {
      const replica = await dataNode.getStoredBlock(recoveryBlock.blockId);
      if (replica !== undefined && replica.blockPoolId === this.#blockPoolId
        && replica.generationStamp === recoveryBlock.generationStamp
        && replica.state <= HdfsDataNodeReplicaState.RUR) {
        const info = dataNode.getInfo();
        if (info.ipcPort !== 0) locations.set(info.datanodeUuid, info);
      }
    }
    if (locations.size === 0) return;

    const reserved = await this.#namespace.beginBlockRecovery(path);
    if (reserved === undefined) return;
    if (reserved.block.blockId !== recoveryBlock.blockId
      || reserved.block.generationStamp !== recoveryBlock.generationStamp) return;
    const recovery: HdfsRecoveringBlock = {
      blockPoolId: this.#blockPoolId,
      blockId: reserved.block.blockId,
      generationStamp: reserved.block.generationStamp,
      numBytes: reserved.block.numBytes,
      newGenerationStamp: reserved.recoveryId,
      locations: [...locations.values()],
      ...(reserved.truncateBlock === undefined ? {} : { truncateBlock: {
        blockId: reserved.truncateBlock.blockId,
        generationStamp: reserved.truncateBlock.generationStamp,
        numBytes: reserved.truncateBlock.numBytes,
      } }),
    };
    this.#pendingBlockRecoveries.set(recoveryKey, {
      primaryDatanodeUuid: recovery.locations[0]!.datanodeUuid,
      recovery,
    });
  }

  private async processPendingTruncationRecoveries(): Promise<void> {
    const recoveries = await this.#namespace.getTruncationRecoveries();
    for (const recovery of recoveries) {
      try {
        await this.startBlockRecovery(recovery.path, recovery.entry);
      } catch {
        continue;
      }
    }
  }

  private processPendingLeaseRecoveries(): Promise<void> {
    const check = this.#leaseRecoveryCheck.then(async () => {
      const minimumReplication = this.#configuration.getInt('dfs.namenode.replication.min', 1);
      for (const [path, pending] of [...this.#pendingLeaseRecoveries]) {
        try {
          const preliminary = await this.#namespace.recoverLease(path, pending.user, undefined, minimumReplication);
          if (preliminary.symlink !== undefined || preliminary.result) {
            this.#pendingLeaseRecoveries.delete(path);
            continue;
          }
          const lookup = await this.#namespace.getEntryWithSymlinkResolution(
            path,
            pending.user,
            false,
            true,
          );
          if (lookup.symlink !== undefined || lookup.entry === undefined || !lookup.entry.underConstruction) {
            this.#pendingLeaseRecoveries.delete(path);
            continue;
          }
          const finalizedBlock = await this.findFinalizedLastBlock(lookup.entry, minimumReplication);
          if (finalizedBlock === undefined) {
            await this.startBlockRecovery(path, lookup.entry);
            continue;
          }
          const result = await this.#namespace.recoverLease(path, pending.user, finalizedBlock, minimumReplication);
          if (result.symlink !== undefined || result.result) this.#pendingLeaseRecoveries.delete(path);
        } catch (error) {
          if (error instanceof FileNotFoundException
            || error instanceof AccessControlException
            || error instanceof ParentNotDirectoryException) {
            this.#pendingLeaseRecoveries.delete(path);
          }
        }
      }
    });
    this.#leaseRecoveryCheck = check.catch(() => undefined);
    return check;
  }

  private async getFileLinkInfo(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'GetFileLinkInfoRequestProto.src');
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(path, user);
    const lookup = await this.#namespace.getEntryWithSymlinkResolution(
      resolved.path,
      user,
      true,
    );
    if (lookup.symlink !== undefined) throw unresolvedPathError(lookup.symlink);
    const response = new ProtobufWriter();
    if (lookup.entry !== undefined) {
      const encryption = resolved.raw ? undefined : await this.#namespace.getFileEncryptionInfo(resolved.path);
      response.writeMessage(1, encodeFileStatus(lookup.entry, undefined, encryption));
    }
    return response.toBuffer();
  }

  private async getLinkTarget(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'GetLinkTargetRequestProto.path');
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(path, user);
    const lookup = await this.#namespace.getEntryWithSymlinkResolution(resolved.path, user);
    if (lookup.symlink === undefined) {
      const target = await this.#namespace.getLinkTarget(resolved.path, user);
      return new ProtobufWriter().writeString(1, target).toBuffer();
    }
    const { path: linkPath, target, remainingPath } = lookup.symlink;
    const resolvedTarget = remainingPath.length === 0
      ? target
      : resolveSymlinkPath(linkPath, target, remainingPath);
    return new ProtobufWriter().writeString(1, resolvedTarget).toBuffer();
  }

  private async getBlockLocations(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.offset = reader.readUInt64(tag);
      else if (tag.fieldNumber === 3) values.length = reader.readUInt64(tag);
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, offset: 0n, length: 0n });
    if (parsed.path === undefined) throw new IOException('GetBlockLocationsRequestProto is missing src');
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const result = await this.#namespace.getBlockLocations(
      resolved.path,
      parsed.offset,
      parsed.length,
      user,
    );
    const encryption = resolved.raw ? undefined : await this.#namespace.getFileEncryptionInfo(resolved.path);
    const locatedBlocks = await this.encodeFileLocations(result.entry, result.blocks, user.name, encryption);
    return new ProtobufWriter().writeMessage(1, locatedBlocks).toBuffer();
  }

  private async encodeFileLocations(
    entry: HdfsNamespaceEntry, blocks: readonly HdfsNamespaceBlock[], userName: string | undefined, encryption?: HdfsFileEncryptionInfo,
  ): Promise<Buffer> {
    const erasureCodingPolicy = entry.erasureCodingPolicyId === undefined
      ? undefined
      : getHdfsErasureCodingPolicyById(
        entry.erasureCodingPolicyId,
        this.#namespace.getErasureCodingPolicies(),
      );
    if (entry.erasureCodingPolicyId !== undefined && erasureCodingPolicy === undefined) {
      throw new IOException(`HDFS file has an unknown erasure coding policy ID: ${entry.erasureCodingPolicyId}`);
    }
    const located = await Promise.all(blocks.map(async (block) => {
      if (erasureCodingPolicy === undefined) return this.encodeLocatedBlock(block, block.fileOffset, userName);
      const { targets, indexes } = await this.getStripedBlockReplicaTargets(block, erasureCodingPolicy);
      return this.encodeLocatedBlock(block, block.fileOffset, userName, targets, indexes);
    }));
    const last = entry.underConstruction ? entry.blocks.at(-1) : undefined;
    const locatedLast = last === undefined ? undefined : erasureCodingPolicy === undefined
      ? await this.encodeLocatedBlock(last, last.fileOffset, userName)
      : await (async () => {
        const { targets, indexes } = await this.getStripedBlockReplicaTargets(last, erasureCodingPolicy);
        return this.encodeLocatedBlock(last, last.fileOffset, userName, targets, indexes);
      })();
    const locatedBlocks = new ProtobufWriter()
      .writeUInt64(1, last !== undefined && !last.complete ? last.fileOffset : entry.length)
      .writeBool(3, entry.underConstruction)
      .writeBool(5, last === undefined || last.complete);
    if (encryption !== undefined) locatedBlocks.writeBytes(6, encodeHdfsFileEncryptionInfo(encryption));
    if (erasureCodingPolicy !== undefined) {
      locatedBlocks.writeBytes(7, encodeHdfsErasureCodingPolicyProto(erasureCodingPolicy));
    }
    for (const block of located) locatedBlocks.writeMessage(2, block);
    if (locatedLast !== undefined) locatedBlocks.writeMessage(4, locatedLast);
    return locatedBlocks.toBuffer();
  }

  private async getLocatedFileInfo(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.needBlockToken = reader.readBool(tag);
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, needBlockToken: false });
    if (parsed.path === undefined) throw new IOException('GetLocatedFileInfoRequestProto is missing src');
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const lookup = await this.#namespace.getEntryWithSymlinkResolution(resolved.path, user, false, true);
    if (lookup.symlink !== undefined) throw unresolvedPathError(lookup.symlink);
    if (lookup.entry === undefined) return Buffer.alloc(0);
    const entry = lookup.entry;
    if (parsed.needBlockToken && !entry.directory) await this.#namespace.checkAccess(resolved.path, FsAction.READ, user);
    const encryption = resolved.raw ? undefined : await this.#namespace.getFileEncryptionInfo(resolved.path);
    return new ProtobufWriter().writeMessage(1, await this.encodeLocatedFileStatus(
      entry, parsed.needBlockToken ? user.name : undefined, encryption,
    )).toBuffer();
  }

  private async encodeLocatedFileStatus(
    entry: HdfsNamespaceEntry, userName: string | undefined, encryption?: HdfsFileEncryptionInfo, localName?: string,
  ): Promise<Buffer> {
    let locations: Buffer | undefined;
    if (!entry.directory && entry.symlink === undefined) {
      const recovery = entry.truncateRecovery;
      const blocks = recovery === undefined ? entry.blocks : entry.blocks.map((block, index) => (
        index === entry.blocks.length - 1 ? {
          ...block, blockId: recovery.blockId, generationStamp: recovery.sourceGenerationStamp,
          numBytes: recovery.truncateLength,
        } : block
      ));
      locations = await this.encodeFileLocations(
        { ...entry, blocks }, blocks.filter((block) => block.complete && block.numBytes > 0n), userName, encryption,
      );
    }
    return encodeFileStatus(entry, undefined, encryption, {
      ...(locations === undefined ? {} : { locations }), ...(localName === undefined ? {} : { localName }),
    });
  }

  private async getListing(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.startAfter = reader.readBytes(tag);
      else if (tag.fieldNumber === 3) values.needLocation = reader.readBool(tag);
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, startAfter: undefined as Uint8Array<ArrayBufferLike> | undefined, needLocation: false });
    if (parsed.path === undefined) throw new IOException('GetListingRequestProto is missing src');
    const user = await this.getNamespaceUser(context);
    const listing = await this.getListingPage(parsed.path, parsed.startAfter ?? Buffer.alloc(0), parsed.needLocation, user);
    if (listing === undefined) return Buffer.alloc(0);
    const directoryListing = new ProtobufWriter();
    for (const entry of listing.entries) directoryListing.writeBytes(1, entry);
    directoryListing.writeUInt32(2, listing.remainingEntries);
    return new ProtobufWriter().writeMessage(1, directoryListing).toBuffer();
  }

  private async getListingPage(
    path: string, startAfter: Uint8Array, needLocation: boolean, user: HdfsNamespaceUser,
  ): Promise<{ readonly entries: readonly Buffer[]; readonly remainingEntries: number; readonly lastName: Buffer } | undefined> {
    const resolved = resolveRawNamespacePath(path, user);
    const listing = await this.#namespace.listChildren(
      resolved.path,
      startAfter,
      this.#maximumListingEntries,
      user,
    );
    if (listing === undefined) return undefined;
    const entries: Buffer[] = [];
    let locationBudget = this.#maximumListingEntries;
    let lastName = Buffer.alloc(0);
    for (const entry of listing.entries) {
      if (locationBudget <= 0) break;
      const encryption = resolved.raw ? undefined : await this.#namespace.getFileEncryptionInfo(entry.path);
      const localName = listing.targetIsFile ? '' : undefined;
      entries.push(needLocation
        ? await this.encodeLocatedFileStatus(entry, undefined, encryption, localName)
        : encodeFileStatus(entry, undefined, encryption, localName === undefined ? {} : { localName }));
      lastName = Buffer.from(localName ?? posix.basename(entry.path), 'utf8');
      if (needLocation && !entry.directory && entry.symlink === undefined) {
        const policy = entry.erasureCodingPolicyId === undefined ? undefined
          : getHdfsErasureCodingPolicyById(entry.erasureCodingPolicyId, this.#namespace.getErasureCodingPolicies());
        const replicas = policy === undefined ? entry.replication : policy.schema.dataUnits + policy.schema.parityUnits;
        locationBudget -= entry.blocks.length * replicas;
      }
    }
    return { entries, remainingEntries: listing.remainingEntries + listing.entries.length - entries.length, lastName };
  }

  private async getBatchedListing(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.paths.push(reader.readString(tag));
      else if (tag.fieldNumber === 2) values.startAfter = reader.readBytes(tag);
      else if (tag.fieldNumber === 3) values.needLocation = reader.readBool(tag);
      else reader.skipField(tag);
    }, { paths: [] as string[], startAfter: undefined as Uint8Array | undefined, needLocation: undefined as boolean | undefined });
    if (parsed.startAfter === undefined || parsed.needLocation === undefined) {
      throw new IOException('GetBatchedListingRequestProto is missing required fields');
    }
    if (parsed.paths.length > this.#maximumBatchedListingPaths) {
      throw new IllegalArgumentException(`Too many source paths (${parsed.paths.length} > ${this.#maximumBatchedListingPaths})`);
    }
    const cursor = decodeBatchedListingKey(parsed.paths, parsed.startAfter);
    const user = await this.getNamespaceUser(context);
    const response = new ProtobufWriter();
    let count = 0;
    let nextKey: Buffer = Buffer.alloc(0);
    for (let index = cursor.index; index < parsed.paths.length; index += 1) {
      const path = parsed.paths[index]!;
      const partial = new ProtobufWriter().writeUInt32(2, index);
      let page: Awaited<ReturnType<HdfsNameNodeServer['getListingPage']>>;
      try {
        page = await this.getListingPage(path, index === cursor.index ? cursor.startAfter : Buffer.alloc(0), parsed.needLocation, user);
        if (page === undefined) throw new FileNotFoundException(`Path ${path} does not exist`);
        for (const entry of page.entries) partial.writeBytes(1, entry);
        count += page.entries.length;
      } catch (error) {
        page = undefined;
        const exception = getBatchedListingException(error);
        partial.writeMessage(3, new ProtobufWriter().writeString(1, exception.className).writeString(2, exception.message));
      }
      response.writeMessage(1, partial);
      if (page !== undefined && page.remainingEntries > 0) {
        nextKey = encodeBatchedListingKey(parsed.paths, index, page.lastName);
        break;
      }
      if (count >= this.#maximumListingEntries && index + 1 < parsed.paths.length) {
        nextKey = encodeBatchedListingKey(parsed.paths, index, Buffer.alloc(0));
        break;
      }
    }
    response.writeBool(2, nextKey.length > 0).writeBytes(3, nextKey);
    return response.toBuffer();
  }

  private async mkdirs(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.permission = decodePermission(reader.readMessage(tag));
      else if (tag.fieldNumber === 3) values.createParent = reader.readBool(tag);
      else if (tag.fieldNumber === 4) values.unmaskedPermission = decodePermission(reader.readMessage(tag));
      else reader.skipField(tag);
    }, {
      path: undefined as string | undefined,
      permission: undefined as number | undefined,
      createParent: true,
      unmaskedPermission: undefined as number | undefined,
    });
    if (parsed.path === undefined || parsed.permission === undefined) {
      throw new IOException('MkdirsRequestProto is missing src or masked permission');
    }
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const result = await this.#namespace.mkdirs(resolved.path, {
      createParent: parsed.createParent,
      permission: parsed.permission,
      ...(parsed.unmaskedPermission === undefined ? {} : { unmaskedPermission: parsed.unmaskedPermission }),
      owner: user.name,
      group: user.groups[0] ?? this.#superuserGroup,
    }, user);
    return new ProtobufWriter().writeBool(1, result).toBuffer();
  }

  private async createSymlink(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.target = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.link = reader.readString(tag);
      else if (tag.fieldNumber === 3) values.permission = decodePermission(reader.readMessage(tag));
      else if (tag.fieldNumber === 4) values.createParent = reader.readBool(tag);
      else reader.skipField(tag);
    }, {
      target: undefined as string | undefined,
      link: undefined as string | undefined,
      permission: undefined as number | undefined,
      createParent: false,
    });
    if (parsed.target === undefined || parsed.link === undefined || parsed.permission === undefined) {
      throw new IOException('CreateSymlinkRequestProto is missing target, link, or directory permission');
    }
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.link, user);
    await this.#namespace.createSymlink(resolved.path, parsed.target, {
      createParent: parsed.createParent,
      permission: parsed.permission,
      owner: user.name,
      group: user.groups[0] ?? this.#superuserGroup,
    }, user);
    return Buffer.alloc(0);
  }

  private async create(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.permission = decodePermission(reader.readMessage(tag));
      else if (tag.fieldNumber === 3) values.clientName = reader.readString(tag);
      else if (tag.fieldNumber === 4) values.createFlag = reader.readUInt32(tag);
      else if (tag.fieldNumber === 5) values.createParent = reader.readBool(tag);
      else if (tag.fieldNumber === 6) values.replication = reader.readUInt32(tag);
      else if (tag.fieldNumber === 7) values.blockSize = reader.readUInt64(tag);
      else if (tag.fieldNumber === 8) values.cryptoVersions.push(reader.readEnum(tag));
      else if (tag.fieldNumber === 9) values.unmaskedPermission = decodePermission(reader.readMessage(tag));
      else if (tag.fieldNumber === 10) values.erasureCodingPolicy = reader.readString(tag);
      else if (tag.fieldNumber === 11) values.storagePolicy = reader.readString(tag);
      else reader.skipField(tag);
    }, {
      path: undefined as string | undefined,
      permission: undefined as number | undefined,
      clientName: undefined as string | undefined,
      createFlag: undefined as number | undefined,
      createParent: true,
      replication: undefined as number | undefined,
      blockSize: undefined as bigint | undefined,
      cryptoVersions: [] as number[],
      unmaskedPermission: undefined as number | undefined,
      erasureCodingPolicy: undefined as string | undefined,
      storagePolicy: undefined as string | undefined,
    });
    if (parsed.path === undefined || parsed.permission === undefined || parsed.clientName === undefined
      || parsed.createFlag === undefined || parsed.replication === undefined || parsed.blockSize === undefined) {
      throw new IOException('CreateRequestProto is missing a required field');
    }
    if ((parsed.createFlag & 0x01) === 0) throw new IOException('HDFS create requires the CREATE flag');
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const zone = await this.#namespace.getEncryptionZoneForCreate(resolved.path, parsed.createParent, user);
    let encryption: { zone: HdfsEncryptionZone; info: HdfsFileEncryptionInfo } | undefined;
    if (zone !== undefined && !resolved.raw) {
      if (!parsed.cryptoVersions.includes(zone.cryptoProtocolVersion)) {
        throw new IOException(`Client does not support encryption protocol ${zone.cryptoProtocolVersion}`);
      }
      const info = await generateHdfsEncryptedKey(
        this.getKeyProviderUri(), this.#configuration, this.#filesystemOwner, zone.keyName, zone.cipherSuite,
      );
      encryption = { zone, info };
    }
    const created = await this.#namespace.createFile(resolved.path, {
      createParent: parsed.createParent,
      overwrite: (parsed.createFlag & 0x02) !== 0,
      permission: parsed.permission,
      ...(parsed.unmaskedPermission === undefined ? {} : { unmaskedPermission: parsed.unmaskedPermission }),
      replication: parsed.replication,
      blockSize: parsed.blockSize,
      owner: user.name,
      group: user.groups[0] ?? this.#superuserGroup,
      clientName: parsed.clientName,
      clientMachine: context.remoteAddress ?? '',
      ...(parsed.storagePolicy === undefined ? {} : { storagePolicy: parsed.storagePolicy }),
      ...(parsed.erasureCodingPolicy === undefined ? {} : { erasureCodingPolicy: parsed.erasureCodingPolicy }),
      ...(encryption === undefined ? {} : { encryption }),
      ...(resolved.raw ? { raw: true } : {}),
    }, user);
    if (created.overwritten !== undefined) {
      for (const block of created.overwritten.blocks) {
        await this.invalidateBlockIfUnreferenced(block);
      }
    }
    return new ProtobufWriter().writeMessage(1, encodeFileStatus(created.entry, undefined, encryption?.info)).toBuffer();
  }

  private async append(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.clientName = reader.readString(tag);
      else if (tag.fieldNumber === 3) values.flags = reader.readUInt32(tag);
      else reader.skipField(tag);
    }, {
      path: undefined as string | undefined,
      clientName: undefined as string | undefined,
      flags: 0,
    });
    if (parsed.path === undefined || parsed.clientName === undefined) {
      throw new IOException('AppendRequestProto is missing src or clientName');
    }
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const entry = await this.#namespace.append(
      resolved.path,
      parsed.clientName,
      user,
      context.remoteAddress ?? '',
      (parsed.flags & 0x20) !== 0,
      resolved.raw,
    );
    const last = entry.blocks.at(-1);
    const response = new ProtobufWriter();
    if (last !== undefined && (parsed.flags & 0x20) !== 0) {
      response.writeMessage(1, await this.encodeLocatedBlock(last, last.fileOffset, user.name, [], undefined, HdfsBlockAccessMode.WRITE));
    } else if (last !== undefined && !last.complete) {
      response.writeMessage(1, await this.encodeLocatedBlock(last, last.fileOffset, user.name, undefined, undefined, HdfsBlockAccessMode.WRITE));
    }
    const encryption = resolved.raw ? undefined : await this.#namespace.getFileEncryptionInfo(resolved.path);
    response.writeMessage(2, encodeFileStatus(entry, undefined, encryption));
    return response.toBuffer();
  }

  private async getAdditionalDatanode(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const enabledKey = 'dfs.client.block.write.replace-datanode-on-failure.enable';
    if (!this.#configuration.getBoolean(enabledKey, true)) {
      throw new UnsupportedOperationException(`This feature is disabled. See ${enabledKey}`);
    }
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.block = decodeExtendedBlock(reader.readMessage(tag));
      else if (tag.fieldNumber === 3) values.existing.push(decodeDatanodeInfo(reader.readMessage(tag)));
      else if (tag.fieldNumber === 4) values.excluded.push(decodeDatanodeInfo(reader.readMessage(tag)));
      else if (tag.fieldNumber === 5) values.count = reader.readUInt32(tag);
      else if (tag.fieldNumber === 6) values.clientName = reader.readString(tag);
      else if (tag.fieldNumber === 7) values.storageIds.push(reader.readString(tag));
      else if (tag.fieldNumber === 8) values.fileId = reader.readUInt64(tag);
      else reader.skipField(tag);
    }, {
      path: undefined as string | undefined, block: undefined as DecodedExtendedBlock | undefined,
      existing: [] as HdfsDataNodeInfo[], excluded: [] as HdfsDataNodeInfo[], count: undefined as number | undefined,
      clientName: undefined as string | undefined, storageIds: [] as string[], fileId: 0n,
    });
    if (parsed.path === undefined || parsed.block === undefined || parsed.clientName === undefined
      || parsed.count === undefined || parsed.count > 0x7fffffff || parsed.block.blockPoolId !== this.#blockPoolId
      || parsed.existing.length !== parsed.storageIds.length
      || new Set(parsed.existing.map((node) => node.datanodeUuid)).size !== parsed.existing.length) {
      throw new IllegalArgumentException('Invalid GetAdditionalDatanodeRequestProto');
    }
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const [{ entry, block }, policy, candidates] = await Promise.all([
      this.#namespace.getPipelineForAdditionalDatanodes(resolved.path, parsed.block, parsed.clientName, parsed.fileId, user),
      this.#namespace.getStoragePolicyForBlockAllocation(resolved.path, user),
      this.getDataNodeCandidates(),
    ]);
    const chosen = parsed.existing.map((node, index) => {
      const candidate = candidates.find((item) => item.info.datanodeUuid === node.datanodeUuid
        && item.storageUuid === parsed.storageIds[index]);
      if (candidate === undefined) throw new IOException(`Unknown HDFS pipeline storage: ${parsed.storageIds[index]}`);
      return candidate;
    });
    const additional = this.selectBlockTargets(
      policy, chosen.length + Math.min(parsed.count, candidates.length), entry.blockSize, candidates, chosen, false, new Map(),
      entry.erasureCodingPolicyId === undefined ? this.#replicatedBlockPlacementStrategy : this.#erasureCodingPlacementStrategy,
      undefined, new Set(parsed.excluded.map((node) => node.datanodeUuid)),
    );
    const located = await this.encodeLocatedBlock({ ...block, numBytes: parsed.block.numBytes },
      0xffff_ffff_ffff_ffffn, user.name, [...chosen, ...additional], undefined, HdfsBlockAccessMode.WRITE);
    return new ProtobufWriter().writeMessage(1, located).toBuffer();
  }

  private async updateBlockForPipeline(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.block = decodeExtendedBlock(reader.readMessage(tag));
      else if (tag.fieldNumber === 2) values.clientName = reader.readString(tag);
      else reader.skipField(tag);
    }, { block: undefined as DecodedExtendedBlock | undefined, clientName: undefined as string | undefined });
    if (parsed.block === undefined || parsed.clientName === undefined || parsed.block.blockPoolId !== this.#blockPoolId) {
      throw new IOException('Invalid UpdateBlockForPipelineRequestProto');
    }
    const user = await this.getNamespaceUser(context);
    const reserved = await this.#namespace.reservePipelineGeneration(parsed.block, parsed.clientName, user);
    const targets = await this.getBlockReplicaTargets(reserved.block, await this.getDataNodeCandidates());
    const block = { ...reserved.block, generationStamp: reserved.generationStamp };
    return new ProtobufWriter().writeMessage(1, await this.encodeLocatedBlock(
      block, block.fileOffset, user.name, targets, undefined, HdfsBlockAccessMode.WRITE,
    )).toBuffer();
  }

  private async updatePipeline(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.clientName = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.oldBlock = decodeExtendedBlock(reader.readMessage(tag));
      else if (tag.fieldNumber === 3) values.newBlock = decodeExtendedBlock(reader.readMessage(tag));
      else if (tag.fieldNumber === 4) {
        const id = reader.readMessage(tag);
        let field: ReturnType<ProtobufReader['nextField']>;
        let uuid: string | undefined;
        while ((field = id.nextField()) !== null) {
          if (field.fieldNumber === 3) uuid = id.readString(field);
          else id.skipField(field);
        }
        if (uuid === undefined || uuid.length === 0) throw new IOException('HDFS pipeline DataNode ID is missing its UUID');
        values.nodes.push(uuid);
      } else if (tag.fieldNumber === 5) values.storageIds.push(reader.readString(tag));
      else reader.skipField(tag);
    }, {
      clientName: undefined as string | undefined,
      oldBlock: undefined as DecodedExtendedBlock | undefined,
      newBlock: undefined as DecodedExtendedBlock | undefined,
      nodes: [] as string[],
      storageIds: [] as string[],
    });
    if (parsed.clientName === undefined || parsed.oldBlock === undefined || parsed.newBlock === undefined
      || parsed.oldBlock.blockPoolId !== this.#blockPoolId || parsed.newBlock.blockPoolId !== this.#blockPoolId
      || parsed.nodes.length === 0 || new Set(parsed.nodes).size !== parsed.nodes.length
      || (parsed.storageIds.length !== 0 && parsed.storageIds.length !== parsed.nodes.length)) {
      throw new IOException('Invalid UpdatePipelineRequestProto');
    }
    const candidates = await this.getDataNodeCandidates();
    for (let index = 0; index < parsed.nodes.length; index += 1) {
      if (!candidates.some((candidate) => candidate.info.datanodeUuid === parsed.nodes[index]
        && (parsed.storageIds.length === 0 || candidate.storageUuid === parsed.storageIds[index]))) {
        throw new IOException(`HDFS pipeline DataNode or storage is unavailable: ${parsed.nodes[index]}`);
      }
    }
    const user = await this.getNamespaceUser(context);
    await this.#namespace.updatePipeline(parsed.oldBlock, parsed.newBlock, parsed.clientName, user);
    return Buffer.alloc(0);
  }

  private async addBlock(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.clientName = reader.readString(tag);
      else if (tag.fieldNumber === 3) values.previous = decodeExtendedBlock(reader.readMessage(tag));
      else if (tag.fieldNumber === 5) values.fileId = reader.readUInt64(tag);
      else reader.skipField(tag);
    }, {
      path: undefined as string | undefined,
      clientName: undefined as string | undefined,
      previous: undefined as DecodedExtendedBlock | undefined,
      fileId: 0n,
    });
    if (parsed.path === undefined || parsed.clientName === undefined) {
      throw new IOException('AddBlockRequestProto is missing src or clientName');
    }
    if (parsed.previous !== undefined && parsed.previous.blockPoolId !== this.#blockPoolId) {
      throw new IOException(`Previous block belongs to another HDFS block pool: ${parsed.previous.blockPoolId}`);
    }
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const [lookup, policy] = await Promise.all([
      this.#namespace.getEntryWithSymlinkResolution(resolved.path, user, false, true),
      this.#namespace.getStoragePolicyForBlockAllocation(resolved.path, user),
    ]);
    const entry = lookup.entry;
    if (entry === undefined || entry.directory) {
      throw new IOException(`HDFS regular file does not exist: ${parsed.path}`);
    }
    const erasureCodingPolicy = entry.erasureCodingPolicyId === undefined
      ? undefined
      : getHdfsErasureCodingPolicyById(entry.erasureCodingPolicyId, this.#namespace.getErasureCodingPolicies());
    if (entry.erasureCodingPolicyId !== undefined && erasureCodingPolicy === undefined) {
      throw new IOException(`HDFS file has an unknown erasure coding policy ID: ${entry.erasureCodingPolicyId}`);
    }
    if (parsed.previous !== undefined) {
      if (erasureCodingPolicy === undefined) {
        if (!await this.hasFinalizedBlockReplica(
          parsed.previous.blockId,
          parsed.previous.generationStamp,
          parsed.previous.numBytes,
        )) {
          throw new IOException(`DataNode has not finalized previous HDFS block ${parsed.previous.blockId}`);
        }
      } else {
        for (let index = 0; index < erasureCodingPolicy.schema.dataUnits; index += 1) {
          const internalBlockId = getHdfsStripedInternalBlockId(parsed.previous.blockId, index, erasureCodingPolicy);
          const internalLength = getHdfsStripedInternalBlockLength(
            parsed.previous.numBytes,
            erasureCodingPolicy,
            index,
          );
          if (!await this.hasFinalizedBlockReplica(
            internalBlockId,
            parsed.previous.generationStamp,
            internalLength,
          )) {
            throw new IOException(`DataNode has not finalized previous HDFS internal block ${internalBlockId}`);
          }
        }
      }
    }
    const candidates = await this.getDataNodeCandidates();
    const replicaCount = erasureCodingPolicy === undefined
      ? entry.replication
      : erasureCodingPolicy.schema.dataUnits + erasureCodingPolicy.schema.parityUnits;
    const targetBlockSize = erasureCodingPolicy === undefined
      ? entry.blockSize
      : getHdfsStripedInternalBlockLength(
        entry.blockSize,
        erasureCodingPolicy,
        erasureCodingPolicy.schema.dataUnits,
      );
    const targets = this.selectBlockTargets(
      policy,
      replicaCount,
      targetBlockSize,
      candidates,
      [],
      true,
      new Map(),
      erasureCodingPolicy === undefined
        ? this.#replicatedBlockPlacementStrategy
        : this.#erasureCodingPlacementStrategy,
      getWriterDataNodeUuid(context.remoteAddress, candidates),
    );
    if ((erasureCodingPolicy === undefined && targets.length === 0)
      || (erasureCodingPolicy !== undefined && targets.length < erasureCodingPolicy.schema.dataUnits)) {
      throw new IOException(`No DataNode storage volumes are available for HDFS storage policy ${policy.name}`);
    }
    const allocated = await this.#namespace.addBlock(
      resolved.path,
      parsed.clientName,
      parsed.previous,
      user,
      parsed.fileId,
    );
    const indexes = erasureCodingPolicy === undefined ? undefined : targets.map((_, index) => index);
    const block = await this.encodeLocatedBlock(
      allocated.block, allocated.block.fileOffset, user.name, targets, indexes, HdfsBlockAccessMode.WRITE,
    );
    return new ProtobufWriter().writeMessage(1, block).toBuffer();
  }

  private async abandonBlock(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.block = decodeExtendedBlock(reader.readMessage(tag));
      else if (tag.fieldNumber === 2) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 3) values.clientName = reader.readString(tag);
      else if (tag.fieldNumber === 4) values.fileId = reader.readUInt64(tag);
      else reader.skipField(tag);
    }, {
      block: undefined as DecodedExtendedBlock | undefined,
      path: undefined as string | undefined,
      clientName: undefined as string | undefined,
      fileId: 0n,
    });
    if (parsed.block === undefined || parsed.path === undefined || parsed.clientName === undefined) {
      throw new IOException('AbandonBlockRequestProto is missing a required field');
    }
    if (parsed.block.blockPoolId !== this.#blockPoolId) {
      throw new IOException(`Block belongs to another HDFS block pool: ${parsed.block.blockPoolId}`);
    }
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const entry = (await this.#namespace.getEntryWithSymlinkResolution(resolved.path, user, false, true)).entry;
    const erasureCodingPolicy = entry?.erasureCodingPolicyId === undefined
      ? undefined
      : getHdfsErasureCodingPolicyById(entry.erasureCodingPolicyId, this.#namespace.getErasureCodingPolicies());
    if (entry?.erasureCodingPolicyId !== undefined && erasureCodingPolicy === undefined) {
      throw new IOException(`HDFS file has an unknown erasure coding policy ID: ${entry.erasureCodingPolicyId}`);
    }
    const abandoned = await this.#namespace.abandonBlock(
      resolved.path,
      parsed.clientName,
      parsed.block.blockId,
      parsed.block.generationStamp,
      user,
      parsed.fileId,
    );
    if (abandoned) {
      const totalUnits = erasureCodingPolicy === undefined
        ? 1
        : erasureCodingPolicy.schema.dataUnits + erasureCodingPolicy.schema.parityUnits;
      for (let index = 0; index < totalUnits; index += 1) {
        const blockId = erasureCodingPolicy === undefined
          ? parsed.block.blockId
          : getHdfsStripedInternalBlockId(parsed.block.blockId, index, erasureCodingPolicy);
        const numBytes = erasureCodingPolicy === undefined
          ? parsed.block.numBytes
          : getHdfsStripedInternalBlockLength(parsed.block.numBytes, erasureCodingPolicy, index);
        await this.invalidateBlockIfUnreferenced({
          blockId,
          generationStamp: parsed.block.generationStamp,
          numBytes,
          fileOffset: 0n,
          complete: false,
        });
      }
    }
    return Buffer.alloc(0);
  }

  private async fsync(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.clientName = reader.readString(tag);
      else if (tag.fieldNumber === 3) values.lastBlockLength = reader.readSInt64(tag);
      else if (tag.fieldNumber === 4) values.fileId = reader.readUInt64(tag);
      else reader.skipField(tag);
    }, {
      path: undefined as string | undefined,
      clientName: undefined as string | undefined,
      lastBlockLength: -1n,
      fileId: 0n,
    });
    if (parsed.path === undefined || parsed.clientName === undefined) {
      throw new IOException('FsyncRequestProto is missing src or client');
    }
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const lookup = await this.#namespace.getEntryWithSymlinkResolution(resolved.path, user, false, true);
    if (lookup.symlink !== undefined) throw unresolvedPathError(lookup.symlink);
    await this.#namespace.fsync(resolved.path, parsed.clientName, parsed.lastBlockLength, user, parsed.fileId);
    return Buffer.alloc(0);
  }

  private async complete(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.clientName = reader.readString(tag);
      else if (tag.fieldNumber === 3) values.block = decodeExtendedBlock(reader.readMessage(tag));
      else if (tag.fieldNumber === 4) values.fileId = reader.readUInt64(tag);
      else reader.skipField(tag);
    }, {
      path: undefined as string | undefined,
      clientName: undefined as string | undefined,
      block: undefined as DecodedExtendedBlock | undefined,
      fileId: 0n,
    });
    if (parsed.path === undefined || parsed.clientName === undefined) {
      throw new IOException('CompleteRequestProto is missing src or clientName');
    }
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const entry = (await this.#namespace.getEntryWithSymlinkResolution(resolved.path, user, false, true)).entry;
    if (entry === undefined || entry.directory) {
      throw new IOException(`HDFS regular file does not exist: ${parsed.path}`);
    }
    const erasureCodingPolicy = entry.erasureCodingPolicyId === undefined
      ? undefined
      : getHdfsErasureCodingPolicyById(entry.erasureCodingPolicyId, this.#namespace.getErasureCodingPolicies());
    if (entry.erasureCodingPolicyId !== undefined && erasureCodingPolicy === undefined) {
      throw new IOException(`HDFS file has an unknown erasure coding policy ID: ${entry.erasureCodingPolicyId}`);
    }
    if (parsed.block !== undefined) {
      if (parsed.block.blockPoolId !== this.#blockPoolId) {
        throw new IOException(`DataNode has not finalized HDFS block ${parsed.block.blockId} with the reported length`);
      }
      if (erasureCodingPolicy === undefined) {
        if (!await this.hasFinalizedBlockReplica(
          parsed.block.blockId,
          parsed.block.generationStamp,
          parsed.block.numBytes,
          parsed.block.blockPoolId,
        )) {
          throw new IOException(`DataNode has not finalized HDFS block ${parsed.block.blockId} with the reported length`);
        }
      } else {
        for (let index = 0; index < erasureCodingPolicy.schema.dataUnits; index += 1) {
          const internalBlockId = getHdfsStripedInternalBlockId(parsed.block.blockId, index, erasureCodingPolicy);
          const internalLength = getHdfsStripedInternalBlockLength(
            parsed.block.numBytes,
            erasureCodingPolicy,
            index,
          );
          if (!await this.hasFinalizedBlockReplica(
            internalBlockId,
            parsed.block.generationStamp,
            internalLength,
            parsed.block.blockPoolId,
          )) {
            throw new IOException(
              `DataNode has not finalized HDFS internal block ${internalBlockId} with the reported length`,
            );
          }
        }
      }
    }
    const result = await this.#namespace.complete(
      resolved.path,
      parsed.clientName,
      parsed.block,
      user,
      parsed.fileId,
    );
    return new ProtobufWriter().writeBool(1, result.result).toBuffer();
  }

  private async delete(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.recursive = reader.readBool(tag);
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, recursive: false });
    if (parsed.path === undefined) throw new IOException('DeleteRequestProto is missing src');
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const result = await this.#namespace.delete(resolved.path, parsed.recursive, user);
    for (const entry of result.removed) {
      for (const block of entry.blocks) {
        await this.invalidateBlockIfUnreferenced(block);
      }
    }
    return new ProtobufWriter().writeBool(1, result.result).toBuffer();
  }

  private async createSnapshot(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.snapshotRoot = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.snapshotName = reader.readString(tag);
      else reader.skipField(tag);
    }, { snapshotRoot: undefined as string | undefined, snapshotName: undefined as string | undefined });
    if (parsed.snapshotRoot === undefined) throw new IOException('CreateSnapshotRequestProto is missing snapshotRoot');
    const user = await this.getNamespaceUser(context);
    const snapshotPath = await this.#namespace.createSnapshot(parsed.snapshotRoot, parsed.snapshotName, user);
    return new ProtobufWriter().writeString(1, snapshotPath).toBuffer();
  }

  private async renameSnapshot(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.snapshotRoot = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.snapshotOldName = reader.readString(tag);
      else if (tag.fieldNumber === 3) values.snapshotNewName = reader.readString(tag);
      else reader.skipField(tag);
    }, {
      snapshotRoot: undefined as string | undefined,
      snapshotOldName: undefined as string | undefined,
      snapshotNewName: undefined as string | undefined,
    });
    if (parsed.snapshotRoot === undefined || parsed.snapshotOldName === undefined || parsed.snapshotNewName === undefined) {
      throw new IOException('RenameSnapshotRequestProto is missing a required field');
    }
    const user = await this.getNamespaceUser(context);
    await this.#namespace.renameSnapshot(parsed.snapshotRoot, parsed.snapshotOldName, parsed.snapshotNewName, user);
    return Buffer.alloc(0);
  }

  private async allowSnapshot(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const snapshotRoot = readSnapshotRoot(request, 'AllowSnapshotRequestProto');
    const user = await this.getNamespaceUser(context);
    await this.#namespace.allowSnapshot(snapshotRoot, user);
    return Buffer.alloc(0);
  }

  private async disallowSnapshot(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const snapshotRoot = readSnapshotRoot(request, 'DisallowSnapshotRequestProto');
    const user = await this.getNamespaceUser(context);
    await this.#namespace.disallowSnapshot(snapshotRoot, user);
    return Buffer.alloc(0);
  }

  private async getSnapshottableDirListing(context: HadoopRpcCallContext): Promise<Buffer> {
    const user = await this.getNamespaceUser(context);
    const directories = await this.#namespace.getSnapshottableDirectories(user);
    const listing = new ProtobufWriter();
    for (const directory of directories) listing.writeMessage(1, encodeSnapshottableDirectoryStatus(directory));
    return new ProtobufWriter().writeMessage(1, listing.toBuffer()).toBuffer();
  }

  private async getSnapshotListing(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const snapshotRoot = readSnapshotRoot(request, 'GetSnapshotListingRequestProto');
    const user = await this.getNamespaceUser(context);
    const snapshots = await this.#namespace.getSnapshotListing(snapshotRoot, user);
    const listing = new ProtobufWriter();
    for (const snapshot of snapshots) listing.writeMessage(1, encodeSnapshotStatus(snapshot));
    return new ProtobufWriter().writeMessage(1, listing.toBuffer()).toBuffer();
  }

  private async getSnapshotDiffReport(
    request: Buffer, context: HadoopRpcCallContext, listing: boolean,
  ): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.root = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.from = reader.readString(tag);
      else if (tag.fieldNumber === 3) values.to = reader.readString(tag);
      else if (tag.fieldNumber === 4 && listing) values.cursor = decodeSnapshotDiffCursor(reader.readBytes(tag));
      else reader.skipField(tag);
    }, {
      root: undefined as string | undefined, from: undefined as string | undefined, to: undefined as string | undefined,
      cursor: { startPath: Buffer.alloc(0), index: -1 } as HdfsSnapshotDiffCursor,
    });
    if (parsed.root === undefined || parsed.from === undefined || parsed.to === undefined) {
      throw new IOException('Snapshot diff request is missing its paths');
    }
    const user = await this.getNamespaceUser(context);
    const result = listing
      ? encodeSnapshotDiffListing(await this.#namespace.getSnapshotDiffReportListing(
        parsed.root, parsed.from, parsed.to, parsed.cursor, user,
      ))
      : encodeSnapshotDiffReport(await this.#namespace.getSnapshotDiffReport(parsed.root, parsed.from, parsed.to, user));
    return new ProtobufWriter().writeBytes(1, result).toBuffer();
  }

  private async deleteSnapshot(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.snapshotRoot = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.snapshotName = reader.readString(tag);
      else reader.skipField(tag);
    }, { snapshotRoot: undefined as string | undefined, snapshotName: undefined as string | undefined });
    if (parsed.snapshotRoot === undefined || parsed.snapshotName === undefined) {
      throw new IOException('DeleteSnapshotRequestProto is missing snapshotRoot or snapshotName');
    }
    const user = await this.getNamespaceUser(context);
    const removedBlocks = await this.#namespace.deleteSnapshot(parsed.snapshotRoot, parsed.snapshotName, user);
    for (const block of removedBlocks) await this.invalidateBlockIfUnreferenced(block);
    return Buffer.alloc(0);
  }

  private async rename(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.source = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.destination = reader.readString(tag);
      else reader.skipField(tag);
    }, { source: undefined as string | undefined, destination: undefined as string | undefined });
    if (parsed.source === undefined || parsed.destination === undefined) {
      throw new IOException('RenameRequestProto is missing src or dst');
    }
    const user = await this.getNamespaceUser(context);
    const source = resolveRawNamespacePath(parsed.source, user);
    const destination = resolveRawNamespacePath(parsed.destination, user);
    const result = await this.#namespace.rename(source.path, destination.path, user);
    return new ProtobufWriter().writeBool(1, result).toBuffer();
  }

  private async rename2(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.source = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.destination = reader.readString(tag);
      else if (tag.fieldNumber === 3) values.overwriteDestination = reader.readBool(tag);
      else if (tag.fieldNumber === 4) values.moveToTrash = reader.readBool(tag);
      else reader.skipField(tag);
    }, {
      source: undefined as string | undefined,
      destination: undefined as string | undefined,
      overwriteDestination: undefined as boolean | undefined,
      moveToTrash: false,
    });
    if (parsed.source === undefined || parsed.destination === undefined || parsed.overwriteDestination === undefined) {
      throw new IOException('Rename2RequestProto is missing src, dst, or overwriteDest');
    }
    const user = await this.getNamespaceUser(context);
    const source = resolveRawNamespacePath(parsed.source, user);
    const destination = resolveRawNamespacePath(parsed.destination, user);
    const removedBlocks = await this.#namespace.renameWithOptions(
      source.path,
      destination.path,
      user,
      parsed.overwriteDestination,
      parsed.moveToTrash,
    );
    for (const block of removedBlocks) await this.invalidateBlockIfUnreferenced(block);
    return Buffer.alloc(0);
  }

  private async concat(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.target = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.sources.push(reader.readString(tag));
      else reader.skipField(tag);
    }, { target: undefined as string | undefined, sources: [] as string[] });
    if (parsed.target === undefined || parsed.sources.length === 0) {
      throw new IOException('ConcatRequestProto is missing trg or srcs');
    }
    if ([parsed.target, ...parsed.sources].some((path) => /^\/\.reserved\/(?:raw|\.inodes)/.test(new Path(path).toUri().path))) {
      throw new IOException('HDFS concat does not support reserved paths');
    }
    const user = await this.getNamespaceUser(context);
    const target = resolveRawNamespacePath(parsed.target, user);
    const sources = parsed.sources.map((path) => resolveRawNamespacePath(path, user).path);
    await this.#namespace.concat(target.path, sources, user);
    return Buffer.alloc(0);
  }

  private async truncate(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.newLength = reader.readUInt64(tag);
      else if (tag.fieldNumber === 3) values.clientName = reader.readString(tag);
      else reader.skipField(tag);
    }, {
      path: undefined as string | undefined,
      newLength: undefined as bigint | undefined,
      clientName: undefined as string | undefined,
    });
    if (parsed.path === undefined || parsed.newLength === undefined || parsed.clientName === undefined) {
      throw new IOException('TruncateRequestProto is missing src, newLength, or clientName');
    }
    if (parsed.newLength > 0x7fff_ffff_ffff_ffffn) {
      throw new IOException(`HDFS truncate length exceeds the signed file length range: ${parsed.newLength}`);
    }
    const user = await this.getNamespaceUser(context);
    const resolved = resolveRawNamespacePath(parsed.path, user);
    const lookup = await this.#namespace.getEntryWithSymlinkResolution(resolved.path, user, false, true);
    if (lookup.symlink !== undefined) throw unresolvedPathError(lookup.symlink);
    if (lookup.entry === undefined) throw new FileNotFoundException(`File does not exist: ${parsed.path}`);
    const result = await this.#namespace.truncate(
      lookup.entry.path,
      parsed.newLength,
      parsed.clientName,
      context.remoteAddress ?? '',
      user,
    );
    for (const block of result.removedBlocks) await this.invalidateBlockIfUnreferenced(block);
    if (!result.result && result.entry.truncateRecovery !== undefined) {
      void this.startBlockRecovery(result.entry.path, result.entry).catch(() => undefined);
    }
    return new ProtobufWriter().writeBool(1, result.result).toBuffer();
  }

  private async addCacheDirective(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const { info, force } = decodeHdfsCacheDirectiveRequest(request);
    const user = await this.getNamespaceUser(context);
    return this.#rpcRetryCache.execute(context, 'addCacheDirective', async (rpc) => {
      const id = await this.#namespace.addCacheDirective(info, user, force, rpc);
      return new ProtobufWriter().writeInt64(1, id).toBuffer();
    });
  }

  private async modifyCacheDirective(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const { info, force } = decodeHdfsCacheDirectiveRequest(request);
    const user = await this.getNamespaceUser(context);
    return this.#rpcRetryCache.execute(context, 'modifyCacheDirective', async (rpc) => {
      await this.#namespace.modifyCacheDirective(info, user, force, rpc);
      return Buffer.alloc(0);
    });
  }

  private async removeCacheDirective(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    let id: bigint | undefined;
    readFields(request, (reader, field) => {
      if (field.fieldNumber === 1) id = reader.readInt64(field);
      else reader.skipField(field);
    }, {});
    if (id === undefined) throw new IOException('RemoveCacheDirectiveRequestProto is missing id');
    const directiveId = id;
    const user = await this.getNamespaceUser(context);
    return this.#rpcRetryCache.execute(context, 'removeCacheDirective', async (rpc) => {
      await this.#namespace.removeCacheDirective(directiveId, user, rpc);
      return Buffer.alloc(0);
    });
  }

  private async listCacheDirectives(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const { previous, filter } = decodeHdfsCacheDirectiveListRequest(request);
    await this.forgetExpiredCacheReports();
    return encodeHdfsCacheDirectivePage(await this.#namespace.listCacheDirectives(previous, filter, await this.getNamespaceUser(context)));
  }

  private async addCachePool(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const info = decodeHdfsCachePoolRequest(request);
    const user = await this.getNamespaceUser(context);
    return this.#rpcRetryCache.execute(context, 'addCachePool', async (rpc) => {
      await this.#namespace.addCachePool(info, user, rpc);
      return Buffer.alloc(0);
    });
  }

  private async modifyCachePool(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const info = decodeHdfsCachePoolRequest(request);
    const user = await this.getNamespaceUser(context);
    return this.#rpcRetryCache.execute(context, 'modifyCachePool', async (rpc) => {
      await this.#namespace.modifyCachePool(info, user, rpc);
      return Buffer.alloc(0);
    });
  }

  private async removeCachePool(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const poolName = readRequiredString(request, 1, 'RemoveCachePoolRequestProto');
    const user = await this.getNamespaceUser(context);
    return this.#rpcRetryCache.execute(context, 'removeCachePool', async (rpc) => {
      await this.#namespace.removeCachePool(poolName, user, rpc);
      return Buffer.alloc(0);
    });
  }

  private async listCachePools(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const previous = readRequiredString(request, 1, 'ListCachePoolsRequestProto');
    await this.forgetExpiredCacheReports();
    return encodeHdfsCachePoolPage(await this.#namespace.listCachePools(previous, await this.getNamespaceUser(context)));
  }

  private async setPermission(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.permission = decodePermission(reader.readMessage(tag));
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, permission: undefined as number | undefined });
    if (parsed.path === undefined || parsed.permission === undefined) {
      throw new IOException('SetPermissionRequestProto is missing src or permission');
    }
    const user = await this.getNamespaceUser(context);
    await this.#namespace.setPermission(parsed.path, parsed.permission, user);
    return Buffer.alloc(0);
  }

  private async modifyAclEntries(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readAclSpecRequest(request, 'ModifyAclEntriesRequestProto');
    await this.#namespace.modifyAclEntries(parsed.path, parsed.entries, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async removeAclEntries(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readAclSpecRequest(request, 'RemoveAclEntriesRequestProto');
    await this.#namespace.removeAclEntries(parsed.path, parsed.entries, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async removeDefaultAcl(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'RemoveDefaultAclRequestProto.src');
    await this.#namespace.removeDefaultAcl(path, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async removeAcl(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'RemoveAclRequestProto.src');
    await this.#namespace.removeAcl(path, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async setAcl(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readAclSpecRequest(request, 'SetAclRequestProto');
    await this.#namespace.setAcl(parsed.path, parsed.entries, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async getAclStatus(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'GetAclStatusRequestProto.src');
    const status = await this.#namespace.getAclStatus(path, await this.getNamespaceUser(context));
    return new ProtobufWriter().writeMessage(1, encodeAclStatusProto(status)).toBuffer();
  }

  private async setXAttr(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.xAttr = decodeXAttrProtoReader(reader.readMessage(tag));
      else if (tag.fieldNumber === 3) values.flagMask = reader.readUInt32(tag);
      else reader.skipField(tag);
    }, {
      path: undefined as string | undefined,
      xAttr: undefined as ReturnType<typeof decodeXAttrProtoReader> | undefined,
      flagMask: undefined as number | undefined,
    });
    if (parsed.path === undefined || parsed.xAttr === undefined) {
      throw new IOException('SetXAttrRequestProto is missing src or xAttr');
    }
    const flagMask = parsed.flagMask ?? 0;
    if (flagMask === 0 || (flagMask & ~3) !== 0) {
      throw new IOException(`SetXAttrRequestProto contains an invalid flag mask: ${flagMask}`);
    }
    const flags = [
      ...(flagMask & XAttrSetFlag.CREATE ? [XAttrSetFlag.CREATE] : []),
      ...(flagMask & XAttrSetFlag.REPLACE ? [XAttrSetFlag.REPLACE] : []),
    ];
    await this.#namespace.setXAttr(parsed.path, parsed.xAttr, flags, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async getXAttrs(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.names.push(decodeXAttrProtoReader(reader.readMessage(tag)));
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, names: [] as XAttrName[] });
    if (parsed.path === undefined) throw new IOException('GetXAttrsRequestProto is missing src');
    const values = await this.#namespace.getXAttrs(
      parsed.path,
      parsed.names,
      await this.getNamespaceUser(context),
    );
    const response = new ProtobufWriter();
    for (const value of values) response.writeMessage(1, encodeXAttrProto(value));
    return response.toBuffer();
  }

  private async listXAttrs(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'ListXAttrsRequestProto.src');
    const names = await this.#namespace.listXAttrs(path, await this.getNamespaceUser(context));
    const response = new ProtobufWriter();
    for (const name of names) response.writeMessage(1, encodeXAttrProto(name));
    return response.toBuffer();
  }

  private async removeXAttr(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.name = decodeXAttrProtoReader(reader.readMessage(tag));
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, name: undefined as XAttrName | undefined });
    if (parsed.path === undefined || parsed.name === undefined) {
      throw new IOException('RemoveXAttrRequestProto is missing src or xAttr');
    }
    await this.#namespace.removeXAttr(parsed.path, parsed.name, await this.getNamespaceUser(context));
    return Buffer.alloc(0);
  }

  private async setReplication(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.replication = reader.readUInt32(tag);
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, replication: undefined as number | undefined });
    if (parsed.path === undefined || parsed.replication === undefined) {
      throw new IOException('SetReplicationRequestProto is missing src or replication');
    }
    const user = await this.getNamespaceUser(context);
    const result = await this.#namespace.setReplication(
      parsed.path,
      (parsed.replication << 16) >> 16,
      user,
      this.#configuration.getInt('dfs.namenode.replication.min', 1),
      this.#configuration.getInt('dfs.replication.max', 512),
    );
    if (result.symlink !== undefined) throw unresolvedPathError(result.symlink);
    return new ProtobufWriter().writeBool(1, result.result).toBuffer();
  }

  private async setOwner(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.owner = reader.readString(tag);
      else if (tag.fieldNumber === 3) values.group = reader.readString(tag);
      else reader.skipField(tag);
    }, {
      path: undefined as string | undefined,
      owner: undefined as string | undefined,
      group: undefined as string | undefined,
    });
    if (parsed.path === undefined) throw new IOException('SetOwnerRequestProto is missing src');
    const user = await this.getNamespaceUser(context);
    await this.#namespace.setOwner(parsed.path, parsed.owner, parsed.group, user);
    return Buffer.alloc(0);
  }

  private async setTimes(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.modificationTime = reader.readInt64(tag);
      else if (tag.fieldNumber === 3) values.accessTime = reader.readInt64(tag);
      else reader.skipField(tag);
    }, {
      path: undefined as string | undefined,
      modificationTime: undefined as bigint | undefined,
      accessTime: undefined as bigint | undefined,
    });
    if (parsed.path === undefined || parsed.modificationTime === undefined || parsed.accessTime === undefined) {
      throw new IOException('SetTimesRequestProto is missing src, mtime, or atime');
    }
    const user = await this.getNamespaceUser(context);
    await this.#namespace.setTimes(
      parsed.path,
      parsed.modificationTime,
      parsed.accessTime,
      user,
    );
    return Buffer.alloc(0);
  }

  private async encodeLocatedBlock(
    block: HdfsNamespaceBlock,
    fileOffset: bigint,
    userName: string | undefined,
    selectedTargets?: readonly DataNodeCandidate[],
    stripedBlockIndexes?: readonly number[],
    mode = HdfsBlockAccessMode.READ,
  ): Promise<Buffer> {
    this.refreshBlockKeys();
    const blockPoolId = this.#blockPoolId;
    const candidates = await this.getDataNodeCandidates();
    let locations = selectedTargets ?? await this.getBlockReplicaTargets(block, candidates);
    let corrupt = false;
    if (selectedTargets === undefined && locations.length === 0) {
      const replicas = this.#corruptReplicas.get(block.blockId);
      if (replicas !== undefined) {
        locations = candidates.filter((candidate) => {
          const replica = replicas.get(candidate.info.datanodeUuid);
          return replica?.block.generationStamp === block.generationStamp && replica.storageUuid === candidate.storageUuid;
        });
        corrupt = locations.length > 0;
      }
    }
    const located = new ProtobufWriter()
      .writeMessage(1, new ProtobufWriter()
        .writeString(1, blockPoolId)
        .writeUInt64(2, block.blockId)
        .writeUInt64(3, block.generationStamp)
        .writeUInt64(4, block.numBytes))
      .writeUInt64(2, fileOffset);
    for (const location of locations) located.writeMessage(3, encodeDatanodeInfo(location.info));
    located.writeBool(4, corrupt);
    if (!corrupt && mode === HdfsBlockAccessMode.READ) {
      const cached = locations.map((location, index) => {
        const blockId = stripedBlockIndexes === undefined ? block.blockId : block.blockId + BigInt(stripedBlockIndexes[index]!);
        return this.#cacheReports.get(location.info.datanodeUuid)?.has(blockId) === true;
      });
      if (cached.some(Boolean)) located.writeBytes(6, Buffer.from(cached.map((value) => value ? 1 : 0)));
    }
    const storageTypes = locations.map((location) => location.storageType);
    const storageIds = locations.map((location) => location.storageUuid);
    const encodeToken = (blockId: bigint): Buffer => userName === undefined
      ? encodeEmptyBlockToken()
      : encodeBlockToken(this.#blockTokens.issueToken(blockId, mode, userName, storageTypes, storageIds));
    located.writeMessage(5, encodeToken(block.blockId));
    if (stripedBlockIndexes !== undefined) located.writeBytes(9, Buffer.from(stripedBlockIndexes));
    for (const location of locations) {
      located.writeEnum(7, location.storageType);
      located.writeString(8, location.storageUuid);
    }
    if (stripedBlockIndexes !== undefined) {
      for (const index of stripedBlockIndexes) located.writeMessage(10, encodeToken(block.blockId + BigInt(index)));
    }
    return located.toBuffer();
  }

  private async getDataNodeCandidates(): Promise<DataNodeCandidate[]> {
    const candidates = new Map<string, DataNodeCandidate>();
    for (const dataNode of this.getDataNodeStatuses()) {
      if (!dataNode.live || !hasDataNodeBlockReports(dataNode)) continue;
      for (const storage of dataNode.storageReports) {
        if (storage.failed === true) continue;
        candidates.set(storageCandidateKey(dataNode.datanodeUuid, storage.storageUuid), {
          info: dataNode,
          storageUuid: storage.storageUuid,
          storageType: storage.storageType,
          writable: storage.storageState !== HdfsDataNodeStorageState.READ_ONLY_SHARED,
          remaining: storage.remaining,
          dfsUsedPercent: getDataNodeDfsUsedPercent(dataNode.storageReports),
          networkLocation: '/default-rack',
          rackLocation: '/default-rack',
          nodeGroupLocation: '/default-rack',
        });
      }
    }
    for (const dataNode of this.#dataNodes) {
      const info = this.withConfiguredUpgradeDomain(dataNode.getInfo());
      const storageReports = await dataNode.getStorageReports();
      const dfsUsedPercent = getDataNodeDfsUsedPercent(storageReports);
      for (const storage of storageReports) {
        candidates.set(storageCandidateKey(info.datanodeUuid, storage.storageUuid), {
          info,
          storageUuid: storage.storageUuid,
          storageType: storage.storageType,
          writable: storage.storageState !== HdfsDataNodeStorageState.READ_ONLY_SHARED && storage.failed !== true,
          remaining: storage.remaining,
          dfsUsedPercent,
          networkLocation: '/default-rack',
          rackLocation: '/default-rack',
          nodeGroupLocation: '/default-rack',
        });
      }
    }
    const values = [...candidates.values()];
    const networkLocations = await this.#rackResolver.resolve(values.map((candidate) => candidate.info));
    return values.map((candidate) => {
      const networkLocation = networkLocations.get(candidate.info.datanodeUuid) ?? '/default-rack';
      const topology = this.#nodeGroupAware
        ? getNodeGroupTopologyLocations(networkLocation)
        : { networkLocation, rackLocation: networkLocation, nodeGroupLocation: networkLocation };
      return {
        ...candidate,
        info: { ...candidate.info, networkLocation: topology.networkLocation },
        ...topology,
      };
    });
  }

  private selectBlockTargets(
    policy: HdfsBlockStoragePolicy,
    replication: number,
    blockSize: bigint,
    candidates: readonly DataNodeCandidate[],
    chosenTargets: readonly DataNodeCandidate[] = [],
    isNewBlock = true,
    reservedBytesByStorage: ReadonlyMap<string, bigint> = new Map(),
    placementStrategy: HdfsBlockPlacementStrategy = 'default',
    writerDataNodeUuid?: string,
    excludedDataNodes: ReadonlySet<string> = new Set(),
  ): DataNodeCandidate[] {
    const targets = [...chosenTargets];
    const usedDataNodes = new Set(targets.map((target) => target.info.datanodeUuid));
    const unavailable = new Set<HdfsStorageType>();
    while (true) {
      const missingTypes = chooseHdfsStorageTypes(
        policy,
        replication,
        targets.map((target) => target.storageType),
        unavailable,
        isNewBlock,
      );
      const requestedType = missingTypes[0];
      if (requestedType === undefined) break;
      const matchingCandidates = candidates.filter((candidate) => (
        candidate.writable && candidate.storageType === requestedType
        && !usedDataNodes.has(candidate.info.datanodeUuid)
        && !excludedDataNodes.has(candidate.info.datanodeUuid)
        && candidate.remaining >= blockSize + (reservedBytesByStorage.get(storageCandidateKey(
          candidate.info.datanodeUuid,
          candidate.storageUuid,
        )) ?? 0n)
      ));
      const existingUpgradeDomains = placementStrategy === 'upgrade-domain'
        && targets.length > 0
        && targets.length < this.#upgradeDomainFactor
        ? new Set(targets.map((target) => this.getUpgradeDomainForPlacement(target.info)))
        : undefined;
      const existingNodeGroups = placementStrategy === 'node-group' && targets.length > 0
        ? new Set(targets.map((target) => target.nodeGroupLocation))
        : undefined;
      const placementCandidates = matchingCandidates.filter((candidate) => (
        (existingUpgradeDomains === undefined
          || !existingUpgradeDomains.has(this.getUpgradeDomainForPlacement(candidate.info)))
        && (existingNodeGroups === undefined || !existingNodeGroups.has(candidate.nodeGroupLocation))
      ));
      const writerCandidate = isNewBlock && targets.length === 0 && writerDataNodeUuid !== undefined
        ? candidates.find((candidate) => candidate.info.datanodeUuid === writerDataNodeUuid)
        : undefined;
      const localWriterCandidates = this.#preferLocalWriterNode && writerCandidate !== undefined
        ? placementCandidates.filter((candidate) => candidate.info.datanodeUuid === writerDataNodeUuid)
        : [];
      const localNodeGroupCandidates = placementStrategy === 'node-group' && writerCandidate !== undefined
        ? placementCandidates.filter((candidate) => (
          candidate.nodeGroupLocation === writerCandidate.nodeGroupLocation
          && candidate.info.datanodeUuid !== writerDataNodeUuid
        ))
        : [];
      const localRackCandidates = writerCandidate === undefined
        ? []
        : placementCandidates.filter((candidate) => (
          candidate.rackLocation === writerCandidate.rackLocation
          && candidate.info.datanodeUuid !== writerDataNodeUuid
        ));
      const localWriterTarget = chooseRandomDataNodeCandidate(localWriterCandidates);
      const localNodeGroupTarget = this.choosePolicyDataNodeCandidate(localNodeGroupCandidates, placementStrategy);
      const localRackTarget = this.choosePolicyDataNodeCandidate(localRackCandidates, placementStrategy);
      const availableSpaceOptions = isAvailableSpacePlacementStrategy(placementStrategy)
        ? this.getAvailableSpacePlacementOptions(placementStrategy)
        : undefined;
      const localTarget = placementStrategy === 'node-group'
        ? localWriterTarget ?? localNodeGroupTarget ?? localRackTarget
        : localWriterTarget !== undefined
        && localRackTarget !== undefined
        && availableSpaceOptions?.balanceLocalNode === true
        ? this.chooseAvailableSpaceCandidate(localWriterTarget, localRackTarget, availableSpaceOptions, true)
        : localWriterTarget ?? localRackTarget;
      const target = localTarget
        ?? this.chooseRackAwareTarget(
          placementCandidates,
          candidates,
          targets,
          replication,
          isNewBlock,
          placementStrategy,
          writerDataNodeUuid,
        );
      if (target === undefined) {
        unavailable.add(requestedType);
        continue;
      }
      targets.push(target);
      usedDataNodes.add(target.info.datanodeUuid);
    }
    return targets.slice(chosenTargets.length);
  }

  private getBlockPlacementDeficit(
    replicas: readonly DataNodeCandidate[],
    replication: number,
    candidates: readonly DataNodeCandidate[],
    strategy: HdfsBlockPlacementStrategy,
  ): number {
    const replicaRacks = new Set(replicas.map((replica) => replica.rackLocation));
    const availableRacks = new Set(candidates.map((candidate) => candidate.rackLocation));
    const requiredRacks = isRackFaultTolerantPlacementStrategy(strategy)
      ? replication
      : Math.min(2, replication);
    const rackDeficit = replicaRacks.size >= availableRacks.size
      ? 0
      : Math.max(0, requiredRacks - replicaRacks.size);

    let failureDomainDeficit = 0;
    if (strategy === 'node-group') {
      const nodeGroups = new Set(replicas.map((replica) => replica.nodeGroupLocation));
      failureDomainDeficit = Math.max(0, replication - nodeGroups.size);
    } else if (strategy === 'upgrade-domain') {
      const upgradeDomains = new Set(replicas.map((replica) => (
        this.getUpgradeDomainForPlacement(replica.info)
      )));
      const requiredUpgradeDomains = Math.min(replication, this.#upgradeDomainFactor);
      failureDomainDeficit = Math.max(0, requiredUpgradeDomains - upgradeDomains.size);
    }

    return Math.max(rackDeficit, failureDomainDeficit);
  }

  private findPlacementRepairTarget(
    policy: HdfsBlockStoragePolicy,
    replication: number,
    blockSize: bigint,
    replicas: readonly DataNodeCandidate[],
    candidates: readonly DataNodeCandidate[],
    sourceDatanodeUuid: string,
    reservedBytesByStorage: ReadonlyMap<string, bigint>,
    strategy: HdfsBlockPlacementStrategy,
    excludedDataNodes: ReadonlySet<string> = new Set(),
  ): DataNodeCandidate | undefined {
    const currentDeficit = this.getBlockPlacementDeficit(replicas, replication, candidates, strategy);
    if (currentDeficit === 0 || !replicas.some((replica) => (
      replica.info.datanodeUuid === sourceDatanodeUuid
    ))) return undefined;

    let bestTarget: DataNodeCandidate | undefined;
    let bestDeficit = currentDeficit;
    for (const replicaToReplace of replicas) {
      if (replicaToReplace.info.datanodeUuid === sourceDatanodeUuid) continue;
      const retainedReplicas = replicas.filter((replica) => (
        replica.info.datanodeUuid !== replicaToReplace.info.datanodeUuid
      ));
      const replacementTarget = this.selectBlockTargets(
        policy,
        replication,
        blockSize,
        candidates,
        retainedReplicas,
        false,
        reservedBytesByStorage,
        strategy,
        undefined,
        new Set([...excludedDataNodes, replicaToReplace.info.datanodeUuid]),
      )[0];
      if (replacementTarget === undefined) continue;
      const placementDeficit = this.getBlockPlacementDeficit(
        [...retainedReplicas, replacementTarget],
        replication,
        candidates,
        strategy,
      );
      if (placementDeficit < bestDeficit) {
        bestTarget = replacementTarget;
        bestDeficit = placementDeficit;
      }
    }
    return bestTarget;
  }

  private chooseRackAwareTarget(
    matchingCandidates: readonly DataNodeCandidate[],
    candidates: readonly DataNodeCandidate[],
    chosenTargets: readonly DataNodeCandidate[],
    replication: number,
    isNewBlock: boolean,
    strategy: HdfsBlockPlacementStrategy,
    writerDataNodeUuid?: string,
  ): DataNodeCandidate | undefined {
    if (matchingCandidates.length === 0) return undefined;
    const dataNodes = new Map<string, DataNodeCandidate>();
    for (const candidate of candidates) {
      if (!dataNodes.has(candidate.info.datanodeUuid)) dataNodes.set(candidate.info.datanodeUuid, candidate);
    }
    for (const target of chosenTargets) {
      if (!dataNodes.has(target.info.datanodeUuid)) dataNodes.set(target.info.datanodeUuid, target);
    }
    const rackNames = new Set([...dataNodes.values()].map((candidate) => candidate.rackLocation));
    const totalReplicaCount = Math.min(replication, dataNodes.size);
    if (totalReplicaCount <= 1 || rackNames.size <= 1) {
      return this.choosePolicyDataNodeCandidate(matchingCandidates, strategy);
    }

    const rackCounts = new Map<string, number>();
    const countedDataNodes = new Set<string>();
    const chosenRacks = new Set<string>();
    for (const target of chosenTargets) {
      if (countedDataNodes.has(target.info.datanodeUuid)) continue;
      countedDataNodes.add(target.info.datanodeUuid);
      rackCounts.set(target.rackLocation, (rackCounts.get(target.rackLocation) ?? 0) + 1);
      chosenRacks.add(target.rackLocation);
    }

    const defaultMaxNodesPerRack = Math.min(
      totalReplicaCount,
      rackNames.size <= 1
        ? totalReplicaCount
        : Math.max(1, (() => {
          const maximum = Math.floor((totalReplicaCount - 1) / rackNames.size) + 2;
          return maximum === totalReplicaCount ? maximum - 1 : maximum;
        })()),
    );
    const rackFaultTolerant = isRackFaultTolerantPlacementStrategy(strategy);
    const maximumNodesPerRack = rackFaultTolerant
      ? Math.min(totalReplicaCount, Math.ceil(totalReplicaCount / rackNames.size))
      : defaultMaxNodesPerRack;

    if (strategy === 'node-group') {
      const eligible = matchingCandidates.filter((candidate) => (
        (rackCounts.get(candidate.rackLocation) ?? 0) < maximumNodesPerRack
      ));
      const chooseOnRack = (rackLocation: string): DataNodeCandidate | undefined => (
        this.choosePolicyDataNodeCandidate(
          eligible.filter((candidate) => candidate.rackLocation === rackLocation),
          strategy,
        )
      );
      const chooseAcrossCluster = (): DataNodeCandidate | undefined => (
        this.choosePolicyDataNodeCandidate(eligible, strategy)
      );

      if (chosenTargets.length === 1) {
        const firstReplica = chosenTargets[0]!;
        const remoteRack = eligible.filter((candidate) => (
          candidate.rackLocation !== firstReplica.rackLocation
        ));
        return this.choosePolicyDataNodeCandidate(remoteRack, strategy)
          ?? chooseOnRack(firstReplica.rackLocation);
      }

      if (chosenTargets.length === 2) {
        const firstReplica = chosenTargets[0]!;
        const secondReplica = chosenTargets[1]!;

        if (firstReplica.rackLocation === secondReplica.rackLocation) {
          const remoteRack = eligible.filter((candidate) => (
            candidate.rackLocation !== firstReplica.rackLocation
          ));
          return this.choosePolicyDataNodeCandidate(remoteRack, strategy)
            ?? chooseOnRack(firstReplica.rackLocation);
        }

        if (isNewBlock) {
          return chooseOnRack(secondReplica.rackLocation)
            ?? chooseOnRack(firstReplica.rackLocation)
            ?? chooseAcrossCluster();
        }
      }

      if (chosenTargets.length === 2 && !isNewBlock && writerDataNodeUuid !== undefined) {
        const writer = candidates.find((candidate) => candidate.info.datanodeUuid === writerDataNodeUuid);
        if (writer !== undefined) {
          const nextReplica = chosenTargets.find((target) => (
            target.info.datanodeUuid !== writerDataNodeUuid
          )) ?? chosenTargets[0]!;
          return chooseOnRack(writer.rackLocation)
            ?? chooseOnRack(nextReplica.rackLocation)
            ?? chooseAcrossCluster();
        }
      }

      return chooseAcrossCluster();
    }

    const requiredRackCount = rackFaultTolerant
      ? Math.min(totalReplicaCount, rackNames.size)
      : Math.min(2, totalReplicaCount);
    const defaultReplicaOrdering = strategy === 'default'
      || strategy === 'available-space'
      || strategy === 'upgrade-domain';
    const preferredRack = defaultReplicaOrdering && isNewBlock && replication >= 3 && chosenTargets.length === 2
      ? chosenTargets[1]!.rackLocation
      : undefined;

    for (let rackLimit = maximumNodesPerRack; rackLimit <= totalReplicaCount; rackLimit += 1) {
      let eligible = matchingCandidates.filter((candidate) => (
        (rackCounts.get(candidate.rackLocation) ?? 0) < rackLimit
      ));
      if (eligible.length === 0) continue;
      if (preferredRack !== undefined) {
        const preferred = eligible.filter((candidate) => candidate.rackLocation === preferredRack);
        if (preferred.length > 0) return this.choosePolicyDataNodeCandidate(preferred, strategy);
      }
      if (chosenRacks.size < requiredRackCount) {
        const unrepresented = eligible.filter((candidate) => !chosenRacks.has(candidate.rackLocation));
        if (unrepresented.length > 0) eligible = unrepresented;
      }
      const minimumRackCount = Math.min(...eligible.map((candidate) => (
        rackCounts.get(candidate.rackLocation) ?? 0
      )));
      return this.choosePolicyDataNodeCandidate(eligible.filter((candidate) => (
        (rackCounts.get(candidate.rackLocation) ?? 0) === minimumRackCount
      )), strategy);
    }
    return undefined;
  }

  private choosePolicyDataNodeCandidate(
    candidates: readonly DataNodeCandidate[],
    strategy: HdfsBlockPlacementStrategy,
  ): DataNodeCandidate | undefined {
    if (!isAvailableSpacePlacementStrategy(strategy)) return chooseRandomDataNodeCandidate(candidates);
    const first = chooseRandomDataNodeCandidate(candidates);
    const second = chooseRandomDataNodeCandidate(candidates);
    if (first === undefined || second === undefined) return first ?? second;
    return this.chooseAvailableSpaceCandidate(first, second, this.getAvailableSpacePlacementOptions(strategy));
  }

  private chooseAvailableSpaceCandidate(
    first: DataNodeCandidate,
    second: DataNodeCandidate,
    options: HdfsAvailableSpacePlacementOptions,
    isBalanceLocal = false,
  ): DataNodeCandidate {
    const usedPercentDifference = Math.abs(first.dfsUsedPercent - second.dfsUsedPercent);
    const belowToleranceLimit = options.balancedSpaceToleranceLimit === undefined
      || Math.max(first.dfsUsedPercent, second.dfsUsedPercent) < options.balancedSpaceToleranceLimit;
    if (first.info.datanodeUuid === second.info.datanodeUuid
      || (belowToleranceLimit && usedPercentDifference < options.balancedSpaceTolerance)
      || (isBalanceLocal && first.dfsUsedPercent < 50)) {
      return first;
    }
    const lessUsed = first.dfsUsedPercent < second.dfsUsedPercent ? first : second;
    const moreUsed = lessUsed === first ? second : first;
    return randomInt(100) < options.balancedPreference ? lessUsed : moreUsed;
  }

  private getAvailableSpacePlacementOptions(
    strategy: HdfsBlockPlacementStrategy,
  ): HdfsAvailableSpacePlacementOptions {
    if (strategy === 'available-space-rack-fault-tolerant') {
      const balancedPreference = this.#configuration.getFloat(
        'dfs.namenode.available-space-rack-fault-tolerant-block-placement-policy.balanced-space-preference-fraction',
        0.6,
      );
      const configuredTolerance = this.#configuration.getInt(
        'dfs.namenode.available-space-rack-fault-tolerant-block-placement-policy.balanced-space-tolerance',
        5,
      );
      return {
        balancedPreference: getBalancedPreferencePercent(balancedPreference),
        balancedSpaceTolerance: configuredTolerance < 0 || configuredTolerance > 20 ? 5 : configuredTolerance,
        balanceLocalNode: false,
      };
    }
    const balancedPreference = this.#configuration.getFloat(
      'dfs.namenode.available-space-block-placement-policy.balanced-space-preference-fraction',
      0.6,
    );
    const configuredTolerance = this.#configuration.getInt(
      'dfs.namenode.available-space-block-placement-policy.balanced-space-tolerance',
      5,
    );
    const configuredToleranceLimit = this.#configuration.getInt(
      'dfs.namenode.available-space-block-placement-policy.balanced-space-tolerance-limit',
      100,
    );
    return {
      balancedPreference: getBalancedPreferencePercent(balancedPreference),
      balancedSpaceTolerance: configuredTolerance < 0 || configuredTolerance > 20 ? 5 : configuredTolerance,
      balancedSpaceToleranceLimit: configuredToleranceLimit < 0 || configuredToleranceLimit > 100
        ? 100
        : configuredToleranceLimit,
      balanceLocalNode: this.#configuration.getBoolean(
        'dfs.namenode.available-space-block-placement-policy.balance-local-node',
        false,
      ),
    };
  }

  private getReportedBlockReplicaTargetIndex(
    statuses: readonly HdfsDataNodeStatus[],
    candidates: readonly DataNodeCandidate[],
  ): Map<string, readonly DataNodeCandidate[]> {
    const candidatesByStorage = new Map(candidates.map((candidate) => [
      storageCandidateKey(candidate.info.datanodeUuid, candidate.storageUuid),
      candidate,
    ] as const));
    const replicasByIdentity = new Map<string, Map<string, DataNodeCandidate>>();
    for (const dataNode of statuses) {
      if (!hasDataNodeBlockReports(dataNode)) continue;
      const storageBlocks = this.#dataNodeBlocksByStorage.get(dataNode.datanodeUuid);
      if (storageBlocks === undefined) continue;
      for (const [storageUuid, blocks] of storageBlocks) {
        const candidate = candidatesByStorage.get(storageCandidateKey(dataNode.datanodeUuid, storageUuid));
        if (candidate === undefined) continue;
        for (const block of blocks) {
          if (block.state !== undefined && block.state !== HdfsDataNodeReplicaState.FINALIZED) continue;
          if (this.isCorruptReplica(block.blockId, block.generationStamp, dataNode.datanodeUuid)) continue;
          const identity = blockIdentity(block);
          let replicas = replicasByIdentity.get(identity);
          if (replicas === undefined) {
            replicas = new Map();
            replicasByIdentity.set(identity, replicas);
          }
          const previous = replicas.get(dataNode.datanodeUuid);
          if (previous !== undefined && previous.storageUuid !== storageUuid) {
            throw new IOException(
              `HDFS block ${block.blockId} is reported on multiple volumes on DataNode ${dataNode.datanodeUuid}`,
            );
          }
          replicas.set(dataNode.datanodeUuid, candidate);
        }
      }
    }
    return new Map([...replicasByIdentity].map(([identity, replicas]) => [
      identity,
      [...replicas.values()],
    ] as const));
  }

  private isCorruptReplica(blockId: bigint, generationStamp: bigint, dataNodeUuid: string): boolean {
    return this.#corruptReplicas.get(blockId)?.get(dataNodeUuid)?.block.generationStamp === generationStamp;
  }

  private getCorruptDataNodes(blockId: bigint, generationStamp: bigint): ReadonlySet<string> {
    const replicas = this.#corruptReplicas.get(blockId);
    return new Set([...(replicas ?? [])]
      .filter(([, replica]) => replica.block.generationStamp === generationStamp)
      .map(([uuid]) => uuid));
  }

  private async invalidateReplacedCorruptReplicas(
    block: Pick<HdfsDataNodeBlockReport, 'blockId' | 'generationStamp'>,
  ): Promise<void> {
    const replicas = this.#corruptReplicas.get(block.blockId);
    if (replicas === undefined) return;
    for (const [uuid, replica] of replicas) {
      if (replica.block.generationStamp !== block.generationStamp
        || (replica.block.state !== undefined && replica.block.state !== HdfsDataNodeReplicaState.FINALIZED)) continue;
      const local = this.#dataNodes.find((node) => node.getInfo().datanodeUuid === uuid);
      const storageReports = local === undefined
        ? this.#registeredDataNodes.get(uuid)?.storageReports
        : await local.getStorageReports();
      const storage = storageReports?.find((report) => report.storageUuid === replica.storageUuid);
      if (storage === undefined || storage.failed === true || storage.storageState === HdfsDataNodeStorageState.READ_ONLY_SHARED) continue;
      if (local !== undefined) {
        const stored = await local.getStorageVolumeForBlock(block.blockId);
        if (stored !== undefined && (stored.storageUuid !== replica.storageUuid
          || stored.block.generationStamp !== block.generationStamp)) continue;
        if (stored !== undefined) await local.deleteStoredBlock(block.blockId, block.generationStamp);
        replicas.delete(uuid);
      } else {
        this.queueBlockReportInvalidationForDataNode(uuid, replica.block);
      }
    }
    if (replicas.size === 0) this.#corruptReplicas.delete(block.blockId);
  }

  private async getBlockReplicaTargetsFromIndex(
    block: HdfsNamespaceBlock,
    candidates: readonly DataNodeCandidate[],
    reportedReplicaIndex: ReadonlyMap<string, readonly DataNodeCandidate[]>,
  ): Promise<DataNodeCandidate[]> {
    const replicas = new Map((reportedReplicaIndex.get(blockIdentity(block)) ?? [])
      .map((candidate) => [candidate.info.datanodeUuid, candidate] as const));
    for (const dataNode of this.#dataNodes) {
      const info = dataNode.getInfo();
      if (this.isCorruptReplica(block.blockId, block.generationStamp, info.datanodeUuid)) continue;
      const stored = await dataNode.getStorageVolumeForBlock(block.blockId);
      if (stored === undefined || stored.block.blockPoolId !== this.#blockPoolId
        || stored.block.state !== HdfsDataNodeReplicaState.FINALIZED
        || stored.block.generationStamp !== block.generationStamp
        || stored.block.numBytes !== block.numBytes) continue;
      const candidate = candidates.find((value) => (
        value.info.datanodeUuid === info.datanodeUuid && value.storageUuid === stored.storageUuid
      ));
      if (candidate === undefined) continue;
      const previous = replicas.get(info.datanodeUuid);
      if (previous !== undefined && previous.storageUuid !== stored.storageUuid) {
        throw new IOException(`HDFS block ${block.blockId} is stored on multiple volumes on DataNode ${info.datanodeUuid}`);
      }
      replicas.set(info.datanodeUuid, candidate);
    }
    return [...replicas.values()];
  }

  private async getBlockReplicaTargets(
    block: HdfsNamespaceBlock,
    candidates: readonly DataNodeCandidate[],
  ): Promise<DataNodeCandidate[]> {
    const replicas = new Map<string, DataNodeCandidate>();
    for (const dataNode of this.getDataNodeStatuses()) {
      if (!dataNode.live || !hasDataNodeBlockReports(dataNode)) continue;
      if (this.isCorruptReplica(block.blockId, block.generationStamp, dataNode.datanodeUuid)) continue;
      const storageBlocks = this.#dataNodeBlocksByStorage.get(dataNode.datanodeUuid);
      for (const candidate of candidates) {
        if (candidate.info.datanodeUuid !== dataNode.datanodeUuid) continue;
        const storedBlock = storageBlocks?.get(candidate.storageUuid)?.find((replica) => (
          isReadableReplica(replica, block)
        ));
        if (storedBlock !== undefined) {
          const previous = replicas.get(dataNode.datanodeUuid);
          if (previous !== undefined && previous.storageUuid !== candidate.storageUuid) {
            throw new IOException(`HDFS block ${block.blockId} is reported on multiple volumes on DataNode ${dataNode.datanodeUuid}`);
          }
          replicas.set(dataNode.datanodeUuid, candidate);
        }
      }
    }
    for (const dataNode of this.#dataNodes) {
      const info = dataNode.getInfo();
      if (this.isCorruptReplica(block.blockId, block.generationStamp, info.datanodeUuid)) continue;
      const stored = await dataNode.getStorageVolumeForBlock(block.blockId);
      if (stored === undefined || stored.block.blockPoolId !== this.#blockPoolId
        || !isReadableReplica({ blockId: block.blockId, ...stored.block }, block)) continue;
      const candidate = candidates.find((value) => (
        value.info.datanodeUuid === info.datanodeUuid && value.storageUuid === stored.storageUuid
      ));
      if (candidate !== undefined) {
        const previous = replicas.get(info.datanodeUuid);
        if (previous !== undefined && previous.storageUuid !== stored.storageUuid) {
          throw new IOException(`HDFS block ${block.blockId} is stored on multiple volumes on DataNode ${info.datanodeUuid}`);
        }
        replicas.set(info.datanodeUuid, candidate);
      }
    }
    return [...replicas.values()];
  }

  private async getStripedBlockReplicaTargets(
    blockGroup: HdfsNamespaceBlock,
    policy: NonNullable<ReturnType<typeof getHdfsErasureCodingPolicyById>>,
    providedCandidates?: readonly DataNodeCandidate[],
  ): Promise<{ readonly targets: readonly DataNodeCandidate[]; readonly indexes: readonly number[] }> {
    const candidates = providedCandidates ?? await this.getDataNodeCandidates();
    const targets: DataNodeCandidate[] = [];
    const indexes: number[] = [];
    const totalUnits = policy.schema.dataUnits + policy.schema.parityUnits;
    for (let internalBlockIndex = 0; internalBlockIndex < totalUnits; internalBlockIndex += 1) {
      const internalBlock: HdfsDataNodeBlockReport = {
        blockId: getHdfsStripedInternalBlockId(blockGroup.blockId, internalBlockIndex, policy),
        generationStamp: blockGroup.generationStamp,
        numBytes: getHdfsStripedInternalBlockLength(blockGroup.numBytes, policy, internalBlockIndex),
        state: HdfsDataNodeReplicaState.FINALIZED,
      };
      const replicas = new Map<string, DataNodeCandidate>();
      for (const dataNode of this.getDataNodeStatuses()) {
        if (!dataNode.live || !hasDataNodeBlockReports(dataNode)) continue;
        if (this.isCorruptReplica(internalBlock.blockId, internalBlock.generationStamp, dataNode.datanodeUuid)) continue;
        const storageBlocks = this.#dataNodeBlocksByStorage.get(dataNode.datanodeUuid);
        for (const candidate of candidates) {
          if (candidate.info.datanodeUuid !== dataNode.datanodeUuid) continue;
          const replica = storageBlocks?.get(candidate.storageUuid)?.find((reported) => (
            isMatchingReplica(reported, internalBlock)
            && (reported.state === undefined || reported.state === HdfsDataNodeReplicaState.FINALIZED)
          ));
          if (replica === undefined) continue;
          const previous = replicas.get(dataNode.datanodeUuid);
          if (previous !== undefined && previous.storageUuid !== candidate.storageUuid) {
            throw new IOException(
              `HDFS internal block ${internalBlock.blockId} is reported on multiple volumes on DataNode ${dataNode.datanodeUuid}`,
            );
          }
          replicas.set(dataNode.datanodeUuid, candidate);
        }
      }
      for (const dataNode of this.#dataNodes) {
        const info = dataNode.getInfo();
        if (this.isCorruptReplica(internalBlock.blockId, internalBlock.generationStamp, info.datanodeUuid)) continue;
        const stored = await dataNode.getStorageVolumeForBlock(internalBlock.blockId);
        if (stored === undefined || stored.block.blockPoolId !== this.#blockPoolId
          || stored.block.state !== HdfsDataNodeReplicaState.FINALIZED
          || stored.block.generationStamp !== internalBlock.generationStamp
          || stored.block.numBytes !== internalBlock.numBytes) continue;
        const candidate = candidates.find((value) => (
          value.info.datanodeUuid === info.datanodeUuid && value.storageUuid === stored.storageUuid
        ));
        if (candidate === undefined) continue;
        const previous = replicas.get(info.datanodeUuid);
        if (previous !== undefined && previous.storageUuid !== stored.storageUuid) {
          throw new IOException(
            `HDFS internal block ${internalBlock.blockId} is stored on multiple volumes on DataNode ${info.datanodeUuid}`,
          );
        }
        replicas.set(info.datanodeUuid, candidate);
      }
      for (const replica of replicas.values()) {
        targets.push(replica);
        indexes.push(internalBlockIndex);
      }
    }
    return { targets, indexes };
  }
}

interface DataNodeCandidate {
  readonly info: HdfsDataNodeInfo;
  readonly storageUuid: string;
  readonly storageType: HdfsStorageType;
  readonly writable: boolean;
  readonly remaining: bigint;
  readonly dfsUsedPercent: number;
  readonly networkLocation: string;
  readonly rackLocation: string;
  readonly nodeGroupLocation: string;
}

function chooseRandomCandidate<T>(candidates: readonly T[]): T | undefined {
  return candidates.length === 0 ? undefined : candidates[randomInt(candidates.length)];
}

function chooseRandomDataNodeCandidate(candidates: readonly DataNodeCandidate[]): DataNodeCandidate | undefined {
  const volumesByDataNode = new Map<string, DataNodeCandidate[]>();
  for (const candidate of candidates) {
    let volumes = volumesByDataNode.get(candidate.info.datanodeUuid);
    if (volumes === undefined) {
      volumes = [];
      volumesByDataNode.set(candidate.info.datanodeUuid, volumes);
    }
    volumes.push(candidate);
  }
  const dataNodeVolumes = chooseRandomCandidate([...volumesByDataNode.values()]);
  return dataNodeVolumes === undefined ? undefined : chooseRandomCandidate(dataNodeVolumes);
}

function getDataNodeDfsUsedPercent(storageReports: readonly HdfsDataNodeStorageReport[]): number {
  let capacity = 0n;
  let dfsUsed = 0n;
  for (const report of storageReports) {
    if (report.storageType === HdfsStorageType.PROVIDED) continue;
    capacity += report.capacity;
    dfsUsed += report.dfsUsed;
  }
  if (capacity <= 0n) return 100;
  const usedTimesHundred = Math.fround(Math.fround(Number(dfsUsed)) * 100);
  return Math.fround(usedTimesHundred / Math.fround(Number(capacity)));
}

function getBalancedPreferencePercent(preference: number): number {
  return Number.isNaN(preference) ? 0 : Math.trunc(preference * 100);
}

function isRackFaultTolerantPlacementStrategy(strategy: HdfsBlockPlacementStrategy): boolean {
  return strategy === 'rack-fault-tolerant' || strategy === 'available-space-rack-fault-tolerant';
}

function isAvailableSpacePlacementStrategy(strategy: HdfsBlockPlacementStrategy): boolean {
  return strategy === 'available-space' || strategy === 'available-space-rack-fault-tolerant';
}

function getWriterDataNodeUuid(
  remoteAddress: string | undefined,
  candidates: readonly DataNodeCandidate[],
): string | undefined {
  if (remoteAddress === undefined || remoteAddress.length === 0) return undefined;
  const writerHost = normalizeDataNodeHost(remoteAddress);
  return candidates.find((candidate) => (
    normalizeDataNodeHost(candidate.info.ipAddress) === writerHost
    || normalizeDataNodeHost(candidate.info.hostName) === writerHost
  ))?.info.datanodeUuid;
}

function normalizeDataNodeHost(host: string): string {
  const normalized = host.trim().toLowerCase().replace(/^\[|\]$/g, '');
  return normalized.startsWith('::ffff:') ? normalized.slice('::ffff:'.length) : normalized;
}

function isNodeGroupTopologyEnabled(configuration: HdfsConfiguration): boolean {
  const useDfsTopology = configuration.getBoolean('dfs.use.dfs.network.topology', true);
  const topologyClass = useDfsTopology
    ? configuration.getTrimmed(
      'dfs.net.topology.impl',
      'org.apache.hadoop.hdfs.net.DFSNetworkTopology',
    )
    : configuration.getTrimmed('net.topology.impl', 'org.apache.hadoop.net.NetworkTopology');
  return topologyClass.endsWith('NetworkTopologyWithNodeGroup');
}

function getNodeGroupTopologyLocations(networkLocation: string): {
  readonly networkLocation: string;
  readonly rackLocation: string;
  readonly nodeGroupLocation: string;
} {
  const segments = networkLocation.split('/').filter((segment) => segment.length > 0);
  if (segments.length === 1 && segments[0] === 'default-rack') {
    const nodeGroupLocation = '/default-rack/default-nodegroup';
    return { networkLocation: nodeGroupLocation, rackLocation: '/default-rack', nodeGroupLocation };
  }
  if (segments.length < 2) {
    throw new IOException(`Node-group topology mapping must include a rack and node group: ${networkLocation}`);
  }
  const normalizedLocation = `/${segments.join('/')}`;
  const rackLocation = `/${segments.slice(0, -1).join('/')}`;
  return {
    networkLocation: normalizedLocation,
    rackLocation,
    nodeGroupLocation: normalizedLocation,
  };
}

async function resolveUpgradeDomainHostAddresses(hostName: string): Promise<readonly string[]> {
  const addresses = new Set([normalizeDataNodeHost(hostName)]);
  try {
    for (const result of await lookup(hostName, { all: true })) {
      addresses.add(normalizeDataNodeHost(result.address));
    }
  } catch {
    // Keep the configured hostname so in-process DataNodes can use it directly.
  }
  return [...addresses];
}

function upgradeDomainHostKey(host: string, port: number): string {
  return `${normalizeDataNodeHost(host)}\0${port}`;
}

function getBlockPlacementStrategy(className: string): HdfsBlockPlacementStrategy {
  if (className.endsWith('AvailableSpaceRackFaultTolerantBlockPlacementPolicy')) {
    return 'available-space-rack-fault-tolerant';
  }
  if (className.endsWith('AvailableSpaceBlockPlacementPolicy')) return 'available-space';
  if (className.endsWith('BlockPlacementPolicyWithUpgradeDomain')) return 'upgrade-domain';
  if (className.endsWith('BlockPlacementPolicyWithNodeGroup')) return 'node-group';
  if (className.endsWith('BlockPlacementPolicyDefault')) return 'default';
  if (className.endsWith('BlockPlacementPolicyRackFaultTolerant')) return 'rack-fault-tolerant';
  throw new IOException(`Unsupported HDFS block placement policy: ${className}`);
}

function storageCandidateKey(datanodeUuid: string, storageUuid: string): string {
  return `${datanodeUuid}\0${storageUuid}`;
}

function erasureCodingRepairKey(blockGroupId: bigint, generationStamp: bigint, internalBlockIndex: number): string {
  return `${blockGroupId}:${generationStamp}:${internalBlockIndex}`;
}

interface DecodedExtendedBlock {
  readonly blockPoolId: string;
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
}

function readFields<T extends object>(
  data: Uint8Array,
  consume: (reader: ProtobufReader, tag: NonNullable<ReturnType<ProtobufReader['nextField']>>, values: T) => void,
  initial: T,
): T {
  const reader = new ProtobufReader(data);
  let tag: ReturnType<ProtobufReader['nextField']>;
  while ((tag = reader.nextField()) !== null) consume(reader, tag, initial);
  return initial;
}

function readRequiredString(data: Uint8Array, fieldNumber: number, name: string): string {
  let value: string | undefined;
  readFields(data, (reader, tag) => {
    if (tag.fieldNumber === fieldNumber) value = reader.readString(tag);
    else reader.skipField(tag);
  }, {});
  if (value === undefined) throw new IOException(`${name} is missing a required field`);
  return value;
}

function decodePermission(reader: ProtobufReader): number {
  let permission: number | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) permission = reader.readUInt32(field);
    else reader.skipField(field);
  }
  if (permission === undefined) throw new IOException('FsPermissionProto is missing perm');
  return permission;
}

function decodeExtendedBlock(reader: ProtobufReader): DecodedExtendedBlock {
  let blockPoolId: string | undefined;
  let blockId: bigint | undefined;
  let generationStamp: bigint | undefined;
  let numBytes = 0n;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) blockPoolId = reader.readString(field);
    else if (field.fieldNumber === 2) blockId = reader.readUInt64(field);
    else if (field.fieldNumber === 3) generationStamp = reader.readUInt64(field);
    else if (field.fieldNumber === 4) numBytes = reader.readUInt64(field);
    else reader.skipField(field);
  }
  if (blockPoolId === undefined || blockId === undefined || generationStamp === undefined) {
    throw new IOException('ExtendedBlockProto is missing a required field');
  }
  return {
    blockPoolId,
    blockId,
    generationStamp,
    numBytes,
  };
}

function readSnapshotRoot(request: Buffer, messageName: string): string {
  const parsed = readFields(request, (reader, tag, values) => {
    if (tag.fieldNumber === 1) values.snapshotRoot = reader.readString(tag);
    else reader.skipField(tag);
  }, { snapshotRoot: undefined as string | undefined });
  if (parsed.snapshotRoot === undefined) throw new IOException(`${messageName} is missing snapshotRoot`);
  return parsed.snapshotRoot;
}

function encodeSnapshottableDirectoryStatus(status: HdfsNamespaceSnapshottableDirectoryStatus): Buffer {
  return new ProtobufWriter()
    .writeMessage(1, encodeFileStatus(status.entry, 0x08))
    .writeUInt32(2, status.snapshotQuota)
    .writeUInt32(3, status.snapshotNumber)
    .writeBytes(4, Buffer.from(status.entry.path === '/' ? '' : status.parentPath, 'utf8'))
    .toBuffer();
}

function encodeSnapshotStatus(status: HdfsNamespaceSnapshotStatus): Buffer {
  return new ProtobufWriter()
    .writeMessage(1, encodeFileStatus(status.entry))
    .writeUInt32(2, status.id)
    .writeBytes(3, Buffer.from(status.parentPath, 'utf8'))
    .writeBool(4, false)
    .toBuffer();
}

function decodeAddErasureCodingPoliciesRequest(request: Buffer): readonly HdfsErasureCodingPolicy[] {
  const reader = new ProtobufReader(request);
  const policies: HdfsErasureCodingPolicy[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) policies.push(decodeHdfsErasureCodingPolicyProto(reader.readBytes(field), { unassignedId: true }));
    else reader.skipField(field);
  }
  return policies;
}

function encodeAddErasureCodingPoliciesResponse(results: readonly HdfsAddErasureCodingPolicyResult[]): Buffer {
  const response = new ProtobufWriter();
  for (const result of results) {
    const entry = new ProtobufWriter()
      .writeMessage(1, encodeHdfsErasureCodingPolicyProto(result.policy))
      .writeBool(2, result.succeed);
    if (result.errorMessage !== undefined) entry.writeString(3, result.errorMessage);
    response.writeMessage(1, entry);
  }
  return response.toBuffer();
}

function encodeFileStatus(
  entry: HdfsNamespaceEntry,
  flags = entry.snapshotEnabled === true ? 0x08 : 0,
  encryption?: HdfsFileEncryptionInfo,
  options: { readonly locations?: Buffer; readonly localName?: string } = {},
): Buffer {
  const status = new ProtobufWriter()
    .writeEnum(1, entry.directory ? 1 : entry.symlink === undefined ? 2 : 3)
    .writeBytes(2, Buffer.from(options.localName ?? posix.basename(entry.path), 'utf8'))
    .writeUInt64(3, entry.length)
    .writeMessage(4, new ProtobufWriter().writeUInt32(1, entry.permission))
    .writeString(5, entry.owner)
    .writeString(6, entry.group)
    .writeUInt64(7, entry.modificationTime)
    .writeUInt64(8, entry.accessTime);
  if (entry.symlink !== undefined) status.writeBytes(9, Buffer.from(entry.symlink, 'utf8'));
  else if (!entry.directory) status.writeUInt32(10, entry.replication).writeUInt64(11, entry.blockSize);
  if (options.locations !== undefined) status.writeBytes(12, options.locations);
  if (encryption !== undefined) status.writeBytes(15, encodeHdfsFileEncryptionInfo(encryption));
  const statusFlags = flags
    | (entry.aclEntries === undefined ? 0 : 0x01)
    | (encryption === undefined ? 0 : 0x02)
    | (!entry.directory && entry.erasureCodingPolicyId !== undefined ? 0x04 : 0);
  status.writeUInt64(13, entry.fileId).writeUInt32(18, statusFlags);
  return status.toBuffer();
}

function readAclSpecRequest(request: Buffer, messageName: string): { path: string; entries: AclEntry[] } {
  const parsed = readFields(request, (reader, field, values) => {
    if (field.fieldNumber === 1) values.path = reader.readString(field);
    else if (field.fieldNumber === 2) values.entries.push(decodeAclEntryProtoReader(reader.readMessage(field)));
    else reader.skipField(field);
  }, { path: undefined as string | undefined, entries: [] as AclEntry[] });
  if (parsed.path === undefined) throw new IOException(`${messageName} is missing src`);
  return { path: parsed.path, entries: parsed.entries };
}

function encodeGetServerDefaultsResponse(configuration: HdfsConfiguration): Buffer {
  const blockSize = configuration.getLongBytes('dfs.blocksize', 128n * 1024n * 1024n);
  const bytesPerChecksum = configuration.getInt('dfs.bytes-per-checksum', 512);
  const writePacketSize = configuration.getInt('dfs.client-write-packet-size', 64 * 1024);
  const replication = configuration.getInt('dfs.replication', 3);
  const fileBufferSize = configuration.getInt('io.file.buffer.size', 4096);
  const trashInterval = configuration.getLong('fs.trash.interval', 0n);
  if (blockSize <= 0n || bytesPerChecksum <= 0 || writePacketSize <= 0
    || replication < 1 || replication > 0x7fff || fileBufferSize <= 0 || trashInterval < 0n) {
    throw new IOException('HDFS configuration contains invalid server defaults');
  }
  const checksumName = configuration.getTrimmed('dfs.checksum.type', 'CRC32C').toUpperCase();
  const checksumType = checksumName === 'NULL'
    ? ChecksumType.NULL
    : checksumName === 'CRC32'
      ? ChecksumType.CRC32
      : checksumName === 'CRC32C'
        ? ChecksumType.CRC32C
        : undefined;
  if (checksumType === undefined) throw new IOException(`Unsupported HDFS checksum type: ${checksumName}`);
  const storagePolicyName = configuration.getTrimmed('dfs.storage.default.policy', 'HOT').toUpperCase();
  const policy = getHdfsBlockStoragePolicyByName(storagePolicyName);
  if (policy === undefined) throw new IOException(`Unsupported default HDFS storage policy: ${storagePolicyName}`);
  return new ProtobufWriter().writeMessage(1, new ProtobufWriter()
    .writeUInt64(1, blockSize)
    .writeUInt32(2, bytesPerChecksum)
    .writeUInt32(3, writePacketSize)
    .writeUInt32(4, replication)
    .writeUInt32(5, fileBufferSize)
    .writeBool(6, configuration.getBoolean('dfs.encrypt.data.transfer', false))
    .writeUInt64(7, trashInterval)
    .writeEnum(8, checksumType)
    .writeString(9, configuration.getTrimmed('hadoop.security.key.provider.path', ''))
    .writeUInt32(10, policy.id)
    .writeBool(11, configuration.getBoolean('dfs.namenode.snapshot.trashroot.enabled', false)))
    .toBuffer();
}

function encodeDatanodeInfo(info: HdfsDataNodeInfo): Buffer {
  const id = new ProtobufWriter()
    .writeString(1, info.ipAddress)
    .writeString(2, info.hostName)
    .writeString(3, info.datanodeUuid)
    .writeUInt32(4, info.xferPort)
    .writeUInt32(5, info.infoPort)
    .writeUInt32(6, info.ipcPort);
  const datanodeInfo = new ProtobufWriter().writeMessage(1, id);
  if (info.networkLocation !== undefined) datanodeInfo.writeString(8, info.networkLocation);
  if (info.upgradeDomain !== undefined) datanodeInfo.writeString(14, info.upgradeDomain);
  return datanodeInfo.toBuffer();
}

function encodeEmptyBlockToken(): Buffer {
  return new ProtobufWriter()
    .writeBytes(1, Buffer.alloc(0))
    .writeBytes(2, Buffer.alloc(0))
    .writeString(3, '')
    .writeString(4, '')
    .toBuffer();
}

function resolveRawNamespacePath(path: string, user: HdfsNamespaceUser): { path: string; raw: boolean } {
  const parsed = new Path(path);
  const uri = parsed.toUri();
  if (!parsed.isAbsolute() || uri.scheme !== undefined || uri.authority !== undefined) {
    throw new IOException(`NameNode namespace path must be absolute and unqualified: ${path}`);
  }
  const prefix = '/.reserved/raw';
  if (uri.path !== prefix && !uri.path.startsWith(`${prefix}/`)) return { path, raw: false };
  if (!user.isSuperuser) throw new AccessControlException('Accessing the reserved raw namespace requires a superuser');
  return { path: uri.path.slice(prefix.length) || '/', raw: true };
}

function currentNameNodeUser(): string {
  try {
    return getSystemUserInfo().username;
  } catch {
    return process.env.USER ?? process.env.USERNAME ?? 'unknown';
  }
}

async function readNameNodeNamespaceIdentity(
  filePath: string,
): Promise<PersistedNameNodeNamespaceIdentity | undefined> {
  let data: string;
  try {
    data = await readFile(filePath, 'utf8');
  } catch (error) {
    if (isNotFoundError(error)) return undefined;
    throw new IOException(`Could not read NameNode namespace identity ${filePath}`, { cause: error });
  }
  try {
    const value: unknown = JSON.parse(data);
    if (typeof value !== 'object' || value === null) throw new IOException('Namespace identity must be an object');
    const identity = value as Partial<PersistedNameNodeNamespaceIdentity>;
    if (identity.formatVersion !== 1 || typeof identity.namespaceId !== 'number'
      || !Number.isInteger(identity.namespaceId) || identity.namespaceId < 1 || identity.namespaceId > 0x7fff_ffff
      || typeof identity.clusterId !== 'string' || identity.clusterId.length === 0
      || typeof identity.blockPoolId !== 'string' || identity.blockPoolId.length === 0
      || typeof identity.cTime !== 'string' || !/^(0|[1-9][0-9]*)$/.test(identity.cTime)) {
      throw new IOException('NameNode namespace identity is missing required fields');
    }
    const cTime = BigInt(identity.cTime);
    if (cTime > 0xffff_ffff_ffff_ffffn) throw new IOException('NameNode creation time exceeds uint64');
    return {
      formatVersion: 1,
      namespaceId: identity.namespaceId,
      clusterId: identity.clusterId,
      blockPoolId: identity.blockPoolId,
      cTime: identity.cTime,
    };
  } catch (error) {
    throw new IOException(`NameNode namespace identity is invalid: ${filePath}`, { cause: error });
  }
}

async function writeNameNodeNamespaceIdentity(
  filePath: string,
  identity: PersistedNameNodeNamespaceIdentity,
): Promise<boolean> {
  const temporaryPath = `${filePath}.tmp-${randomUUID()}`;
  let file: Awaited<ReturnType<typeof open>> | undefined;
  try {
    file = await open(temporaryPath, 'wx', 0o600);
    await file.writeFile(JSON.stringify(identity), 'utf8');
    await file.sync();
  } catch (error) {
    await file?.close().catch(() => undefined);
    await rm(temporaryPath, { force: true }).catch(() => undefined);
    throw new IOException(`Could not write NameNode namespace identity ${filePath}`, { cause: error });
  }
  await file.close();
  try {
    await link(temporaryPath, filePath);
  } catch (error) {
    await rm(temporaryPath, { force: true }).catch(() => undefined);
    if (isAlreadyExistsError(error)) return false;
    throw new IOException(`Could not persist NameNode namespace identity ${filePath}`, { cause: error });
  }
  await rm(temporaryPath, { force: true });
  await syncNameNodeDirectory(dirname(filePath));
  return true;
}

async function syncNameNodeDirectory(directoryPath: string): Promise<void> {
  try {
    const directory = await open(directoryPath, 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  } catch (error) {
    if (process.platform !== 'win32') throw error;
  }
}

function isNotFoundError(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT';
}

function isAlreadyExistsError(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === 'EEXIST';
}

function effectiveUser(context: HadoopRpcCallContext): string {
  if (context.shortUserName !== undefined) return context.shortUserName;
  const user = context.authenticatedUser ?? context.userInfo?.effectiveUser;
  return user === undefined || user.length === 0 ? 'anonymous' : user.split(/[\/@]/, 1)[0]!;
}

function fullRpcUser(context: HadoopRpcCallContext): string {
  const user = context.authenticatedUser ?? context.userInfo?.effectiveUser;
  if (user === undefined || user.length === 0) throw new AccessControlException('An HDFS user is required');
  return user;
}

function readDelegationTokenRequest(request: Buffer): HdfsDelegationToken {
  let token: HdfsDelegationToken | undefined;
  readFields(request, (reader, field) => {
    if (field.fieldNumber === 1) token = decodeHdfsDelegationToken(reader.readBytes(field));
    else reader.skipField(field);
  }, {});
  if (token === undefined) throw new IOException('Delegation token request is missing its token');
  return token;
}

function unresolvedPathError(symlink: HdfsNamespaceSymlinkResolution): IOException {
  const resolvedPath = resolveSymlinkPath(symlink.path, symlink.target, symlink.remainingPath);
  const error = new IOException(resolvedPath);
  error.name = 'org.apache.hadoop.hdfs.protocol.UnresolvedPathException';
  return error;
}

function resolveSymlinkPath(linkPath: string, target: string, remainingPath: string): string {
  let resolved = new Path(target);
  if (!resolved.isAbsolute()) {
    const preceding = new Path(linkPath).getParent() ?? new Path('/');
    resolved = new Path(preceding, resolved);
  }
  if (remainingPath.length > 0) resolved = new Path(resolved, remainingPath);
  return resolved.toString();
}

function validateRegisteredDataNodeInfo(info: HdfsDataNodeInfo): void {
  if (info.ipAddress.length === 0 || info.hostName.length === 0 || info.datanodeUuid.length === 0) {
    throw new IOException('DataNode registration is missing its network address or UUID');
  }
  for (const [name, value] of [
    ['transfer', info.xferPort],
    ['info', info.infoPort],
    ['IPC', info.ipcPort],
  ] as const) {
    if (!Number.isInteger(value) || value < 0 || value > 0xffff) {
      throw new IOException(`DataNode registration has an invalid ${name} port: ${value}`);
    }
  }
  if (info.xferPort === 0) throw new IOException('DataNode registration requires a nonzero transfer port');
}

function isMatchingReplica(
  replica: HdfsDataNodeBlockReport,
  block: HdfsDataNodeBlockReport,
): boolean {
  return replica.blockId === block.blockId
    && replica.generationStamp === block.generationStamp
    && replica.numBytes === block.numBytes;
}

function isReadableReplica(replica: HdfsDataNodeBlockReport, block: HdfsNamespaceBlock): boolean {
  return replica.blockId === block.blockId && replica.generationStamp === block.generationStamp
    && (replica.state === HdfsDataNodeReplicaState.RBW
      || ((replica.state === undefined || replica.state === HdfsDataNodeReplicaState.FINALIZED)
        && replica.numBytes >= block.numBytes));
}

function isFinalizedMatchingReplica(
  replica: HdfsDataNodeBlockReport,
  block: HdfsDataNodeBlockReport,
): boolean {
  return isMatchingReplica(replica, block)
    && (replica.state === undefined || replica.state === HdfsDataNodeReplicaState.FINALIZED);
}

function getBlockReplicationPriority(replicaCount: number, expectedReplicas: number): number {
  if (replicaCount > expectedReplicas) return 4;
  if (replicaCount === expectedReplicas) return 3;
  if (replicaCount === 1) return 0;
  if (replicaCount * 3 < expectedReplicas) return 1;
  return 2;
}

function getErasureCodingRepairPriority(
  replicaCount: number,
  realDataUnits: number,
  parityUnits: number,
): number {
  if (replicaCount >= realDataUnits + parityUnits) return 3;
  if (replicaCount < realDataUnits) return 4;
  if (replicaCount === realDataUnits) return 0;
  if ((replicaCount - realDataUnits) * 3 < parityUnits + 1) return 1;
  return 2;
}

function getHeartbeatExpirationMs(configuration: HdfsConfiguration): number {
  const heartbeatIntervalMs = parseHeartbeatIntervalMs(
    configuration.getTrimmed('dfs.heartbeat.interval', String(defaultHeartbeatIntervalSeconds)),
  );
  const recheckIntervalMs = configuration.getInt(
    'dfs.namenode.heartbeat.recheck-interval',
    defaultHeartbeatRecheckIntervalMs,
  );
  if (!Number.isSafeInteger(recheckIntervalMs) || recheckIntervalMs < 1) {
    throw new RangeError(`Invalid NameNode heartbeat recheck interval: ${recheckIntervalMs}`);
  }
  const expirationMs = 2 * recheckIntervalMs + 10 * heartbeatIntervalMs;
  if (!Number.isSafeInteger(expirationMs) || expirationMs < 1) {
    throw new RangeError(`Invalid DataNode heartbeat expiration: ${expirationMs}`);
  }
  return expirationMs;
}

function getNameNodeRpcAddress(configuration: HdfsConfiguration): { readonly host: string; readonly port: number } | undefined {
  const nameservice = configuration.getTrimmed('dfs.nameservice.id', '');
  const namenode = configuration.getTrimmed('dfs.ha.namenode.id', '');
  const keys = [
    ...(nameservice && namenode ? [`dfs.namenode.rpc-address.${nameservice}.${namenode}`] : []),
    ...(nameservice ? [`dfs.namenode.rpc-address.${nameservice}`] : []),
    'dfs.namenode.rpc-address',
  ];
  const address = keys.map((key) => configuration.getTrimmed(key, '')).find((value) => value.length > 0);
  if (address === undefined) return undefined;
  let endpoint: URL;
  try {
    endpoint = new URL(`hdfs://${address}`);
  } catch (error) {
    throw new RangeError(`Invalid HDFS NameNode RPC address: ${address}`, { cause: error });
  }
  if (endpoint.hostname.length === 0 || endpoint.username || endpoint.password
    || (endpoint.pathname && endpoint.pathname !== '/') || endpoint.search || endpoint.hash) {
    throw new RangeError(`Invalid HDFS NameNode RPC address: ${address}`);
  }
  return { host: endpoint.hostname.replace(/^\[|\]$/g, ''), port: endpoint.port ? Number(endpoint.port) : 8020 };
}

function getLifelineRpcOptions(
  configuration: HdfsConfiguration,
  maximumRequestLength: number | undefined,
): HadoopRpcServerOptions | undefined {
  const address = configuration.getTrimmed('dfs.namenode.lifeline.rpc-address', '');
  if (address.length === 0) return undefined;
  let endpoint: URL;
  try {
    endpoint = new URL(`hdfs://${address}`);
  } catch (error) {
    throw new RangeError(`Invalid HDFS NameNode lifeline RPC address: ${address}`, { cause: error });
  }
  const host = endpoint.hostname.replace(/^\[|\]$/g, '');
  const port = Number(endpoint.port);
  if (host.length === 0 || endpoint.port.length === 0 || endpoint.username.length > 0
    || endpoint.password.length > 0 || (endpoint.pathname.length > 0 && endpoint.pathname !== '/')
    || endpoint.search.length > 0 || endpoint.hash.length > 0) {
    throw new RangeError(`Invalid HDFS NameNode lifeline RPC address: ${address}`);
  }
  return {
    host: configuration.getTrimmed('dfs.namenode.lifeline.rpc-bind-host', '') || host,
    port,
    ...(maximumRequestLength === undefined ? {} : { maximumRequestLength }),
  };
}

function parseHeartbeatIntervalMs(value: string, name = 'dfs.heartbeat.interval'): number {
  const match = /^(\d+)\s*(ms|s|m|h|d)?$/i.exec(value.trim());
  if (match === null) throw new RangeError(`Invalid ${name} value: ${value}`);
  const unit = match[2]?.toLowerCase();
  const multiplier = unit === undefined || unit === 's' ? 1000
    : unit === 'ms' ? 1
      : unit === 'm' ? 60_000
        : unit === 'h' ? 3_600_000
          : 86_400_000;
  const intervalMs = BigInt(match[1]!) * BigInt(multiplier);
  if (intervalMs < 1n || intervalMs > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new RangeError(`Invalid ${name} value: ${value}`);
  }
  return Number(intervalMs);
}

function parseDurationMs(value: string, name: string): number {
  const match = /^(-?\d+)\s*(ms|s|m|h|d)?$/i.exec(value.trim());
  if (match === null) throw new RangeError(`Invalid ${name} value: ${value}`);
  const unit = match[2]?.toLowerCase();
  const multiplier = unit === undefined || unit === 'ms' ? 1
    : unit === 's' ? 1000
      : unit === 'm' ? 60_000
        : unit === 'h' ? 3_600_000
          : 86_400_000;
  const durationMs = BigInt(match[1]!) * BigInt(multiplier);
  if (durationMs < BigInt(Number.MIN_SAFE_INTEGER) || durationMs > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new RangeError(`Invalid ${name} value: ${value}`);
  }
  return Number(durationMs);
}

function hasDataNodeBlockReports(node: HdfsDataNodeStatus): boolean {
  return node.lastBlockReportAt !== undefined || node.lastIncrementalBlockReportAt !== undefined;
}

function localReplicaTransferKey(uuid: string, block: Pick<HdfsDataNodeBlockReport, 'blockId' | 'generationStamp'>): string {
  return `${uuid}:${block.blockId}:${block.generationStamp}`;
}

function blockIdentity(block: Pick<HdfsDataNodeBlockReport, 'blockId' | 'generationStamp' | 'numBytes'>): string {
  return `${block.blockId}:${block.generationStamp}:${block.numBytes}`;
}
