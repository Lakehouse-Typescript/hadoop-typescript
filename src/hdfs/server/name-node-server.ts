import { randomInt, randomUUID } from 'node:crypto';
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
  UnsupportedOperationException,
} from '../../common/fs/errors.js';
import { Path } from '../../common/fs/path.js';
import { isFsAction } from '../../common/fs/fs-permission.js';
import type { AclEntry } from '../../common/fs/acl.js';
import { XAttrSetFlag, type XAttrName } from '../../common/fs/xattr.js';
import { HadoopGroups, type UserGroupResolver } from '../../common/security/index.js';
import { ChecksumType, DataChecksum, IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import type { CompressionCodec } from '../../common/io/compression-codec.js';
import {
  HadoopRpcServer,
  type HadoopRpcCallContext,
  type HadoopRpcServerOptions,
} from '../../common/ipc/index.js';
import { CLIENT_NAMENODE_PROTOCOL_NAME, CLIENT_NAMENODE_PROTOCOL_VERSION } from '../client/name-node-client.js';
import { HdfsStorageType, decodeDatanodeInfo, type HdfsLocatedBlock } from '../protocol/block-locations.js';
import { readDataNodeBlock } from '../client/data-node-reader.js';
import { HdfsDataNodeBlockWriter } from '../client/data-node-writer.js';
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
  HDFS_NAMENODE_LAYOUT_VERSION,
  HDFS_SOFTWARE_VERSION,
  type HdfsDataNodeBlockTransfer,
  type HdfsDataNodeTransferBlock,
  HdfsDataNodeReplicaState,
  decodeBlockReportRequest,
  decodeRegisterDatanodeRequest,
  decodeSendHeartbeatRequest,
  encodeBlockReportResponse,
  encodeRegisterDatanodeResponse,
  encodeSendHeartbeatResponse,
  encodeVersionResponse,
  type HdfsDataNodeBlockReport,
  type HdfsDataNodeStorageReport,
  type HdfsNamespaceInfo,
  type HdfsStorageInfo,
} from '../protocol/data-node-protocol.js';
import { HdfsDataNodeServer } from './data-node-server.js';
import { HdfsRackResolver } from './rack-resolver.js';
import type { HdfsRecoveringBlock } from '../protocol/inter-datanode-protocol.js';
import { SafeModeAction, isSafeModeAction } from '../protocol/safe-mode.js';
import {
  decodeAclEntryProtoReader,
  encodeAclStatusProto,
} from '../protocol/acl.js';
import { decodeXAttrProtoReader, encodeXAttrProto } from '../protocol/xattr.js';
import { encodeContentSummaryProto } from '../protocol/content-summary.js';
import { encodeQuotaUsageProto } from '../protocol/quota-usage.js';
import {
  encodeHdfsErasureCodingPolicyProto,
  getHdfsErasureCodingPolicyById,
  type HdfsErasureCodingPolicy,
} from '../protocol/erasure-coding-policy.js';
import {
  getHdfsStripedInternalBlockId,
  getHdfsStripedInternalBlockLength,
  reconstructHdfsErasureCodingShards,
} from '../protocol/erasure-coding-codec.js';
import {
  HdfsNamespace,
  type HdfsNamespaceBlock,
  type HdfsNamespaceBlockReplicationRequirement,
  type HdfsNamespaceErasureCodingBlockRecoveryRequirement,
  type HdfsNamespaceEntry,
  type HdfsNamespacePathLookup,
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
  readonly highestPriority: boolean;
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
  readonly live: boolean;
  readonly softwareVersion: string;
  readonly storageReports: readonly HdfsDataNodeStorageReport[];
  readonly blocks: readonly HdfsDataNodeBlockReport[];
  readonly lastBlockReportAt?: number;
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
}

/** Serves HDFS client and DataNode protocols for a durable NameNode namespace. */
export class HdfsNameNodeServer {
  readonly #namespace: HdfsNamespace;
  readonly #namespaceInfoPath: string;
  readonly #dataNodes: readonly HdfsDataNodeServer[];
  readonly #blockPoolId: string;
  readonly #configuration: HdfsConfiguration;
  readonly #rackResolver: HdfsRackResolver;
  readonly #nodeGroupAware: boolean;
  readonly #upgradeDomainFactor: number;
  readonly #upgradeDomainsByHostPort = new Map<string, string>();
  readonly #replicatedBlockPlacementStrategy: HdfsBlockPlacementStrategy;
  readonly #erasureCodingPlacementStrategy: HdfsBlockPlacementStrategy;
  readonly #preferLocalWriterNode: boolean;
  readonly #rpc: HadoopRpcServer;
  readonly #maximumListingEntries: number;
  readonly #filesystemOwner: string;
  readonly #superuserGroup: string;
  readonly #permissionsEnabled: boolean;
  readonly #groups: HadoopGroups;
  readonly #dataNodeHeartbeatExpirationMs: number;
  readonly #maximumReplicationStreams: number;
  readonly #maximumReplicationStreamsHardLimit: number;
  readonly #replicationWorkMultiplierPerIteration: number;
  readonly #replicationWorkIterationIntervalMs: number;
  readonly #pendingReconstructionTimeoutMs: number;
  readonly #safeModeThreshold: number;
  readonly #safeModeMinimumDataNodes: number;
  readonly #safeModeMinimumReplication: number;
  readonly #safeModeExtensionMs: number;
  readonly #safeModeRecheckIntervalMs: number;
  readonly #leaseRecoveryRecheckIntervalMs: number;
  readonly #registeredDataNodes = new Map<string, HdfsDataNodeStatus>();
  readonly #dataNodeBlocksByStorage = new Map<string, Map<string, readonly HdfsDataNodeBlockReport[]>>();
  readonly #pendingInvalidations = new Map<string, Map<bigint, HdfsDataNodeBlockReport>>();
  readonly #pendingReplicaTransfers = new Map<string, PendingNameNodeReplicaTransfer>();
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
  #closed = false;
  #reconstructionWorkScheduling = false;
  #reconstructionWorkScheduledAgain = false;
  #replicationWorkIterationStartedAt = Date.now();
  #replicationWorkScheduledInIteration = 0;
  #manualSafeMode = false;
  #startupSafeMode = false;
  #safeModeExtensionStartedAt: number | undefined;
  #safeModeRequirements: readonly HdfsNamespaceBlockReplicationRequirement[] | undefined;
  #safeModeMonitor: NodeJS.Timeout | undefined;
  #safeModeCheck = Promise.resolve();
  #leaseRecoveryMonitor: NodeJS.Timeout | undefined;
  #leaseRecoveryCheck = Promise.resolve();

  constructor(options: HdfsNameNodeServerOptions) {
    const listingLimit = options.maximumListingEntries ?? maximumListingEntries;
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
    this.#namespace = new HdfsNamespace(options.namespaceDirectory, {
      filesystemOwner: this.#filesystemOwner,
      superuserGroup: this.#superuserGroup,
      configuration: this.#configuration,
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
    this.#groups = new HadoopGroups(this.#configuration, options.resolveUserGroups);
    const rpcOptions: HadoopRpcServerOptions = {
      host: options.host ?? '127.0.0.1',
      port: options.port ?? 0,
      ...(options.maximumRequestLength === undefined ? {} : { maximumRequestLength: options.maximumRequestLength }),
    };
    this.#rpc = new HadoopRpcServer(rpcOptions);
    this.#rpc.registerProtocol({
      protocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
      protocolVersion: CLIENT_NAMENODE_PROTOCOL_VERSION,
      methods: {
        getFileInfo: (request, context) => this.getFileInfo(request, context),
        getContentSummary: (request, context) => this.getContentSummary(request, context),
        getQuotaUsage: (request, context) => this.getQuotaUsage(request, context),
        setQuota: (request, context) => this.setQuota(request, context),
        setStoragePolicy: (request, context) => this.setStoragePolicy(request, context),
        unsetStoragePolicy: (request, context) => this.unsetStoragePolicy(request, context),
        getStoragePolicy: (request, context) => this.getStoragePolicy(request, context),
        getStoragePolicies: () => this.getStoragePolicies(),
        setErasureCodingPolicy: (request, context) => this.setErasureCodingPolicy(request, context),
        unsetErasureCodingPolicy: (request, context) => this.unsetErasureCodingPolicy(request, context),
        getErasureCodingPolicy: (request, context) => this.getErasureCodingPolicy(request, context),
        getErasureCodingPolicies: () => this.getErasureCodingPolicies(),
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
        mkdirs: (request, context) => this.mkdirs(request, context),
        createSymlink: (request, context) => this.createSymlink(request, context),
        create: (request, context) => this.create(request, context),
        append: (request, context) => this.append(request, context),
        addBlock: (request, context) => this.addBlock(request, context),
        abandonBlock: (request, context) => this.abandonBlock(request, context),
        complete: (request, context) => this.complete(request, context),
        delete: (request, context) => this.delete(request, context),
        rename2: (request, context) => this.rename2(request, context),
        createSnapshot: (request, context) => this.createSnapshot(request, context),
        renameSnapshot: (request, context) => this.renameSnapshot(request, context),
        allowSnapshot: (request, context) => this.allowSnapshot(request, context),
        disallowSnapshot: (request, context) => this.disallowSnapshot(request, context),
        getSnapshottableDirListing: (_request, context) => this.getSnapshottableDirListing(context),
        getSnapshotListing: (request, context) => this.getSnapshotListing(request, context),
        deleteSnapshot: (request, context) => this.deleteSnapshot(request, context),
        rename: (request, context) => this.rename(request, context),
        concat: (request, context) => this.concat(request, context),
        truncate: (request, context) => this.truncate(request, context),
        setReplication: (request, context) => this.setReplication(request, context),
        setPermission: (request, context) => this.setPermission(request, context),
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
    });
    this.#rpc.registerProtocol({
      protocolName: DATA_NODE_PROTOCOL_NAME,
      protocolVersion: DATA_NODE_PROTOCOL_VERSION,
      methods: {
        versionRequest: () => this.versionRequest(),
        registerDatanode: (request) => this.registerDatanode(request),
        sendHeartbeat: (request) => this.sendHeartbeat(request),
        blockReport: (request) => this.blockReport(request),
        commitBlockSynchronization: (request) => this.commitBlockSynchronization(request),
      },
    });
  }

  async listen(): Promise<void> {
    if (this.#closed) throw new IOException('HDFS NameNode server is closed');
    if (this.#listening) return;
    await this.loadUpgradeDomainHostConfiguration();
    await this.#namespace.initialize();
    await this.initializeNamespaceInfo();
    this.#startupSafeMode = true;
    this.syncNamespaceSafeMode();
    await this.checkStartupSafeMode();
    try {
      await Promise.all(this.#dataNodes.map((dataNode) => dataNode.listen()));
      await this.#rpc.listen();
    } catch (error) {
      await Promise.allSettled(this.#dataNodes.map((dataNode) => dataNode.close()));
      throw error;
    }
    this.#listening = true;
    this.startSafeModeMonitor();
    this.startLeaseRecoveryMonitor();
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
    const now = Date.now();
    return [...this.#registeredDataNodes.values()].map((dataNode) => ({
      ...dataNode,
      live: now - dataNode.lastHeartbeatAt <= this.#dataNodeHeartbeatExpirationMs,
    }));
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
    await this.#leaseRecoveryCheck.catch(() => undefined);
    const results = await Promise.allSettled([this.#rpc.close(), ...this.#dataNodes.map((dataNode) => dataNode.close())]);
    const failure = results.find((result): result is PromiseRejectedResult => result.status === 'rejected');
    if (failure !== undefined) throw failure.reason;
    this.#listening = false;
  }

  private async registerDatanode(request: Buffer): Promise<Buffer> {
    const registration = decodeRegisterDatanodeRequest(request);
    validateRegisteredDataNodeInfo(registration.info);
    this.validateDataNodeStorageInfo(registration.storageInfo);
    const info = this.withConfiguredUpgradeDomain(registration.info);
    const now = Date.now();
    const previous = this.#registeredDataNodes.get(info.datanodeUuid);
    this.#dataNodeBlocksByStorage.delete(info.datanodeUuid);
    this.#registeredDataNodes.set(info.datanodeUuid, {
      ...info,
      registeredAt: previous?.registeredAt ?? now,
      lastHeartbeatAt: now,
      live: true,
      softwareVersion: registration.softwareVersion,
      storageReports: [],
      blocks: [],
    });
    await this.checkStartupSafeMode();
    return encodeRegisterDatanodeResponse(request);
  }

  private async sendHeartbeat(request: Buffer): Promise<Buffer> {
    const heartbeat = decodeSendHeartbeatRequest(request);
    const previous = this.#registeredDataNodes.get(heartbeat.info.datanodeUuid);
    if (previous === undefined) {
      throw new IOException(`DataNode ${heartbeat.info.datanodeUuid} must register before sending heartbeats`);
    }
    validateRegisteredDataNodeInfo(heartbeat.info);
    this.validateDataNodeStorageInfo(heartbeat.storageInfo);
    const info = this.withConfiguredUpgradeDomain({
      ...heartbeat.info,
      ...(previous.upgradeDomain === undefined ? {} : { upgradeDomain: previous.upgradeDomain }),
    });
    const now = Date.now();
    this.#registeredDataNodes.set(info.datanodeUuid, {
      ...info,
      registeredAt: previous.registeredAt,
      lastHeartbeatAt: now,
      live: true,
      softwareVersion: previous.softwareVersion,
      storageReports: heartbeat.reports,
      blocks: previous.blocks,
      ...(previous.lastBlockReportAt === undefined ? {} : { lastBlockReportAt: previous.lastBlockReportAt }),
    });
    await this.checkStartupSafeMode();
    await this.processPendingTruncationRecoveries();
    const safeMode = this.isInSafeMode();
    const transfers = safeMode ? [] : await this.scheduleBlockTransfers(heartbeat.info.datanodeUuid);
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
    return encodeSendHeartbeatResponse(invalidations, transfers, recoveries);
  }

  private async blockReport(request: Buffer): Promise<Buffer> {
    const report = decodeBlockReportRequest(request);
    this.validateDataNodeStorageInfo(report.storageInfo);
    const expectedBlockPoolId = this.#blockPoolId;
    if (report.blockPoolId !== expectedBlockPoolId) {
      throw new IOException(`Block report belongs to another HDFS block pool: ${report.blockPoolId}`);
    }
    const previous = this.#registeredDataNodes.get(report.info.datanodeUuid);
    if (previous === undefined) {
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
    const allReportedBlocks = new Map<string, HdfsDataNodeBlockReport>();
    for (const blocks of storageBlocks.values()) {
      for (const block of blocks) allReportedBlocks.set(blockIdentity(block), block);
    }
    const reportedBlocks = [...allReportedBlocks.values()];
    const storageReports = previous.storageReports.some((storage) => storage.storageUuid === report.storageUuid)
      ? previous.storageReports.map((storage) => storage.storageUuid === report.storageUuid
        ? { ...storage, storageType: report.storageType }
        : storage)
      : [...previous.storageReports, {
        storageUuid: report.storageUuid,
        storageType: report.storageType,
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
      lastBlockReportAt: Date.now(),
    });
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
    const [allNamespaceBlocks, pendingTruncations] = await Promise.all([
      this.#namespace.getAllBlocks(),
      this.#namespace.getTruncationRecoveries(),
    ]);
    const namespaceBlocks = new Map(allNamespaceBlocks.map((block) => [block.blockId, block] as const));
    const pendingTruncationBlockIds = new Set(pendingTruncations.flatMap(({ entry }) => {
      const recovery = entry.truncateRecovery;
      const target = entry.blocks.at(-1);
      if (recovery === undefined || target === undefined) return [];
      return [blockIdentity({
        blockId: target.blockId,
        generationStamp: recovery.recoveryId,
        numBytes: recovery.truncateLength,
      })];
    }));
    for (const block of report.blocks) {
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
    return encodeBlockReportResponse();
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

  private async scheduleBlockTransfers(sourceDatanodeUuid: string): Promise<readonly HdfsDataNodeBlockTransfer[]> {
    return await this.scheduleReconstructionWork()
      ? this.deliverPendingReplicaTransfers(sourceDatanodeUuid)
      : [];
  }

  private deliverPendingReplicaTransfers(sourceDatanodeUuid: string): readonly HdfsDataNodeBlockTransfer[] {
    const blocks: HdfsDataNodeTransferBlock[] = [];
    const liveDataNodes = new Set(this.getDataNodeStatuses()
      .filter((node) => node.live)
      .map((node) => node.datanodeUuid));
    for (const [key, transfer] of this.#pendingReplicaTransfers) {
      if (transfer.sourceDatanodeUuid !== sourceDatanodeUuid || transfer.commandDelivered) continue;
      for (const targetDatanodeUuid of transfer.targets.keys()) {
        if (!liveDataNodes.has(targetDatanodeUuid)) transfer.targets.delete(targetDatanodeUuid);
      }
      if (transfer.targets.size === 0) {
        this.#pendingReplicaTransfers.delete(key);
        continue;
      }
      transfer.commandDelivered = true;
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
    const requirements = await this.#namespace.getBlockReplicationRequirements();
    const requirementsByBlock = new Map(requirements.map((requirement) => [requirement.block.blockId, requirement] as const));
    const statuses = this.getDataNodeStatuses().filter((node) => node.live);
    const statusesByUuid = new Map(statuses.map((node) => [node.datanodeUuid, node] as const));
    const candidates = await this.getDataNodeCandidates();
    const reportedReplicaIndex = this.getReportedBlockReplicaTargetIndex(statuses, candidates);
    for (const [key, transfer] of this.#pendingReplicaTransfers) {
      const requirement = requirementsByBlock.get(transfer.block.blockId);
      const source = statusesByUuid.get(transfer.sourceDatanodeUuid);
      if (transfer.expiresAt <= now || requirement === undefined
        || requirement.block.generationStamp !== transfer.block.generationStamp
        || requirement.block.numBytes !== transfer.block.numBytes
        || source === undefined
        || !source.blocks.some((block) => isFinalizedMatchingReplica(block, transfer.block))) {
        this.#pendingReplicaTransfers.delete(key);
        continue;
      }
      for (const [targetUuid, pendingTarget] of transfer.targets) {
        const target = statusesByUuid.get(targetUuid);
        if (target === undefined
          || !target.storageReports.some((storage) => (
            storage.storageUuid === pendingTarget.targetStorageUuid
            && storage.storageType === pendingTarget.targetStorageType
          ))
          || target.blocks.some((block) => isFinalizedMatchingReplica(block, transfer.block))) {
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

    const canScheduleTransfer = (sourceDatanodeUuid: string, highestPriority: boolean): boolean => {
      if (!this.hasReplicationWorkBudget(statuses.length)) return false;
      const sourceTransfers = [...this.#pendingReplicaTransfers.values()]
        .filter((transfer) => transfer.sourceDatanodeUuid === sourceDatanodeUuid && !transfer.commandDelivered);
      const ordinaryTransfers = sourceTransfers.filter((transfer) => !transfer.highestPriority).length;
      return sourceTransfers.length < this.#maximumReplicationStreamsHardLimit
        && (highestPriority || ordinaryTransfers < this.#maximumReplicationStreams);
    };
    const getReplicationSources = (
      replicas: readonly DataNodeCandidate[],
      highestPriority: boolean,
    ): string[] => [...new Set(replicas
      .filter((replica) => statusesByUuid.has(replica.info.datanodeUuid))
      .map((replica) => replica.info.datanodeUuid))]
      .sort((first, second) => {
        const firstCount = [...this.#pendingReplicaTransfers.values()]
          .filter((transfer) => transfer.sourceDatanodeUuid === first && !transfer.commandDelivered).length;
        const secondCount = [...this.#pendingReplicaTransfers.values()]
          .filter((transfer) => transfer.sourceDatanodeUuid === second && !transfer.commandDelivered).length;
        return firstCount - secondCount || first.localeCompare(second);
      })
      .filter((source) => canScheduleTransfer(source, highestPriority));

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
        statuses.length,
        candidates,
        reservedBytesByStorage,
        getReplicationSources,
        invalidationsScheduled,
      ),
    }));
    const erasureCodingWorkItems = await this.getErasureCodingReconstructionWorkItems(
      candidates,
      reservedBytesByStorage,
      now,
      statuses.length,
    );
    const workItems = [...replicationWorkItems, ...erasureCodingWorkItems]
      .sort((first, second) => first.priority - second.priority);
    for (const workItem of workItems) workItem.schedule();
  }

  private scheduleReplicationRequirement(
    requirement: HdfsNamespaceBlockReplicationRequirement,
    block: HdfsDataNodeBlockReport,
    replicas: readonly DataNodeCandidate[],
    priority: number,
    liveDataNodeCount: number,
    candidates: readonly DataNodeCandidate[],
    reservedBytesByStorage: Map<string, bigint>,
    getReplicationSources: (
      replicas: readonly DataNodeCandidate[],
      highestPriority: boolean,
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
    );
    const excessTypes = chooseHdfsExcessStorageTypes(
      policy,
      requirement.replication,
      replicas.map((replica) => replica.storageType),
    );
    const overReplicated = replicas.length > requirement.replication;
    const replacementAvailable = replicas.length + pendingTargets.length >= requirement.replication
      && potentialTargets.length > 0;
    const queuedForBlock = replicas.filter((node) => {
      const pending = this.#pendingInvalidations.get(node.info.datanodeUuid)?.get(block.blockId);
      return pending?.generationStamp === block.generationStamp;
    }).length;
    const scheduleTargets = (
      targets: readonly DataNodeCandidate[],
      sourceDatanodeUuid: string,
      highestPriority: boolean,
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
        highestPriority,
        commandDelivered: false,
        expiresAt: Date.now() + this.#pendingReconstructionTimeoutMs,
      });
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
          .sort((first, second) => first.placementDeficit - second.placementDeficit)[0]?.node;
        if (targetToTrim !== undefined) {
          this.queueBlockInvalidationForDataNode(targetToTrim.info.datanodeUuid, requirement.block);
          invalidationsScheduled.count += 1;
        }
      }
      return;
    }
    if (replicas.length >= requirement.replication && excessTypes.length > 0) {
      const source = getReplicationSources(replicas, false)[0];
      if (pendingTargets.length === 0 && replacementAvailable && source !== undefined) {
        scheduleTargets(potentialTargets.slice(0, 1), source, false);
      }
      return;
    }
    if (replicas.length === requirement.replication
      && pendingTargets.length === 0
      && excessTypes.length === 0
      && queuedForBlock === 0
      && this.getBlockPlacementDeficit(
        replicas,
        requirement.replication,
        candidates,
        this.#replicatedBlockPlacementStrategy,
      ) > 0) {
      for (const source of getReplicationSources(replicas, false)) {
        const target = this.findPlacementRepairTarget(
          policy,
          requirement.replication,
          block.numBytes,
          replicas,
          candidates,
          source,
          reservedBytesByStorage,
          this.#replicatedBlockPlacementStrategy,
        );
        if (target !== undefined) {
          scheduleTargets([target], source, false);
          break;
        }
      }
      return;
    }
    if (replicas.length + pendingTargets.length >= requirement.replication || potentialTargets.length === 0) return;
    const highestPriority = priority === 0;
    const source = getReplicationSources(replicas, highestPriority)[0];
    if (source === undefined) return;
    const additionalReplicasNeeded = Math.max(
      0,
      requirement.replication - replicas.length - pendingTargets.length,
    );
    scheduleTargets(potentialTargets.slice(0, additionalReplicasNeeded), source, highestPriority);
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
    now: number,
    liveDataNodeCount: number,
  ): Promise<NameNodeReconstructionWorkItem[]> {
    if (this.#pendingErasureCodingRepairs.size >= this.#maximumReplicationStreams) return [];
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
      const liveReplicaCount = sourcesByIndex.filter((sources) => sources.length > 0).length;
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

      const realInternalBlockCount = internalLengths.filter((length) => length > 0n).length;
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
    liveDataNodeCount: number,
  ): void {
    if (this.#pendingErasureCodingRepairs.size >= this.#maximumReplicationStreams
      || !this.hasReplicationWorkBudget(liveDataNodeCount)) return;
    const repairKey = erasureCodingRepairKey(
      requirement.block.blockId,
      requirement.block.generationStamp,
      internalBlockIndex,
    );
    const targets = this.selectBlockTargets(
      storagePolicy,
      realInternalBlockCount,
      numBytes,
      candidates,
      [...chosenTargetsByDataNode.values()],
      false,
      reservedBytesByStorage,
      this.#erasureCodingPlacementStrategy,
    );
    const target = targets[0];
    if (target === undefined || !this.reserveReplicationWork(liveDataNodeCount)) return;
    chosenTargetsByDataNode.set(target.info.datanodeUuid, target);
    const pending: PendingNameNodeErasureCodingRepair = {
      blockGroupId: requirement.block.blockId,
      generationStamp: requirement.block.generationStamp,
      internalBlockIndex,
      numBytes,
      target,
    };
    this.#pendingErasureCodingRepairs.set(repairKey, pending);
    const targetStorageKey = storageCandidateKey(target.info.datanodeUuid, target.storageUuid);
    reservedBytesByStorage.set(
      targetStorageKey,
      (reservedBytesByStorage.get(targetStorageKey) ?? 0n) + pending.numBytes,
    );
    void this.repairErasureCodingInternalBlock(
      requirement,
      erasureCodingPolicy,
      internalBlockIndex,
      target,
      sourcesByIndex,
    ).catch((error: unknown) => {
      this.#erasureCodingRepairRetryAfter.set(repairKey, Date.now() + erasureCodingRecoveryRetryDelayMs);
      this.queueBlockReportInvalidationForDataNode(target.info.datanodeUuid, {
        blockId: getHdfsStripedInternalBlockId(requirement.block.blockId, internalBlockIndex, erasureCodingPolicy),
        generationStamp: requirement.block.generationStamp,
        numBytes,
      });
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

  private async repairErasureCodingInternalBlock(
    requirement: HdfsNamespaceErasureCodingBlockRecoveryRequirement,
    policy: HdfsErasureCodingPolicy,
    internalBlockIndex: number,
    target: DataNodeCandidate,
    sourcesByIndex: readonly (readonly DataNodeCandidate[])[],
  ): Promise<void> {
    const currentRequirement = (await this.#namespace.getErasureCodingBlockRecoveryRequirements())
      .find((candidate) => candidate.block.blockId === requirement.block.blockId);
    if (currentRequirement === undefined
      || currentRequirement.block.generationStamp !== requirement.block.generationStamp
      || currentRequirement.block.numBytes !== requirement.block.numBytes
      || currentRequirement.erasureCodingPolicyId !== requirement.erasureCodingPolicyId) return;

    const currentReplicas = await this.getStripedBlockReplicaTargets(requirement.block, policy);
    if (currentReplicas.indexes.includes(internalBlockIndex)) return;

    const internalBlockId = getHdfsStripedInternalBlockId(requirement.block.blockId, internalBlockIndex, policy);
    const internalLength = getHdfsStripedInternalBlockLength(
      requirement.block.numBytes,
      policy,
      internalBlockIndex,
    );
    const block: HdfsLocatedBlock = {
      blockPoolId: this.#blockPoolId,
      blockId: internalBlockId,
      generationStamp: requirement.block.generationStamp,
      numBytes: internalLength,
      fileOffset: requirement.block.fileOffset,
      corrupt: false,
      blockToken: { identifier: Buffer.alloc(0), password: Buffer.alloc(0), kind: '', service: '' },
      locations: [target.info],
      storageTypes: [target.storageType],
      storageIds: [target.storageUuid],
    };
    const checksumName = this.#configuration.getTrimmed('dfs.checksum.type', 'CRC32C').toUpperCase();
    const checksumType = checksumName === 'NULL'
      ? ChecksumType.NULL
      : checksumName === 'CRC32'
        ? ChecksumType.CRC32
        : checksumName === 'CRC32C'
          ? ChecksumType.CRC32C
          : undefined;
    if (checksumType === undefined) throw new IOException(`Unsupported HDFS checksum type: ${checksumName}`);
    const checksum = new DataChecksum(
      checksumType,
      this.#configuration.getInt('dfs.bytes-per-checksum', 512),
    );
    const packetSize = this.#configuration.getInt('dfs.client-write-packet-size', 64 * 1024);
    const clientName = `HDFS-EC-Recovery-${randomUUID()}`;
    const failedSources = new Set<string>();
    let writer: HdfsDataNodeBlockWriter | undefined;
    try {
      const totalUnits = policy.schema.dataUnits + policy.schema.parityUnits;
      const internalLengths = Array.from({ length: totalUnits }, (_, index) => (
        getHdfsStripedInternalBlockLength(requirement.block.numBytes, policy, index)
      ));
      for (let offset = 0n; offset < internalLength; offset += BigInt(policy.cellSize)) {
        const chunkLength = Number(
          internalLength - offset < BigInt(policy.cellSize)
            ? internalLength - offset
            : BigInt(policy.cellSize),
        );
        const shards: (Buffer | undefined)[] = Array.from({ length: totalUnits }, () => undefined);
        for (let index = 0; index < totalUnits; index += 1) {
          const sourceLength = internalLengths[index]!;
          if (index === internalBlockIndex) continue;
          if (sourceLength <= offset) {
            if (index < policy.schema.dataUnits) shards[index] = Buffer.alloc(chunkLength);
            continue;
          }
          const sources = sourcesByIndex[index] ?? [];
          for (const source of sources) {
            const sourceKey = storageCandidateKey(source.info.datanodeUuid, source.storageUuid);
            if (failedSources.has(`${index}\0${sourceKey}`)) continue;
            const sourceBlock: HdfsLocatedBlock = {
              blockPoolId: this.#blockPoolId,
              blockId: getHdfsStripedInternalBlockId(requirement.block.blockId, index, policy),
              generationStamp: requirement.block.generationStamp,
              numBytes: sourceLength,
              fileOffset: requirement.block.fileOffset,
              corrupt: false,
              blockToken: { identifier: Buffer.alloc(0), password: Buffer.alloc(0), kind: '', service: '' },
              locations: [source.info],
              storageTypes: [source.storageType],
              storageIds: [source.storageUuid],
            };
            try {
              const readLength = Number(
                sourceLength - offset < BigInt(chunkLength)
                  ? sourceLength - offset
                  : BigInt(chunkLength),
              );
              const data = readLength === 0
                ? Buffer.alloc(0)
                : await readDataNodeBlock(
                  sourceBlock,
                  offset,
                  readLength,
                  source.info.ipAddress,
                  source.info.xferPort,
                  { clientName, verifyChecksum: true },
                );
              const padded = Buffer.alloc(chunkLength);
              data.copy(padded);
              shards[index] = padded;
              break;
            } catch {
              failedSources.add(`${index}\0${sourceKey}`);
            }
          }
        }
        const reconstructed = reconstructHdfsErasureCodingShards(policy, shards);
        const output = reconstructed[internalBlockIndex];
        if (output === undefined || output.byteLength < chunkLength) {
          throw new IOException(`HDFS reconstruction returned an incomplete internal block ${internalBlockId}`);
        }
        writer ??= await HdfsDataNodeBlockWriter.connect(block, {
          clientName,
          blockSize: internalLength,
          checksum,
          packetSize,
        });
        await writer.write(output.subarray(0, chunkLength));
      }
      if (writer === undefined) throw new IOException(`HDFS reconstruction produced no data for internal block ${internalBlockId}`);
      if (writer.getBytesWritten() !== internalLength) {
        throw new IOException(
          `HDFS reconstruction wrote ${writer.getBytesWritten()} of ${internalLength} bytes for internal block ${internalBlockId}`,
        );
      }
      await writer.finish();
      this.#erasureCodingRepairRetryAfter.delete(erasureCodingRepairKey(
        requirement.block.blockId,
        requirement.block.generationStamp,
        internalBlockIndex,
      ));
    } finally {
      writer?.close();
    }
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
    const replica = dataNode?.blocks.find((reported) => (
      reported.blockId === block.blockId && reported.generationStamp === block.generationStamp
    ));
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
    const lookup = await this.#namespace.getEntryWithSymlinkResolution(
      path,
      await this.getNamespaceUser(context),
    );
    if (lookup.symlink !== undefined) throw unresolvedPathError(lookup.symlink);
    const response = new ProtobufWriter();
    if (lookup.entry !== undefined) response.writeMessage(1, encodeFileStatus(lookup.entry));
    return response.toBuffer();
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
  }

  private checkStartupSafeMode(): Promise<void> {
    const check = this.#safeModeCheck.then(() => this.updateStartupSafeMode());
    this.#safeModeCheck = check.catch(() => undefined);
    return check;
  }

  private async updateStartupSafeMode(): Promise<void> {
    if (!this.#startupSafeMode) return;
    this.#safeModeRequirements ??= await this.#namespace.getBlockReplicationRequirements();
    const requirements = this.#safeModeRequirements;
    const liveDataNodes = this.getDataNodeStatuses().filter((dataNode) => dataNode.live);
    const replicasByBlock = new Map<string, Set<string>>();
    for (const dataNode of liveDataNodes) {
      const reportedBlocks = new Set(dataNode.blocks.map(blockIdentity));
      for (const identity of reportedBlocks) {
        let replicas = replicasByBlock.get(identity);
        if (replicas === undefined) {
          replicas = new Set();
          replicasByBlock.set(identity, replicas);
        }
        replicas.add(dataNode.datanodeUuid);
      }
    }
    const safeBlockCount = requirements.reduce((count, requirement) => (
      (replicasByBlock.get(blockIdentity(requirement.block))?.size ?? 0) >= this.#safeModeMinimumReplication
        ? count + 1
        : count
    ), 0);
    const blockThreshold = this.#safeModeThreshold <= 0
      ? 0
      : Math.floor(requirements.length * this.#safeModeThreshold);
    const blockThresholdMet = safeBlockCount >= blockThreshold;
    const dataNodeThresholdMet = this.#safeModeMinimumDataNodes <= 0
      || liveDataNodes.length >= this.#safeModeMinimumDataNodes;
    if (!blockThresholdMet || !dataNodeThresholdMet) {
      this.#safeModeExtensionStartedAt = undefined;
      return;
    }
    if (requirements.length === 0 || this.#safeModeExtensionMs <= 0) {
      this.#startupSafeMode = false;
      this.#safeModeRequirements = undefined;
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
    const lookup = await this.#namespace.getEntryWithSymlinkResolution(
      path,
      await this.getNamespaceUser(context),
      true,
    );
    if (lookup.symlink !== undefined) throw unresolvedPathError(lookup.symlink);
    const response = new ProtobufWriter();
    if (lookup.entry !== undefined) response.writeMessage(1, encodeFileStatus(lookup.entry));
    return response.toBuffer();
  }

  private async getLinkTarget(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const path = readRequiredString(request, 1, 'GetLinkTargetRequestProto.path');
    const user = await this.getNamespaceUser(context);
    const lookup = await this.#namespace.getEntryWithSymlinkResolution(path, user);
    if (lookup.symlink === undefined) {
      const target = await this.#namespace.getLinkTarget(path, user);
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
    const result = await this.#namespace.getBlockLocations(
      parsed.path,
      parsed.offset,
      parsed.length,
      user,
    );
    const erasureCodingPolicy = result.entry.erasureCodingPolicyId === undefined
      ? undefined
      : getHdfsErasureCodingPolicyById(
        result.entry.erasureCodingPolicyId,
        this.#namespace.getErasureCodingPolicies(),
      );
    if (result.entry.erasureCodingPolicyId !== undefined && erasureCodingPolicy === undefined) {
      throw new IOException(`HDFS file has an unknown erasure coding policy ID: ${result.entry.erasureCodingPolicyId}`);
    }
    const located = await Promise.all(result.blocks.map(async (block) => {
      if (erasureCodingPolicy === undefined) return this.encodeLocatedBlock(block, block.fileOffset);
      const { targets, indexes } = await this.getStripedBlockReplicaTargets(block, erasureCodingPolicy);
      return this.encodeLocatedBlock(block, block.fileOffset, targets, indexes);
    }));
    const last = result.entry.underConstruction ? result.entry.blocks.at(-1) : undefined;
    const locatedLast = last === undefined ? undefined : erasureCodingPolicy === undefined
      ? await this.encodeLocatedBlock(last, last.fileOffset)
      : await (async () => {
        const { targets, indexes } = await this.getStripedBlockReplicaTargets(last, erasureCodingPolicy);
        return this.encodeLocatedBlock(last, last.fileOffset, targets, indexes);
      })();
    const locatedBlocks = new ProtobufWriter()
      .writeUInt64(1, result.entry.length)
      .writeBool(3, result.entry.underConstruction)
      .writeBool(5, last === undefined || last.complete);
    if (erasureCodingPolicy !== undefined) {
      locatedBlocks.writeBytes(7, encodeHdfsErasureCodingPolicyProto(erasureCodingPolicy));
    }
    for (const block of located) locatedBlocks.writeMessage(2, block);
    if (locatedLast !== undefined) locatedBlocks.writeMessage(4, locatedLast);
    return new ProtobufWriter().writeMessage(1, locatedBlocks).toBuffer();
  }

  private async getListing(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const parsed = readFields(request, (reader, tag, values) => {
      if (tag.fieldNumber === 1) values.path = reader.readString(tag);
      else if (tag.fieldNumber === 2) values.startAfter = reader.readBytes(tag);
      else reader.skipField(tag);
    }, { path: undefined as string | undefined, startAfter: undefined as Uint8Array<ArrayBufferLike> | undefined });
    if (parsed.path === undefined) throw new IOException('GetListingRequestProto is missing src');
    const user = await this.getNamespaceUser(context);
    const listing = await this.#namespace.listChildren(
      parsed.path,
      parsed.startAfter ?? Buffer.alloc(0),
      this.#maximumListingEntries,
      user,
    );
    const response = new ProtobufWriter();
    if (listing === undefined) return response.toBuffer();
    const directoryListing = new ProtobufWriter();
    for (const entry of listing.entries) directoryListing.writeMessage(1, encodeFileStatus(entry));
    directoryListing.writeUInt32(2, listing.remainingEntries);
    response.writeMessage(1, directoryListing);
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
    const result = await this.#namespace.mkdirs(parsed.path, {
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
    await this.#namespace.createSymlink(parsed.link, parsed.target, {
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
    const created = await this.#namespace.createFile(parsed.path, {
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
    }, user);
    if (created.overwritten !== undefined) {
      for (const block of created.overwritten.blocks) {
        await this.invalidateBlockIfUnreferenced(block);
      }
    }
    return new ProtobufWriter().writeMessage(1, encodeFileStatus(created.entry)).toBuffer();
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
    const entry = await this.#namespace.append(
      parsed.path,
      parsed.clientName,
      user,
      context.remoteAddress ?? '',
      (parsed.flags & 0x20) !== 0,
    );
    const last = entry.blocks.at(-1);
    const response = new ProtobufWriter();
    if (last !== undefined && last.complete) {
      if (entry.erasureCodingPolicyId === undefined) {
        response.writeMessage(1, await this.encodeLocatedBlock(last, last.fileOffset));
      } else {
        const erasureCodingPolicy = getHdfsErasureCodingPolicyById(
          entry.erasureCodingPolicyId,
          this.#namespace.getErasureCodingPolicies(),
        );
        if (erasureCodingPolicy === undefined) {
          throw new IOException(`HDFS file has an unknown erasure coding policy ID: ${entry.erasureCodingPolicyId}`);
        }
        const { targets, indexes } = await this.getStripedBlockReplicaTargets(last, erasureCodingPolicy);
        response.writeMessage(1, await this.encodeLocatedBlock(last, last.fileOffset, targets, indexes));
      }
    }
    response.writeMessage(2, encodeFileStatus(entry));
    return response.toBuffer();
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
    const [lookup, policy] = await Promise.all([
      this.#namespace.getEntryWithSymlinkResolution(parsed.path, user, false, true),
      this.#namespace.getStoragePolicyForBlockAllocation(parsed.path, user),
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
      parsed.path,
      parsed.clientName,
      parsed.previous,
      user,
      parsed.fileId,
    );
    const indexes = erasureCodingPolicy === undefined ? undefined : targets.map((_, index) => index);
    const block = await this.encodeLocatedBlock(allocated.block, allocated.block.fileOffset, targets, indexes);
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
    const entry = (await this.#namespace.getEntryWithSymlinkResolution(parsed.path, user, false, true)).entry;
    const erasureCodingPolicy = entry?.erasureCodingPolicyId === undefined
      ? undefined
      : getHdfsErasureCodingPolicyById(entry.erasureCodingPolicyId, this.#namespace.getErasureCodingPolicies());
    if (entry?.erasureCodingPolicyId !== undefined && erasureCodingPolicy === undefined) {
      throw new IOException(`HDFS file has an unknown erasure coding policy ID: ${entry.erasureCodingPolicyId}`);
    }
    const abandoned = await this.#namespace.abandonBlock(
      parsed.path,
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
    const entry = (await this.#namespace.getEntryWithSymlinkResolution(parsed.path, user, false, true)).entry;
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
      parsed.path,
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
    const result = await this.#namespace.delete(parsed.path, parsed.recursive, user);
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
    const result = await this.#namespace.rename(parsed.source, parsed.destination, user);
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
    const removedBlocks = await this.#namespace.renameWithOptions(
      parsed.source,
      parsed.destination,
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
    const user = await this.getNamespaceUser(context);
    await this.#namespace.concat(parsed.target, parsed.sources, user);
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
    const lookup = await this.#namespace.getEntryWithSymlinkResolution(parsed.path, user, false, true);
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
    selectedTargets?: readonly DataNodeCandidate[],
    stripedBlockIndexes?: readonly number[],
  ): Promise<Buffer> {
    const blockPoolId = this.#blockPoolId;
    const candidates = await this.getDataNodeCandidates();
    const locations = selectedTargets ?? await this.getBlockReplicaTargets(block, candidates);
    const located = new ProtobufWriter()
      .writeMessage(1, new ProtobufWriter()
        .writeString(1, blockPoolId)
        .writeUInt64(2, block.blockId)
        .writeUInt64(3, block.generationStamp)
        .writeUInt64(4, block.numBytes))
      .writeUInt64(2, fileOffset);
    for (const location of locations) located.writeMessage(3, encodeDatanodeInfo(location.info));
    located.writeBool(4, false);
    located.writeMessage(5, encodeEmptyBlockToken());
    if (stripedBlockIndexes !== undefined) located.writeBytes(9, Buffer.from(stripedBlockIndexes));
    for (const location of locations) {
      located.writeEnum(7, location.storageType);
      located.writeString(8, location.storageUuid);
      if (stripedBlockIndexes !== undefined) located.writeMessage(10, encodeEmptyBlockToken());
    }
    return located.toBuffer();
  }

  private async getDataNodeCandidates(): Promise<DataNodeCandidate[]> {
    const candidates = new Map<string, DataNodeCandidate>();
    for (const dataNode of this.getDataNodeStatuses()) {
      if (!dataNode.live || dataNode.lastBlockReportAt === undefined) continue;
      for (const storage of dataNode.storageReports) {
        candidates.set(storageCandidateKey(dataNode.datanodeUuid, storage.storageUuid), {
          info: dataNode,
          storageUuid: storage.storageUuid,
          storageType: storage.storageType,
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
        candidate.storageType === requestedType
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
        new Set([replicaToReplace.info.datanodeUuid]),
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
      if (dataNode.lastBlockReportAt === undefined) continue;
      const storageBlocks = this.#dataNodeBlocksByStorage.get(dataNode.datanodeUuid);
      if (storageBlocks === undefined) continue;
      for (const [storageUuid, blocks] of storageBlocks) {
        const candidate = candidatesByStorage.get(storageCandidateKey(dataNode.datanodeUuid, storageUuid));
        if (candidate === undefined) continue;
        for (const block of blocks) {
          if (block.state !== undefined && block.state !== HdfsDataNodeReplicaState.FINALIZED) continue;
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

  private async getBlockReplicaTargetsFromIndex(
    block: HdfsNamespaceBlock,
    candidates: readonly DataNodeCandidate[],
    reportedReplicaIndex: ReadonlyMap<string, readonly DataNodeCandidate[]>,
  ): Promise<DataNodeCandidate[]> {
    const replicas = new Map((reportedReplicaIndex.get(blockIdentity(block)) ?? [])
      .map((candidate) => [candidate.info.datanodeUuid, candidate] as const));
    for (const dataNode of this.#dataNodes) {
      const stored = await dataNode.getStorageVolumeForBlock(block.blockId);
      if (stored === undefined || stored.block.blockPoolId !== this.#blockPoolId
        || stored.block.state !== HdfsDataNodeReplicaState.FINALIZED
        || stored.block.generationStamp !== block.generationStamp
        || stored.block.numBytes !== block.numBytes) continue;
      const info = dataNode.getInfo();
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
      if (!dataNode.live || dataNode.lastBlockReportAt === undefined) continue;
      const storageBlocks = this.#dataNodeBlocksByStorage.get(dataNode.datanodeUuid);
      for (const candidate of candidates) {
        if (candidate.info.datanodeUuid !== dataNode.datanodeUuid) continue;
        const storedBlock = storageBlocks?.get(candidate.storageUuid)?.find((replica) => (
          isMatchingReplica(replica, block)
          && (replica.state === undefined || replica.state === HdfsDataNodeReplicaState.FINALIZED)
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
      const stored = await dataNode.getStorageVolumeForBlock(block.blockId);
      if (stored === undefined || stored.block.blockPoolId !== this.#blockPoolId
        || stored.block.state !== HdfsDataNodeReplicaState.FINALIZED
        || stored.block.generationStamp !== block.generationStamp
        || stored.block.numBytes !== block.numBytes) continue;
      const info = dataNode.getInfo();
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
  ): Promise<{ readonly targets: readonly DataNodeCandidate[]; readonly indexes: readonly number[] }> {
    const candidates = await this.getDataNodeCandidates();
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
        if (!dataNode.live || dataNode.lastBlockReportAt === undefined) continue;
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
        const stored = await dataNode.getStorageVolumeForBlock(internalBlock.blockId);
        if (stored === undefined || stored.block.blockPoolId !== this.#blockPoolId
          || stored.block.state !== HdfsDataNodeReplicaState.FINALIZED
          || stored.block.generationStamp !== internalBlock.generationStamp
          || stored.block.numBytes !== internalBlock.numBytes) continue;
        const info = dataNode.getInfo();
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
    .writeBytes(4, Buffer.from(status.parentPath, 'utf8'))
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

function encodeFileStatus(entry: HdfsNamespaceEntry, flags = entry.snapshotEnabled === true ? 0x08 : 0): Buffer {
  const status = new ProtobufWriter()
    .writeEnum(1, entry.directory ? 1 : entry.symlink === undefined ? 2 : 3)
    .writeBytes(2, Buffer.from(posix.basename(entry.path), 'utf8'))
    .writeUInt64(3, entry.length)
    .writeMessage(4, new ProtobufWriter().writeUInt32(1, entry.permission))
    .writeString(5, entry.owner)
    .writeString(6, entry.group)
    .writeUInt64(7, entry.modificationTime)
    .writeUInt64(8, entry.accessTime);
  if (entry.symlink !== undefined) status.writeBytes(9, Buffer.from(entry.symlink, 'utf8'));
  else if (!entry.directory) status.writeUInt32(10, entry.replication).writeUInt64(11, entry.blockSize);
  const statusFlags = flags
    | (entry.aclEntries === undefined ? 0 : 0x01)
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
  const user = context.userInfo?.effectiveUser;
  return user === undefined || user.length === 0 ? 'anonymous' : user.split(/[\/@]/, 1)[0]!;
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

function blockIdentity(block: Pick<HdfsDataNodeBlockReport, 'blockId' | 'generationStamp' | 'numBytes'>): string {
  return `${block.blockId}:${block.generationStamp}:${block.numBytes}`;
}
