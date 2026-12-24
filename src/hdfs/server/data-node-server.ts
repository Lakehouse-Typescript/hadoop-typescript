import { randomUUID } from 'node:crypto';
import { link, open as openFile, readFile, readdir, unlink } from 'node:fs/promises';
import { createConnection, createServer, type AddressInfo, type Server, type Socket } from 'node:net';
import type { Duplex } from 'node:stream';
import { dirname, join, resolve } from 'node:path';
import { HdfsConfiguration } from '../../common/config/index.js';
import { AccessControlException } from '../../common/fs/errors.js';
import {
  ChecksumType,
  DataChecksum,
  IOException,
  ProtobufReader,
  ProtobufWireType,
  ProtobufWriter,
} from '../../common/io/index.js';
import {
  HadoopRpcClient, HadoopRpcServer, isHadoopRpcSecurityEnabled, getHadoopRpcKerberosServerOptions,
  createHadoopRpcSecurityPolicy, parseHadoopRpcQop,
  type HadoopRpcCallContext, type HadoopRpcTokenResolver, type HadoopRpcKerberosServerOptions,
} from '../../common/ipc/index.js';
import { CLIENT_DATANODE_PROTOCOL_NAME, CLIENT_DATANODE_PROTOCOL_VERSION } from '../protocol/client-datanode-protocol.js';
import {
  connectDataNodeSocket,
  DataNodeSocketReader,
  finishDataNodeTransfer,
  readDataNodeTransferResponse,
  validateDataNodeTimeout,
  writeDataNodeSocket,
} from '../protocol/data-node-transport.js';
import { HdfsStorageType, type HdfsBlockToken, type HdfsDataNodeInfo, type HdfsLocatedBlock } from '../protocol/block-locations.js';
import { HdfsBlockAccessMode, HdfsBlockTokenManager, type HdfsExportedBlockKeys } from '../protocol/block-token.js';
import {
  acceptHdfsDataTransfer, connectHdfsDataTransfer, openHdfsDataTransfer, resolveHdfsDataTransferProtection,
  type HdfsDataTransferProtection,
} from '../protocol/data-transfer-sasl.js';
import {
  encodeHdfsCopyBlockRequest, HDFS_COPY_BLOCK_OPCODE, HDFS_REPLACE_BLOCK_OPCODE,
} from '../protocol/block-move.js';
import { decodeBlockReadResponse, readBlockPacket } from '../client/data-node-reader.js';
import {
  computeHdfsBlockChecksum,
  decodeHdfsBlockChecksumOptions,
  encodeHdfsBlockChecksum,
} from '../protocol/block-checksum.js';
import { decodeHdfsErasureCodingPolicyProto, type HdfsErasureCodingPolicy } from '../protocol/erasure-coding-policy.js';
import { getHdfsErasureCodingReconstructionXmits } from '../protocol/erasure-coding-codec.js';
import { checksumStripedBlock } from '../client/file-checksum.js';
import { readStripedBlockGroupRange } from '../client/name-node-client.js';
import { reconstructHdfsErasureCodingBlocks } from '../client/erasure-coding-recovery.js';
import {
  HdfsDataNodeReplicaState,
  createDataNodeProtocolMethodHeader,
  decodeVersionResponse,
  decodeRegisterDatanodeRequest,
  decodeSendHeartbeatResponse,
  encodeVersionRequest,
  encodeBlockReportRequest,
  encodeBlockReceivedAndDeletedRequest,
  HdfsReceivedDeletedBlockStatus,
  decodeDataNodeCacheReportResponse,
  encodeDataNodeCacheReportRequest,
  encodeDataNodeReportBadBlocksRequest,
  encodeRegisterDatanodeRequest,
  encodeSendHeartbeatRequest,
  type HdfsDataNodeStorageReport,
  type HdfsDataNodeBlockReport,
  type HdfsDataNodeIncrementalBlockReport,
  type HdfsDataNodeCacheCommand,
  type HdfsDataNodeBlockTransfer,
  type HdfsDataNodeTransferTarget,
  type HdfsDataNodeErasureCodingReconstruction,
  type HdfsCommitBlockSynchronizationRequest,
  encodeCommitBlockSynchronizationRequest,
  type HdfsNamespaceInfo,
} from '../protocol/data-node-protocol.js';
import {
  createInterDatanodeMethodHeader,
  decodeInitReplicaRecoveryRequest,
  decodeInitReplicaRecoveryResponse,
  decodeUpdateReplicaUnderRecoveryRequest,
  decodeUpdateReplicaUnderRecoveryResponse,
  encodeInitReplicaRecoveryRequest,
  encodeInitReplicaRecoveryResponse,
  encodeUpdateReplicaUnderRecoveryRequest,
  encodeUpdateReplicaUnderRecoveryResponse,
  INTER_DATANODE_PROTOCOL_NAME,
  INTER_DATANODE_PROTOCOL_VERSION,
  type HdfsRecoveringBlock,
} from '../protocol/inter-datanode-protocol.js';
import {
  HdfsDataNodeBlockStore,
  type HdfsDataNodeBlockWriteSession,
  type HdfsOpenBlock,
  type HdfsStoredBlock,
} from './block-store.js';
import { readBlockChecksums, verifyBlockRange } from './block-metadata.js';
import { HdfsDataNodeCache, type HdfsLockedMemoryProvider } from './data-node-cache.js';

const dataTransferVersion = 28;
const writeBlockOpcode = 80;
const readBlockOpcode = 81;
const transferBlockOpcode = 86;
const blockChecksumOpcode = 85;
const blockGroupChecksumOpcode = 90;
const pipelineSetupAppend = 0;
const pipelineSetupAppendRecovery = 1;
const pipelineSetupStreamingRecovery = 3;
const pipelineCloseRecovery = 5;
const pipelineSetupCreate = 6;
const transferOpenReplica = 7;
const transferFinalizedReplica = 8;
const statusSuccess = 0;
const statusError = 1;
const statusChecksumOk = 6;
const defaultMaximumPacketSize = 16 * 1024 * 1024;
const defaultMaximumBlockLength = 2 * 1024 * 1024 * 1024;
const maximumRequestLength = 1024 * 1024;
const pipelineTimeoutExtensionMs = 5_000;
const maximumUInt64 = 0xffffffffffffffffn;
const defaultHeartbeatIntervalMs = 3_000;
const defaultBlockReportIntervalMs = 21_600_000;
const dataNodeIdentityFileName = 'DN_IDENTITY';
const blockPoolIdentityFileName = 'BP_IDENTITY';
const dataNodeVolumeIdentityFileName = 'STORAGE_IDENTITY';

interface HdfsDataNodeIdentity {
  readonly formatVersion: 1;
  readonly datanodeUuid: string;
  readonly storageUuid: string;
}

interface HdfsDataNodeVolumeIdentity {
  readonly formatVersion: 1;
  readonly storageUuid: string;
}

interface HdfsDataNodeStorageVolume {
  readonly directory: string;
  readonly identityPath?: string;
  readonly configuredStorageUuid?: string;
  storageUuid: string;
  readonly storageType: HdfsStorageType;
  readonly store: HdfsDataNodeBlockStore;
}

interface HdfsDataNodeNamespaceIdentity {
  readonly formatVersion: 1;
  readonly namespaceId: number;
  readonly clusterId: string;
  readonly blockPoolId: string;
  readonly cTime: string;
}

interface HdfsLocalStorageMove {
  readonly formatVersion: 1;
  readonly blockPoolId: string;
  readonly blockId: string;
  readonly generationStamp: string;
  readonly numBytes: string;
  readonly sourceStorageId: string;
  readonly targetStorageId: string;
}

export type HdfsDataNodeBlockOperation = 'READ_BLOCK' | 'WRITE_BLOCK' | 'COPY_BLOCK' | 'REPLACE_BLOCK';

export type HdfsDataNodeBlockTokenValidator = (
  token: HdfsBlockToken,
  operation: HdfsDataNodeBlockOperation,
  block: { readonly blockPoolId: string; readonly blockId: bigint; readonly generationStamp: bigint },
) => boolean | Promise<boolean>;

export interface HdfsDataNodeServerOptions {
  readonly dataDirectory: string;
  readonly blockPoolId: string;
  readonly configuration?: HdfsConfiguration;
  readonly host?: string;
  readonly advertisedHost?: string;
  readonly port?: number;
  readonly ipcPort?: number;
  readonly datanodeUuid?: string;
  readonly storageUuid?: string;
  readonly storageType?: HdfsStorageType;
  readonly additionalStorageVolumes?: readonly HdfsDataNodeStorageVolumeOptions[];
  readonly maximumPacketSize?: number;
  readonly maximumBlockLength?: number | bigint;
  readonly socketTimeoutMs?: number;
  readonly blockReportIntervalMs?: number;
  readonly nameNode?: HdfsDataNodeNameNodeConnectionOptions;
  readonly validateBlockToken?: HdfsDataNodeBlockTokenValidator;
  readonly blockTokenResolver?: HadoopRpcTokenResolver;
  readonly kerberos?: HadoopRpcKerberosServerOptions;
  readonly lockedMemoryProvider?: HdfsLockedMemoryProvider;
}

export interface HdfsDataNodeStorageVolumeOptions {
  readonly directory: string;
  readonly storageUuid?: string;
  readonly storageType?: HdfsStorageType;
}

export interface HdfsDataNodeNameNodeConnectionOptions {
  readonly host: string;
  readonly port: number;
  readonly heartbeatIntervalMs?: number;
  readonly connectTimeoutMs?: number;
  readonly requestTimeoutMs?: number;
}

interface ExtendedBlockRequest {
  readonly blockPoolId: string;
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
  readonly token: HdfsBlockToken;
  readonly clientName: string;
}

interface WriteBlockRequest extends ExtendedBlockRequest {
  readonly stage: number;
  readonly pipelineSize: number;
  readonly targets: readonly HdfsDataNodeInfo[];
  readonly checksum: DataChecksum;
  readonly minimumBytesReceived: bigint;
  readonly maximumBytesReceived: bigint;
  readonly latestGenerationStamp: bigint;
  readonly cachingStrategy: Buffer;
  readonly storageType: number;
  readonly targetStorageTypes: readonly number[];
  readonly allowLazyPersist: boolean;
  readonly pinning: boolean;
  readonly targetPinnings: readonly boolean[];
  readonly storageId?: string;
  readonly targetStorageIds: readonly string[];
}

interface ReadBlockRequest extends ExtendedBlockRequest {
  readonly offset: bigint;
  readonly length: bigint;
  readonly sendChecksums: boolean;
}

interface MoveBlockRequest extends ExtendedBlockRequest {
  readonly source?: HdfsDataNodeInfo;
  readonly deleteHint?: string;
  readonly storageType: HdfsStorageType;
  readonly storageId?: string;
}

interface WritePacket {
  readonly offsetInBlock: bigint;
  readonly sequenceNumber: bigint;
  readonly lastPacket: boolean;
  readonly syncBlock: boolean;
  readonly data: Buffer;
  readonly checksums: Buffer;
}

interface DataNodePipelineConnection {
  readonly socket: Duplex;
  readonly input: DataNodeSocketReader;
  readonly transferResponse: Promise<Buffer | undefined> | undefined;
}

class DataNodePipelineSetupError extends IOException {
  readonly firstBadLink: string;

  constructor(message: string, firstBadLink: string, options?: ErrorOptions) {
    super(message, options);
    this.firstBadLink = firstBadLink;
  }
}

/** Reports a write that this DataNode stored but a later pipeline member did not confirm. */
class DownstreamPipelineError extends IOException {
  readonly replies: readonly number[];

  constructor(message: string, replies: readonly number[] = [statusError], options?: ErrorOptions) {
    super(message, options);
    this.replies = replies;
  }
}

interface ReplicaWriter {
  readonly sockets: Set<Duplex>;
  readonly completion: Promise<void>;
  stopped: boolean;
}

interface ReportedReplica {
  readonly storageUuid: string;
  readonly generationStamp: bigint;
}

/** Serves HDFS block reads and pipelined writes over DataTransfer v28. */
export class HdfsDataNodeServer {
  readonly #configuration: HdfsConfiguration;
  readonly #blockTokens: HdfsBlockTokenManager;
  readonly #dataTransferProtection: HdfsDataTransferProtection | undefined;
  readonly #cache: HdfsDataNodeCache;
  readonly #cacheReportIntervalMs: number;
  #lastCacheReportAt = -Infinity;
  #cacheReportDue = true;
  readonly #options: Required<Pick<HdfsDataNodeServerOptions,
    'dataDirectory' | 'blockPoolId' | 'host' | 'port' | 'ipcPort' | 'maximumPacketSize' | 'maximumBlockLength' | 'socketTimeoutMs' | 'blockReportIntervalMs' | 'storageType'>>
    & Pick<HdfsDataNodeServerOptions, 'advertisedHost' | 'nameNode' | 'validateBlockToken' | 'blockTokenResolver'>
    & { readonly additionalStorageVolumes: readonly HdfsDataNodeStorageVolumeOptions[] };
  readonly #storageVolumes: HdfsDataNodeStorageVolume[];
  readonly #movingBlocks = new Set<bigint>();
  readonly #mutatingBlocks = new Set<bigint>();
  readonly #writingBlocks = new Map<bigint, ReplicaWriter>();
  readonly #movingBlockSources = new Map<bigint, HdfsDataNodeStorageVolume>();
  readonly #localMoveCompletions = new Set<Promise<void>>();
  readonly #pendingStorageMoves = new Map<bigint, { readonly path: string; readonly move: HdfsLocalStorageMove }>();
  readonly #identityPath: string;
  readonly #blockPoolIdentityPath: string;
  readonly #configuredDatanodeUuid: string | undefined;
  readonly #configuredStorageUuid: string | undefined;
  readonly #server: Server;
  readonly #ipcServer: HadoopRpcServer;
  readonly #connections = new Set<Socket>();
  #incomingConnections = 0;
  #nameNodeRpc: HadoopRpcClient | undefined;
  #namespaceInfo: HdfsNamespaceInfo | undefined;
  readonly #replicationTasks = new Map<string, Promise<void>>();
  readonly #replicationFailures = new Map<string, { readonly attempts: number; readonly retryAt: number }>();
  readonly #blockRecoveryTasks = new Map<string, Promise<void>>();
  readonly #erasureCodingTasks = new Map<string, Promise<void>>();
  readonly #erasureCodingController = new AbortController();
  readonly #erasureCodingWaiters: (() => void)[] = [];
  readonly #erasureCodingThreads: number;
  readonly #erasureCodingXmitWeight: number;
  #activeErasureCodingTasks = 0;
  #xmitsInProgress = 0;
  #heartbeatTimer: NodeJS.Timeout | undefined;
  #blockReportTimer: NodeJS.Timeout | undefined;
  #blockReportTask: Promise<void> | undefined;
  #heartbeatRunning = false;
  /** Blocks that changed since the last report, unless the next one is a full report. */
  readonly #changedBlocks = new Set<bigint>();
  #fullBlockReportDue = true;
  /** The storage and stamp that the NameNode knows for each replica. */
  #reportedReplicas = new Map<bigint, ReportedReplica>();
  #datanodeUuid: string;
  #storageUuid: string;
  #identityInitialized = false;
  #listening = false;
  #closed = false;

  constructor(options: HdfsDataNodeServerOptions) {
    this.#configuration = options.configuration ?? new HdfsConfiguration();
    this.#blockTokens = new HdfsBlockTokenManager(this.#configuration, options.blockPoolId, false);
    this.#dataTransferProtection = resolveHdfsDataTransferProtection(
      this.#configuration, this.#configuration.getBoolean('dfs.encrypt.data.transfer', false),
      async () => this.#blockTokens.generateDataEncryptionKey(),
    );
    this.#erasureCodingThreads = this.#configuration.getInt('dfs.datanode.ec.reconstruction.threads', 8);
    this.#erasureCodingXmitWeight = this.#configuration.getFloat('dfs.datanode.ec.reconstruction.xmits.weight', 0.5);
    if (!Number.isSafeInteger(this.#erasureCodingThreads) || this.#erasureCodingThreads < 1
      || !Number.isFinite(this.#erasureCodingXmitWeight) || this.#erasureCodingXmitWeight < 0) {
      throw new RangeError('Invalid HDFS DataNode erasure coding concurrency configuration');
    }
    if (options.blockTokenResolver !== undefined && options.validateBlockToken === undefined) {
      throw new RangeError('A DataNode block token resolver requires a block token validator');
    }
    const host = options.host ?? '127.0.0.1';
    const advertisedHost = options.advertisedHost ?? (this.#configuration.getTrimmed('dfs.datanode.hostname', '') || undefined);
    const port = options.port ?? 0;
    const ipcPort = options.ipcPort ?? 0;
    const maximumPacketSize = options.maximumPacketSize ?? defaultMaximumPacketSize;
    const maximumBlockLength = options.maximumBlockLength ?? defaultMaximumBlockLength;
    const socketTimeoutMs = options.socketTimeoutMs ?? 60_000;
    const blockReportIntervalMs = options.blockReportIntervalMs ?? defaultBlockReportIntervalMs;
    const storageType = validateStorageType(options.storageType ?? HdfsStorageType.DISK);
    const additionalStorageVolumes = (options.additionalStorageVolumes ?? []).map((volume) => ({
      ...volume,
      directory: volume.directory,
      storageType: validateStorageType(volume.storageType ?? HdfsStorageType.DISK),
    }));
    const configuredDatanodeUuid = options.datanodeUuid ?? options.storageUuid;
    const configuredStorageUuid = options.storageUuid;
    const datanodeUuid = configuredDatanodeUuid ?? randomUUID();
    const storageUuid = configuredStorageUuid ?? randomUUID();
    if (options.dataDirectory.length === 0) throw new RangeError('HDFS DataNode data directory must not be empty');
    if (additionalStorageVolumes.some((volume) => volume.directory.length === 0)) {
      throw new RangeError('HDFS DataNode storage volume directories must not be empty');
    }
    if (options.blockPoolId.length === 0) throw new RangeError('HDFS DataNode block pool ID must not be empty');
    if (host.length === 0) throw new RangeError('HDFS DataNode bind host must not be empty');
    if (options.advertisedHost !== undefined && options.advertisedHost.length === 0) {
      throw new RangeError('HDFS DataNode advertised host must not be empty');
    }
    if (!Number.isInteger(port) || port < 0 || port > 0xffff) throw new RangeError(`Invalid DataNode transfer port: ${port}`);
    if (!Number.isInteger(ipcPort) || ipcPort < 0 || ipcPort > 0xffff) throw new RangeError(`Invalid DataNode IPC port: ${ipcPort}`);
    if (!Number.isSafeInteger(maximumPacketSize) || maximumPacketSize < 64 || maximumPacketSize > 0x7fffffff) {
      throw new RangeError(`Invalid DataNode packet size limit: ${maximumPacketSize}`);
    }
    if (typeof maximumBlockLength === 'number'
      && (!Number.isSafeInteger(maximumBlockLength) || maximumBlockLength < 1)) {
      throw new RangeError(`Invalid maximum DataNode block length: ${maximumBlockLength}`);
    }
    if (typeof maximumBlockLength === 'bigint' && maximumBlockLength < 1n) {
      throw new RangeError(`Invalid maximum DataNode block length: ${maximumBlockLength}`);
    }
    if (datanodeUuid.length === 0) throw new RangeError('DataNode UUID must not be empty');
    if (storageUuid.length === 0) throw new RangeError('DataNode storage UUID must not be empty');
    const directories = [options.dataDirectory, ...additionalStorageVolumes.map((volume) => volume.directory)]
      .map((directory) => resolve(directory));
    if (new Set(directories).size !== directories.length) {
      throw new RangeError('HDFS DataNode storage volumes must use unique directories');
    }
    const configuredStorageUuids = [configuredStorageUuid, ...additionalStorageVolumes.map((volume) => volume.storageUuid)]
      .filter((value): value is string => value !== undefined);
    if (configuredStorageUuids.some((value) => value.length === 0)
      || new Set(configuredStorageUuids).size !== configuredStorageUuids.length) {
      throw new RangeError('HDFS DataNode storage volume UUIDs must be non-empty and unique');
    }
    validateDataNodeTimeout(socketTimeoutMs, 'DataNode socket timeout');
    if (!Number.isSafeInteger(blockReportIntervalMs) || blockReportIntervalMs < 1) {
      throw new RangeError(`Invalid DataNode block report interval: ${blockReportIntervalMs}`);
    }
    const nameNode = options.nameNode === undefined ? undefined : validateNameNodeConnection(options.nameNode);
    const normalizedOptions = {
      dataDirectory: options.dataDirectory,
      blockPoolId: options.blockPoolId,
      host,
      port,
      ipcPort,
      maximumPacketSize,
      maximumBlockLength,
      socketTimeoutMs,
      blockReportIntervalMs,
      storageType,
      additionalStorageVolumes,
      ...(nameNode === undefined ? {} : { nameNode }),
      ...(advertisedHost === undefined ? {} : { advertisedHost }),
      ...(options.validateBlockToken === undefined ? {} : { validateBlockToken: options.validateBlockToken }),
      ...(options.blockTokenResolver === undefined ? {} : { blockTokenResolver: options.blockTokenResolver }),
    };
    this.#options = normalizedOptions;
    this.#identityPath = join(resolve(options.dataDirectory), dataNodeIdentityFileName);
    this.#blockPoolIdentityPath = join(resolve(options.dataDirectory), blockPoolIdentityFileName);
    this.#configuredDatanodeUuid = configuredDatanodeUuid;
    this.#configuredStorageUuid = configuredStorageUuid;
    this.#datanodeUuid = datanodeUuid;
    this.#storageUuid = storageUuid;
    this.#storageVolumes = [
      {
        directory: resolve(options.dataDirectory),
        storageUuid,
        storageType,
        store: new HdfsDataNodeBlockStore(options.dataDirectory, maximumBlockLength),
      },
      ...additionalStorageVolumes.map((volume) => ({
        directory: resolve(volume.directory),
        identityPath: join(resolve(volume.directory), dataNodeVolumeIdentityFileName),
        ...(volume.storageUuid === undefined ? {} : { configuredStorageUuid: volume.storageUuid }),
        storageUuid: volume.storageUuid ?? randomUUID(),
        storageType: volume.storageType,
        store: new HdfsDataNodeBlockStore(volume.directory, maximumBlockLength),
      })),
    ];
    this.#cacheReportIntervalMs = Number(this.#configuration.getLong('dfs.cachereport.intervalMsec', 10_000n));
    if (!Number.isSafeInteger(this.#cacheReportIntervalMs) || this.#cacheReportIntervalMs < 0) {
      throw new RangeError('Invalid HDFS DataNode cache report interval');
    }
    const cacheThreads = this.#configuration.getInt('dfs.datanode.fsdatasetcache.max.threads.per.volume', 4)
      * this.#storageVolumes.length;
    const persistentCacheDirectories = this.#configuration.getTrimmedStrings('dfs.datanode.pmem.cache.dirs').filter((directory) => directory.length > 0);
    this.#cache = new HdfsDataNodeCache(
      this.#configuration.getLongBytes('dfs.datanode.max.locked.memory', 0n), cacheThreads, options.lockedMemoryProvider,
      async (id) => {
        const found = await this.findStorageVolumeForBlock(this.#options.blockPoolId, id);
        if (found === undefined || found.block.state !== HdfsDataNodeReplicaState.FINALIZED) return undefined;
        return found.volume.store.openBlock(this.#options.blockPoolId, id, found.block.generationStamp);
      },
      async (block) => {
        const current = await this.getStoredBlock(block.blockId);
        return current?.state === HdfsDataNodeReplicaState.FINALIZED && current.generationStamp === block.generationStamp
          && current.numBytes === block.numBytes;
      },
      () => { this.#cacheReportDue = true; },
      ...(persistentCacheDirectories.length === 0 ? [] : [{
        directories: persistentCacheDirectories, blockPoolId: this.#options.blockPoolId,
        recovery: this.#configuration.getBoolean('dfs.datanode.pmem.cache.recovery', true),
      }] as const),
    );
    this.#server = createServer((socket) => this.accept(socket));
    const kerberos = options.kerberos ?? getHadoopRpcKerberosServerOptions(
      this.#configuration, 'dfs.datanode.kerberos.principal', 'dfs.datanode.keytab.file', advertisedHost ?? host,
    );
    this.#ipcServer = new HadoopRpcServer({
      host, port: ipcPort,
      requireSaslAuthentication: isHadoopRpcSecurityEnabled(this.#configuration),
      protection: parseHadoopRpcQop(this.#configuration.getTrimmed('hadoop.rpc.protection', 'authentication')),
      ...createHadoopRpcSecurityPolicy(this.#configuration, kerberos),
      ...(kerberos === undefined ? {} : { kerberos }),
      tokenResolver: (identifier) => options.blockTokenResolver?.(identifier) ?? this.#blockTokens.resolvePassword(identifier),
    });
    this.#ipcServer.registerProtocol({
      protocolName: CLIENT_DATANODE_PROTOCOL_NAME,
      protocolVersion: CLIENT_DATANODE_PROTOCOL_VERSION,
      methods: {
        getReplicaVisibleLength: (request, context) => this.getReplicaVisibleLength(request, context),
      },
    });
    this.#ipcServer.registerProtocol({
      protocolName: INTER_DATANODE_PROTOCOL_NAME,
      protocolVersion: INTER_DATANODE_PROTOCOL_VERSION,
      methods: {
        initReplicaRecovery: (request, context) => {
          this.requireInterDataNodeAuthentication(context);
          return this.initReplicaRecovery(request);
        },
        updateReplicaUnderRecovery: (request, context) => {
          this.requireInterDataNodeAuthentication(context);
          return this.updateReplicaUnderRecovery(request);
        },
      },
    });
  }

  /** Installs the NameNode's block keys for this block pool. */
  updateBlockTokenKeys(keys: HdfsExportedBlockKeys): void {
    this.#blockTokens.importKeys(keys);
  }

  async listen(): Promise<void> {
    if (this.#closed) throw new IOException('HDFS DataNode server is closed');
    if (this.#listening) {
      if (this.#options.nameNode !== undefined && this.#heartbeatTimer === undefined) {
        await this.sendHeartbeat().catch(() => undefined);
        this.scheduleHeartbeat(this.#options.nameNode.heartbeatIntervalMs ?? defaultHeartbeatIntervalMs);
        this.scheduleBlockReport();
      }
      return;
    }
    await Promise.all(this.#storageVolumes.map((volume) => volume.store.initialize()));
    await this.initializeIdentity();
    await this.initializeAdditionalStorageVolumeIdentities();
    await this.recoverStorageMoves();
    await this.#cache.initialize();
    await new Promise<void>((resolve, reject) => {
      const onError = (error: Error): void => {
        this.#server.off('listening', onListening);
        reject(new IOException('Could not start HDFS DataNode server', { cause: error }));
      };
      const onListening = (): void => {
        this.#server.off('error', onError);
        resolve();
      };
      this.#server.once('error', onError);
      this.#server.once('listening', onListening);
      this.#server.listen(this.#options.port, this.#options.host);
    });
    try {
      await this.#ipcServer.listen();
      this.#listening = true;
    } catch (error) {
      await new Promise<void>((resolve) => this.#server.close(() => resolve())).catch(() => undefined);
      throw error;
    }
    if (this.#options.nameNode !== undefined) {
      await this.sendHeartbeat().catch(() => undefined);
      this.scheduleHeartbeat(this.#options.nameNode.heartbeatIntervalMs ?? defaultHeartbeatIntervalMs);
      this.scheduleBlockReport();
    }
  }

  getAddress(): AddressInfo {
    const address = this.#server.address();
    if (address === null || typeof address === 'string') throw new IOException('HDFS DataNode server is not listening');
    return address;
  }

  getInfo(): HdfsDataNodeInfo {
    const address = this.getAddress();
    const advertisedHost = this.#options.advertisedHost
      ?? (this.#options.host === '0.0.0.0' || this.#options.host === '::' ? '127.0.0.1' : this.#options.host);
    return {
      ipAddress: advertisedHost,
      hostName: advertisedHost,
      datanodeUuid: this.#datanodeUuid,
      xferPort: address.port,
      infoPort: 0,
      ipcPort: this.#ipcServer.getAddress().port,
    };
  }

  getBlockPoolId(): string {
    return this.#options.blockPoolId;
  }

  getStorageUuid(): string {
    if (!this.#identityInitialized) throw new IOException('HDFS DataNode identity is not initialized; call listen() first');
    return this.#storageUuid;
  }

  getStorageVolumes(): readonly { readonly storageUuid: string; readonly storageType: HdfsStorageType }[] {
    if (!this.#identityInitialized) throw new IOException('HDFS DataNode identity is not initialized; call listen() first');
    return this.#storageVolumes.map(({ storageUuid, storageType }) => ({ storageUuid, storageType }));
  }

  async getStorageReports(): Promise<readonly HdfsDataNodeStorageReport[]> {
    return Promise.all(this.#storageVolumes.map(async (volume) => {
      const usage = await volume.store.getStorageUsage(this.#options.blockPoolId);
      return {
        storageUuid: volume.storageUuid,
        storageType: volume.storageType,
        capacity: usage.capacity,
        dfsUsed: usage.dfsUsed,
        remaining: usage.remaining,
        blockPoolUsed: usage.dfsUsed,
      };
    }));
  }

  getXmitsInProgress(): number {
    return this.#xmitsInProgress;
  }

  async getReportMetrics(): Promise<{
    readonly numBlocks: number; readonly xceiverCount: number; readonly xmitsInProgress: number;
  }> {
    const blocks = await Promise.all(this.#storageVolumes.map((volume) => volume.store.listBlocks(this.#options.blockPoolId)));
    return {
      numBlocks: blocks.reduce((count, volume) => count + volume.length, 0),
      xceiverCount: this.#incomingConnections, xmitsInProgress: this.#xmitsInProgress,
    };
  }

  private getStorageVolume(storageUuid?: string): HdfsDataNodeStorageVolume {
    const volume = storageUuid === undefined
      ? this.#storageVolumes[0]
      : this.#storageVolumes.find((candidate) => candidate.storageUuid === storageUuid);
    if (volume === undefined) {
      throw new IOException(`HDFS DataNode does not have storage volume ${storageUuid ?? '<default>'}`);
    }
    return volume;
  }

  private lockReplicaMutation(blockId: bigint, allowWriting = false): () => void {
    if (this.#movingBlocks.has(blockId) || this.#mutatingBlocks.has(blockId)
      || (!allowWriting && this.#writingBlocks.has(blockId))) {
      throw new IOException(`HDFS block ${blockId} is being moved or modified`);
    }
    this.#mutatingBlocks.add(blockId);
    return () => { this.#mutatingBlocks.delete(blockId); };
  }

  private lockReplicaWrite(blockId: bigint, socket: Duplex): { readonly writer: ReplicaWriter; readonly unlock: () => void } {
    if (this.#movingBlocks.has(blockId) || this.#mutatingBlocks.has(blockId) || this.#writingBlocks.has(blockId)) {
      throw new IOException(`HDFS block ${blockId} is being moved or modified`);
    }
    let complete!: () => void;
    const completion = new Promise<void>((resolve) => { complete = resolve; });
    const writer: ReplicaWriter = { sockets: new Set([socket]), completion, stopped: false };
    this.#writingBlocks.set(blockId, writer);
    return {
      writer,
      unlock: () => {
        this.#writingBlocks.delete(blockId);
        complete();
      },
    };
  }

  /** Takes a replica over from the pipeline that failed, whose connections may not have closed yet. */
  private async replaceReplicaWriter(
    blockId: bigint, socket: Duplex,
  ): Promise<{ readonly writer: ReplicaWriter; readonly unlock: () => void }> {
    const unlock = this.lockReplicaMutation(blockId, true);
    try {
      await this.stopReplicaWriter(blockId);
    } finally {
      unlock();
    }
    return this.lockReplicaWrite(blockId, socket);
  }

  private async stopReplicaWriter(blockId: bigint): Promise<void> {
    const writer = this.#writingBlocks.get(blockId);
    if (writer === undefined) return;
    writer.stopped = true;
    for (const socket of writer.sockets) socket.destroy();
    await writer.completion;
  }

  private async withReplicaRecovery<T>(blockId: bigint, operation: () => Promise<T>): Promise<T> {
    const unlock = this.lockReplicaMutation(blockId, true);
    try {
      const result = await operation();
      await this.stopReplicaWriter(blockId);
      return result;
    } finally {
      unlock();
    }
  }

  private async findStorageVolumeForBlock(
    blockPoolId: string,
    blockId: bigint,
  ): Promise<{ readonly volume: HdfsDataNodeStorageVolume; readonly block: HdfsStoredBlock } | undefined> {
    const movingSource = this.#movingBlockSources.get(blockId);
    if (movingSource !== undefined) {
      const block = await movingSource.store.getBlock(blockPoolId, blockId);
      if (block !== undefined) return { volume: movingSource, block };
    }
    let found: { readonly volume: HdfsDataNodeStorageVolume; readonly block: HdfsStoredBlock } | undefined;
    for (const volume of this.#storageVolumes) {
      const block = await volume.store.getBlock(blockPoolId, blockId);
      if (block === undefined) continue;
      if (found !== undefined) throw new IOException(`HDFS block ${blockId} is stored on multiple volumes on this DataNode`);
      found = { volume, block };
    }
    return found;
  }

  private async initializeIdentity(): Promise<void> {
    let identity = await readDataNodeIdentity(this.#identityPath);
    if (identity === undefined) {
      identity = await createDataNodeIdentity(this.#identityPath, {
        formatVersion: 1,
        datanodeUuid: this.#datanodeUuid,
        storageUuid: this.#storageUuid,
      });
    }
    if (this.#configuredDatanodeUuid !== undefined
      && identity.datanodeUuid !== this.#configuredDatanodeUuid) {
      throw new IOException(
        `Configured DataNode UUID ${this.#configuredDatanodeUuid} does not match persisted UUID ${identity.datanodeUuid}`,
      );
    }
    if (this.#configuredStorageUuid !== undefined
      && identity.storageUuid !== this.#configuredStorageUuid) {
      throw new IOException(
        `Configured DataNode storage UUID ${this.#configuredStorageUuid} does not match persisted UUID ${identity.storageUuid}`,
      );
    }
    this.#datanodeUuid = identity.datanodeUuid;
    this.#storageUuid = identity.storageUuid;
    this.#storageVolumes[0]!.storageUuid = identity.storageUuid;
    this.#identityInitialized = true;
  }

  private async initializeAdditionalStorageVolumeIdentities(): Promise<void> {
    for (const volume of this.#storageVolumes.slice(1)) {
      const identityPath = volume.identityPath!;
      let identity = await readDataNodeVolumeIdentity(identityPath);
      if (identity === undefined) {
        identity = await createDataNodeVolumeIdentity(identityPath, {
          formatVersion: 1,
          storageUuid: volume.configuredStorageUuid ?? volume.storageUuid,
        });
      }
      if (volume.configuredStorageUuid !== undefined && identity.storageUuid !== volume.configuredStorageUuid) {
        throw new IOException(
          `Configured DataNode storage UUID ${volume.configuredStorageUuid} does not match persisted UUID ${identity.storageUuid}`,
        );
      }
      volume.storageUuid = identity.storageUuid;
    }
    const storageUuids = this.#storageVolumes.map((volume) => volume.storageUuid);
    if (new Set(storageUuids).size !== storageUuids.length) {
      throw new IOException('HDFS DataNode storage volume UUIDs must be unique');
    }
  }

  private async recoverStorageMoves(): Promise<void> {
    const directory = dirname(this.#identityPath);
    for (const name of await readdir(directory)) {
      if (!/^\.hdfs-move-\d+\.journal$/.test(name)) continue;
      const path = join(directory, name);
      const move = parseLocalStorageMove(await readFile(path, 'utf8'));
      if (name !== `.hdfs-move-${move.blockId}.journal`) throw new IOException(`Invalid HDFS storage move journal ${path}`);
      await this.recoverStorageMove(path, move);
    }
  }

  private async recoverStorageMove(path: string, move: HdfsLocalStorageMove): Promise<void> {
    if (move.blockPoolId !== this.#options.blockPoolId) throw new IOException('HDFS storage move belongs to another block pool');
    const source = this.getStorageVolume(move.sourceStorageId);
    const target = this.getStorageVolume(move.targetStorageId);
    if (source === target) throw new IOException('HDFS storage move has the same source and target');
    const blockId = BigInt(move.blockId);
    const generation = BigInt(move.generationStamp);
    const length = BigInt(move.numBytes);
    const original = await source.store.getBlock(move.blockPoolId, blockId);
    const copied = await target.store.getBlock(move.blockPoolId, blockId);
    if ((original !== undefined && (original.generationStamp !== generation || original.numBytes !== length
      || original.state !== HdfsDataNodeReplicaState.FINALIZED))
      || (copied !== undefined && (copied.generationStamp !== generation || copied.numBytes > length
        || (copied.state !== HdfsDataNodeReplicaState.RBW && copied.state !== HdfsDataNodeReplicaState.FINALIZED)
        || (copied.state === HdfsDataNodeReplicaState.FINALIZED && copied.numBytes !== length)))) {
      throw new IOException(`HDFS storage move for block ${blockId} has inconsistent replicas`);
    }
    if (copied?.state === HdfsDataNodeReplicaState.FINALIZED) {
      if (original !== undefined) await source.store.deleteBlock(move.blockPoolId, blockId, generation);
    } else {
      if (original === undefined) throw new IOException(`HDFS storage move for block ${blockId} has no finalized replica`);
      if (copied !== undefined) await target.store.deleteBlock(move.blockPoolId, blockId, generation);
    }
    await unlink(path);
    await syncDataNodeDirectory(dirname(path));
  }

  private async resolvePendingStorageMove(blockId: bigint): Promise<void> {
    const pending = this.#pendingStorageMoves.get(blockId);
    if (pending === undefined) return;
    await this.recoverStorageMove(pending.path, pending.move);
    this.#pendingStorageMoves.delete(blockId);
    this.#changedBlocks.add(blockId);
  }

  private async validateNamespaceIdentity(namespaceInfo: HdfsNamespaceInfo): Promise<void> {
    const expected: HdfsDataNodeNamespaceIdentity = {
      formatVersion: 1,
      namespaceId: namespaceInfo.storageInfo.namespaceId,
      clusterId: namespaceInfo.storageInfo.clusterId,
      blockPoolId: namespaceInfo.blockPoolId,
      cTime: namespaceInfo.storageInfo.cTime.toString(),
    };
    const persisted = await getOrCreateDataNodeNamespaceIdentity(this.#blockPoolIdentityPath, expected);
    if (persisted.namespaceId !== expected.namespaceId) {
      throw new IOException(
        `DataNode namespace ID ${persisted.namespaceId} does not match NameNode namespace ID ${expected.namespaceId}`,
      );
    }
    if (persisted.clusterId !== expected.clusterId) {
      throw new IOException(`DataNode cluster ID ${persisted.clusterId} does not match NameNode cluster ID ${expected.clusterId}`);
    }
    if (persisted.blockPoolId !== expected.blockPoolId) {
      throw new IOException(
        `DataNode block pool ${persisted.blockPoolId} does not match NameNode block pool ${expected.blockPoolId}`,
      );
    }
    if (persisted.cTime !== expected.cTime) {
      throw new IOException(`DataNode creation time ${persisted.cTime} does not match NameNode creation time ${expected.cTime}`);
    }
  }

  async getStoredBlock(blockId: bigint): Promise<HdfsStoredBlock | undefined> {
    return (await this.findStorageVolumeForBlock(this.#options.blockPoolId, blockId))?.block;
  }

  async getStorageVolumeForBlock(blockId: bigint): Promise<{
    readonly storageUuid: string;
    readonly storageType: HdfsStorageType;
    readonly block: Pick<HdfsStoredBlock, 'blockPoolId' | 'generationStamp' | 'numBytes' | 'state'>;
  } | undefined> {
    const found = await this.findStorageVolumeForBlock(this.#options.blockPoolId, blockId);
    return found === undefined
      ? undefined
      : {
        storageUuid: found.volume.storageUuid,
        storageType: found.volume.storageType,
        block: {
          blockPoolId: found.block.blockPoolId,
          generationStamp: found.block.generationStamp,
          numBytes: found.block.numBytes,
          state: found.block.state,
        },
      };
  }

  async listStoredBlocks(): Promise<readonly HdfsStoredBlock[]> {
    const blocks = await Promise.all(this.#storageVolumes.map((volume) => (
      volume.store.listBlocks(this.#options.blockPoolId)
    )));
    return blocks.flat();
  }

  getCacheState(): { readonly capacity: bigint; readonly used: bigint; readonly blockIds: readonly bigint[] } {
    return { capacity: this.#cache.capacity, used: this.#cache.used, blockIds: this.#cache.blockIds() };
  }

  applyCacheCommand(command: HdfsDataNodeCacheCommand): void {
    if (this.#closed || command.blockPoolId !== this.#options.blockPoolId) return;
    for (const id of command.blockIds) {
      if (command.action === 'CACHE') this.#cache.cache(id);
      else this.#cache.uncache(id);
    }
  }

  async deleteStoredBlock(blockId: bigint, generationStamp?: bigint): Promise<boolean> {
    const unlock = this.lockReplicaMutation(blockId);
    try {
      const found = await this.findStorageVolumeForBlock(this.#options.blockPoolId, blockId);
      if (found !== undefined && (generationStamp === undefined || found.block.generationStamp === generationStamp)) {
        this.#cache.uncache(blockId);
      }
      const deleted = found === undefined
        ? false
        : await found.volume.store.deleteBlock(this.#options.blockPoolId, blockId, generationStamp);
      if (deleted) {
        this.#changedBlocks.add(blockId);
        void this.sendBlockReport().catch(() => undefined);
      }
      return deleted;
    } finally {
      unlock();
    }
  }

  private async getReplicaVisibleLength(request: Buffer, context: HadoopRpcCallContext): Promise<Buffer> {
    const reader = new ProtobufReader(request);
    let block: ReturnType<typeof decodeExtendedBlock> | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) block = decodeExtendedBlock(reader.readMessage(field));
      else reader.skipField(field);
    }
    if (block === undefined) throw new IOException('GetReplicaVisibleLengthRequestProto is missing block');
    if (block.blockPoolId !== this.#options.blockPoolId) {
      throw new IOException(`Block belongs to another HDFS block pool: ${block.blockPoolId}`);
    }
    if (this.#options.validateBlockToken !== undefined || this.#blockTokens.enabled) {
      const identifier = context.authenticatedTokenIdentifier;
      const credentials = identifier === undefined ? undefined
        : this.#options.blockTokenResolver?.(identifier) ?? this.#blockTokens.resolvePassword(identifier);
      if (identifier === undefined || credentials === undefined) {
        throw new IOException('DataNode rejected the READ_BLOCK token');
      }
      await this.validateToken({
        identifier, password: Buffer.from(credentials.password), kind: 'HDFS_BLOCK_TOKEN', service: '',
      }, 'READ_BLOCK', block);
    }
    const found = await this.findStorageVolumeForBlock(block.blockPoolId, block.blockId);
    const length = found === undefined ? undefined : await found.volume.store.getReplicaVisibleLength(
      block.blockPoolId, block.blockId, block.generationStamp,
    );
    if (length === undefined) {
      const error = new IOException(`HDFS replica ${block.blockId} was not found`);
      error.name = 'org.apache.hadoop.hdfs.server.datanode.ReplicaNotFoundException';
      throw error;
    }
    return new ProtobufWriter().writeUInt64(1, BigInt.asUintN(64, length)).toBuffer();
  }

  private requireInterDataNodeAuthentication(context: HadoopRpcCallContext): void {
    if (context.authenticatedTokenIdentifier !== undefined) {
      throw new AccessControlException('Block tokens cannot authorize inter-DataNode recovery');
    }
  }

  private async initReplicaRecovery(request: Buffer): Promise<Buffer> {
    const parsed = decodeInitReplicaRecoveryRequest(request);
    if (parsed.block.blockPoolId !== this.#options.blockPoolId) {
      throw new IOException(`Recovery request belongs to another HDFS block pool: ${parsed.block.blockPoolId}`);
    }
    const replica = await this.withReplicaRecovery(parsed.block.blockId, async () => {
      const found = await this.findStorageVolumeForBlock(parsed.block.blockPoolId, parsed.block.blockId);
      this.#cache.uncache(parsed.block.blockId);
      return found === undefined ? undefined : found.volume.store.initReplicaRecovery(
        parsed.block.blockPoolId, parsed.block.blockId, parsed.block.generationStamp, parsed.newGenerationStamp,
      );
    });
    if (replica === undefined) return encodeInitReplicaRecoveryResponse({ replicaFound: false });
    return encodeInitReplicaRecoveryResponse({
      replicaFound: true,
      state: replica.originalState ?? replica.state,
      block: {
        blockId: replica.blockId,
        numBytes: replica.numBytes,
        generationStamp: replica.generationStamp,
      },
    });
  }

  private async updateReplicaUnderRecovery(request: Buffer): Promise<Buffer> {
    const parsed = decodeUpdateReplicaUnderRecoveryRequest(request);
    if (parsed.blockPoolId !== this.#options.blockPoolId) {
      throw new IOException(`Recovery update belongs to another HDFS block pool: ${parsed.blockPoolId}`);
    }
    const storageUuid = await this.withReplicaRecovery(parsed.blockId, async () => {
      const found = await this.findStorageVolumeForBlock(parsed.blockPoolId, parsed.blockId);
      if (found === undefined) throw new IOException(`HDFS block ${parsed.blockId} is not stored on this DataNode`);
      this.#cache.uncache(parsed.blockId);
      await found.volume.store.updateReplicaUnderRecovery(
        parsed.blockPoolId, parsed.blockId, parsed.generationStamp, parsed.recoveryId, parsed.numBytes, parsed.newLength,
        parsed.newBlockId === undefined || parsed.newBlockId === 0n ? parsed.blockId : parsed.newBlockId,
      );
      return found.volume.storageUuid;
    });
    this.#changedBlocks.add(parsed.blockId);
    if (parsed.newBlockId !== undefined && parsed.newBlockId !== 0n) this.#changedBlocks.add(parsed.newBlockId);
    void this.sendBlockReport().catch(() => undefined);
    return encodeUpdateReplicaUnderRecoveryResponse(storageUuid);
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#erasureCodingController.abort();
    if (this.#heartbeatTimer !== undefined) clearTimeout(this.#heartbeatTimer);
    this.#heartbeatTimer = undefined;
    if (this.#blockReportTimer !== undefined) clearTimeout(this.#blockReportTimer);
    this.#blockReportTimer = undefined;
    this.#nameNodeRpc?.close();
    this.#nameNodeRpc = undefined;
    await this.#cache.close();
    for (const connection of this.#connections) connection.destroy();
    const closing = [this.#ipcServer.close()];
    if (this.#listening) {
      closing.push(new Promise<void>((resolve, reject) => {
        this.#server.close((error) => {
          if (error) reject(new IOException('Could not close HDFS DataNode server', { cause: error }));
          else resolve();
        });
      }));
    }
    const results = await Promise.allSettled(closing);
    await Promise.allSettled([...this.#localMoveCompletions]);
    await Promise.allSettled([...this.#writingBlocks.values()].map((writer) => writer.completion));
    await Promise.allSettled([...this.#erasureCodingTasks.values(), ...this.#replicationTasks.values()]);
    const failure = results.find((result): result is PromiseRejectedResult => result.status === 'rejected');
    if (failure !== undefined) throw failure.reason;
    this.#listening = false;
  }

  private accept(socket: Socket): void {
    if (this.#closed) {
      socket.destroy();
      return;
    }
    socket.setNoDelay(true);
    socket.on('error', () => socket.destroy());
    this.#connections.add(socket);
    this.#incomingConnections += 1;
    socket.on('close', () => {
      this.#connections.delete(socket);
      this.#incomingConnections -= 1;
    });
    if (this.#options.socketTimeoutMs > 0) {
      socket.setTimeout(this.#options.socketTimeoutMs, () => socket.destroy());
    }
    void this.handle(socket).catch(() => socket.destroy());
  }

  private async handle(socket: Socket): Promise<void> {
    const rawInput = new DataNodeSocketReader(socket);
    const connection = this.#dataTransferProtection === undefined ? { socket, input: rawInput }
      : await acceptHdfsDataTransfer(socket, rawInput, this.#dataTransferProtection, this.#blockTokens);
    const stream = connection.socket;
    const input = connection.input;
    const operationHeader = await input.readExactly(3);
    const version = operationHeader.readUInt16BE(0);
    if (version !== dataTransferVersion) {
      throw new IOException(`Unsupported HDFS DataTransfer version: ${version}`);
    }
    const opcode = operationHeader[2]!;
    if (opcode === writeBlockOpcode) {
      await this.handleWriteBlock(stream, input, socket);
      return;
    }
    if (opcode === readBlockOpcode) {
      await this.handleReadBlock(stream, input);
      return;
    }
    if (opcode === transferBlockOpcode) {
      await this.handleTransferBlock(stream, input);
      return;
    }
    if (opcode === HDFS_COPY_BLOCK_OPCODE) {
      await this.handleCopyBlock(stream, input);
      return;
    }
    if (opcode === HDFS_REPLACE_BLOCK_OPCODE) {
      await this.handleReplaceBlock(stream, input);
      return;
    }
    if (opcode === blockChecksumOpcode) {
      await this.handleBlockChecksum(stream, input);
      return;
    }
    if (opcode === blockGroupChecksumOpcode) {
      await this.handleBlockGroupChecksum(stream, input);
      return;
    }
    throw new IOException(`Unsupported HDFS DataTransfer opcode: ${opcode}`);
  }

  private async handleWriteBlock(socket: Duplex, input: DataNodeSocketReader, connection: Socket): Promise<void> {
    let request: WriteBlockRequest;
    let session: HdfsDataNodeBlockWriteSession | undefined;
    let downstream: DataNodePipelineConnection | undefined;
    let volume: HdfsDataNodeStorageVolume | undefined;
    let unlock: (() => void) | undefined;
    try {
      request = decodeWriteBlockRequest(await input.readDelimitedMessage(maximumRequestLength));
      this.validateBlock(request, 'WRITE_BLOCK');
      const recovery = request.stage === pipelineSetupAppendRecovery
        || request.stage === pipelineSetupStreamingRecovery || request.stage === pipelineCloseRecovery;
      const isTransfer = isReplicaTransfer(request);
      if (!recovery && !isTransfer && request.stage !== pipelineSetupCreate && request.stage !== pipelineSetupAppend) {
        throw new IOException(`Unsupported HDFS block write stage: ${request.stage}`);
      }
      if (isTransfer ? request.pipelineSize !== 0
        : request.pipelineSize < 1 || request.targets.length >= request.pipelineSize) {
        throw new IOException(`Invalid HDFS write pipeline size ${request.pipelineSize} for ${request.targets.length} targets`);
      }
      volume = this.getStorageVolume(request.storageId);
      if (volume.storageType !== request.storageType) {
        throw new IOException(`HDFS write requested storage type ${request.storageType} on ${volume.storageType} volume ${volume.storageUuid}`);
      }
      await this.validateToken(
        request.token, 'WRITE_BLOCK', request,
        [request.storageType, ...request.targetStorageTypes],
        request.targetStorageIds.length === 0 ? [] : [volume.storageUuid, ...request.targetStorageIds],
      );
      if (request.stage !== pipelineSetupCreate && request.clientName.length === 0) {
        throw new IOException('HDFS append and pipeline recovery require a client name');
      }
      // Waiting for the rest of the pipeline must not make this connection look idle.
      if (this.#options.socketTimeoutMs > 0) connection.setTimeout(this.getPipelineTimeoutMs(request.targets.length + 1));
      const lock = recovery ? await this.replaceReplicaWriter(request.blockId, socket) : this.lockReplicaWrite(request.blockId, socket);
      unlock = lock.unlock;
      const { store } = volume;
      if (request.stage === pipelineSetupCreate || isTransfer) {
        const generationStamp = request.latestGenerationStamp === 0n ? request.generationStamp : request.latestGenerationStamp;
        this.#cache.uncache(request.blockId);
        session = await store.beginWrite({ ...request, generationStamp }, request.checksum);
      } else if (request.stage === pipelineSetupAppend) {
        session = await store.beginAppend(
          request, request.latestGenerationStamp, request.minimumBytesReceived, request.checksum,
        );
      } else if (request.stage === pipelineSetupAppendRecovery) {
        session = await store.recoverAppend(
          request, request.latestGenerationStamp, request.minimumBytesReceived, request.checksum,
        );
      } else if (request.stage === pipelineSetupStreamingRecovery) {
        session = await store.recoverWrite(
          request, request.latestGenerationStamp, request.minimumBytesReceived, request.maximumBytesReceived, request.checksum,
        );
      } else {
        await store.recoverClose(request, request.latestGenerationStamp, request.minimumBytesReceived);
      }
      if (request.targets.length > 0) downstream = await this.connectToTarget(request, lock.writer);
      if (request.stage !== pipelineSetupCreate && !isTransfer) {
        this.#changedBlocks.add(request.blockId);
        await this.sendBlockReport().catch(() => undefined);
      }
      if (!isTransfer) await writeBlockOpResponse(socket, statusSuccess);
    } catch (error) {
      await session?.abort().catch(() => undefined);
      unlock?.();
      downstream?.socket.destroy();
      const firstBadLink = error instanceof DataNodePipelineSetupError ? error.firstBadLink : undefined;
      await writeBlockOpResponse(socket, statusError, asErrorMessage(error), undefined, firstBadLink).catch(() => undefined);
      socket.end();
      return;
    }
    if (session === undefined) {
      unlock();
      downstream?.socket.end();
      socket.end();
      return;
    }

    // A client numbers its packets across the whole file, so the first one here can have any sequence number.
    let expectedSequenceNumber: bigint | undefined;
    let transferred = false;
    try {
      while (true) {
        let packet: WritePacket | undefined;
        try {
          packet = await readWritePacket(input, this.#options.maximumPacketSize);
          const heartbeat = packet.sequenceNumber === -1n;
          if (heartbeat && (packet.lastPacket || packet.data.byteLength !== 0 || packet.checksums.byteLength !== 0)) {
            throw new IOException('Invalid HDFS pipeline heartbeat');
          }
          if (!heartbeat && packet.sequenceNumber !== (expectedSequenceNumber ??= packet.sequenceNumber)) {
            throw new IOException(`Unexpected HDFS packet sequence ${packet.sequenceNumber}; expected ${expectedSequenceNumber}`);
          }
          if (!heartbeat && (packet.sequenceNumber < 0n || packet.offsetInBlock > session.numBytes
            || (packet.lastPacket && packet.offsetInBlock !== session.numBytes))) {
            throw new IOException(`HDFS packet ${packet.sequenceNumber} starts at ${packet.offsetInBlock}; received length is ${session.numBytes}`);
          }
          if (packet.checksums.byteLength !== request.checksum.getChecksumSizeForData(packet.data.byteLength)) {
            throw new IOException('HDFS packet checksum length does not match its data');
          }
          request.checksum.verifyChunkedSums(packet.data, packet.checksums, packet.offsetInBlock);

          if (packet.lastPacket && (packet.data.byteLength !== 0 || packet.checksums.byteLength !== 0)) {
            throw new IOException('Final HDFS packet must not contain data or checksums');
          }
          const stored = !packet.lastPacket && !heartbeat;
          if (stored) {
            const wasEmpty = session.numBytes === 0n;
            await session.write(packet.data, packet.offsetInBlock, packet.syncBlock, downstream === undefined);
            if (wasEmpty && session.numBytes > 0n) {
              this.#changedBlocks.add(request.blockId);
              await this.sendBlockReport().catch(() => undefined);
            }
          }
          const downstreamReplies = downstream === undefined ? []
            : await this.forwardWritePacket(request, downstream, packet);
          if (stored) session.acknowledge(packet.offsetInBlock + BigInt(packet.data.byteLength));
          if (packet.lastPacket) {
            // The client that asked for this copy adds this DataNode to its pipeline and goes on writing.
            if (request.stage === transferOpenReplica) await session.suspend();
            else await session.finish();
            transferred = true;
            this.#changedBlocks.add(request.blockId);
            await this.sendBlockReport().catch(() => undefined);
          }
          if (!isReplicaTransfer(request)) {
            await writePipelineAck(socket, packet.sequenceNumber, [statusSuccess, ...downstreamReplies]);
          } else if (packet.lastPacket && request.clientName.length !== 0) {
            await writeBlockOpResponse(socket, statusSuccess);
          }
          if (!heartbeat) expectedSequenceNumber = packet.sequenceNumber + 1n;
          if (packet.lastPacket) break;
        } catch (error) {
          if (isReplicaTransfer(request)) {
            await writeBlockOpResponse(socket, statusError, asErrorMessage(error)).catch(() => undefined);
          } else {
            // The client drops the last DataNode that reports an error, so DataNodes past the failed one stay out of the reply.
            const replies = error instanceof DownstreamPipelineError ? [statusSuccess, ...error.replies] : [statusError];
            await writePipelineAck(socket, packet?.sequenceNumber ?? expectedSequenceNumber ?? 0n, replies)
              .catch(() => undefined);
          }
          socket.end();
          downstream?.socket.destroy();
          return;
        }
      }
      socket.end();
    } finally {
      downstream?.socket.end();
      if (!session.isFinalized() && !transferred) {
        if (isReplicaTransfer(request)) {
          await session.abort().catch(() => undefined);
          await volume.store.deleteBlock(
            request.blockPoolId, request.blockId, request.generationStamp, HdfsDataNodeReplicaState.RBW,
          ).catch(() => undefined);
          this.#changedBlocks.add(request.blockId);
          await this.sendBlockReport().catch(() => undefined);
        } else {
          await session.suspend().catch(() => undefined);
        }
      }
      unlock();
    }
  }

  private async forwardWritePacket(
    request: WriteBlockRequest, downstream: DataNodePipelineConnection, packet: WritePacket,
  ): Promise<readonly number[]> {
    if (isReplicaTransfer(request)) {
      await writeDataNodeSocket(downstream.socket, encodeWritePacket(packet));
      if (!packet.lastPacket || downstream.transferResponse === undefined) return [];
      await confirmDataNodeTransfer(downstream.socket, downstream.transferResponse, request.clientName);
      return [];
    }
    let ack: ReturnType<typeof decodePipelineAck>;
    try {
      await writeDataNodeSocket(downstream.socket, encodeWritePacket(packet));
      ack = decodePipelineAck(await downstream.input.readDelimitedMessage(maximumRequestLength));
    } catch (error) {
      throw new DownstreamPipelineError('The downstream DataNode closed the HDFS write pipeline', undefined, { cause: error });
    }
    if (ack.replies.some((status) => status !== statusSuccess)) {
      throw new DownstreamPipelineError('A downstream DataNode rejected an HDFS write packet', ack.replies);
    }
    if (ack.sequenceNumber !== packet.sequenceNumber) {
      throw new DownstreamPipelineError(
        `Downstream HDFS pipeline acknowledged sequence ${ack.sequenceNumber}; expected ${packet.sequenceNumber}`,
      );
    }
    if (ack.replies.length !== request.targets.length) {
      throw new DownstreamPipelineError(
        `Downstream HDFS pipeline returned ${ack.replies.length} replies for ${request.targets.length} DataNodes`,
      );
    }
    return ack.replies;
  }

  /** Gives DataNodes nearer the client more time, so that the one next to a stalled DataNode reports it. */
  private getPipelineTimeoutMs(downstreamCount: number): number {
    const timeoutMs = this.#options.socketTimeoutMs;
    return timeoutMs === 0 ? 0 : timeoutMs + downstreamCount * Math.min(timeoutMs, pipelineTimeoutExtensionMs);
  }

  private async connectToTarget(request: WriteBlockRequest, writer?: ReplicaWriter): Promise<DataNodePipelineConnection> {
    const target = request.targets[0]!;
    if (target.ipAddress.length === 0 || !Number.isInteger(target.xferPort) || target.xferPort < 1 || target.xferPort > 0xffff) {
      throw new DataNodePipelineSetupError(
        `Invalid downstream DataNode address ${target.ipAddress}:${target.xferPort}`,
        `${target.ipAddress}:${target.xferPort}`,
      );
    }
    if (writer?.stopped) throw new IOException(`Another writer took over HDFS block ${request.blockId}`);
    const socket = createConnection({ host: target.ipAddress, port: target.xferPort });
    writer?.sockets.add(socket);
    socket.setNoDelay(true);
    socket.on('error', () => socket.destroy());
    this.#connections.add(socket);
    socket.on('close', () => this.#connections.delete(socket));
    if (this.#options.socketTimeoutMs > 0) {
      socket.setTimeout(this.getPipelineTimeoutMs(request.targets.length), () => socket.destroy());
    }
    try {
      await connectDataNodeSocket(socket, this.#options.socketTimeoutMs);
      const connection = await connectHdfsDataTransfer(socket, request.token, this.#dataTransferProtection);
      const { input, socket: stream } = connection;
      const operationHeader = Buffer.allocUnsafe(3);
      operationHeader.writeUInt16BE(dataTransferVersion, 0);
      operationHeader[2] = writeBlockOpcode;
      await writeDataNodeSocket(stream, Buffer.concat([operationHeader, encodeForwardedWriteBlockRequest(request, this.getInfo())]));
      if (!isReplicaTransfer(request)) {
        const response = decodeBlockOpResponse(await input.readDelimitedMessage(maximumRequestLength));
        if (response.status !== statusSuccess) {
          throw new DataNodePipelineSetupError(
            response.message || `Downstream DataNode rejected block ${request.blockId}`,
            response.firstBadLink || `${target.ipAddress}:${target.xferPort}`,
          );
        }
      }
      const transferResponse = isReplicaTransfer(request)
        ? readDataNodeTransferResponse(input, maximumRequestLength) : undefined;
      return { socket: stream, input, transferResponse };
    } catch (error) {
      socket.destroy();
      if (error instanceof DataNodePipelineSetupError) throw error;
      throw new DataNodePipelineSetupError(
        asErrorMessage(error),
        `${target.ipAddress}:${target.xferPort}`,
        { cause: error },
      );
    }
  }

  private async handleTransferBlock(socket: Duplex, input: DataNodeSocketReader): Promise<void> {
    try {
      const { targets, ...request } = decodeTransferBlockRequest(await input.readDelimitedMessage(maximumRequestLength));
      this.validateBlock(request, 'COPY_BLOCK');
      await this.validateToken(
        request.token, 'COPY_BLOCK', request,
        targets.map((target) => target.storageType), targets.map((target) => target.storageUuid),
      );
      const found = await this.findStorageVolumeForBlock(request.blockPoolId, request.blockId);
      if (found === undefined) throw new IOException(`HDFS block ${request.blockId} is not stored on this DataNode`);
      const { store } = found.volume;
      const length = await store.getReplicaVisibleLength(request.blockPoolId, request.blockId, request.generationStamp);
      if (length === undefined || length < 0n) {
        throw new IOException(`HDFS block ${request.blockId} cannot be copied from this DataNode`);
      }
      const { generationStamp, state } = found.block;
      this.#xmitsInProgress += 1;
      try {
        await this.transferBlockInternal({ blockId: request.blockId, generationStamp, numBytes: length }, targets, {
          clientName: request.clientName,
          stage: state === HdfsDataNodeReplicaState.FINALIZED ? transferFinalizedReplica : transferOpenReplica,
        });
      } finally {
        this.#xmitsInProgress -= 1;
      }
      await writeBlockOpResponse(socket, statusSuccess);
    } catch (error) {
      await writeBlockOpResponse(socket, statusError, asErrorMessage(error)).catch(() => undefined);
    }
    socket.end();
  }

  private async handleCopyBlock(socket: Duplex, input: DataNodeSocketReader): Promise<void> {
    let block: HdfsOpenBlock;
    try {
      const request = decodeMoveBlockRequest(await input.readDelimitedMessage(maximumRequestLength), false);
      this.validateBlock(request, 'COPY_BLOCK');
      await this.validateToken(request.token, 'COPY_BLOCK', request);
      const found = await this.findStorageVolumeForBlock(request.blockPoolId, request.blockId);
      if (found === undefined) throw new IOException(`HDFS block ${request.blockId} is not stored on this DataNode`);
      block = await found.volume.store.openBlock(request.blockPoolId, request.blockId, request.generationStamp);
    } catch (error) {
      await writeBlockOpResponse(socket, statusError, asErrorMessage(error)).catch(() => undefined);
      socket.end();
      return;
    }
    try {
      await this.sendBlockRead(socket, input, block.file, block, 0n, block.numBytes, true, undefined, true);
    } catch {
      socket.destroy();
    } finally {
      await block.file.close().catch(() => undefined);
      await block.metadata.close().catch(() => undefined);
      if (!socket.destroyed) socket.end();
    }
  }

  private async handleReplaceBlock(socket: Duplex, input: DataNodeSocketReader): Promise<void> {
    let request: MoveBlockRequest | undefined;
    let session: HdfsDataNodeBlockWriteSession | undefined;
    let sourceBlock: HdfsOpenBlock | undefined;
    let connection: Awaited<ReturnType<typeof openHdfsDataTransfer>> | undefined;
    let localMoveCompletion: Promise<void> | undefined;
    let completeLocalMove: (() => void) | undefined;
    let ownsMove = false;
    const cancellation = new AbortController();
    const signal = AbortSignal.any([cancellation.signal, this.#erasureCodingController.signal]);
    const cancel = (): void => cancellation.abort();
    socket.once('close', cancel);
    try {
      request = decodeMoveBlockRequest(await input.readDelimitedMessage(maximumRequestLength), true);
      this.validateBlock(request, 'REPLACE_BLOCK');
      const source = request.source!;
      const requestedId = request.storageId || undefined;
      const target = requestedId === undefined
        ? this.#storageVolumes.find((volume) => volume.storageType === request!.storageType)
        : this.getStorageVolume(requestedId);
      if (target === undefined || target.storageType !== request.storageType) {
        throw new IOException(`HDFS DataNode has no matching storage for block ${request.blockId}`);
      }
      await this.validateToken(request.token, 'REPLACE_BLOCK', request, [target.storageType], [target.storageUuid]);
      signal.throwIfAborted();
      if (this.#movingBlocks.has(request.blockId) || this.#mutatingBlocks.has(request.blockId)
        || this.#writingBlocks.has(request.blockId)) {
        throw new IOException(`HDFS block ${request.blockId} is being moved or deleted`);
      }
      this.#movingBlocks.add(request.blockId);
      ownsMove = true;
      const existing = await this.findStorageVolumeForBlock(request.blockPoolId, request.blockId);
      if (source.datanodeUuid === this.#datanodeUuid) {
        if (existing === undefined || existing.block.generationStamp !== request.generationStamp) {
          throw new IOException(`HDFS block ${request.blockId} is not available for a local move`);
        }
        if (existing.volume !== target) {
          signal.throwIfAborted();
          const previousReport = this.#blockReportTask;
          localMoveCompletion = new Promise<void>((resolve) => { completeLocalMove = resolve; });
          this.#localMoveCompletions.add(localMoveCompletion);
          await previousReport?.catch(() => undefined);
          signal.throwIfAborted();
          this.#movingBlockSources.set(request.blockId, existing.volume);
          sourceBlock = await existing.volume.store.openBlock(request.blockPoolId, request.blockId, request.generationStamp);
          if (sourceBlock.numBytes !== request.numBytes) throw new IOException('HDFS block length changed before movement');
          const move: HdfsLocalStorageMove = {
            formatVersion: 1,
            blockPoolId: request.blockPoolId,
            blockId: request.blockId.toString(),
            generationStamp: request.generationStamp.toString(),
            numBytes: request.numBytes.toString(),
            sourceStorageId: existing.volume.storageUuid,
            targetStorageId: target.storageUuid,
          };
          const path = join(dirname(this.#identityPath), `.hdfs-move-${request.blockId}.journal`);
          if (!await writeJsonFileExclusively(path, move, 'HDFS storage move')) {
            throw new IOException(`HDFS block ${request.blockId} has an unfinished storage move`);
          }
          this.#pendingStorageMoves.set(request.blockId, { path, move });
          session = await target.store.beginWrite(request, sourceBlock.checksum);
          const chunkSize = sourceBlock.checksum.getBytesPerChecksum();
          const chunkLength = Math.max(chunkSize, Math.floor((1024 * 1024) / chunkSize) * chunkSize);
          for (let offset = 0n; offset < sourceBlock.numBytes;) {
            signal.throwIfAborted();
            const length = Number(sourceBlock.numBytes - offset > BigInt(chunkLength)
              ? BigInt(chunkLength) : sourceBlock.numBytes - offset);
            const data = await readFileRange(sourceBlock.file, length, offset);
            const checksums = await readBlockChecksums(sourceBlock.metadata, sourceBlock.checksum, offset, length);
            sourceBlock.checksum.verifyChunkedSums(data, checksums, offset);
            await session.write(data, offset, false);
            offset += BigInt(length);
          }
          signal.throwIfAborted();
          await session.finish();
          session = undefined;
          this.#cache.uncache(request.blockId);
          await sourceBlock.file.close();
          await sourceBlock.metadata.close();
          sourceBlock = undefined;
          await this.resolvePendingStorageMove(request.blockId);
        }
      } else {
        if (existing !== undefined) throw new IOException(`HDFS block ${request.blockId} already exists on this DataNode`);
        const host = this.#configuration.getBoolean('dfs.datanode.use.datanode.hostname', false)
          ? source.hostName : source.ipAddress;
        connection = await openHdfsDataTransfer({
          host, port: source.xferPort, connectTimeoutMs: 20_000, socketTimeoutMs: this.#options.socketTimeoutMs,
          signal,
        }, request.token, this.#dataTransferProtection);
        await writeDataNodeSocket(connection.socket, encodeHdfsCopyBlockRequest({ ...request, blockToken: request.token }));
        const response = decodeBlockReadResponse(await connection.input.readDelimitedMessage(maximumRequestLength));
        if (response.chunkOffset !== 0n) throw new IOException('HDFS block copy must start at offset zero');
        session = await target.store.beginWrite(request, response.checksum);
        let sequence = 0n;
        while (true) {
          const packet = await readBlockPacket(connection.input, this.#options.maximumPacketSize);
          if (packet.seqno !== sequence++ || packet.offsetInBlock !== session.numBytes) {
            throw new IOException('HDFS block copy returned an unexpected packet');
          }
          if (packet.lastPacketInBlock) {
            if (packet.data.byteLength !== 0 || packet.checksums.byteLength !== 0 || session.numBytes !== request.numBytes) {
              throw new IOException('HDFS block copy ended at an unexpected length');
            }
            break;
          }
          if (packet.data.byteLength === 0 || session.numBytes + BigInt(packet.data.byteLength) > request.numBytes) {
            throw new IOException('HDFS block copy exceeded the requested length');
          }
          response.checksum.verifyChunkedSums(packet.data, packet.checksums, packet.offsetInBlock);
          await session.write(packet.data, packet.offsetInBlock, false);
        }
        await session.finish();
        session = undefined;
        await this.notifyBlockReceived(target, request, request.deleteHint ?? source.datanodeUuid).catch(() => undefined);
      }
      this.#changedBlocks.add(request.blockId);
    } catch (error) {
      await session?.abort().catch(() => undefined);
      await writeBlockOpResponse(socket, statusError, asErrorMessage(error)).catch(() => undefined);
      socket.end();
      return;
    } finally {
      socket.off('close', cancel);
      connection?.socket.destroy();
      await sourceBlock?.file.close().catch(() => undefined);
      await sourceBlock?.metadata.close().catch(() => undefined);
      if (ownsMove && request !== undefined) {
        if (this.#pendingStorageMoves.has(request.blockId)) {
          await this.resolvePendingStorageMove(request.blockId).catch((error: unknown) => {
            console.warn(`Could not recover HDFS storage move for block ${request!.blockId}: ${asErrorMessage(error)}`);
          });
        }
        if (!this.#pendingStorageMoves.has(request.blockId)) {
          this.#movingBlockSources.delete(request.blockId);
          this.#movingBlocks.delete(request.blockId);
        }
      }
      if (localMoveCompletion !== undefined) {
        this.#localMoveCompletions.delete(localMoveCompletion);
        completeLocalMove?.();
      }
    }
    await writeBlockOpResponse(socket, statusSuccess);
    socket.end();
    await this.sendBlockReport().catch(() => undefined);
  }

  private async notifyBlockReceived(
    volume: HdfsDataNodeStorageVolume, block: ExtendedBlockRequest, deleteHint: string,
  ): Promise<void> {
    if (this.#options.nameNode === undefined) return;
    const rpc = await this.getNameNodeRpc();
    await rpc.callProtobuf(createDataNodeProtocolMethodHeader('blockReceivedAndDeleted'),
      encodeBlockReceivedAndDeletedRequest(this.getInfo(), this.getNamespaceInfo(), block.blockPoolId, [{
        storageUuid: volume.storageUuid, storageType: volume.storageType,
        blocks: [{ block, status: HdfsReceivedDeletedBlockStatus.RECEIVED, deleteHint }],
      }]));
  }

  private async handleReadBlock(socket: Duplex, input: DataNodeSocketReader): Promise<void> {
    let request: ReadBlockRequest;
    try {
      request = decodeReadBlockRequest(await input.readDelimitedMessage(maximumRequestLength));
      this.validateBlock(request, 'READ_BLOCK');
      if (request.clientName.length === 0) throw new IOException('DataNode reads require a client name');
      await this.validateToken(request.token, 'READ_BLOCK', request);
    } catch (error) {
      await writeBlockOpResponse(socket, statusError, asErrorMessage(error)).catch(() => undefined);
      socket.end();
      return;
    }

    let block: HdfsOpenBlock;
    try {
      const found = await this.findStorageVolumeForBlock(request.blockPoolId, request.blockId);
      if (found === undefined) throw new IOException(`HDFS block ${request.blockId} is not stored on this DataNode`);
      block = await found.volume.store.openBlock(
        request.blockPoolId, request.blockId, request.generationStamp, request.numBytes,
      );
    } catch (error) {
      await writeBlockOpResponse(socket, statusError, asErrorMessage(error)).catch(() => undefined);
      socket.end();
      return;
    }

    let length: bigint;
    try {
      if (request.numBytes !== block.numBytes) {
        throw new IOException(`HDFS read requested block length ${request.numBytes}; stored length is ${block.numBytes}`);
      }
      if (request.offset > block.numBytes) throw new IOException('HDFS block read starts past the block length');
      length = request.length === maximumUInt64 ? block.numBytes - request.offset : request.length;
      if (request.offset + length > block.numBytes) throw new IOException('HDFS block read ends past the block length');
    } catch (error) {
      await block.file.close().catch(() => undefined);
      await block.metadata.close().catch(() => undefined);
      await writeBlockOpResponse(socket, statusError, asErrorMessage(error)).catch(() => undefined);
      socket.end();
      return;
    }

    let cachedFile: HdfsOpenBlock['file'] | undefined;
    try {
      const cached = this.#cache.get(block.blockId, block.generationStamp, block.numBytes);
      if (typeof cached === 'string') {
        cachedFile = await openFile(cached, 'r').catch(() => undefined);
        const current = this.#cache.get(block.blockId, block.generationStamp, block.numBytes);
        if (cachedFile !== undefined && current !== cached) {
          await cachedFile.close().catch(() => undefined);
          cachedFile = undefined;
        } else if (cachedFile === undefined && current === cached) {
          this.#cache.uncache(block.blockId);
        }
      }
      await this.sendBlockRead(socket, input, block.file, block, request.offset, length, request.sendChecksums,
        typeof cached === 'string' ? cachedFile : cached);
    } catch {
      socket.destroy();
    } finally {
      await cachedFile?.close().catch(() => undefined);
      await block.file.close().catch(() => undefined);
      await block.metadata.close().catch(() => undefined);
      if (!socket.destroyed) socket.end();
    }
  }

  private async handleBlockChecksum(socket: Duplex, input: DataNodeSocketReader): Promise<void> {
    let block: HdfsOpenBlock | undefined;
    try {
      const reader = new ProtobufReader(await input.readDelimitedMessage(maximumRequestLength));
      let header: Omit<ExtendedBlockRequest, 'clientName'> | undefined;
      let options: ReturnType<typeof decodeHdfsBlockChecksumOptions> = { mode: 'MD5CRC' };
      for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
        if (field.fieldNumber === 1) header = decodeBaseHeader(reader.readMessage(field));
        else if (field.fieldNumber === 2) options = decodeHdfsBlockChecksumOptions(reader.readBytes(field));
        else reader.skipField(field);
      }
      if (header === undefined) throw new IOException('OpBlockChecksumProto is missing its header');
      const request = { ...header, clientName: '' };
      this.validateBlock(request, 'READ_BLOCK');
      await this.validateToken(request.token, 'READ_BLOCK', request);
      const found = await this.findStorageVolumeForBlock(request.blockPoolId, request.blockId);
      if (found === undefined) throw new IOException(`HDFS block ${request.blockId} is not stored on this DataNode`);
      block = await found.volume.store.openBlock(request.blockPoolId, request.blockId, request.generationStamp);
      const result = await computeHdfsBlockChecksum(
        request.numBytes, block.numBytes, block.checksum, options.mode, options.stripeLength,
        async (offset, length) => {
          await verifyBlockRange(block!.file, block!.metadata, block!.checksum, offset, BigInt(length), block!.numBytes);
          return readFileRange(block!.file, length, offset);
        },
      );
      const response = new ProtobufWriter().writeEnum(1, statusSuccess)
        .writeMessage(3, encodeHdfsBlockChecksum(result, options.stripeLength));
      await writeDataNodeSocket(socket, response.toDelimitedBuffer());
    } catch (error) {
      await writeBlockOpResponse(socket, statusError, asErrorMessage(error)).catch(() => undefined);
    } finally {
      await block?.file.close().catch(() => undefined);
      await block?.metadata.close().catch(() => undefined);
      if (!socket.destroyed) socket.end();
    }
  }

  private async handleBlockGroupChecksum(socket: Duplex, input: DataNodeSocketReader): Promise<void> {
    try {
      const reader = new ProtobufReader(await input.readDelimitedMessage(maximumRequestLength));
      let header: Omit<ExtendedBlockRequest, 'clientName'> | undefined;
      let policy: HdfsErasureCodingPolicy | undefined;
      let length: bigint | undefined;
      let options: ReturnType<typeof decodeHdfsBlockChecksumOptions> = { mode: 'MD5CRC' };
      const locations: HdfsDataNodeInfo[] = [];
      const tokens: HdfsBlockToken[] = [];
      const indices: number[] = [];
      for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
        if (field.fieldNumber === 1) header = decodeBaseHeader(reader.readMessage(field));
        else if (field.fieldNumber === 2) {
          const nodes = reader.readMessage(field);
          for (let node = nodes.nextField(); node !== null; node = nodes.nextField()) {
            if (node.fieldNumber === 1) locations.push(decodeDatanodeInfo(nodes.readMessage(node)));
            else nodes.skipField(node);
          }
        } else if (field.fieldNumber === 3) tokens.push(decodeBlockToken(reader.readMessage(field)));
        else if (field.fieldNumber === 4) policy = decodeHdfsErasureCodingPolicyProto(reader.readBytes(field));
        else if (field.fieldNumber === 5) {
          if (field.wireType === ProtobufWireType.LENGTH_DELIMITED) {
            for (const index of decodePackedUInt32(reader.readBytes(field))) indices.push(index);
          }
          else indices.push(reader.readUInt32(field));
        } else if (field.fieldNumber === 6) length = reader.readUInt64(field);
        else if (field.fieldNumber === 7) options = decodeHdfsBlockChecksumOptions(reader.readBytes(field));
        else reader.skipField(field);
      }
      if (header === undefined || policy === undefined || length === undefined || length > header.numBytes
        || locations.length !== indices.length || (tokens.length !== 0 && tokens.length !== locations.length)) {
        throw new IOException('OpBlockGroupChecksumProto has invalid fields');
      }
      this.validateBlock({ ...header, numBytes: 0n, clientName: '' }, 'READ_BLOCK');
      await this.validateToken(header.token, 'READ_BLOCK', header);
      if (indices.some((index) => index > 255)) throw new IOException('Invalid HDFS block group index');
      const group: HdfsLocatedBlock = {
        blockPoolId: header.blockPoolId, blockId: header.blockId, generationStamp: header.generationStamp,
        numBytes: header.numBytes, fileOffset: 0n, corrupt: false, blockToken: header.token,
        locations, blockIndices: Buffer.from(indices), ...(tokens.length === 0 ? {} : { blockTokens: tokens }),
        storageTypes: [], storageIds: [],
      };
      const readOptions = {
        clientName: 'HadoopTS_Checksum', socketTimeoutMs: this.#options.socketTimeoutMs,
        ...(this.#dataTransferProtection === undefined ? {} : { dataTransferProtection: this.#dataTransferProtection }),
      };
      const result = await checksumStripedBlock(group, policy, length, options.mode, {
        readOptions,
        useDataNodeHostname: false,
        readStripedRange: (block, stripePolicy, start, size) => (
          readStripedBlockGroupRange(block, stripePolicy, start, size, readOptions, false)
        ),
      });
      const response = new ProtobufWriter().writeEnum(1, statusSuccess)
        .writeMessage(3, encodeHdfsBlockChecksum(result, options.stripeLength));
      await writeDataNodeSocket(socket, response.toDelimitedBuffer());
    } catch (error) {
      await writeBlockOpResponse(socket, statusError, asErrorMessage(error)).catch(() => undefined);
    } finally {
      if (!socket.destroyed) socket.end();
    }
  }

  private async sendBlockRead(
    socket: Duplex,
    input: DataNodeSocketReader,
    file: HdfsOpenBlock['file'],
    block: HdfsOpenBlock,
    requestedOffset: bigint,
    requestedLength: bigint,
    sendChecksums: boolean,
    cached?: Buffer | HdfsOpenBlock['file'],
    copy = false,
  ): Promise<void> {
    const chunkSize = BigInt(block.checksum.getBytesPerChecksum());
    const chunkOffset = requestedOffset - (requestedOffset % chunkSize);
    const requestedEnd = requestedOffset + requestedLength;
    const remainder = requestedEnd % chunkSize;
    const alignedEnd = remainder === 0n ? requestedEnd : requestedEnd + chunkSize - remainder;
    const expandedEnd = alignedEnd > block.numBytes ? block.numBytes : alignedEnd;
    const checksum = sendChecksums
      ? block.checksum
      : new DataChecksum(ChecksumType.NULL, block.checksum.getBytesPerChecksum());
    const checksumProto = new ProtobufWriter()
      .writeEnum(1, checksum.getChecksumType())
      .writeUInt32(2, checksum.getBytesPerChecksum())
      .toBuffer();
    const readChecksumInfo = new ProtobufWriter()
      .writeMessage(1, checksumProto)
      .writeUInt64(2, chunkOffset)
      .toBuffer();
    const packetLimit = this.#options.maximumPacketSize;
    const bytesPerChecksum = checksum.getBytesPerChecksum();
    const checksumSize = checksum.getChecksumSize();
    const chunksPerPacket = Math.floor((packetLimit - 33) / (bytesPerChecksum + checksumSize));
    if (chunksPerPacket < 1) throw new IOException('DataNode packet size cannot fit a checksum chunk');
    const maximumDataLength = chunksPerPacket * bytesPerChecksum;
    await writeBlockOpResponse(socket, statusSuccess, undefined, readChecksumInfo);
    let offset = chunkOffset;
    let sequenceNumber = 0n;
    while (offset < expandedEnd) {
      const dataLength = Number(expandedEnd - offset > BigInt(maximumDataLength)
        ? BigInt(maximumDataLength)
        : expandedEnd - offset);
      const data = cached === undefined ? await readFileRange(file, dataLength, offset)
        : Buffer.isBuffer(cached) ? cached.subarray(Number(offset), Number(offset) + dataLength)
          : await readFileRange(cached, dataLength, offset);
      const checksums = sendChecksums ? await readBlockChecksums(block.metadata, checksum, offset, dataLength) : Buffer.alloc(0);
      if (block.visibleLastChecksum !== undefined && offset + BigInt(dataLength) === block.numBytes && checksums.length >= 4) {
        block.visibleLastChecksum.copy(checksums, checksums.length - 4);
      }
      await writeDataNodeSocket(socket, encodeBlockPacket(offset, sequenceNumber, data, checksums));
      offset += BigInt(dataLength);
      sequenceNumber += 1n;
    }
    await writeDataNodeSocket(socket, encodeBlockPacket(offset, sequenceNumber, Buffer.alloc(0), Buffer.alloc(0)));

    if (copy) {
      await writeDataNodeSocket(socket, Buffer.from([0, 100]));
    } else if (!socket.destroyed) {
      const readStatus = await input.readDelimitedMessage(1024);
      decodeClientReadStatus(readStatus);
    }
  }

  private validateBlock(request: ExtendedBlockRequest, operation: HdfsDataNodeBlockOperation): void {
    if (request.blockPoolId !== this.#options.blockPoolId) {
      throw new IOException(`Block pool ${request.blockPoolId} does not belong to this DataNode`);
    }
    if (request.blockId < 0n || request.blockId > maximumUInt64) {
      throw new IOException(`Invalid HDFS block ID: ${request.blockId}`);
    }
    if (request.generationStamp < 0n || request.generationStamp > maximumUInt64) {
      throw new IOException(`Invalid HDFS block generation stamp: ${request.generationStamp}`);
    }
    if (request.numBytes < 0n || request.numBytes > BigInt(this.#options.maximumBlockLength)) {
      throw new IOException(`Invalid HDFS block length ${request.numBytes} for ${operation}`);
    }
  }

  private async validateToken(
    token: HdfsBlockToken,
    operation: HdfsDataNodeBlockOperation,
    block: Pick<ExtendedBlockRequest, 'blockPoolId' | 'blockId' | 'generationStamp'>,
    storageTypes: readonly number[] = [], storageIds: readonly string[] = [],
  ): Promise<void> {
    if (this.#options.validateBlockToken !== undefined) {
      if (!await this.#options.validateBlockToken(token, operation, block)) {
        throw new IOException(`DataNode rejected the ${operation} block token`);
      }
      return;
    }
    if (this.#blockTokens.enabled) {
      const mode = operation === 'READ_BLOCK' ? HdfsBlockAccessMode.READ
        : operation === 'WRITE_BLOCK' ? HdfsBlockAccessMode.WRITE
          : operation === 'COPY_BLOCK' ? HdfsBlockAccessMode.COPY : HdfsBlockAccessMode.REPLACE;
      if (!this.#blockTokens.verifyToken(token, mode, block, storageTypes, storageIds)) {
        throw new IOException(`DataNode rejected the ${operation} block token`);
      }
      return;
    }
    if (token.identifier.byteLength !== 0 || token.password.byteLength !== 0) {
      throw new IOException('DataNode block tokens require a configured token validator');
    }
  }

  private scheduleHeartbeat(delayMs: number): void {
    if (this.#closed || this.#options.nameNode === undefined) return;
    if (this.#heartbeatTimer !== undefined) clearTimeout(this.#heartbeatTimer);
    this.#heartbeatTimer = setTimeout(() => {
      this.#heartbeatTimer = undefined;
      void this.sendHeartbeat().catch(() => undefined).finally(() => {
        this.scheduleHeartbeat(this.#options.nameNode?.heartbeatIntervalMs ?? defaultHeartbeatIntervalMs);
      });
    }, delayMs);
    this.#heartbeatTimer.unref();
  }

  private scheduleBlockReport(): void {
    if (this.#closed || this.#options.nameNode === undefined) return;
    if (this.#blockReportTimer !== undefined) clearTimeout(this.#blockReportTimer);
    this.#blockReportTimer = setTimeout(() => {
      this.#blockReportTimer = undefined;
      this.#fullBlockReportDue = true;
      void this.sendBlockReport().catch(() => undefined).finally(() => this.scheduleBlockReport());
    }, this.#options.blockReportIntervalMs);
    this.#blockReportTimer.unref();
  }

  private async sendHeartbeat(): Promise<void> {
    if (this.#closed || this.#options.nameNode === undefined || this.#heartbeatRunning) return;
    this.#heartbeatRunning = true;
    try {
      const rpc = await this.getNameNodeRpc();
      const response = await rpc.callProtobuf(
        createDataNodeProtocolMethodHeader('sendHeartbeat'),
        encodeSendHeartbeatRequest(this.getInfo(), await this.getStorageReports(), this.getNamespaceInfo(), {
          xceiverCount: this.#incomingConnections,
          xmitsInProgress: this.#xmitsInProgress,
          cacheCapacity: this.#cache.capacity,
          cacheUsed: this.#cache.used,
        }),
      );
      const commands = decodeSendHeartbeatResponse(response.payload);
      if (commands.blockKeys !== undefined) this.updateBlockTokenKeys(commands.blockKeys);
      if (commands.register) {
        const registration = await rpc.callProtobuf(
          createDataNodeProtocolMethodHeader('registerDatanode'),
          encodeRegisterDatanodeRequest(this.getInfo(), this.getNamespaceInfo()),
        );
        this.updateBlockTokenKeys(decodeRegisterDatanodeRequest(registration.payload).blockKeys);
        this.#fullBlockReportDue = true;
        this.#lastCacheReportAt = -Infinity;
        this.#cacheReportDue = true;
        await this.sendBlockReport();
        return;
      }
      for (const invalidation of commands.invalidations) {
        if (invalidation.blockPoolId !== this.#options.blockPoolId) continue;
        for (const block of invalidation.blocks) {
          if (this.#movingBlocks.has(block.blockId) || this.#mutatingBlocks.has(block.blockId)
            || this.#writingBlocks.has(block.blockId)) continue;
          await this.deleteStoredBlock(block.blockId, block.generationStamp);
          // Without an answer, the NameNode repeats its command for a replica that is already gone.
          this.#changedBlocks.add(block.blockId);
          if (!this.#reportedReplicas.has(block.blockId)) {
            const { storageUuid } = this.getStorageVolume();
            this.#reportedReplicas.set(block.blockId, { storageUuid, generationStamp: block.generationStamp });
          }
        }
      }
      for (const transfer of commands.transfers) this.scheduleBlockTransfers(transfer);
      for (const command of commands.cacheCommands) this.applyCacheCommand(command);
      for (const recovery of commands.recoveries) this.scheduleBlockRecovery(recovery);
      for (const reconstruction of commands.reconstructions) {
        void this.reconstructErasureCodingBlocks(reconstruction).catch((error: unknown) => {
          if (!this.#closed) console.warn(`HDFS DataNode reconstruction failed for block group ${reconstruction.blockId}`, error);
        });
      }
      if (this.hasUnreportedBlocks()) await this.sendBlockReport();
      const now = performance.now();
      if (this.#cache.capacity > 0n && (this.#cacheReportDue || now - this.#lastCacheReportAt >= this.#cacheReportIntervalMs)) {
        this.#cacheReportDue = false;
        try {
          const report = await rpc.callProtobuf(
            createDataNodeProtocolMethodHeader('cacheReport'),
            encodeDataNodeCacheReportRequest(this.getInfo(), this.#options.blockPoolId, this.#cache.blockIds(), this.getNamespaceInfo()),
          );
          const command = decodeDataNodeCacheReportResponse(report.payload);
          if (command !== undefined) this.applyCacheCommand(command);
          this.#lastCacheReportAt = now;
        } catch (error) {
          this.#cacheReportDue = true;
          throw error;
        }
      }
    } catch (error) {
      this.#nameNodeRpc?.close();
      this.#nameNodeRpc = undefined;
      throw error;
    } finally {
      this.#heartbeatRunning = false;
    }
  }

  private async getNameNodeRpc(): Promise<HadoopRpcClient> {
    if (this.#nameNodeRpc !== undefined && !this.#nameNodeRpc.isClosed) return this.#nameNodeRpc;
    const nameNode = this.#options.nameNode;
    if (nameNode === undefined) throw new IOException('DataNode has no NameNode connection configured');
    const rpc = await HadoopRpcClient.connect({
      host: nameNode.host,
      port: nameNode.port,
      protocolName: 'org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol',
      ...(nameNode.connectTimeoutMs === undefined ? {} : { connectTimeoutMs: nameNode.connectTimeoutMs }),
      ...(nameNode.requestTimeoutMs === undefined ? {} : { requestTimeoutMs: nameNode.requestTimeoutMs }),
    });
    try {
      const versionResponse = await rpc.callProtobuf(
        createDataNodeProtocolMethodHeader('versionRequest'),
        encodeVersionRequest(),
      );
      const namespaceInfo = decodeVersionResponse(versionResponse.payload);
      if (namespaceInfo.blockPoolId !== this.#options.blockPoolId) {
        throw new IOException(
          `Configured block pool ${this.#options.blockPoolId} does not match NameNode block pool ${namespaceInfo.blockPoolId}`,
        );
      }
      await this.validateNamespaceIdentity(namespaceInfo);
      this.#namespaceInfo = namespaceInfo;
      const registration = await rpc.callProtobuf(
        createDataNodeProtocolMethodHeader('registerDatanode'),
        encodeRegisterDatanodeRequest(this.getInfo(), namespaceInfo),
      );
      this.updateBlockTokenKeys(decodeRegisterDatanodeRequest(registration.payload).blockKeys);
      this.#fullBlockReportDue = true;
      this.#nameNodeRpc = rpc;
      return rpc;
    } catch (error) {
      rpc.close();
      throw error;
    }
  }

  private hasUnreportedBlocks(): boolean {
    return this.#fullBlockReportDue || this.#changedBlocks.size > 0;
  }

  /** Tells the NameNode which replicas changed, or everything after registering and once per report interval. */
  private async sendBlockReport(): Promise<void> {
    if (this.#closed || this.#options.nameNode === undefined) return;
    if (this.#blockReportTask !== undefined) {
      await this.#blockReportTask;
      if (this.hasUnreportedBlocks()) return this.sendBlockReport();
      return;
    }
    const task = this.sendUnreportedBlocks();
    this.#blockReportTask = task;
    try {
      await task;
    } finally {
      if (this.#blockReportTask === task) this.#blockReportTask = undefined;
    }
    if (this.hasUnreportedBlocks()) return this.sendBlockReport();
  }

  private async sendUnreportedBlocks(): Promise<void> {
    if (this.#fullBlockReportDue) await Promise.all([...this.#localMoveCompletions]);
    for (const blockId of [...this.#pendingStorageMoves.keys()]) {
      if (this.#movingBlocks.has(blockId) && !this.#fullBlockReportDue) continue;
      await this.resolvePendingStorageMove(blockId);
      this.#movingBlockSources.delete(blockId);
      this.#movingBlocks.delete(blockId);
    }
    // This may register again, and then a full report is due.
    const rpc = await this.getNameNodeRpc();
    const full = this.#fullBlockReportDue;
    const changed = [...this.#changedBlocks];
    this.#fullBlockReportDue = false;
    this.#changedBlocks.clear();
    try {
      if (full) await this.sendFullBlockReport(rpc);
      else await this.sendIncrementalBlockReport(rpc, changed);
    } catch (error) {
      this.#fullBlockReportDue = true;
      throw error;
    }
  }

  private async sendFullBlockReport(rpc: HadoopRpcClient): Promise<void> {
    const reported = new Map<bigint, ReportedReplica>();
    for (const { store, storageUuid, storageType } of this.#storageVolumes) {
      const blocks = await store.listBlocks(this.#options.blockPoolId);
      await rpc.callProtobuf(
        createDataNodeProtocolMethodHeader('blockReport'),
        encodeBlockReportRequest(
          this.getInfo(), this.#options.blockPoolId, storageUuid, blocks, this.getNamespaceInfo(), storageType,
        ),
      );
      for (const { blockId, generationStamp } of blocks) reported.set(blockId, { storageUuid, generationStamp });
    }
    this.#reportedReplicas = reported;
  }

  private async sendIncrementalBlockReport(rpc: HadoopRpcClient, blockIds: readonly bigint[]): Promise<void> {
    type StorageReport = HdfsDataNodeIncrementalBlockReport['reports'][number];
    const reports = new Map<string, StorageReport & { readonly blocks: StorageReport['blocks'][number][] }>();
    const add = (storageUuid: string, change: StorageReport['blocks'][number]): void => {
      let report = reports.get(storageUuid);
      if (report === undefined) {
        report = { storageUuid, storageType: this.getStorageVolume(storageUuid).storageType, blocks: [] };
        reports.set(storageUuid, report);
      }
      report.blocks.push(change);
    };
    for (const blockId of blockIds) {
      const previous = this.#reportedReplicas.get(blockId);
      const found = await this.findStorageVolumeForBlock(this.#options.blockPoolId, blockId);
      if (previous !== undefined && previous.storageUuid !== found?.volume.storageUuid) {
        add(previous.storageUuid, {
          block: { blockId, generationStamp: previous.generationStamp, numBytes: 0n },
          status: HdfsReceivedDeletedBlockStatus.DELETED,
        });
        this.#reportedReplicas.delete(blockId);
      }
      if (found === undefined) continue;
      const { generationStamp, numBytes, state } = found.block;
      if (state !== HdfsDataNodeReplicaState.FINALIZED && state !== HdfsDataNodeReplicaState.RBW) continue;
      add(found.volume.storageUuid, {
        block: { blockId, generationStamp, numBytes },
        status: state === HdfsDataNodeReplicaState.FINALIZED
          ? HdfsReceivedDeletedBlockStatus.RECEIVED : HdfsReceivedDeletedBlockStatus.RECEIVING,
      });
      this.#reportedReplicas.set(blockId, { storageUuid: found.volume.storageUuid, generationStamp });
    }
    if (reports.size === 0) return;
    await rpc.callProtobuf(createDataNodeProtocolMethodHeader('blockReceivedAndDeleted'), encodeBlockReceivedAndDeletedRequest(
      this.getInfo(), this.getNamespaceInfo(), this.#options.blockPoolId, [...reports.values()],
    ));
  }

  private scheduleBlockTransfers(transfer: HdfsDataNodeBlockTransfer): void {
    if (this.#closed || transfer.blockPoolId !== this.#options.blockPoolId) return;
    const now = Date.now();
    for (const [key, failure] of this.#replicationFailures) {
      if (failure.retryAt + 60_000 < now) this.#replicationFailures.delete(key);
    }
    for (const blockTransfer of transfer.blocks) {
      const targets = blockTransfer.targets.filter((target) => target.info.datanodeUuid !== this.getInfo().datanodeUuid);
      if (targets.length === 0) continue;
      const key = blockTransfer.block.blockId.toString() + ':'
        + blockTransfer.block.generationStamp.toString() + ':'
        + targets.map((target) => target.info.datanodeUuid).join(',');
      if (this.#replicationTasks.has(key)) continue;
      if ((this.#replicationFailures.get(key)?.retryAt ?? 0) > now) continue;
      const task = this.transferBlock(blockTransfer.block, targets).then(
        () => this.#replicationFailures.delete(key),
        (error: unknown) => {
          const attempts = (this.#replicationFailures.get(key)?.attempts ?? 0) + 1;
          const retryDelayMs = Math.min(60_000, 1000 * (2 ** Math.min(attempts - 1, 6)));
          this.#replicationFailures.set(key, { attempts, retryAt: Date.now() + retryDelayMs });
          console.warn('HDFS DataNode block transfer failed for block ' + blockTransfer.block.blockId, error);
        },
      ).then(() => undefined);
      this.#replicationTasks.set(key, task);
      void task.finally(() => {
        if (this.#replicationTasks.get(key) === task) this.#replicationTasks.delete(key);
      });
    }
  }

  reconstructErasureCodingBlocks(reconstruction: HdfsDataNodeErasureCodingReconstruction): Promise<void> {
    if (this.#closed || reconstruction.blockPoolId !== this.#options.blockPoolId) {
      return Promise.reject(new IOException('HDFS DataNode cannot reconstruct this block pool'));
    }
    const key = `${reconstruction.blockId}:${reconstruction.generationStamp}:`
      + reconstruction.targets.map((target) => `${target.index}@${target.info.datanodeUuid}`).join(',');
    const existing = this.#erasureCodingTasks.get(key);
    if (existing !== undefined) return existing;
    const xmits = getHdfsErasureCodingReconstructionXmits(
      reconstruction.numBytes, reconstruction.policy, reconstruction.targets.length, this.#erasureCodingXmitWeight,
    );
    this.#xmitsInProgress += xmits;
    const task = this.runErasureCodingReconstruction(reconstruction).finally(() => { this.#xmitsInProgress -= xmits; });
    this.#erasureCodingTasks.set(key, task);
    const clear = (): void => {
      if (this.#erasureCodingTasks.get(key) === task) this.#erasureCodingTasks.delete(key);
    };
    void task.then(clear, clear);
    return task;
  }

  private async runErasureCodingReconstruction(reconstruction: HdfsDataNodeErasureCodingReconstruction): Promise<void> {
    if (this.#activeErasureCodingTasks >= this.#erasureCodingThreads) {
      await new Promise<void>((resolve) => { this.#erasureCodingWaiters.push(resolve); });
    } else {
      this.#activeErasureCodingTasks += 1;
    }
    try {
      this.#erasureCodingController.signal.throwIfAborted();
      await reconstructHdfsErasureCodingBlocks(
        reconstruction, this.#configuration, this.getInfo(), this.#options.socketTimeoutMs, this.#erasureCodingController.signal,
        (block) => this.reportRemoteBadBlock(block),
        this.#blockTokens,
        this.#dataTransferProtection,
      );
    } finally {
      const next = this.#erasureCodingWaiters.shift();
      if (next === undefined) this.#activeErasureCodingTasks -= 1;
      else next();
    }
  }

  private async reportRemoteBadBlock(block: HdfsLocatedBlock): Promise<void> {
    if (this.#closed || this.#options.nameNode === undefined) return;
    const rpc = await this.getNameNodeRpc();
    await rpc.callProtobuf(
      createDataNodeProtocolMethodHeader('reportBadBlocks'), encodeDataNodeReportBadBlocksRequest([block]),
    );
  }

  private scheduleBlockRecovery(recovery: HdfsRecoveringBlock): void {
    if (this.#closed || recovery.blockPoolId !== this.#options.blockPoolId) return;
    const key = `${recovery.blockId}:${recovery.newGenerationStamp}`;
    if (this.#blockRecoveryTasks.has(key)) return;
    const task = this.recoverBlock(recovery).catch((error: unknown) => {
      console.warn('HDFS DataNode block recovery failed for block ' + recovery.blockId, error);
    }).then(() => undefined);
    this.#blockRecoveryTasks.set(key, task);
    void task.finally(() => {
      if (this.#blockRecoveryTasks.get(key) === task) this.#blockRecoveryTasks.delete(key);
    });
  }

  private async recoverBlock(recovery: HdfsRecoveringBlock): Promise<void> {
    interface ReplicaRecoveryCandidate {
      readonly info: HdfsDataNodeInfo;
      readonly state: HdfsDataNodeReplicaState;
      readonly numBytes: bigint;
      readonly generationStamp: bigint;
      readonly storageUuid?: string;
    }
    const candidates: ReplicaRecoveryCandidate[] = [];
    let errorCount = 0;
    for (const info of recovery.locations) {
      try {
        if (info.datanodeUuid === this.#datanodeUuid) {
          const { found, replica } = await this.withReplicaRecovery(recovery.blockId, async () => {
            const found = await this.findStorageVolumeForBlock(recovery.blockPoolId, recovery.blockId);
            const replica = found === undefined ? undefined : await found.volume.store.initReplicaRecovery(
              recovery.blockPoolId, recovery.blockId, recovery.generationStamp, recovery.newGenerationStamp,
            );
            return { found, replica };
          });
          if (replica !== undefined
            && replica.generationStamp >= recovery.generationStamp
            && replica.numBytes > 0n) {
            candidates.push({
              info,
              state: replica.originalState ?? replica.state,
              numBytes: replica.numBytes,
              generationStamp: replica.generationStamp,
              storageUuid: found!.volume.storageUuid,
            });
          }
          continue;
        }
        const rpc = await HadoopRpcClient.connect({
          host: info.ipAddress || info.hostName,
          port: info.ipcPort,
          protocolName: INTER_DATANODE_PROTOCOL_NAME,
          connectTimeoutMs: this.#options.socketTimeoutMs,
          requestTimeoutMs: this.#options.socketTimeoutMs,
        });
        try {
          const response = await rpc.callProtobuf(
            createInterDatanodeMethodHeader('initReplicaRecovery'),
            encodeInitReplicaRecoveryRequest(recovery),
          );
          const replica = decodeInitReplicaRecoveryResponse(response.payload);
          if (!replica.replicaFound) continue;
          if (replica.state === undefined || replica.block === undefined) {
            throw new IOException('DataNode returned incomplete replica recovery information');
          }
          if (replica.block.generationStamp >= recovery.generationStamp && replica.block.numBytes > 0n) {
            candidates.push({
              info,
              state: replica.state,
              numBytes: replica.block.numBytes,
              generationStamp: replica.block.generationStamp,
            });
          }
        } finally {
          rpc.close();
        }
      } catch (error) {
        errorCount += 1;
        if (error instanceof IOException) {
          if (error.message.includes('already has recovery generation')) continue;
        }
      }
    }
    if (recovery.locations.length > 0 && errorCount === recovery.locations.length) {
      throw new IOException(`All DataNodes failed while recovering block ${recovery.blockId}`);
    }
    const usable = candidates.filter((candidate) => (
      candidate.state <= HdfsDataNodeReplicaState.RWR
    ));
    if (candidates.length > 0 && usable.length === 0) {
      throw new IOException(`No DataNode has a recoverable replica state for block ${recovery.blockId}`);
    }
    const commitBase: Pick<HdfsCommitBlockSynchronizationRequest,
      'blockPoolId' | 'blockId' | 'generationStamp' | 'numBytes' | 'newGenerationStamp'> = {
      blockPoolId: recovery.blockPoolId,
      blockId: recovery.blockId,
      generationStamp: recovery.generationStamp,
      numBytes: recovery.numBytes,
      newGenerationStamp: recovery.newGenerationStamp,
    };
    if (usable.length === 0) {
      await this.commitRecoveredBlock({
        ...commitBase,
        newLength: 0n,
        closeFile: true,
        deleteBlock: true,
        targets: [],
      });
      return;
    }
    const bestState = Math.min(...usable.map((candidate) => candidate.state));
    let newLength: bigint;
    let participants: readonly ReplicaRecoveryCandidate[];
    if (bestState === HdfsDataNodeReplicaState.FINALIZED) {
      const finalizedLengths = new Set(usable
        .filter((candidate) => candidate.state === HdfsDataNodeReplicaState.FINALIZED)
        .map((candidate) => candidate.numBytes));
      if (finalizedLengths.size !== 1) {
        throw new IOException(`Finalized replicas of block ${recovery.blockId} have inconsistent lengths`);
      }
      newLength = [...finalizedLengths][0]!;
      participants = usable.filter((candidate) => (
        candidate.state === HdfsDataNodeReplicaState.FINALIZED
        || (candidate.state === HdfsDataNodeReplicaState.RBW && candidate.numBytes === newLength)
      ));
    } else {
      participants = usable.filter((candidate) => candidate.state === bestState);
      newLength = participants.reduce((minimum, candidate) => (
        candidate.numBytes < minimum ? candidate.numBytes : minimum
      ), participants[0]!.numBytes);
    }
    if (recovery.truncateBlock !== undefined) newLength = recovery.truncateBlock.numBytes;
    const updated: HdfsCommitBlockSynchronizationRequest['targets'][number][] = [];
    for (const participant of participants) {
      try {
        let storageUuid = participant.storageUuid;
        if (participant.info.datanodeUuid === this.#datanodeUuid) {
          storageUuid = await this.withReplicaRecovery(recovery.blockId, async () => {
            const found = await this.findStorageVolumeForBlock(recovery.blockPoolId, recovery.blockId);
            if (found === undefined) throw new IOException(`HDFS block ${recovery.blockId} is not stored on this DataNode`);
            await found.volume.store.updateReplicaUnderRecovery(
              recovery.blockPoolId, recovery.blockId, participant.generationStamp, recovery.newGenerationStamp,
              participant.numBytes, newLength, recovery.truncateBlock?.blockId ?? recovery.blockId,
            );
            return found.volume.storageUuid;
          });
          this.#changedBlocks.add(recovery.blockId);
          if (recovery.truncateBlock !== undefined) this.#changedBlocks.add(recovery.truncateBlock.blockId);
          void this.sendBlockReport().catch(() => undefined);
        } else {
          const rpc = await HadoopRpcClient.connect({
            host: participant.info.ipAddress || participant.info.hostName,
            port: participant.info.ipcPort,
            protocolName: INTER_DATANODE_PROTOCOL_NAME,
            connectTimeoutMs: this.#options.socketTimeoutMs,
            requestTimeoutMs: this.#options.socketTimeoutMs,
          });
          try {
            const response = await rpc.callProtobuf(
              createInterDatanodeMethodHeader('updateReplicaUnderRecovery'),
              encodeUpdateReplicaUnderRecoveryRequest({
                blockPoolId: recovery.blockPoolId,
                blockId: recovery.blockId,
                generationStamp: participant.generationStamp,
                numBytes: participant.numBytes,
                recoveryId: recovery.newGenerationStamp,
                newLength,
                ...(recovery.truncateBlock === undefined ? {} : { newBlockId: recovery.truncateBlock.blockId }),
              }),
            );
            storageUuid = decodeUpdateReplicaUnderRecoveryResponse(response.payload);
          } finally {
            rpc.close();
          }
        }
        if (storageUuid === undefined) throw new IOException('DataNode did not return its recovery storage UUID');
        updated.push({ info: participant.info, storageUuid });
      } catch {
        continue;
      }
    }
    if (updated.length === 0) throw new IOException(`No replicas were updated while recovering block ${recovery.blockId}`);
    await this.commitRecoveredBlock({
      ...commitBase,
      newLength,
      closeFile: true,
      deleteBlock: false,
      targets: updated,
    });
  }

  private async commitRecoveredBlock(request: HdfsCommitBlockSynchronizationRequest): Promise<void> {
    const rpc = await this.getNameNodeRpc();
    await rpc.callProtobuf(
      createDataNodeProtocolMethodHeader('commitBlockSynchronization'),
      encodeCommitBlockSynchronizationRequest(request),
    );
  }

  /** Transfers a finalized local block to the supplied DataNodes. */
  async transferBlock(
    block: HdfsDataNodeBlockReport,
    targets: readonly HdfsDataNodeTransferTarget[],
  ): Promise<void> {
    if (this.#closed) throw new IOException('HDFS DataNode server is closed');
    this.#xmitsInProgress += 1;
    try {
      await this.transferBlockInternal(block, targets);
    } finally {
      this.#xmitsInProgress -= 1;
    }
  }

  private async transferBlockInternal(
    block: HdfsDataNodeBlockReport,
    targets: readonly HdfsDataNodeTransferTarget[],
    { clientName, stage } = { clientName: '', stage: pipelineSetupCreate },
  ): Promise<void> {
    if (targets.length === 0) throw new IOException('HDFS block transfer requires a target');
    const found = await this.findStorageVolumeForBlock(this.#options.blockPoolId, block.blockId);
    if (found === undefined) throw new IOException(`HDFS block ${block.blockId} is not stored on this DataNode`);
    const stored = await found.volume.store.openBlock(
      this.#options.blockPoolId, block.blockId, block.generationStamp, clientName.length === 0 ? undefined : block.numBytes,
    );
    let connection: DataNodePipelineConnection | undefined;
    let completed = false;
    try {
      if (stored.numBytes !== block.numBytes) {
        throw new IOException(`Stored block ${block.blockId} length differs from the NameNode transfer command`);
      }
      const request: WriteBlockRequest = {
        blockPoolId: this.#options.blockPoolId,
        blockId: block.blockId,
        generationStamp: block.generationStamp,
        numBytes: block.numBytes,
        token: this.#blockTokens.issueToken(
          block.blockId, HdfsBlockAccessMode.WRITE, undefined,
          targets.map((target) => target.storageType), targets.map((target) => target.storageUuid),
        ),
        clientName,
        stage,
        pipelineSize: 0,
        targets: targets.map((target) => target.info),
        checksum: stored.checksum,
        minimumBytesReceived: 0n,
        maximumBytesReceived: 0n,
        latestGenerationStamp: 0n,
        cachingStrategy: Buffer.alloc(0),
        storageType: targets[0]?.storageType ?? HdfsStorageType.DISK,
        targetStorageTypes: targets.map((target) => target.storageType),
        allowLazyPersist: false,
        pinning: false,
        targetPinnings: targets.map(() => false),
        targetStorageIds: targets.map((target) => target.storageUuid),
        storageId: targets[0]!.storageUuid,
      };
      if (this.#closed) throw new IOException('HDFS DataNode server is closed');
      connection = await this.connectToTarget(request);
      const bytesPerChecksum = stored.checksum.getBytesPerChecksum();
      const checksumSize = stored.checksum.getChecksumSize();
      const chunksPerPacket = Math.floor((this.#options.maximumPacketSize - 33) / (bytesPerChecksum + checksumSize));
      if (chunksPerPacket < 1) throw new IOException('DataNode packet size cannot fit a checksum chunk');
      const maximumDataLength = chunksPerPacket * bytesPerChecksum;
      let offset = 0n;
      let sequenceNumber = 0n;
      while (offset < stored.numBytes) {
        const dataLength = Number(stored.numBytes - offset > BigInt(maximumDataLength)
          ? BigInt(maximumDataLength)
          : stored.numBytes - offset);
        const data = await readFileRange(stored.file, dataLength, offset);
        const checksums = await readBlockChecksums(stored.metadata, stored.checksum, offset, dataLength);
        if (stored.visibleLastChecksum !== undefined && offset + BigInt(dataLength) === stored.numBytes) {
          stored.visibleLastChecksum.copy(checksums, checksums.length - 4);
        }
        stored.checksum.verifyChunkedSums(data, checksums, offset);
        await writeDataNodeSocket(connection.socket, encodeBlockPacket(
          offset,
          sequenceNumber,
          data,
          checksums,
        ));
        offset += BigInt(dataLength);
        sequenceNumber += 1n;
      }
      await writeDataNodeSocket(connection.socket, encodeBlockPacket(
        stored.numBytes,
        sequenceNumber,
        Buffer.alloc(0),
        Buffer.alloc(0),
      ));
      if (connection.transferResponse === undefined) throw new IOException('HDFS transfer response reader is unavailable');
      await confirmDataNodeTransfer(connection.socket, connection.transferResponse, clientName);
      completed = true;
    } finally {
      if (connection !== undefined) {
        if (!completed) connection.socket.destroy();
      }
      await stored.file.close();
      await stored.metadata.close();
    }
  }

  private getNamespaceInfo(): HdfsNamespaceInfo {
    if (this.#namespaceInfo === undefined) throw new IOException('DataNode has not completed the NameNode version handshake');
    return this.#namespaceInfo;
  }
}

function validateNameNodeConnection(
  options: HdfsDataNodeNameNodeConnectionOptions,
): HdfsDataNodeNameNodeConnectionOptions & { readonly heartbeatIntervalMs: number } {
  if (options.host.length === 0) throw new RangeError('DataNode NameNode host must not be empty');
  if (!Number.isInteger(options.port) || options.port < 1 || options.port > 0xffff) {
    throw new RangeError(`Invalid DataNode NameNode RPC port: ${options.port}`);
  }
  const heartbeatIntervalMs = options.heartbeatIntervalMs ?? defaultHeartbeatIntervalMs;
  if (!Number.isSafeInteger(heartbeatIntervalMs) || heartbeatIntervalMs < 1) {
    throw new RangeError(`Invalid DataNode heartbeat interval: ${heartbeatIntervalMs}`);
  }
  return { ...options, heartbeatIntervalMs };
}

function isReplicaTransfer(request: Pick<WriteBlockRequest, 'clientName' | 'stage'>): boolean {
  return request.clientName.length === 0 || request.stage === transferOpenReplica || request.stage === transferFinalizedReplica;
}

async function confirmDataNodeTransfer(
  socket: Duplex, transferResponse: Promise<Buffer | undefined>, clientName: string,
): Promise<void> {
  // DataNodes only confirm copies made for a client, and need the connection to stay open for that.
  const response = clientName.length === 0 ? await finishDataNodeTransfer(socket, transferResponse) : await transferResponse;
  if (response === undefined) {
    if (clientName.length !== 0) throw new IOException('The target DataNode did not confirm the HDFS transfer');
    return;
  }
  const result = decodeBlockOpResponse(response);
  if (result.status !== statusSuccess) throw new IOException(result.message || 'Downstream HDFS transfer failed');
  socket.end();
}

function decodeTransferBlockRequest(
  data: Uint8Array,
): ExtendedBlockRequest & { readonly targets: readonly HdfsDataNodeTransferTarget[] } {
  const reader = new ProtobufReader(data);
  let header: ExtendedBlockRequest | undefined;
  const nodes: HdfsDataNodeInfo[] = [];
  const storageTypes: number[] = [];
  const storageIds: string[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) header = decodeClientOperationHeader(reader.readMessage(field));
    else if (field.fieldNumber === 2) nodes.push(decodeDatanodeInfo(reader.readMessage(field)));
    else if (field.fieldNumber === 3) storageTypes.push(reader.readEnum(field));
    else if (field.fieldNumber === 4) storageIds.push(reader.readString(field));
    else reader.skipField(field);
  }
  if (header === undefined || header.clientName.length === 0 || nodes.length === 0 || storageIds.length !== nodes.length) {
    throw new IOException('OpTransferBlockProto is missing required fields');
  }
  return {
    ...header,
    targets: nodes.map((info, index) => ({
      info, storageUuid: storageIds[index]!, storageType: storageTypes[index] ?? HdfsStorageType.DISK,
    })),
  };
}

function decodeWriteBlockRequest(data: Uint8Array): WriteBlockRequest {
  const reader = new ProtobufReader(data);
  let clientOperationHeader: ProtobufReader | undefined;
  let stage: number | undefined;
  let pipelineSize: number | undefined;
  let checksum: DataChecksum | undefined;
  const targets: HdfsDataNodeInfo[] = [];
  const targetStorageTypes: number[] = [];
  const targetPinnings: boolean[] = [];
  const targetStorageIds: string[] = [];
  let minimumBytesReceived = 0n;
  let maximumBytesReceived = 0n;
  let latestGenerationStamp = 0n;
  let cachingStrategy: Buffer = Buffer.alloc(0);
  let storageType = HdfsStorageType.DISK;
  let allowLazyPersist = false;
  let pinning = false;
  let storageId: string | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: clientOperationHeader = reader.readMessage(field); break;
      case 2: targets.push(decodeDatanodeInfo(reader.readMessage(field))); break;
      case 4: stage = reader.readEnum(field); break;
      case 5: pipelineSize = reader.readUInt32(field); break;
      case 6: minimumBytesReceived = reader.readUInt64(field); break;
      case 7: maximumBytesReceived = reader.readUInt64(field); break;
      case 8: latestGenerationStamp = reader.readUInt64(field); break;
      case 9: checksum = decodeChecksum(reader.readMessage(field)); break;
      case 10: cachingStrategy = reader.readBytes(field); break;
      case 11: storageType = reader.readEnum(field); break;
      case 12: targetStorageTypes.push(reader.readEnum(field)); break;
      case 13: allowLazyPersist = reader.readBool(field); break;
      case 14: pinning = reader.readBool(field); break;
      case 15: targetPinnings.push(reader.readBool(field)); break;
      case 16: storageId = reader.readString(field); break;
      case 17: targetStorageIds.push(reader.readString(field)); break;
      default: reader.skipField(field);
    }
  }
  if (clientOperationHeader === undefined || stage === undefined || pipelineSize === undefined || checksum === undefined) {
    throw new IOException('WriteBlockRequestProto is missing required fields');
  }
  if (targetStorageTypes.length > targets.length || targetStorageIds.length > targets.length) {
    throw new IOException('WriteBlockRequestProto contains more target properties than DataNodes');
  }
  return {
    ...decodeClientOperationHeader(clientOperationHeader),
    stage,
    pipelineSize,
    targets,
    checksum,
    minimumBytesReceived,
    maximumBytesReceived,
    latestGenerationStamp,
    cachingStrategy,
    storageType,
    targetStorageTypes,
    allowLazyPersist,
    pinning,
    // Hadoop clients can send trailing pinning hints without corresponding targets.
    targetPinnings: targetPinnings.slice(0, targets.length),
    ...(storageId === undefined ? {} : { storageId }),
    targetStorageIds,
  };
}

function decodeDatanodeInfo(reader: ProtobufReader): HdfsDataNodeInfo {
  let id: ProtobufReader | undefined;
  let networkLocation: string | undefined;
  let upgradeDomain: string | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) id = reader.readMessage(field);
    else if (field.fieldNumber === 8) networkLocation = reader.readString(field);
    else if (field.fieldNumber === 14) upgradeDomain = reader.readString(field);
    else reader.skipField(field);
  }
  if (id === undefined) throw new IOException('DatanodeInfoProto is missing its id');
  let ipAddress: string | undefined;
  let hostName: string | undefined;
  let datanodeUuid: string | undefined;
  let xferPort: number | undefined;
  let infoPort = 0;
  let ipcPort = 0;
  while ((field = id.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: ipAddress = id.readString(field); break;
      case 2: hostName = id.readString(field); break;
      case 3: datanodeUuid = id.readString(field); break;
      case 4: xferPort = id.readUInt32(field); break;
      case 5: infoPort = id.readUInt32(field); break;
      case 6: ipcPort = id.readUInt32(field); break;
      default: id.skipField(field);
    }
  }
  if (ipAddress === undefined || hostName === undefined || datanodeUuid === undefined || xferPort === undefined) {
    throw new IOException('DatanodeIDProto is missing a required field');
  }
  return {
    ipAddress,
    hostName,
    datanodeUuid,
    xferPort,
    infoPort,
    ipcPort,
    ...(networkLocation === undefined ? {} : { networkLocation }),
    ...(upgradeDomain === undefined ? {} : { upgradeDomain }),
  };
}

function decodeMoveBlockRequest(data: Uint8Array, replace: boolean): MoveBlockRequest {
  const reader = new ProtobufReader(data);
  let header: Omit<ExtendedBlockRequest, 'clientName'> | undefined;
  let source: HdfsDataNodeInfo | undefined;
  let deleteHint: string | undefined;
  let storageType = HdfsStorageType.DISK;
  let storageId: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) header = decodeBaseHeader(reader.readMessage(field));
    else if (replace && field.fieldNumber === 2) deleteHint = reader.readString(field);
    else if (replace && field.fieldNumber === 3) source = decodeDatanodeInfo(reader.readMessage(field));
    else if (replace && field.fieldNumber === 4) storageType = reader.readEnum(field) as HdfsStorageType;
    else if (replace && field.fieldNumber === 5) storageId = reader.readString(field);
    else reader.skipField(field);
  }
  if (header === undefined || (replace && (source === undefined || deleteHint === undefined))) {
    throw new IOException('HDFS block movement request is missing required fields');
  }
  if (!Object.values(HdfsStorageType).includes(storageType)) throw new IOException('Invalid HDFS storage type');
  return {
    ...header, clientName: '', storageType,
    ...(source === undefined ? {} : { source }),
    ...(deleteHint === undefined ? {} : { deleteHint }),
    ...(storageId === undefined ? {} : { storageId }),
  };
}

function decodeReadBlockRequest(data: Uint8Array): ReadBlockRequest {
  const reader = new ProtobufReader(data);
  let clientOperationHeader: ProtobufReader | undefined;
  let offset: bigint | undefined;
  let length: bigint | undefined;
  let sendChecksums: boolean | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: clientOperationHeader = reader.readMessage(field); break;
      case 2: offset = reader.readUInt64(field); break;
      case 3: length = reader.readUInt64(field); break;
      case 4: sendChecksums = reader.readBool(field); break;
      default: reader.skipField(field);
    }
  }
  if (clientOperationHeader === undefined || offset === undefined || length === undefined) {
    throw new IOException('ReadBlockRequestProto is missing required fields');
  }
  return { ...decodeClientOperationHeader(clientOperationHeader), offset, length, sendChecksums: sendChecksums ?? true };
}

function decodeClientOperationHeader(reader: ProtobufReader): ExtendedBlockRequest {
  let baseHeader: ProtobufReader | undefined;
  let clientName = '';
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) baseHeader = reader.readMessage(field);
    else if (field.fieldNumber === 2) clientName = reader.readString(field);
    else reader.skipField(field);
  }
  if (baseHeader === undefined) throw new IOException('ClientOperationHeaderProto is missing its base header');

  return { ...decodeBaseHeader(baseHeader), clientName };
}

function decodeBaseHeader(baseHeader: ProtobufReader): Omit<ExtendedBlockRequest, 'clientName'> {
  let block: ProtobufReader | undefined;
  let token: HdfsBlockToken | undefined;
  for (let field = baseHeader.nextField(); field !== null; field = baseHeader.nextField()) {
    if (field.fieldNumber === 1) block = baseHeader.readMessage(field);
    else if (field.fieldNumber === 2) token = decodeBlockToken(baseHeader.readMessage(field));
    else baseHeader.skipField(field);
  }
  if (block === undefined) throw new IOException('BaseHeaderProto is missing its block');
  return {
    ...decodeExtendedBlock(block),
    token: token ?? { identifier: Buffer.alloc(0), password: Buffer.alloc(0), kind: '', service: '' },
  };
}

function decodePackedUInt32(data: Uint8Array): number[] {
  const values: number[] = [];
  let value = 0;
  let shift = 0;
  for (const byte of data) {
    if (shift === 28 && byte > 0x0f) throw new IOException('Packed uint32 exceeds its range');
    value = (value | ((byte & 0x7f) << shift)) >>> 0;
    if ((byte & 0x80) === 0) {
      values.push(value);
      value = 0;
      shift = 0;
    } else {
      shift += 7;
      if (shift > 28) throw new IOException('Invalid packed uint32');
    }
  }
  if (shift !== 0) throw new IOException('Truncated packed uint32');
  return values;
}

function decodeExtendedBlock(reader: ProtobufReader): Pick<ExtendedBlockRequest,
  'blockPoolId' | 'blockId' | 'generationStamp' | 'numBytes'> {
  let blockPoolId: string | undefined;
  let blockId: bigint | undefined;
  let generationStamp: bigint | undefined;
  let numBytes = 0n;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: blockPoolId = reader.readString(field); break;
      case 2: blockId = reader.readUInt64(field); break;
      case 3: generationStamp = reader.readUInt64(field); break;
      case 4: numBytes = reader.readUInt64(field); break;
      default: reader.skipField(field);
    }
  }
  if (blockPoolId === undefined || blockId === undefined || generationStamp === undefined) {
    throw new IOException('ExtendedBlockProto is missing required fields');
  }
  return { blockPoolId, blockId, generationStamp, numBytes };
}

function decodeBlockToken(reader: ProtobufReader): HdfsBlockToken {
  let identifier: Buffer | undefined;
  let password: Buffer | undefined;
  let kind: string | undefined;
  let service: string | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: identifier = reader.readBytes(field); break;
      case 2: password = reader.readBytes(field); break;
      case 3: kind = reader.readString(field); break;
      case 4: service = reader.readString(field); break;
      default: reader.skipField(field);
    }
  }
  if (identifier === undefined || password === undefined || kind === undefined || service === undefined) {
    throw new IOException('TokenProto is missing required fields');
  }
  return { identifier, password, kind, service };
}

function decodeChecksum(reader: ProtobufReader): DataChecksum {
  let type: number | undefined;
  let bytesPerChecksum: number | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) type = reader.readEnum(field);
    else if (field.fieldNumber === 2) bytesPerChecksum = reader.readUInt32(field);
    else reader.skipField(field);
  }
  if (type === undefined || bytesPerChecksum === undefined) throw new IOException('ChecksumProto is missing required fields');
  if (type !== ChecksumType.NULL && type !== ChecksumType.CRC32 && type !== ChecksumType.CRC32C) {
    throw new IOException(`Unsupported HDFS DataTransfer checksum type: ${type}`);
  }
  try {
    return new DataChecksum(type, bytesPerChecksum);
  } catch (error) {
    throw new IOException('Invalid HDFS DataTransfer checksum parameters', { cause: error });
  }
}

async function readWritePacket(input: DataNodeSocketReader, maximumPacketSize: number): Promise<WritePacket> {
  const fixedHeader = await input.readExactly(6);
  const packetLength = fixedHeader.readInt32BE(0);
  const protobufHeaderLength = fixedHeader.readInt16BE(4);
  if (packetLength < 4) throw new IOException(`Invalid HDFS packet payload length: ${packetLength}`);
  if (protobufHeaderLength <= 0) throw new IOException(`Invalid HDFS packet header length: ${protobufHeaderLength}`);
  if (packetLength + protobufHeaderLength > maximumPacketSize) {
    throw new IOException(`HDFS packet length ${packetLength + protobufHeaderLength} exceeds limit ${maximumPacketSize}`);
  }
  const remaining = await input.readExactly(protobufHeaderLength + packetLength - 4);
  const header = decodePacketHeader(remaining.subarray(0, protobufHeaderLength));
  const checksumsAndData = remaining.subarray(protobufHeaderLength);
  if (header.dataLength < 0 || header.dataLength > checksumsAndData.byteLength) {
    throw new IOException(`Invalid HDFS packet data length: ${header.dataLength}`);
  }
  const checksumLength = checksumsAndData.byteLength - header.dataLength;
  return {
    ...header,
    checksums: Buffer.from(checksumsAndData.subarray(0, checksumLength)),
    data: Buffer.from(checksumsAndData.subarray(checksumLength)),
  };
}

function encodeWritePacket(packet: WritePacket): Buffer {
  const packetLength = 4 + packet.data.byteLength + packet.checksums.byteLength;
  if (packetLength > 0x7fffffff) throw new RangeError(`HDFS packet is too large: ${packetLength}`);
  const packetHeader = new ProtobufWriter()
    .writeSFixed64(1, packet.offsetInBlock)
    .writeSFixed64(2, packet.sequenceNumber)
    .writeBool(3, packet.lastPacket)
    .writeSFixed32(4, packet.data.byteLength);
  if (packet.syncBlock) packetHeader.writeBool(5, true);
  const header = packetHeader.toBuffer();
  if (header.byteLength > 0x7fff) throw new RangeError(`HDFS packet header is too large: ${header.byteLength}`);
  const lengths = Buffer.allocUnsafe(6);
  lengths.writeInt32BE(packetLength, 0);
  lengths.writeInt16BE(header.byteLength, 4);
  return Buffer.concat([lengths, header, packet.checksums, packet.data]);
}

function decodePacketHeader(data: Uint8Array): Omit<WritePacket, 'checksums' | 'data'> & { readonly dataLength: number } {
  const reader = new ProtobufReader(data);
  let offsetInBlock: bigint | undefined;
  let sequenceNumber: bigint | undefined;
  let lastPacket: boolean | undefined;
  let dataLength: number | undefined;
  let syncBlock = false;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: offsetInBlock = reader.readSFixed64(field); break;
      case 2: sequenceNumber = reader.readSFixed64(field); break;
      case 3: lastPacket = reader.readBool(field); break;
      case 4: dataLength = reader.readSFixed32(field); break;
      case 5: syncBlock = reader.readBool(field); break;
      default: reader.skipField(field);
    }
  }
  if (offsetInBlock === undefined || sequenceNumber === undefined || lastPacket === undefined || dataLength === undefined) {
    throw new IOException('PacketHeaderProto is missing required fields');
  }
  return { offsetInBlock, sequenceNumber, lastPacket, syncBlock, dataLength };
}

function encodeBlockPacket(offset: bigint, sequenceNumber: bigint, data: Uint8Array, checksums: Uint8Array): Buffer {
  const packetLength = 4 + data.byteLength + checksums.byteLength;
  if (packetLength > 0x7fffffff) throw new RangeError(`HDFS packet is too large: ${packetLength}`);
  const packetHeader = new ProtobufWriter()
    .writeSFixed64(1, offset)
    .writeSFixed64(2, sequenceNumber)
    .writeBool(3, data.byteLength === 0)
    .writeSFixed32(4, data.byteLength)
    .toBuffer();
  if (packetHeader.byteLength > 0x7fff) throw new RangeError(`HDFS packet header is too large: ${packetHeader.byteLength}`);
  const lengthHeader = Buffer.allocUnsafe(6);
  lengthHeader.writeInt32BE(packetLength, 0);
  lengthHeader.writeInt16BE(packetHeader.byteLength, 4);
  return Buffer.concat([lengthHeader, packetHeader, Buffer.from(checksums), Buffer.from(data)]);
}

async function writeBlockOpResponse(
  socket: Duplex,
  status: number,
  message?: string,
  readChecksumInfo?: Buffer,
  firstBadLink?: string,
): Promise<void> {
  const response = new ProtobufWriter().writeEnum(1, status);
  if (firstBadLink !== undefined) response.writeString(2, firstBadLink);
  if (readChecksumInfo !== undefined) response.writeMessage(4, readChecksumInfo);
  if (message !== undefined && message.length > 0) response.writeString(5, message);
  await writeDataNodeSocket(socket, response.toDelimitedBuffer());
}

async function writePipelineAck(socket: Duplex, sequenceNumber: bigint, statuses: readonly number[]): Promise<void> {
  const response = new ProtobufWriter().writeSInt64(1, sequenceNumber);
  for (const status of statuses) response.writeEnum(2, status);
  const payload = response.toDelimitedBuffer();
  await writeDataNodeSocket(socket, payload);
}

function decodeBlockOpResponse(data: Uint8Array): { readonly status: number; readonly firstBadLink: string; readonly message: string } {
  const reader = new ProtobufReader(data);
  let status: number | undefined;
  let firstBadLink = '';
  let message = '';
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) status = reader.readEnum(field);
    else if (field.fieldNumber === 2) firstBadLink = reader.readString(field);
    else if (field.fieldNumber === 5) message = reader.readString(field);
    else reader.skipField(field);
  }
  if (status === undefined) throw new IOException('BlockOpResponseProto is missing required status');
  return { status, firstBadLink, message };
}

function decodePipelineAck(data: Uint8Array): { readonly sequenceNumber: bigint; readonly replies: number[] } {
  const reader = new ProtobufReader(data);
  let sequenceNumber: bigint | undefined;
  const replies: number[] = [];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) sequenceNumber = reader.readSInt64(field);
    else if (field.fieldNumber === 2) replies.push(reader.readEnum(field));
    else reader.skipField(field);
  }
  if (sequenceNumber === undefined) throw new IOException('PipelineAckProto is missing required sequence number');
  return { sequenceNumber, replies };
}

function encodeForwardedWriteBlockRequest(request: WriteBlockRequest, source: HdfsDataNodeInfo): Buffer {
  const block = new ProtobufWriter()
    .writeString(1, request.blockPoolId)
    .writeUInt64(2, request.blockId)
    .writeUInt64(3, request.generationStamp)
    .writeUInt64(4, request.numBytes)
    .toBuffer();
  const token = new ProtobufWriter()
    .writeBytes(1, request.token.identifier)
    .writeBytes(2, request.token.password)
    .writeString(3, request.token.kind)
    .writeString(4, request.token.service)
    .toBuffer();
  const baseHeader = new ProtobufWriter().writeMessage(1, block).writeMessage(2, token).toBuffer();
  const clientHeader = new ProtobufWriter()
    .writeMessage(1, baseHeader)
    .writeString(2, request.clientName)
    .toBuffer();
  const checksum = new ProtobufWriter()
    .writeEnum(1, request.checksum.getChecksumType())
    .writeUInt32(2, request.checksum.getBytesPerChecksum())
    .toBuffer();
  const remainingTargets = request.targets.slice(1);
  const remainingTypes = request.targetStorageTypes.slice(1);
  const remainingPinnings = request.targetPinnings.slice(1);
  const remainingStorageIds = request.targetStorageIds.slice(1);
  const forwarded = new ProtobufWriter()
    .writeMessage(1, clientHeader)
    .writeMessage(3, encodeDatanodeInfo(source))
    .writeEnum(4, request.stage)
    .writeUInt32(5, request.pipelineSize)
    .writeUInt64(6, request.minimumBytesReceived)
    .writeUInt64(7, request.maximumBytesReceived)
    .writeUInt64(8, request.latestGenerationStamp)
    .writeMessage(9, checksum)
    .writeMessage(10, request.cachingStrategy)
    .writeEnum(11, request.targetStorageTypes[0] ?? HdfsStorageType.DISK)
    .writeBool(13, request.allowLazyPersist)
    .writeBool(14, request.targetPinnings[0] ?? false);
  for (const target of remainingTargets) forwarded.writeMessage(2, encodeDatanodeInfo(target));
  for (const storageType of remainingTypes) forwarded.writeEnum(12, storageType);
  for (const pinning of remainingPinnings) forwarded.writeBool(15, pinning);
  if (request.targetStorageIds[0] !== undefined) forwarded.writeString(16, request.targetStorageIds[0]);
  for (const storageId of remainingStorageIds) forwarded.writeString(17, storageId);
  return forwarded.toDelimitedBuffer();
}

function encodeDatanodeInfo(node: HdfsDataNodeInfo): Buffer {
  const id = new ProtobufWriter()
    .writeString(1, node.ipAddress)
    .writeString(2, node.hostName)
    .writeString(3, node.datanodeUuid)
    .writeUInt32(4, node.xferPort)
    .writeUInt32(5, node.infoPort)
    .writeUInt32(6, node.ipcPort)
    .toBuffer();
  const datanodeInfo = new ProtobufWriter().writeMessage(1, id);
  if (node.networkLocation !== undefined) datanodeInfo.writeString(8, node.networkLocation);
  if (node.upgradeDomain !== undefined) datanodeInfo.writeString(14, node.upgradeDomain);
  return datanodeInfo.toBuffer();
}

async function readFileRange(file: HdfsOpenBlock['file'], length: number, offset: bigint): Promise<Buffer> {
  if (offset > BigInt(Number.MAX_SAFE_INTEGER)) throw new IOException(`HDFS file offset exceeds the safe range: ${offset}`);
  const data = Buffer.allocUnsafe(length);
  let read = 0;
  while (read < length) {
    const result = await file.read(data, read, length - read, Number(offset) + read);
    if (result.bytesRead === 0) throw new IOException(`Unexpected end of stored HDFS block at offset ${offset + BigInt(read)}`);
    read += result.bytesRead;
  }
  return data;
}

function decodeClientReadStatus(data: Uint8Array): number {
  const reader = new ProtobufReader(data);
  let status: number | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) status = reader.readEnum(field);
    else reader.skipField(field);
  }
  if (status === undefined) throw new IOException('ClientReadStatusProto is missing required status');
  if (status !== statusSuccess && status !== statusChecksumOk) {
    throw new IOException(`Client reported HDFS read status ${status}`);
  }
  return status;
}

function asErrorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function parseLocalStorageMove(data: string): HdfsLocalStorageMove {
  let value: unknown;
  try {
    value = JSON.parse(data) as unknown;
  } catch (error) {
    throw new IOException('HDFS storage move journal is not valid JSON', { cause: error });
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new IOException('HDFS storage move journal must contain an object');
  }
  const move = value as Record<string, unknown>;
  const isUnsignedInteger = (entry: unknown): entry is string => typeof entry === 'string'
    && /^(0|[1-9][0-9]{0,19})$/.test(entry) && BigInt(entry) <= maximumUInt64;
  if (move.formatVersion !== 1 || typeof move.blockPoolId !== 'string' || move.blockPoolId.length === 0
    || !isUnsignedInteger(move.blockId) || !isUnsignedInteger(move.generationStamp) || !isUnsignedInteger(move.numBytes)
    || typeof move.sourceStorageId !== 'string' || move.sourceStorageId.length === 0
    || typeof move.targetStorageId !== 'string' || move.targetStorageId.length === 0) {
    throw new IOException('HDFS storage move journal has an unsupported or incomplete format');
  }
  return {
    formatVersion: 1, blockPoolId: move.blockPoolId, blockId: move.blockId,
    generationStamp: move.generationStamp, numBytes: move.numBytes,
    sourceStorageId: move.sourceStorageId, targetStorageId: move.targetStorageId,
  };
}

async function readDataNodeIdentity(path: string): Promise<HdfsDataNodeIdentity | undefined> {
  let data: string;
  try {
    data = await readFile(path, 'utf8');
  } catch (error) {
    if (isErrorCode(error, 'ENOENT')) return undefined;
    throw new IOException(`Could not read HDFS DataNode identity from ${path}`, { cause: error });
  }

  let value: unknown;
  try {
    value = JSON.parse(data) as unknown;
  } catch (error) {
    throw new IOException(`HDFS DataNode identity file ${path} is not valid JSON`, { cause: error });
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new IOException(`HDFS DataNode identity file ${path} must contain an object`);
  }
  const identity = value as Record<string, unknown>;
  if (identity.formatVersion !== 1
    || typeof identity.datanodeUuid !== 'string'
    || identity.datanodeUuid.length === 0
    || typeof identity.storageUuid !== 'string'
    || identity.storageUuid.length === 0) {
    throw new IOException(`HDFS DataNode identity file ${path} has an unsupported or incomplete format`);
  }
  return {
    formatVersion: 1,
    datanodeUuid: identity.datanodeUuid,
    storageUuid: identity.storageUuid,
  };
}

async function createDataNodeIdentity(path: string, identity: HdfsDataNodeIdentity): Promise<HdfsDataNodeIdentity> {
  if (await writeJsonFileExclusively(path, identity, 'HDFS DataNode identity')) return identity;
  const existing = await readDataNodeIdentity(path);
  if (existing === undefined) throw new IOException(`HDFS DataNode identity file ${path} disappeared during initialization`);
  return existing;
}

async function readDataNodeVolumeIdentity(path: string): Promise<HdfsDataNodeVolumeIdentity | undefined> {
  let data: string;
  try {
    data = await readFile(path, 'utf8');
  } catch (error) {
    if (isErrorCode(error, 'ENOENT')) return undefined;
    throw new IOException(`Could not read HDFS DataNode storage identity from ${path}`, { cause: error });
  }
  let value: unknown;
  try {
    value = JSON.parse(data) as unknown;
  } catch (error) {
    throw new IOException(`HDFS DataNode storage identity file ${path} is not valid JSON`, { cause: error });
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new IOException(`HDFS DataNode storage identity file ${path} must contain an object`);
  }
  const identity = value as Record<string, unknown>;
  if (identity.formatVersion !== 1 || typeof identity.storageUuid !== 'string' || identity.storageUuid.length === 0) {
    throw new IOException(`HDFS DataNode storage identity file ${path} has an unsupported or incomplete format`);
  }
  return { formatVersion: 1, storageUuid: identity.storageUuid };
}

async function createDataNodeVolumeIdentity(
  path: string,
  identity: HdfsDataNodeVolumeIdentity,
): Promise<HdfsDataNodeVolumeIdentity> {
  if (await writeJsonFileExclusively(path, identity, 'HDFS DataNode storage identity')) return identity;
  const existing = await readDataNodeVolumeIdentity(path);
  if (existing === undefined) throw new IOException(`HDFS DataNode storage identity file ${path} disappeared during initialization`);
  return existing;
}

async function readDataNodeNamespaceIdentity(path: string): Promise<HdfsDataNodeNamespaceIdentity | undefined> {
  let data: string;
  try {
    data = await readFile(path, 'utf8');
  } catch (error) {
    if (isErrorCode(error, 'ENOENT')) return undefined;
    throw new IOException(`Could not read HDFS DataNode block-pool identity from ${path}`, { cause: error });
  }

  let value: unknown;
  try {
    value = JSON.parse(data) as unknown;
  } catch (error) {
    throw new IOException(`HDFS DataNode block-pool identity file ${path} is not valid JSON`, { cause: error });
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new IOException(`HDFS DataNode block-pool identity file ${path} must contain an object`);
  }
  const identity = value as Record<string, unknown>;
  if (identity.formatVersion !== 1
    || typeof identity.namespaceId !== 'number'
    || !Number.isInteger(identity.namespaceId)
    || identity.namespaceId < 0
    || identity.namespaceId > 0xffff_ffff
    || typeof identity.clusterId !== 'string'
    || identity.clusterId.length === 0
    || typeof identity.blockPoolId !== 'string'
    || identity.blockPoolId.length === 0
    || typeof identity.cTime !== 'string'
    || !/^\d+$/.test(identity.cTime)) {
    throw new IOException(`HDFS DataNode block-pool identity file ${path} has an unsupported or incomplete format`);
  }
  const cTime = BigInt(identity.cTime);
  if (cTime > maximumUInt64 || cTime.toString() !== identity.cTime) {
    throw new IOException(`HDFS DataNode block-pool identity file ${path} has an invalid creation time`);
  }
  return {
    formatVersion: 1,
    namespaceId: identity.namespaceId,
    clusterId: identity.clusterId,
    blockPoolId: identity.blockPoolId,
    cTime: identity.cTime,
  };
}

async function getOrCreateDataNodeNamespaceIdentity(
  path: string,
  expected: HdfsDataNodeNamespaceIdentity,
): Promise<HdfsDataNodeNamespaceIdentity> {
  const existing = await readDataNodeNamespaceIdentity(path);
  if (existing !== undefined) return existing;
  if (await writeJsonFileExclusively(path, expected, 'HDFS DataNode block-pool identity')) return expected;
  const concurrentIdentity = await readDataNodeNamespaceIdentity(path);
  if (concurrentIdentity === undefined) {
    throw new IOException(`HDFS DataNode block-pool identity file ${path} disappeared during initialization`);
  }
  return concurrentIdentity;
}

async function writeJsonFileExclusively(path: string, value: unknown, description: string): Promise<boolean> {
  const temporaryPath = `${path}.${randomUUID()}.tmp`;
  let temporaryFile: Awaited<ReturnType<typeof openFile>> | undefined;
  try {
    temporaryFile = await openFile(temporaryPath, 'wx', 0o600);
    await temporaryFile.writeFile(`${JSON.stringify(value)}\n`);
    await temporaryFile.sync();
    await temporaryFile.close();
    temporaryFile = undefined;
    try {
      await link(temporaryPath, path);
    } catch (error) {
      if (isErrorCode(error, 'EEXIST')) return false;
      throw error;
    }
    await syncDataNodeDirectory(dirname(path));
    return true;
  } catch (error) {
    if (error instanceof IOException) throw error;
    throw new IOException(`Could not persist ${description} to ${path}`, { cause: error });
  } finally {
    await temporaryFile?.close().catch(() => undefined);
    await unlink(temporaryPath).catch(() => undefined);
  }
}

async function syncDataNodeDirectory(directoryPath: string): Promise<void> {
  let directory: Awaited<ReturnType<typeof openFile>> | undefined;
  try {
    directory = await openFile(directoryPath, 'r');
    await directory.sync();
  } catch (error) {
    if (process.platform !== 'win32') throw error;
  } finally {
    await directory?.close().catch(() => undefined);
  }
}

function validateStorageType(storageType: number): HdfsStorageType {
  if (!Object.values(HdfsStorageType).some((candidate) => typeof candidate === 'number' && candidate === storageType)) {
    throw new RangeError(`Invalid HDFS storage type: ${storageType}`);
  }
  return storageType as HdfsStorageType;
}

function isErrorCode(error: unknown, code: string): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === code;
}
