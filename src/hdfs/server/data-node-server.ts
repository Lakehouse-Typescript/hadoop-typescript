import { randomUUID } from 'node:crypto';
import { link, open as openFile, readFile, unlink } from 'node:fs/promises';
import { createConnection, createServer, type AddressInfo, type Server, type Socket } from 'node:net';
import { dirname, join, resolve } from 'node:path';
import {
  ChecksumType,
  DataChecksum,
  IOException,
  ProtobufReader,
  ProtobufWriter,
} from '../../common/io/index.js';
import { HadoopRpcClient, HadoopRpcServer } from '../../common/ipc/index.js';
import {
  connectDataNodeSocket,
  DataNodeSocketReader,
  validateDataNodeTimeout,
  writeDataNodeSocket,
} from '../protocol/data-node-transport.js';
import { HdfsStorageType, type HdfsBlockToken, type HdfsDataNodeInfo } from '../protocol/block-locations.js';
import {
  HdfsDataNodeReplicaState,
  createDataNodeProtocolMethodHeader,
  decodeVersionResponse,
  decodeSendHeartbeatResponse,
  encodeVersionRequest,
  encodeBlockReportRequest,
  encodeRegisterDatanodeRequest,
  encodeSendHeartbeatRequest,
  type HdfsDataNodeStorageReport,
  type HdfsDataNodeBlockReport,
  type HdfsDataNodeBlockTransfer,
  type HdfsDataNodeTransferTarget,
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

const dataTransferVersion = 28;
const writeBlockOpcode = 80;
const readBlockOpcode = 81;
const pipelineSetupCreate = 6;
const statusSuccess = 0;
const statusError = 1;
const statusChecksumOk = 6;
const defaultMaximumPacketSize = 16 * 1024 * 1024;
const defaultMaximumBlockLength = 2 * 1024 * 1024 * 1024;
const maximumRequestLength = 1024 * 1024;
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

export type HdfsDataNodeBlockOperation = 'READ_BLOCK' | 'WRITE_BLOCK';

export type HdfsDataNodeBlockTokenValidator = (
  token: HdfsBlockToken,
  operation: HdfsDataNodeBlockOperation,
  block: { readonly blockPoolId: string; readonly blockId: bigint; readonly generationStamp: bigint },
) => boolean | Promise<boolean>;

export interface HdfsDataNodeServerOptions {
  readonly dataDirectory: string;
  readonly blockPoolId: string;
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

interface WritePacket {
  readonly offsetInBlock: bigint;
  readonly sequenceNumber: bigint;
  readonly lastPacket: boolean;
  readonly syncBlock: boolean;
  readonly data: Buffer;
  readonly checksums: Buffer;
}

interface DataNodePipelineConnection {
  readonly socket: Socket;
  readonly input: DataNodeSocketReader;
}

class DataNodePipelineSetupError extends IOException {
  readonly firstBadLink: string;

  constructor(message: string, firstBadLink: string, options?: ErrorOptions) {
    super(message, options);
    this.firstBadLink = firstBadLink;
  }
}

/** Serves HDFS block reads and pipelined writes over DataTransfer v28. */
export class HdfsDataNodeServer {
  readonly #options: Required<Pick<HdfsDataNodeServerOptions,
    'dataDirectory' | 'blockPoolId' | 'host' | 'port' | 'ipcPort' | 'maximumPacketSize' | 'maximumBlockLength' | 'socketTimeoutMs' | 'blockReportIntervalMs' | 'storageType'>>
    & Pick<HdfsDataNodeServerOptions, 'advertisedHost' | 'nameNode' | 'validateBlockToken'>
    & { readonly additionalStorageVolumes: readonly HdfsDataNodeStorageVolumeOptions[] };
  readonly #storageVolumes: HdfsDataNodeStorageVolume[];
  readonly #identityPath: string;
  readonly #blockPoolIdentityPath: string;
  readonly #configuredDatanodeUuid: string | undefined;
  readonly #configuredStorageUuid: string | undefined;
  readonly #server: Server;
  readonly #ipcServer: HadoopRpcServer;
  readonly #connections = new Set<Socket>();
  #nameNodeRpc: HadoopRpcClient | undefined;
  #namespaceInfo: HdfsNamespaceInfo | undefined;
  readonly #replicationTasks = new Map<string, Promise<void>>();
  readonly #replicationFailures = new Map<string, { readonly attempts: number; readonly retryAt: number }>();
  readonly #blockRecoveryTasks = new Map<string, Promise<void>>();
  #heartbeatTimer: NodeJS.Timeout | undefined;
  #blockReportTimer: NodeJS.Timeout | undefined;
  #blockReportTask: Promise<void> | undefined;
  #heartbeatRunning = false;
  #blockStoreRevision = 0;
  #reportedBlockStoreRevision = -1;
  #datanodeUuid: string;
  #storageUuid: string;
  #identityInitialized = false;
  #listening = false;
  #closed = false;

  constructor(options: HdfsDataNodeServerOptions) {
    const host = options.host ?? '127.0.0.1';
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
      ...(options.advertisedHost === undefined ? {} : { advertisedHost: options.advertisedHost }),
      ...(options.validateBlockToken === undefined ? {} : { validateBlockToken: options.validateBlockToken }),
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
    this.#server = createServer((socket) => this.accept(socket));
    this.#ipcServer = new HadoopRpcServer({ host, port: ipcPort });
    this.#ipcServer.registerProtocol({
      protocolName: INTER_DATANODE_PROTOCOL_NAME,
      protocolVersion: INTER_DATANODE_PROTOCOL_VERSION,
      methods: {
        initReplicaRecovery: (request) => this.initReplicaRecovery(request),
        updateReplicaUnderRecovery: (request) => this.updateReplicaUnderRecovery(request),
      },
    });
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

  private getStorageVolume(storageUuid?: string): HdfsDataNodeStorageVolume {
    const volume = storageUuid === undefined
      ? this.#storageVolumes[0]
      : this.#storageVolumes.find((candidate) => candidate.storageUuid === storageUuid);
    if (volume === undefined) {
      throw new IOException(`HDFS DataNode does not have storage volume ${storageUuid ?? '<default>'}`);
    }
    return volume;
  }

  private async findStorageVolumeForBlock(
    blockPoolId: string,
    blockId: bigint,
  ): Promise<{ readonly volume: HdfsDataNodeStorageVolume; readonly block: HdfsStoredBlock } | undefined> {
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

  async deleteStoredBlock(blockId: bigint): Promise<boolean> {
    const found = await this.findStorageVolumeForBlock(this.#options.blockPoolId, blockId);
    const deleted = found === undefined
      ? false
      : await found.volume.store.deleteBlock(this.#options.blockPoolId, blockId);
    if (deleted) {
      this.#blockStoreRevision += 1;
      void this.sendBlockReport().catch(() => undefined);
    }
    return deleted;
  }

  private async initReplicaRecovery(request: Buffer): Promise<Buffer> {
    const parsed = decodeInitReplicaRecoveryRequest(request);
    if (parsed.block.blockPoolId !== this.#options.blockPoolId) {
      throw new IOException(`Recovery request belongs to another HDFS block pool: ${parsed.block.blockPoolId}`);
    }
    const found = await this.findStorageVolumeForBlock(parsed.block.blockPoolId, parsed.block.blockId);
    const replica = found === undefined ? undefined : await found.volume.store.initReplicaRecovery(
      parsed.block.blockPoolId,
      parsed.block.blockId,
      parsed.block.generationStamp,
      parsed.newGenerationStamp,
    );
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
    const found = await this.findStorageVolumeForBlock(parsed.blockPoolId, parsed.blockId);
    if (found === undefined) throw new IOException(`HDFS block ${parsed.blockId} is not stored on this DataNode`);
    await found.volume.store.updateReplicaUnderRecovery(
      parsed.blockPoolId,
      parsed.blockId,
      parsed.generationStamp,
      parsed.recoveryId,
      parsed.numBytes,
      parsed.newLength,
      parsed.newBlockId === undefined || parsed.newBlockId === 0n ? parsed.blockId : parsed.newBlockId,
    );
    this.#blockStoreRevision += 1;
    void this.sendBlockReport().catch(() => undefined);
    return encodeUpdateReplicaUnderRecoveryResponse(found.volume.storageUuid);
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#heartbeatTimer !== undefined) clearTimeout(this.#heartbeatTimer);
    this.#heartbeatTimer = undefined;
    if (this.#blockReportTimer !== undefined) clearTimeout(this.#blockReportTimer);
    this.#blockReportTimer = undefined;
    this.#nameNodeRpc?.close();
    this.#nameNodeRpc = undefined;
    for (const connection of this.#connections) connection.destroy();
    const closing = [this.#ipcServer.close()];
    if (this.#listening) {
      closing.push(new Promise<void>((resolve, reject) => {
        this.#server.close((error) => {
          if (error !== undefined) reject(new IOException('Could not close HDFS DataNode server', { cause: error }));
          else resolve();
        });
      }));
    }
    const results = await Promise.allSettled(closing);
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
    socket.on('close', () => this.#connections.delete(socket));
    if (this.#options.socketTimeoutMs > 0) {
      socket.setTimeout(this.#options.socketTimeoutMs, () => socket.destroy());
    }
    void this.handle(socket).catch(() => socket.destroy());
  }

  private async handle(socket: Socket): Promise<void> {
    const input = new DataNodeSocketReader(socket);
    const operationHeader = await input.readExactly(3);
    const version = operationHeader.readUInt16BE(0);
    if (version !== dataTransferVersion) {
      throw new IOException(`Unsupported HDFS DataTransfer version: ${version}`);
    }
    const opcode = operationHeader[2]!;
    if (opcode === writeBlockOpcode) {
      await this.handleWriteBlock(socket, input);
      return;
    }
    if (opcode === readBlockOpcode) {
      await this.handleReadBlock(socket, input);
      return;
    }
    throw new IOException(`Unsupported HDFS DataTransfer opcode: ${opcode}`);
  }

  private async handleWriteBlock(socket: Socket, input: DataNodeSocketReader): Promise<void> {
    let request: WriteBlockRequest;
    let session: HdfsDataNodeBlockWriteSession | undefined;
    let downstream: DataNodePipelineConnection | undefined;
    try {
      request = decodeWriteBlockRequest(await input.readDelimitedMessage(maximumRequestLength));
      this.validateBlock(request, 'WRITE_BLOCK');
      if (request.stage !== pipelineSetupCreate) {
        throw new IOException(`Unsupported HDFS block write stage: ${request.stage}`);
      }
      if (request.pipelineSize < 1 || request.targets.length >= request.pipelineSize) {
        throw new IOException(`Invalid HDFS write pipeline size ${request.pipelineSize} for ${request.targets.length} targets`);
      }
      await this.validateToken(request.token, 'WRITE_BLOCK', request);
      const volume = this.getStorageVolume(request.storageId);
      if (volume.storageType !== request.storageType) {
        throw new IOException(`HDFS write requested storage type ${request.storageType} on ${volume.storageType} volume ${volume.storageUuid}`);
      }
      session = await volume.store.beginWrite(request, request.checksum);
      if (request.targets.length > 0) downstream = await this.connectToTarget(request);
      await writeBlockOpResponse(socket, statusSuccess);
    } catch (error) {
      await session?.abort().catch(() => undefined);
      downstream?.socket.destroy();
      const firstBadLink = error instanceof DataNodePipelineSetupError ? error.firstBadLink : undefined;
      await writeBlockOpResponse(socket, statusError, asErrorMessage(error), undefined, firstBadLink).catch(() => undefined);
      socket.end();
      return;
    }

    let expectedSequenceNumber = 0n;
    try {
      while (true) {
        let packet: WritePacket | undefined;
        let downstreamReplies: number[] = [];
        try {
          packet = await readWritePacket(input, this.#options.maximumPacketSize);
          if (packet.sequenceNumber !== expectedSequenceNumber) {
            throw new IOException(`Unexpected HDFS packet sequence ${packet.sequenceNumber}; expected ${expectedSequenceNumber}`);
          }
          if (packet.offsetInBlock !== session!.numBytes) {
            throw new IOException(`HDFS packet starts at ${packet.offsetInBlock}; expected ${session!.numBytes}`);
          }
          if (packet.checksums.byteLength !== request.checksum.getChecksumSizeForData(packet.data.byteLength)) {
            throw new IOException('HDFS packet checksum length does not match its data');
          }
          request.checksum.verifyChunkedSums(packet.data, packet.checksums, packet.offsetInBlock);

          if (packet.lastPacket && (packet.data.byteLength !== 0 || packet.checksums.byteLength !== 0)) {
            throw new IOException('Final HDFS packet must not contain data or checksums');
          }
          if (!packet.lastPacket) {
            const wasEmpty = session!.numBytes === 0n;
            await session!.write(packet.data, packet.offsetInBlock, packet.syncBlock);
            if (wasEmpty && session!.numBytes > 0n) {
              this.#blockStoreRevision += 1;
              void this.sendBlockReport().catch(() => undefined);
            }
          }
          if (downstream !== undefined) {
            await writeDataNodeSocket(downstream.socket, encodeWritePacket(packet));
            const ack = decodePipelineAck(await downstream.input.readDelimitedMessage(maximumRequestLength));
            if (ack.sequenceNumber !== packet.sequenceNumber) {
              throw new IOException(`Downstream HDFS pipeline acknowledged sequence ${ack.sequenceNumber}; expected ${packet.sequenceNumber}`);
            }
            if (ack.replies.length !== request.targets.length) {
              throw new IOException(`Downstream HDFS pipeline returned ${ack.replies.length} replies for ${request.targets.length} DataNodes`);
            }
            downstreamReplies = ack.replies;
            if (downstreamReplies.some((status) => status !== statusSuccess)) {
              throw new IOException('A downstream DataNode rejected an HDFS write packet');
            }
          }
          if (packet.lastPacket) {
            await session!.finish();
            this.#blockStoreRevision += 1;
            await this.sendBlockReport().catch(() => undefined);
          }
          await writePipelineAck(socket, packet.sequenceNumber, [statusSuccess, ...downstreamReplies]);
          expectedSequenceNumber += 1n;
          if (packet.lastPacket) break;
        } catch {
          const replies = [statusError, ...downstreamReplies];
          while (replies.length < request.targets.length + 1) replies.push(statusError);
          await writePipelineAck(socket, packet?.sequenceNumber ?? expectedSequenceNumber, replies)
            .catch(() => undefined);
          socket.end();
          downstream?.socket.destroy();
          return;
        }
      }
      socket.end();
    } finally {
      downstream?.socket.end();
      if (session !== undefined && !session.isFinalized()) await session.suspend().catch(() => undefined);
    }
  }

  private async connectToTarget(request: WriteBlockRequest): Promise<DataNodePipelineConnection> {
    const target = request.targets[0]!;
    if (target.ipAddress.length === 0 || !Number.isInteger(target.xferPort) || target.xferPort < 1 || target.xferPort > 0xffff) {
      throw new DataNodePipelineSetupError(
        `Invalid downstream DataNode address ${target.ipAddress}:${target.xferPort}`,
        `${target.ipAddress}:${target.xferPort}`,
      );
    }
    const socket = createConnection({ host: target.ipAddress, port: target.xferPort });
    socket.setNoDelay(true);
    socket.on('error', () => socket.destroy());
    this.#connections.add(socket);
    socket.on('close', () => this.#connections.delete(socket));
    if (this.#options.socketTimeoutMs > 0) {
      socket.setTimeout(this.#options.socketTimeoutMs, () => socket.destroy());
    }
    const input = new DataNodeSocketReader(socket);
    try {
      await connectDataNodeSocket(socket, this.#options.socketTimeoutMs);
      const operationHeader = Buffer.allocUnsafe(3);
      operationHeader.writeUInt16BE(dataTransferVersion, 0);
      operationHeader[2] = writeBlockOpcode;
      await writeDataNodeSocket(socket, Buffer.concat([operationHeader, encodeForwardedWriteBlockRequest(request, this.getInfo())]));
      const response = decodeBlockOpResponse(await input.readDelimitedMessage(maximumRequestLength));
      if (response.status !== statusSuccess) {
        throw new DataNodePipelineSetupError(
          response.message || `Downstream DataNode rejected block ${request.blockId}`,
          response.firstBadLink || `${target.ipAddress}:${target.xferPort}`,
        );
      }
      return { socket, input };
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

  private async handleReadBlock(socket: Socket, input: DataNodeSocketReader): Promise<void> {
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
      block = await found.volume.store.openBlock(request.blockPoolId, request.blockId, request.generationStamp);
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
      await writeBlockOpResponse(socket, statusError, asErrorMessage(error)).catch(() => undefined);
      socket.end();
      return;
    }

    try {
      await this.sendBlockRead(socket, input, block.file, block, request.offset, length, request.sendChecksums);
    } catch {
      socket.destroy();
    } finally {
      await block.file.close().catch(() => undefined);
      if (!socket.destroyed) socket.end();
    }
  }

  private async sendBlockRead(
    socket: Socket,
    input: DataNodeSocketReader,
    file: HdfsOpenBlock['file'],
    block: HdfsOpenBlock,
    requestedOffset: bigint,
    requestedLength: bigint,
    sendChecksums: boolean,
  ): Promise<void> {
    const chunkSize = BigInt(block.checksum.getBytesPerChecksum());
    const chunkOffset = requestedOffset - (requestedOffset % chunkSize);
    const requestedEnd = requestedOffset + requestedLength;
    const remainder = requestedEnd % chunkSize;
    const expandedEnd = remainder === 0n || requestedEnd + (chunkSize - remainder) > block.numBytes
      ? block.numBytes
      : requestedEnd + (chunkSize - remainder);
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
      const data = await readFileRange(file, dataLength, offset);
      const checksums = checksum.computeChunkedSums(data);
      await writeDataNodeSocket(socket, encodeBlockPacket(offset, sequenceNumber, data, checksums));
      offset += BigInt(dataLength);
      sequenceNumber += 1n;
    }
    await writeDataNodeSocket(socket, encodeBlockPacket(offset, sequenceNumber, Buffer.alloc(0), Buffer.alloc(0)));

    if (!socket.destroyed) {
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
    block: ExtendedBlockRequest,
  ): Promise<void> {
    if (this.#options.validateBlockToken !== undefined) {
      if (!await this.#options.validateBlockToken(token, operation, block)) {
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
        encodeSendHeartbeatRequest(this.getInfo(), await this.getStorageReports(), this.getNamespaceInfo()),
      );
      const commands = decodeSendHeartbeatResponse(response.payload);
      let invalidationReceived = false;
      for (const invalidation of commands.invalidations) {
        if (invalidation.blockPoolId !== this.#options.blockPoolId) continue;
        if (invalidation.blocks.length > 0) invalidationReceived = true;
        for (const block of invalidation.blocks) {
          const found = await this.findStorageVolumeForBlock(this.#options.blockPoolId, block.blockId);
          const stored = found?.block;
          if (stored?.generationStamp === block.generationStamp) {
            await found!.volume.store.deleteBlock(this.#options.blockPoolId, block.blockId);
          }
        }
      }
      for (const transfer of commands.transfers) this.scheduleBlockTransfers(transfer);
      for (const recovery of commands.recoveries) this.scheduleBlockRecovery(recovery);
      if (invalidationReceived) this.#blockStoreRevision += 1;
      if (this.#reportedBlockStoreRevision !== this.#blockStoreRevision) await this.sendBlockReport();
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
      await rpc.callProtobuf(
        createDataNodeProtocolMethodHeader('registerDatanode'),
        encodeRegisterDatanodeRequest(this.getInfo(), namespaceInfo),
      );
      this.#reportedBlockStoreRevision = -1;
      this.#nameNodeRpc = rpc;
      return rpc;
    } catch (error) {
      rpc.close();
      throw error;
    }
  }

  private async sendBlockReport(): Promise<void> {
    if (this.#closed || this.#options.nameNode === undefined) return;
    if (this.#blockReportTask !== undefined) {
      await this.#blockReportTask;
      if (this.#reportedBlockStoreRevision !== this.#blockStoreRevision) return this.sendBlockReport();
      return;
    }
    const task = this.sendFullBlockReport();
    this.#blockReportTask = task;
    try {
      await task;
    } finally {
      if (this.#blockReportTask === task) this.#blockReportTask = undefined;
    }
    if (this.#reportedBlockStoreRevision !== this.#blockStoreRevision) return this.sendBlockReport();
  }

  private async sendFullBlockReport(): Promise<void> {
    const revision = this.#blockStoreRevision;
    const rpc = await this.getNameNodeRpc();
    for (const volume of this.#storageVolumes) {
      const blocks = await volume.store.listBlocks(this.#options.blockPoolId);
      await rpc.callProtobuf(
        createDataNodeProtocolMethodHeader('blockReport'),
        encodeBlockReportRequest(
          this.getInfo(),
          this.#options.blockPoolId,
          volume.storageUuid,
          blocks,
          this.getNamespaceInfo(),
          volume.storageType,
        ),
      );
    }
    if (revision === this.#blockStoreRevision) this.#reportedBlockStoreRevision = revision;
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
          const found = await this.findStorageVolumeForBlock(recovery.blockPoolId, recovery.blockId);
          const replica = found === undefined ? undefined : await found.volume.store.initReplicaRecovery(
            recovery.blockPoolId,
            recovery.blockId,
            recovery.generationStamp,
            recovery.newGenerationStamp,
          );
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
          const found = await this.findStorageVolumeForBlock(recovery.blockPoolId, recovery.blockId);
          if (found === undefined) throw new IOException(`HDFS block ${recovery.blockId} is not stored on this DataNode`);
          await found.volume.store.updateReplicaUnderRecovery(
            recovery.blockPoolId,
            recovery.blockId,
            participant.generationStamp,
            recovery.newGenerationStamp,
            participant.numBytes,
            newLength,
            recovery.truncateBlock?.blockId ?? recovery.blockId,
          );
          this.#blockStoreRevision += 1;
          void this.sendBlockReport().catch(() => undefined);
          storageUuid = found.volume.storageUuid;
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

  private async transferBlock(
    block: HdfsDataNodeBlockReport,
    targets: readonly HdfsDataNodeTransferTarget[],
  ): Promise<void> {
    if (this.#closed) return;
    const found = await this.findStorageVolumeForBlock(this.#options.blockPoolId, block.blockId);
    if (found === undefined) throw new IOException(`HDFS block ${block.blockId} is not stored on this DataNode`);
    const stored = await found.volume.store.openBlock(this.#options.blockPoolId, block.blockId, block.generationStamp);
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
        token: { identifier: Buffer.alloc(0), password: Buffer.alloc(0), kind: '', service: '' },
        clientName: '',
        stage: pipelineSetupCreate,
        pipelineSize: targets.length,
        targets: targets.map((target) => target.info),
        checksum: stored.checksum,
        minimumBytesReceived: 0n,
        maximumBytesReceived: 0n,
        latestGenerationStamp: block.generationStamp,
        cachingStrategy: Buffer.alloc(0),
        storageType: targets[0]?.storageType ?? HdfsStorageType.DISK,
        targetStorageTypes: targets.map((target) => target.storageType),
        allowLazyPersist: false,
        pinning: false,
        targetPinnings: targets.map(() => false),
        targetStorageIds: targets.map((target) => target.storageUuid),
      };
      if (this.#closed) return;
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
        await writeDataNodeSocket(connection.socket, encodeBlockPacket(
          offset,
          sequenceNumber,
          data,
          stored.checksum.computeChunkedSums(data),
        ));
        await this.validateTransferAck(connection, sequenceNumber, targets.length);
        offset += BigInt(dataLength);
        sequenceNumber += 1n;
      }
      await writeDataNodeSocket(connection.socket, encodeBlockPacket(
        stored.numBytes,
        sequenceNumber,
        Buffer.alloc(0),
        Buffer.alloc(0),
      ));
      await this.validateTransferAck(connection, sequenceNumber, targets.length);
      completed = true;
    } finally {
      if (connection !== undefined) {
        if (completed) connection.socket.end();
        else connection.socket.destroy();
      }
      await stored.file.close();
    }
  }

  private async validateTransferAck(
    connection: DataNodePipelineConnection,
    expectedSequenceNumber: bigint,
    targetCount: number,
  ): Promise<void> {
    const ack = decodePipelineAck(await connection.input.readDelimitedMessage(maximumRequestLength));
    if (ack.sequenceNumber !== expectedSequenceNumber) {
      throw new IOException(`Downstream DataNode acknowledged sequence ${ack.sequenceNumber}; expected ${expectedSequenceNumber}`);
    }
    if (ack.replies.length !== targetCount || ack.replies.some((status) => status !== statusSuccess)) {
      throw new IOException('Downstream DataNode rejected a replicated block packet');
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
  if (targetStorageTypes.length > targets.length || targetPinnings.length > targets.length
    || targetStorageIds.length > targets.length) {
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
    targetPinnings,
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
  if (clientOperationHeader === undefined || offset === undefined || length === undefined || sendChecksums === undefined) {
    throw new IOException('ReadBlockRequestProto is missing required fields');
  }
  return { ...decodeClientOperationHeader(clientOperationHeader), offset, length, sendChecksums };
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

  let block: ProtobufReader | undefined;
  let token: HdfsBlockToken | undefined;
  while ((field = baseHeader.nextField()) !== null) {
    if (field.fieldNumber === 1) block = baseHeader.readMessage(field);
    else if (field.fieldNumber === 2) token = decodeBlockToken(baseHeader.readMessage(field));
    else baseHeader.skipField(field);
  }
  if (block === undefined || token === undefined) throw new IOException('BaseHeaderProto is missing its block or token');
  return { ...decodeExtendedBlock(block), token, clientName };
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
  socket: Socket,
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

async function writePipelineAck(socket: Socket, sequenceNumber: bigint, statuses: readonly number[]): Promise<void> {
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
