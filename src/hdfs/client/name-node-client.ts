import { constants as bufferConstants } from 'node:buffer';
import { randomUUID, type createCipheriv } from 'node:crypto';
import { userInfo as getSystemUserInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { HdfsConfiguration } from '../../common/config/index.js';
import { createHadoopUserNameMapper } from '../../common/security/kerberos-name.js';
import { isHadoopRpcSecurityEnabled } from '../../common/ipc/index.js';
import { ChecksumException, ChecksumType, DataChecksum, IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  HadoopRpcClient, RemoteRpcException, RpcErrorCodeProto, type HadoopRpcClientOptions, type RpcCallOptions,
  type ProtobufRpcRequestHeader,
} from '../../common/ipc/index.js';
import { FileStatus } from '../../common/fs/file-status.js';
import type { FileChecksum } from '../../common/fs/file-checksum.js';
import { FsStatus } from '../../common/fs/fs-status.js';
import { ContentSummary } from '../../common/fs/content-summary.js';
import { QuotaUsage } from '../../common/fs/quota-usage.js';
import { FsAction, FsPermission, isFsAction } from '../../common/fs/fs-permission.js';
import type { AclEntry, AclStatus } from '../../common/fs/acl.js';
import {
  defaultXAttrSetFlags,
  validateXAttrSetFlags,
  type XAttr,
  type XAttrName,
  type XAttrSetFlag,
} from '../../common/fs/xattr.js';
import { Path } from '../../common/fs/path.js';
import { readDataNodeBlock, type HdfsBlockReadOptions } from './data-node-reader.js';
import { calculateHdfsFileChecksum } from './file-checksum.js';
import { getHdfsTokenService } from './delegation-token.js';
import type { HdfsBlockChecksumMode } from '../protocol/block-checksum.js';
import {
  decodeHdfsDelegationToken, encodeHdfsDelegationToken, type HdfsDelegationToken,
} from '../protocol/delegation-token.js';
import {
  decodeHdfsDataTransferEncryptionKey, type HdfsDataTransferEncryptionKey,
} from '../protocol/block-token.js';
import { resolveHdfsDataTransferProtection, type HdfsDataTransferProtection } from '../protocol/data-transfer-sasl.js';
import { HdfsOutputStream } from './hdfs-output-stream.js';
import { HdfsStripedOutputStream } from './hdfs-striped-output-stream.js';
import {
  CLIENT_DATANODE_PROTOCOL_NAME, createClientDatanodeMethodHeader,
} from '../protocol/client-datanode-protocol.js';
import {
  HdfsNameNodeFailoverClient,
  type HdfsNameNodeRpcEndpoint,
} from './name-node-failover-client.js';
import { SafeModeAction, isSafeModeAction } from '../protocol/safe-mode.js';
import { decodeHaServiceStatus, type HdfsHaServiceState } from '../protocol/ha-service-protocol.js';
import {
  decodeDataNodeReports, decodeDataNodeStorageReports, encodeDataNodeReportRequest, HdfsDataNodeReportType,
  type HdfsDataNodeReportInfo, type HdfsDataNodeStorageReportInfo,
} from '../protocol/data-node-report.js';
import {
  validateHdfsDataNodeBlockWriterOptions,
  type HdfsDataNodeBlockWriterOptions,
} from './data-node-writer.js';
import { defaultHdfsBlockWriteRetries, validateHdfsBlockWriteRetries } from './hdfs-block-pipeline.js';
import {
  decodeGetBlockLocationsResponse,
  decodeLocatedBlock,
  decodeLocatedBlocks,
  encodeDatanodeId,
  encodeDatanodeInfo,
  encodeExtendedBlock,
  encodeLocatedBlockProto,
  expandHdfsStripedBlockGroup,
  HdfsStorageType,
  type HdfsLocatedBlock,
  type HdfsLocatedBlocks,
  type HdfsDataNodeInfo,
} from '../protocol/block-locations.js';
import { decodeAclStatusProto, encodeAclEntryProto } from '../protocol/acl.js';
import { decodeXAttrProtoReader, encodeXAttrProto } from '../protocol/xattr.js';
import { decodeGetContentSummaryResponse } from '../protocol/content-summary.js';
import { decodeGetQuotaUsageResponse } from '../protocol/quota-usage.js';
import {
  decodeHdfsCacheDirectivePage, decodeHdfsCachePoolPage, encodeHdfsCacheDirectiveListRequest,
  encodeHdfsCacheDirectiveRequest, encodeHdfsCachePoolRequest,
  type HdfsCacheDirectiveEntry, type HdfsCacheDirectiveInfo, type HdfsCachePage,
  type HdfsCachePoolEntry, type HdfsCachePoolInfo,
} from '../protocol/cache-directives.js';
import { decodeHdfsEncryptionZoneProto, type HdfsEncryptionZone } from '../protocol/encryption-zone.js';
import {
  decodeHdfsZoneReencryptionStatus, HdfsReencryptAction, type HdfsZoneReencryptionStatus,
} from '../protocol/reencryption.js';
import {
  decodeHdfsFileEncryptionInfo, type HdfsFileEncryptionInfo,
} from '../protocol/file-encryption-info.js';
import { createHdfsCtrCipher, decryptHdfsDataEncryptionKey, transformHdfsCtrRange } from './hdfs-crypto.js';
import { HdfsEncryptedOutputStream } from './hdfs-encrypted-output-stream.js';
import {
  decodeSnapshotDiffListingResponse, decodeSnapshotDiffReportResponse, encodeSnapshotDiffCursor,
  type HdfsSnapshotDiffCursor, type HdfsSnapshotDiffListing, type HdfsSnapshotDiffReport,
} from '../protocol/snapshot-diff.js';
import { collectSnapshotDiffReport } from './snapshot-diff-client.js';
import { HDFS_QUOTA_DONT_SET } from '../protocol/quota-constants.js';
import { decodeBlockStoragePolicyProto, type HdfsBlockStoragePolicy } from '../protocol/storage-policy.js';
import {
  createHdfsErasureCodingPolicyDefinition,
  decodeHdfsErasureCodingPolicyProto,
  encodeHdfsErasureCodingPolicyProto,
  isHdfsReplicationPolicyName,
  type HdfsAddErasureCodingPolicyResult,
  type HdfsErasureCodingPolicy,
  type HdfsErasureCodingPolicyDefinition,
  type HdfsErasureCodingTopologyResult,
} from '../protocol/erasure-coding-policy.js';
import {
  getHdfsStripedInternalBlockLength,
  mapHdfsStripedLogicalOffset,
  reconstructHdfsErasureCodingShards,
} from '../protocol/erasure-coding-codec.js';

export const CLIENT_NAMENODE_PROTOCOL_NAME = 'org.apache.hadoop.hdfs.protocol.ClientProtocol';
export const CLIENT_NAMENODE_PROTOCOL_VERSION = 1n;

const defaultLeaseSoftLimitPeriodMs = 60_000;

export interface HdfsNameNodeClientOptions extends Omit<HadoopRpcClientOptions, 'protocolName'> {
  readonly workingDirectory?: Path | string;
  readonly configuration?: HdfsConfiguration;
  readonly failoverEndpoints?: readonly HdfsNameNodeRpcEndpoint[];
  readonly nameserviceId?: string;
}

export interface HdfsCreateOptions {
  readonly permission?: FsPermission;
  readonly createParent?: boolean;
  readonly overwrite?: boolean;
  readonly replication?: number;
  readonly blockSize?: number | bigint;
  readonly storagePolicy?: string;
  readonly erasureCodingPolicy?: string;
  readonly rpcCall?: RpcCallOptions;
}

export interface HdfsCreateOutputOptions extends HdfsCreateOptions {
  readonly dataNodeConnectTimeoutMs?: number;
  readonly dataNodeSocketTimeoutMs?: number;
  readonly useDataNodeHostname?: boolean;
  readonly completeRetries?: number;
  readonly completeRetryDelayMs?: number;
  readonly completeRetryMaxDelayMs?: number;
}

export interface HdfsAppendOptions {
  readonly rpcCall?: RpcCallOptions;
  readonly newBlock?: boolean;
}

export interface HdfsAppendOutputOptions extends HdfsCreateOutputOptions, HdfsAppendOptions {}

export interface HdfsAppendResult {
  readonly lastBlock?: HdfsLocatedBlock;
  readonly fileStatus?: FileStatus;
  readonly fileEncryptionInfo?: HdfsFileEncryptionInfo;
}

export interface HdfsAddBlockOptions {
  readonly fileId?: number | bigint;
  readonly previousBlock?: HdfsLocatedBlock;
  readonly excludedNodes?: readonly HdfsDataNodeInfo[];
}

export interface HdfsAdditionalDatanodeOptions {
  readonly existingNodes?: readonly HdfsDataNodeInfo[];
  readonly existingStorageIds?: readonly string[];
  readonly excludedNodes?: readonly HdfsDataNodeInfo[];
  readonly numAdditionalNodes?: number;
  readonly fileId?: number | bigint;
}

export interface HdfsAbandonBlockOptions {
  readonly fileId?: number | bigint;
}

export interface HdfsCompleteOptions {
  readonly fileId?: number | bigint;
  readonly lastBlock?: HdfsLocatedBlock;
}

export interface HdfsFsyncOptions {
  readonly fileId?: number | bigint;
  readonly lastBlockLength?: number | bigint;
}

export interface HdfsReadRangeOptions {
  readonly rpcCall?: RpcCallOptions;
  readonly verifyChecksum?: boolean;
  readonly dataNodeConnectTimeoutMs?: number;
  readonly dataNodeSocketTimeoutMs?: number;
  readonly maximumPacketSize?: number;
  readonly useDataNodeHostname?: boolean;
}

interface HdfsReadSourceState {
  readonly readEncryptedDataAsIs?: boolean;
  readonly status?: FileStatus;
  file?: Promise<HdfsOpenedFile>;
  currentDataNodeUuid?: string;
  readonly preferredDataNodeByBlock: Map<string, string>;
  readonly recentBlockKeys: string[];
  decryption?: { readonly info: HdfsFileEncryptionInfo; readonly key: Promise<Buffer> };
}

/**
 * The file that a reader opened. Reads stay with this file even if its path starts to name another one.
 * As in Hadoop, the length is the visible one at that time: to follow a growing file, a reader opens it again.
 */
interface HdfsOpenedFile {
  readonly fileId: bigint;
  readonly encrypted: boolean;
  readonly encryptionInfo?: HdfsFileEncryptionInfo;
  readonly erasureCodingPolicy?: HdfsErasureCodingPolicy;
  path: Path;
  readonly length: bigint;
  lastBlock?: HdfsLocatedBlock;
  /** Sparse, ordered by file offset as ranges are fetched. */
  readonly blocks: HdfsLocatedBlock[];
}

interface HdfsReadSession {
  getLength(): Promise<bigint>;
  readAt(offset: number | bigint, length: number | bigint): Promise<Buffer>;
  seekToNewSource(position: number | bigint): Promise<boolean>;
  close(): Promise<void>;
}

interface ResolvedHdfsWriteOptions {
  readonly configuredBlockSize: bigint;
  readonly blockWriter: Omit<HdfsDataNodeBlockWriterOptions, 'blockSize'>;
  readonly blockWriteRetries: number;
  readonly completeRetries: number;
  readonly completeRetryDelayMs: number;
  readonly completeRetryMaxDelayMs: number;
}

enum HdfsFileTypeProto {
  IS_DIR = 1,
  IS_FILE = 2,
  IS_SYMLINK = 3,
}

interface HdfsFileStatusWireValue {
  readonly path: Path;
  readonly localName: string;
  readonly localNameBytes: Buffer;
  readonly fileType: HdfsFileTypeProto;
  readonly length: bigint;
  readonly fileId: bigint;
  readonly permission: FsPermission;
  readonly owner: string;
  readonly group: string;
  readonly modificationTime: bigint;
  readonly accessTime: bigint;
  readonly symlink?: Path;
  readonly replication: number;
  readonly blockSize: bigint;
  readonly flags: number;
  readonly fileEncryptionInfo?: HdfsFileEncryptionInfo;
  readonly locations?: HdfsLocatedBlocks;
}

export type HdfsWritableOutputStream = HdfsOutputStream | HdfsStripedOutputStream | HdfsEncryptedOutputStream;

export interface HdfsDirectoryListing {
  readonly partialListing: readonly FileStatus[];
  readonly locatedListing?: readonly HdfsLocatedFileStatus[];
  readonly remainingEntries: number;
  readonly lastName: Buffer;
}

export interface HdfsLocatedFileStatus {
  readonly status: FileStatus;
  readonly locations?: HdfsLocatedBlocks;
}

export interface HdfsBatchedListingEntry {
  readonly parentIndex: number;
  readonly partialListing: readonly FileStatus[];
  readonly locatedListing?: readonly HdfsLocatedFileStatus[];
  readonly exception?: { readonly className: string; readonly message?: string };
}

export interface HdfsBatchedListing {
  readonly listings: readonly HdfsBatchedListingEntry[];
  readonly hasMore: boolean;
  readonly startAfter: Buffer;
}

export interface HdfsServerDefaults {
  readonly blockSize: bigint;
  readonly bytesPerChecksum: number;
  readonly writePacketSize: number;
  readonly replication: number;
  readonly fileBufferSize: number;
  readonly encryptDataTransfer: boolean;
  readonly trashInterval: bigint;
  readonly checksumType: ChecksumType;
  readonly keyProviderUri?: string;
  readonly policyId: number;
  readonly snapshotTrashRootEnabled: boolean;
}

export interface HdfsSnapshotListingEntry {
  readonly status: FileStatus;
  readonly snapshotId: number;
  readonly parentPath: Path;
  readonly isDeleted: boolean;
}

export interface HdfsSnapshottableDirectoryListingEntry {
  readonly status: FileStatus;
  readonly snapshotQuota: number;
  readonly snapshotNumber: number;
  readonly parentPath: Path;
}

/** Transport for NameNode protocol-buffer operations. */
export interface HdfsNameNodeTransport {
  callProtobuf(
    header: ProtobufRpcRequestHeader, request: Uint8Array, options?: RpcCallOptions,
  ): Promise<{ readonly payload: Buffer }>;
  close(): void;
}

export interface HdfsNameNodeLocalClientOptions {
  readonly transport: HdfsNameNodeTransport;
  readonly configuration: HdfsConfiguration;
  readonly effectiveUser: string;
  readonly tokenEndpoint: { readonly host: string; readonly port: number };
  readonly workingDirectory?: Path;
  readonly nameserviceId?: string;
}

/** HDFS NameNode metadata operations over a NameNode transport. */
export class HdfsNameNodeClient {
  readonly #rpc: HdfsNameNodeTransport;
  #workingDirectory: Path;
  readonly #configuration: HdfsConfiguration;
  readonly #clientName: string;
  readonly #effectiveUser: string;
  readonly #tokenEndpoint: { readonly host: string; readonly port: number };
  readonly #nameserviceId: string | undefined;
  #keyProviderUri: Promise<string> | undefined;
  #dataTransferProtection: Promise<HdfsDataTransferProtection | undefined> | undefined;
  #dataTransferKey: Promise<HdfsDataTransferEncryptionKey> | undefined;
  #activeLeaseCount = 0;
  #leaseRenewalTimer: NodeJS.Timeout | undefined;
  #leaseRenewalInFlight = false;

  private constructor(
    rpc: HdfsNameNodeTransport,
    workingDirectory: Path,
    configuration: HdfsConfiguration,
    clientName: string,
    effectiveUser: string,
    tokenEndpoint: { readonly host: string; readonly port: number },
    nameserviceId: string | undefined,
  ) {
    this.#rpc = rpc;
    this.#workingDirectory = workingDirectory;
    this.#configuration = configuration;
    this.#clientName = clientName;
    this.#effectiveUser = effectiveUser;
    this.#tokenEndpoint = tokenEndpoint;
    this.#nameserviceId = nameserviceId;
  }

  /** Creates a client over an already authenticated local transport. */
  static fromTransport(options: HdfsNameNodeLocalClientOptions): HdfsNameNodeClient {
    const directory = options.workingDirectory === undefined
      ? new Path(`/user/${options.effectiveUser}`) : toAbsoluteHdfsPath(options.workingDirectory);
    return new HdfsNameNodeClient(
      options.transport, directory, options.configuration, `HadoopTS_${process.pid}_${randomUUID()}`,
      options.effectiveUser, options.tokenEndpoint, options.nameserviceId,
    );
  }

  static async connect(options: HdfsNameNodeClientOptions): Promise<HdfsNameNodeClient> {
    const {
      workingDirectory,
      configuration: configuredHdfsConfiguration,
      failoverEndpoints,
      nameserviceId,
      ...rpcOptions
    } = options;
    const configuration = configuredHdfsConfiguration ?? new HdfsConfiguration();
    let rpc: Pick<HadoopRpcClient, 'callProtobuf' | 'close' | 'effectiveUser'>;
    if (failoverEndpoints !== undefined) {
      if (nameserviceId === undefined) throw new RangeError('HDFS failover endpoints require a nameservice ID');
      rpc = await HdfsNameNodeFailoverClient.connect({
        endpoints: failoverEndpoints,
        nameserviceId,
        protocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
        configuration,
        rpcOptions,
      });
    } else {
      rpc = await HadoopRpcClient.connect({
        ...rpcOptions,
        configuration,
        protocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
      });
    }
    try {
      const principal = rpcOptions.userInfo?.effectiveUser ?? rpc.effectiveUser ?? getSystemUserInfo().username;
      const mapUserName = createHadoopUserNameMapper(
        configuration, isHadoopRpcSecurityEnabled(configuration), principal.match(/@([^@/]+)$/)?.[1],
      );
      const effectiveUser = mapUserName(principal);
      const defaultWorkingDirectory = new Path(`/user/${effectiveUser}`);
      const resolvedWorkingDirectory = workingDirectory === undefined
        ? defaultWorkingDirectory
        : toAbsoluteHdfsPath(workingDirectory);
      const clientName = `HadoopTS_${process.pid}_${randomUUID()}`;
      return new HdfsNameNodeClient(rpc, resolvedWorkingDirectory, configuration, clientName, effectiveUser,
        { host: rpcOptions.host, port: rpcOptions.port }, nameserviceId);
    } catch (error) {
      rpc.close();
      throw error;
    }
  }

  getEffectiveUser(): string { return this.#effectiveUser; }

  setWorkingDirectory(path: Path): void { this.#workingDirectory = toAbsoluteHdfsPath(path); }

  close(): void {
    if (this.#leaseRenewalTimer !== undefined) clearInterval(this.#leaseRenewalTimer);
    this.#leaseRenewalTimer = undefined;
    this.#activeLeaseCount = 0;
    this.#rpc.close();
  }

  getFileInfo(path: Path | string, options: RpcCallOptions = {}): Promise<FileStatus | undefined> {
    const sourcePath = this.#resolvePath(path);
    const request = new ProtobufWriter().writeString(1, sourcePath.toString()).toBuffer();
    return this.#rpc.callProtobuf(
      createMethodHeader('getFileInfo'),
      request,
      options,
    ).then((response) => decodeGetFileInfoResponse(response.payload, sourcePath));
  }

  async getLocatedFileInfo(
    path: Path | string, needBlockToken = false, options: RpcCallOptions = {},
  ): Promise<HdfsLocatedFileStatus | undefined> {
    const sourcePath = this.#resolvePath(path);
    const request = new ProtobufWriter().writeString(1, sourcePath.toString()).writeBool(2, needBlockToken).toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('getLocatedFileInfo'), request, options);
    const reader = new ProtobufReader(response.payload);
    let status: HdfsLocatedFileStatus | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) status = toLocatedFileStatus(decodeHdfsFileStatus(reader.readMessage(field), sourcePath, false));
      else reader.skipField(field);
    }
    return status;
  }

  async getStatus(options: RpcCallOptions = {}): Promise<FsStatus> {
    const response = await this.#rpc.callProtobuf(createMethodHeader('getFsStats'), Buffer.alloc(0), options);
    const reader = new ProtobufReader(response.payload);
    let capacity: bigint | undefined;
    let used: bigint | undefined;
    let remaining: bigint | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) capacity = BigInt.asIntN(64, reader.readUInt64(field));
      else if (field.fieldNumber === 2) used = BigInt.asIntN(64, reader.readUInt64(field));
      else if (field.fieldNumber === 3) remaining = BigInt.asIntN(64, reader.readUInt64(field));
      else reader.skipField(field);
    }
    if (capacity === undefined || used === undefined || remaining === undefined) {
      throw new IOException('GetFsStatsResponseProto is missing filesystem status fields');
    }
    return new FsStatus(capacity, used, remaining);
  }

  async getDatanodeReport(
    type: HdfsDataNodeReportType = HdfsDataNodeReportType.ALL, options: RpcCallOptions = {},
  ): Promise<readonly HdfsDataNodeReportInfo[]> {
    const response = await this.#rpc.callProtobuf(createMethodHeader('getDatanodeReport'), encodeDataNodeReportRequest(type), options);
    return decodeDataNodeReports(response.payload);
  }

  async getDatanodeStorageReport(
    type: HdfsDataNodeReportType = HdfsDataNodeReportType.ALL, options: RpcCallOptions = {},
  ): Promise<readonly HdfsDataNodeStorageReportInfo[]> {
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('getDatanodeStorageReport'), encodeDataNodeReportRequest(type), options,
    );
    return decodeDataNodeStorageReports(response.payload);
  }

  async reportBadBlocks(blocks: readonly HdfsLocatedBlock[], options: RpcCallOptions = {}): Promise<void> {
    if (blocks.length === 0) return;
    const request = new ProtobufWriter();
    for (const block of blocks) request.writeMessage(1, encodeLocatedBlockProto(block));
    await this.#rpc.callProtobuf(createMethodHeader('reportBadBlocks'), request.toBuffer(), options);
  }

  async getFileChecksum(
    path: Path | string,
    length?: number | bigint,
    options: RpcCallOptions = {},
  ): Promise<FileChecksum | undefined> {
    const source = this.#resolvePath(path);
    const status = await this.getFileInfo(source, options);
    if (status === undefined) throw new IOException(`HDFS path does not exist: ${source}`);
    if (status.isDirectory()) throw new IOException(`HDFS path is a directory: ${source}`);
    const requested = length === undefined ? status.getLen() : toNonNegativeBigInt(length, 'checksum length');
    if (requested > 0x7fff_ffff_ffff_ffffn) throw new RangeError('Checksum length exceeds the signed 64-bit range');
    const end = minBigInt(requested, status.getLen());
    let page = await this.getBlockLocations(source, 0n, end, options);
    if (page === undefined) throw new IOException(`NameNode returned no block locations for ${source}`);
    if (page.underConstruction) throw new IOException(`Cannot checksum an HDFS file under construction: ${source}`);
    let policy = page.erasureCodingPolicy;
    if (status.isErasureCoded() && policy === undefined) policy = await this.getErasureCodingPolicy(source, options);
    if (status.isErasureCoded() && policy === undefined) throw new IOException(`NameNode returned no erasure coding policy for ${source}`);
    const blocks: HdfsLocatedBlock[] = [];
    let offset = 0n;
    while (offset < end) {
      const candidates = [...page.blocks];
      if (page.lastBlock !== undefined && !candidates.some((block) => block.blockId === page!.lastBlock!.blockId)) {
        candidates.push(page.lastBlock);
      }
      candidates.sort((left, right) => left.fileOffset < right.fileOffset ? -1 : left.fileOffset > right.fileOffset ? 1 : 0);
      const previous = offset;
      for (const block of candidates) {
        if (block.fileOffset !== offset || block.numBytes === 0n) continue;
        blocks.push(block);
        offset += minBigInt(block.numBytes, end - offset);
        if (offset >= end) break;
      }
      if (offset === previous) throw new IOException(`HDFS checksum block map made no progress at ${offset}`);
      if (offset < end) {
        page = await this.getBlockLocations(source, offset, end - offset, options);
        if (page === undefined || page.underConstruction) throw new IOException(`HDFS file changed while checksumming: ${source}`);
      }
    }
    const configuredMode = this.#configuration.getTrimmed('dfs.checksum.combine.mode', 'MD5MD5CRC')!.toUpperCase();
    if (configuredMode !== 'MD5MD5CRC' && configuredMode !== 'COMPOSITE_CRC') {
      throw new RangeError(`Unknown HDFS checksum combine mode: ${configuredMode}`);
    }
    const mode: HdfsBlockChecksumMode = configuredMode === 'MD5MD5CRC' ? 'MD5CRC' : 'COMPOSITE_CRC';
    const dataTransferProtection = await this.getDataTransferProtection(options);
    const readOptions: HdfsBlockReadOptions = {
      clientName: this.#clientName,
      socketTimeoutMs: this.#configuration.getInt('dfs.client.socket-timeout', 60_000),
      ...(dataTransferProtection === undefined ? {} : { dataTransferProtection }),
    };
    const useDataNodeHostname = this.#configuration.getBoolean('dfs.client.use.datanode.hostname', false);
    return calculateHdfsFileChecksum(blocks, policy, end, mode, {
      readOptions,
      useDataNodeHostname,
      readStripedRange: (block, stripePolicy, start, size) => (
        readStripedBlockGroupRange(block, stripePolicy, start, size, readOptions, useDataNodeHostname)
      ),
    });
  }

  async createEncryptionZone(path: Path | string, keyName: string, options: RpcCallOptions = {}): Promise<void> {
    if (keyName.length === 0) throw new RangeError('HDFS encryption zone key name must not be empty');
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString())
      .writeString(2, keyName).toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('createEncryptionZone'), request, options);
  }

  async reencryptEncryptionZone(
    path: Path | string, action: HdfsReencryptAction, options: RpcCallOptions = {},
  ): Promise<void> {
    if (action !== HdfsReencryptAction.START && action !== HdfsReencryptAction.CANCEL) {
      throw new RangeError(`Invalid HDFS re-encryption action: ${action}`);
    }
    const request = new ProtobufWriter().writeEnum(1, action)
      .writeString(2, this.#resolvePath(path).toString()).toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('reencryptEncryptionZone'), request, options);
  }

  async listReencryptionStatus(options: RpcCallOptions = {}): Promise<readonly HdfsZoneReencryptionStatus[]> {
    const statuses: HdfsZoneReencryptionStatus[] = [];
    let cursor = 0n;
    while (true) {
      const request = new ProtobufWriter().writeInt64(1, cursor).toBuffer();
      const response = await this.#rpc.callProtobuf(createMethodHeader('listReencryptionStatus'), request, options);
      const reader = new ProtobufReader(response.payload);
      let hasMore: boolean | undefined;
      const previous = cursor;
      for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
        if (field.fieldNumber === 1) {
          const status = decodeHdfsZoneReencryptionStatus(reader.readBytes(field));
          if (status.id <= cursor) throw new IOException('HDFS re-encryption status is not ordered by zone ID');
          statuses.push(status);
          cursor = status.id;
        } else if (field.fieldNumber === 2) hasMore = reader.readBool(field);
        else reader.skipField(field);
      }
      if (hasMore === undefined) throw new IOException('ListReencryptionStatusResponseProto is missing hasMore');
      if (!hasMore) return statuses;
      if (cursor === previous) throw new IOException('HDFS re-encryption status listing made no progress');
    }
  }

  async getEncryptionZoneForPath(path: Path | string, options: RpcCallOptions = {}): Promise<HdfsEncryptionZone | undefined> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString()).toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('getEZForPath'), request, options);
    const reader = new ProtobufReader(response.payload);
    let zone: HdfsEncryptionZone | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) zone = decodeHdfsEncryptionZoneProto(reader.readBytes(field));
      else reader.skipField(field);
    }
    return zone;
  }

  async getEncryptionZones(options: RpcCallOptions = {}): Promise<readonly HdfsEncryptionZone[]> {
    const zones: HdfsEncryptionZone[] = [];
    let cursor = 0n;
    while (true) {
      const request = new ProtobufWriter().writeInt64(1, cursor).toBuffer();
      const response = await this.#rpc.callProtobuf(createMethodHeader('listEncryptionZones'), request, options);
      const reader = new ProtobufReader(response.payload);
      let hasMore: boolean | undefined;
      const previous = cursor;
      for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
        if (field.fieldNumber === 1) {
          const zone = decodeHdfsEncryptionZoneProto(reader.readBytes(field));
          if (zone.id <= cursor) throw new IOException('Encryption zone listing is not ordered by ID');
          zones.push(zone);
          cursor = zone.id;
        } else if (field.fieldNumber === 2) hasMore = reader.readBool(field);
        else reader.skipField(field);
      }
      if (hasMore === undefined) throw new IOException('ListEncryptionZonesResponseProto is missing hasMore');
      if (!hasMore) return zones;
      if (cursor === previous) throw new IOException('Encryption zone listing made no progress');
    }
  }

  async getContentSummary(path: Path | string, options: RpcCallOptions = {}): Promise<ContentSummary> {
    const sourcePath = this.#resolvePath(path);
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('getContentSummary'),
      new ProtobufWriter().writeString(1, sourcePath.toString()).toBuffer(),
      options,
    );
    return decodeGetContentSummaryResponse(response.payload);
  }

  async getQuotaUsage(path: Path | string, options: RpcCallOptions = {}): Promise<QuotaUsage> {
    const sourcePath = this.#resolvePath(path);
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('getQuotaUsage'),
      new ProtobufWriter().writeString(1, sourcePath.toString()).toBuffer(),
      options,
    );
    return decodeGetQuotaUsageResponse(response.payload);
  }

  async setQuota(
    path: Path | string,
    namespaceQuota: number | bigint,
    spaceQuota: number | bigint,
    storageType?: HdfsStorageType,
    options: RpcCallOptions = {},
  ): Promise<void> {
    const sourcePath = this.#resolvePath(path);
    const writer = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeUInt64(2, quotaToWire(namespaceQuota, 'namespace quota'))
      .writeUInt64(3, quotaToWire(spaceQuota, 'space quota'));
    if (storageType !== undefined) writer.writeEnum(4, storageType);
    await this.#rpc.callProtobuf(createMethodHeader('setQuota'), writer.toBuffer(), options);
  }

  async setStoragePolicy(path: Path | string, policyName: string, options: RpcCallOptions = {}): Promise<void> {
    const request = new ProtobufWriter()
      .writeString(1, this.#resolvePath(path).toString())
      .writeString(2, policyName)
      .toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('setStoragePolicy'), request, options);
  }

  async unsetStoragePolicy(path: Path | string, options: RpcCallOptions = {}): Promise<void> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString()).toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('unsetStoragePolicy'), request, options);
  }

  async satisfyStoragePolicy(path: Path | string, options: RpcCallOptions = {}): Promise<void> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString()).toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('satisfyStoragePolicy'), request, options);
  }

  async getStoragePolicy(path: Path | string, options: RpcCallOptions = {}): Promise<HdfsBlockStoragePolicy> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString()).toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('getStoragePolicy'), request, options);
    const reader = new ProtobufReader(response.payload);
    let policy: HdfsBlockStoragePolicy | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) policy = decodeBlockStoragePolicyProto(reader.readBytes(field));
      else reader.skipField(field);
    }
    if (policy === undefined) throw new IOException('GetStoragePolicyResponseProto is missing storagePolicy');
    return policy;
  }

  async getStoragePolicies(options: RpcCallOptions = {}): Promise<readonly HdfsBlockStoragePolicy[]> {
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('getStoragePolicies'),
      Buffer.alloc(0),
      options,
    );
    const reader = new ProtobufReader(response.payload);
    const policies: HdfsBlockStoragePolicy[] = [];
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) policies.push(decodeBlockStoragePolicyProto(reader.readBytes(field)));
      else reader.skipField(field);
    }
    return policies;
  }

  async setErasureCodingPolicy(
    path: Path | string,
    policyName: string | undefined,
    options: RpcCallOptions = {},
  ): Promise<void> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString());
    if (policyName !== undefined) request.writeString(2, policyName);
    await this.#rpc.callProtobuf(createMethodHeader('setErasureCodingPolicy'), request.toBuffer(), options);
  }

  async unsetErasureCodingPolicy(path: Path | string, options: RpcCallOptions = {}): Promise<void> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString()).toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('unsetErasureCodingPolicy'), request, options);
  }

  async getErasureCodingPolicy(
    path: Path | string,
    options: RpcCallOptions = {},
  ): Promise<HdfsErasureCodingPolicy | undefined> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString()).toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('getErasureCodingPolicy'), request, options);
    const reader = new ProtobufReader(response.payload);
    let policy: HdfsErasureCodingPolicy | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) policy = decodeHdfsErasureCodingPolicyProto(reader.readBytes(field));
      else reader.skipField(field);
    }
    return policy;
  }

  async getErasureCodingPolicies(options: RpcCallOptions = {}): Promise<readonly HdfsErasureCodingPolicy[]> {
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('getErasureCodingPolicies'),
      Buffer.alloc(0),
      options,
    );
    const reader = new ProtobufReader(response.payload);
    const policies: HdfsErasureCodingPolicy[] = [];
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) policies.push(decodeHdfsErasureCodingPolicyProto(reader.readBytes(field)));
      else reader.skipField(field);
    }
    return policies;
  }

  async addErasureCodingPolicies(
    definitions: readonly HdfsErasureCodingPolicyDefinition[],
    options: RpcCallOptions = {},
  ): Promise<readonly HdfsAddErasureCodingPolicyResult[]> {
    const request = new ProtobufWriter();
    for (const definition of definitions) {
      request.writeMessage(1, encodeHdfsErasureCodingPolicyProto(createHdfsErasureCodingPolicyDefinition(definition)));
    }
    const response = await this.#rpc.callProtobuf(createMethodHeader('addErasureCodingPolicies'), request.toBuffer(), options);
    const reader = new ProtobufReader(response.payload);
    const results: HdfsAddErasureCodingPolicyResult[] = [];
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber !== 1) { reader.skipField(field); continue; }
      const entry = reader.readMessage(field);
      let policyBytes: Buffer | undefined;
      let succeed: boolean | undefined;
      let errorMessage: string | undefined;
      for (let tag = entry.nextField(); tag !== null; tag = entry.nextField()) {
        if (tag.fieldNumber === 1) policyBytes = entry.readBytes(tag);
        else if (tag.fieldNumber === 2) succeed = entry.readBool(tag);
        else if (tag.fieldNumber === 3) errorMessage = entry.readString(tag);
        else entry.skipField(tag);
      }
      if (policyBytes === undefined || succeed === undefined) throw new IOException('Invalid HDFS add erasure coding policy response');
      const policy = decodeHdfsErasureCodingPolicyProto(policyBytes, { unassignedId: !succeed });
      results.push({ policy, succeed, ...(errorMessage === undefined ? {} : { errorMessage }) });
    }
    if (results.length !== definitions.length) throw new IOException('HDFS add erasure coding policy response count does not match request');
    return results;
  }

  async enableErasureCodingPolicy(name: string, options: RpcCallOptions = {}): Promise<void> {
    await this.updateErasureCodingPolicy('enableErasureCodingPolicy', name, options);
  }

  async disableErasureCodingPolicy(name: string, options: RpcCallOptions = {}): Promise<void> {
    await this.updateErasureCodingPolicy('disableErasureCodingPolicy', name, options);
  }

  async removeErasureCodingPolicy(name: string, options: RpcCallOptions = {}): Promise<void> {
    await this.updateErasureCodingPolicy('removeErasureCodingPolicy', name, options);
  }

  private async updateErasureCodingPolicy(method: string, name: string, options: RpcCallOptions): Promise<void> {
    if (name.length === 0) throw new RangeError('Erasure coding policy name is required');
    await this.#rpc.callProtobuf(createMethodHeader(method), new ProtobufWriter().writeString(1, name).toBuffer(), options);
  }

  async getECTopologyResultForPolicies(
    names: readonly string[] = [],
    options: RpcCallOptions = {},
  ): Promise<HdfsErasureCodingTopologyResult> {
    const request = new ProtobufWriter();
    for (const name of names) request.writeString(1, name);
    const response = await this.#rpc.callProtobuf(createMethodHeader('getECTopologyResultForPolicies'), request.toBuffer(), options);
    const reader = new ProtobufReader(response.payload);
    let result: HdfsErasureCodingTopologyResult | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber !== 1) { reader.skipField(field); continue; }
      const entry = reader.readMessage(field);
      let resultMessage: string | undefined;
      let isSupported: boolean | undefined;
      for (let tag = entry.nextField(); tag !== null; tag = entry.nextField()) {
        if (tag.fieldNumber === 1) resultMessage = entry.readString(tag);
        else if (tag.fieldNumber === 2) isSupported = entry.readBool(tag);
        else entry.skipField(tag);
      }
      if (resultMessage === undefined || isSupported === undefined) throw new IOException('Invalid HDFS erasure coding topology result');
      result = { resultMessage, isSupported };
    }
    if (result === undefined) throw new IOException('Missing HDFS erasure coding topology result');
    return result;
  }

  async getErasureCodingCodecs(options: RpcCallOptions = {}): Promise<Readonly<Record<string, string>>> {
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('getErasureCodingCodecs'),
      Buffer.alloc(0),
      options,
    );
    const reader = new ProtobufReader(response.payload);
    const codecs = Object.create(null) as Record<string, string>;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber !== 1) {
        reader.skipField(field);
        continue;
      }
      const codecReader = new ProtobufReader(reader.readBytes(field));
      let name: string | undefined;
      let coders: string | undefined;
      for (let codecField = codecReader.nextField(); codecField !== null; codecField = codecReader.nextField()) {
        if (codecField.fieldNumber === 1) name = codecReader.readString(codecField);
        else if (codecField.fieldNumber === 2) coders = codecReader.readString(codecField);
        else codecReader.skipField(codecField);
      }
      if (name === undefined || coders === undefined) {
        throw new IOException('CodecProto is missing codec or coders');
      }
      codecs[name] = coders;
    }
    return Object.freeze(codecs);
  }

  async isFileClosed(path: Path | string, options: RpcCallOptions = {}): Promise<boolean> {
    const sourcePath = this.#resolvePath(path);
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('isFileClosed'),
      new ProtobufWriter().writeString(1, sourcePath.toString()).toBuffer(),
      options,
    );
    const reader = new ProtobufReader(response.payload);
    let result: boolean | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) result = reader.readBool(field);
      else reader.skipField(field);
    }
    if (result === undefined) throw new IOException('IsFileClosedResponseProto is missing result');
    return result;
  }

  async renewLease(options: RpcCallOptions = {}): Promise<void> {
    await this.#rpc.callProtobuf(
      createMethodHeader('renewLease'),
      new ProtobufWriter().writeString(1, this.#clientName).toBuffer(),
      options,
    );
  }

  async recoverLease(path: Path | string, options: RpcCallOptions = {}): Promise<boolean> {
    const sourcePath = this.#resolvePath(path);
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('recoverLease'),
      new ProtobufWriter()
        .writeString(1, sourcePath.toString())
        .writeString(2, this.#clientName)
        .toBuffer(),
      options,
    );
    const reader = new ProtobufReader(response.payload);
    let result: boolean | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) result = reader.readBool(field);
      else reader.skipField(field);
    }
    if (result === undefined) throw new IOException('RecoverLeaseResponseProto is missing result');
    return result;
  }

  getFileLinkInfo(path: Path | string, options: RpcCallOptions = {}): Promise<FileStatus | undefined> {
    const sourcePath = this.#resolvePath(path);
    const request = new ProtobufWriter().writeString(1, sourcePath.toString()).toBuffer();
    return this.#rpc.callProtobuf(
      createMethodHeader('getFileLinkInfo'),
      request,
      options,
    ).then((response) => decodeGetFileInfoResponse(response.payload, sourcePath));
  }

  async getLinkTarget(path: Path | string, options: RpcCallOptions = {}): Promise<Path> {
    const sourcePath = this.#resolvePath(path);
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('getLinkTarget'),
      new ProtobufWriter().writeString(1, sourcePath.toString()).toBuffer(),
      options,
    );
    const reader = new ProtobufReader(response.payload);
    let target: string | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) target = reader.readString(field);
      else reader.skipField(field);
    }
    if (target === undefined) throw new IOException('GetLinkTargetResponseProto is missing targetPath');
    return new Path(target);
  }

  async createSymlink(
    target: Path | string,
    link: Path | string,
    directoryPermission: FsPermission,
    createParent = false,
    options: RpcCallOptions = {},
  ): Promise<void> {
    const linkPath = this.#resolvePath(link);
    const targetPath = target instanceof Path ? target.toString() : target;
    await this.#rpc.callProtobuf(
      createMethodHeader('createSymlink'),
      new ProtobufWriter()
        .writeString(1, targetPath)
        .writeString(2, linkPath.toString())
        .writeMessage(3, encodeFsPermission(directoryPermission))
        .writeBool(4, createParent)
        .toBuffer(),
      options,
    );
  }

  async getServerDefaults(options: RpcCallOptions = {}): Promise<HdfsServerDefaults> {
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('getServerDefaults'),
      Buffer.alloc(0),
      options,
    );
    return decodeGetServerDefaultsResponse(response.payload);
  }

  async getDelegationToken(renewer: string, options: RpcCallOptions = {}): Promise<HdfsDelegationToken | undefined> {
    const request = new ProtobufWriter().writeString(1, renewer).toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('getDelegationToken'), request, options);
    const reader = new ProtobufReader(response.payload);
    let token: HdfsDelegationToken | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) token = decodeHdfsDelegationToken(reader.readBytes(field));
      else reader.skipField(field);
    }
    if (token === undefined) return undefined;
    const service = await getHdfsTokenService(this.#tokenEndpoint, this.#nameserviceId, this.#configuration);
    return { ...token, service };
  }

  async renewDelegationToken(token: HdfsDelegationToken, options: RpcCallOptions = {}): Promise<bigint> {
    const request = new ProtobufWriter().writeMessage(1, encodeHdfsDelegationToken(token)).toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('renewDelegationToken'), request, options);
    const reader = new ProtobufReader(response.payload);
    let expiry: bigint | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) expiry = reader.readUInt64(field);
      else reader.skipField(field);
    }
    if (expiry === undefined) throw new IOException('NameNode returned no HDFS delegation token expiry');
    return expiry;
  }

  async cancelDelegationToken(token: HdfsDelegationToken, options: RpcCallOptions = {}): Promise<void> {
    const request = new ProtobufWriter().writeMessage(1, encodeHdfsDelegationToken(token)).toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('cancelDelegationToken'), request, options);
  }

  async getDataTransferEncryptionKey(options: RpcCallOptions = {}): Promise<HdfsDataTransferEncryptionKey> {
    const cached = this.#dataTransferKey;
    if (cached !== undefined) {
      const key = await cached;
      if (key.expiryDate > BigInt(Date.now() + 1_000)) return key;
      if (this.#dataTransferKey === cached) this.#dataTransferKey = undefined;
    }
    this.#dataTransferKey ??= this.fetchDataTransferEncryptionKey(options).catch((error: unknown) => {
      this.#dataTransferKey = undefined;
      throw error;
    });
    return this.#dataTransferKey;
  }

  async refreshDataTransferEncryptionKey(options: RpcCallOptions = {}): Promise<HdfsDataTransferEncryptionKey> {
    this.#dataTransferKey = undefined;
    return this.getDataTransferEncryptionKey(options);
  }

  private async fetchDataTransferEncryptionKey(options: RpcCallOptions): Promise<HdfsDataTransferEncryptionKey> {
    const response = await this.#rpc.callProtobuf(createMethodHeader('getDataEncryptionKey'), Buffer.alloc(0), options);
    const reader = new ProtobufReader(response.payload);
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) return decodeHdfsDataTransferEncryptionKey(reader.readBytes(field));
      reader.skipField(field);
    }
    throw new IOException('NameNode returned no HDFS data transfer encryption key');
  }

  private getDataTransferProtection(options: RpcCallOptions = {}): Promise<HdfsDataTransferProtection | undefined> {
    this.#dataTransferProtection ??= this.getServerDefaults(options).then((defaults) => (
      resolveHdfsDataTransferProtection(
        this.#configuration, defaults.encryptDataTransfer || this.#configuration.getBoolean('dfs.encrypt.data.transfer', false),
        (refresh) => {
          if (refresh) this.#dataTransferKey = undefined;
          return this.getDataTransferEncryptionKey();
        },
      )
    )).catch((error: unknown) => {
      this.#dataTransferProtection = undefined;
      throw error;
    });
    return this.#dataTransferProtection;
  }

  async getPreferredBlockSize(path: Path | string, options: RpcCallOptions = {}): Promise<bigint> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString()).toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('getPreferredBlockSize'), request, options);
    return decodeRequiredLongResponse(response.payload, 'GetPreferredBlockSizeResponseProto', false);
  }

  async getEnclosingRoot(path: Path | string, options: RpcCallOptions = {}): Promise<Path> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString()).toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('getEnclosingRoot'), request, options);
    const reader = new ProtobufReader(response.payload);
    let root: string | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) root = reader.readString(field);
      else reader.skipField(field);
    }
    if (root === undefined) throw new IOException('GetEnclosingRootResponseProto is missing enclosingRootPath');
    return new Path(root);
  }

  async getCurrentEditLogTxid(options: RpcCallOptions = {}): Promise<bigint> {
    const response = await this.#rpc.callProtobuf(createMethodHeader('getCurrentEditLogTxid'), Buffer.alloc(0), options);
    return decodeRequiredLongResponse(response.payload, 'GetCurrentEditLogTxidResponseProto', true);
  }

  async getHAServiceState(options: RpcCallOptions = {}): Promise<HdfsHaServiceState> {
    const response = await this.#rpc.callProtobuf(createMethodHeader('getHAServiceState'), Buffer.alloc(0), options);
    return decodeHaServiceStatus(response.payload);
  }

  async msync(options: RpcCallOptions = {}): Promise<void> {
    await this.#rpc.callProtobuf(createMethodHeader('msync'), Buffer.alloc(0), options);
  }

  async getBlockLocations(
    path: Path | string,
    offset: number | bigint,
    length: number | bigint,
    options: RpcCallOptions = {},
  ): Promise<HdfsLocatedBlocks | undefined> {
    const sourcePath = this.#resolvePath(path);
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeUInt64(2, offset)
      .writeUInt64(3, length)
      .toBuffer();
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('getBlockLocations'),
      request,
      options,
    );
    return decodeGetBlockLocationsResponse(response.payload);
  }

  /** @internal Creates the source state used by an opened HDFS input stream. */
  createReadSession(
    path: Path | string,
    options: { readonly readEncryptedDataAsIs?: boolean; readonly status?: FileStatus } = {},
  ): HdfsReadSession {
    const sourcePath = this.#resolvePath(path);
    const sourceState: HdfsReadSourceState = {
      ...(options.status === undefined ? {} : { status: options.status }),
      ...(options.readEncryptedDataAsIs === undefined ? {} : { readEncryptedDataAsIs: options.readEncryptedDataAsIs }),
      preferredDataNodeByBlock: new Map(),
      recentBlockKeys: [],
    };
    return {
      getLength: async () => (await this.openForRead(sourcePath, 0n, 0n, {}, sourceState)).length,
      readAt: (offset, length) => this.readRangeInternal(sourcePath, offset, length, {}, sourceState),
      seekToNewSource: (position) => this.seekToNewSourceInternal(sourcePath, position, sourceState),
      close: async () => {
        if (sourceState.decryption !== undefined) {
          await sourceState.decryption.key.then((key) => key.fill(0), () => undefined);
          delete sourceState.decryption;
        }
      },
    };
  }

  async readRange(
    path: Path | string,
    offset: number | bigint = 0n,
    length?: number | bigint,
    options: HdfsReadRangeOptions = {},
  ): Promise<Buffer> {
    const sourceState: HdfsReadSourceState = { preferredDataNodeByBlock: new Map(), recentBlockKeys: [] };
    try {
      return await this.readRangeInternal(path, offset, length, options, sourceState);
    } finally {
      await sourceState.decryption?.key.then((key) => key.fill(0), () => undefined);
    }
  }

  async getVisibleFileLength(path: Path | string, options: HdfsReadRangeOptions = {}): Promise<bigint> {
    const located = await this.getBlockLocations(path, 0n, 0n, options.rpcCall);
    if (located === undefined) throw new IOException(`NameNode returned no block locations for ${path}`);
    return (await this.resolveVisibleBlocks(located, options)).fileLength;
  }

  private async resolveVisibleBlocks(
    located: HdfsLocatedBlocks, options: HdfsReadRangeOptions,
  ): Promise<{ readonly fileLength: bigint; readonly lastBlock?: HdfsLocatedBlock }> {
    const last = located.lastBlock;
    if (!located.underConstruction || located.isLastBlockComplete || last === undefined
      || located.erasureCodingPolicy !== undefined) {
      return { fileLength: located.fileLength, ...(last === undefined ? {} : { lastBlock: last }) };
    }
    if (last.locations.length === 0 && last.numBytes === 0n) return { fileLength: located.fileLength, lastBlock: last };
    const errors: Error[] = [];
    let missing = 0;
    for (const location of last.locations) {
      let rpc: HadoopRpcClient | undefined;
      try {
        const useHostname = options.useDataNodeHostname
          ?? this.#configuration.getBoolean('dfs.client.use.datanode.hostname', false);
        rpc = await HadoopRpcClient.connect({
          host: useHostname ? location.hostName : location.ipAddress,
          port: location.ipcPort,
          protocolName: CLIENT_DATANODE_PROTOCOL_NAME,
          configuration: this.#configuration,
          ...(last.blockToken.identifier.byteLength === 0 ? {} : {
            token: { identifier: last.blockToken.identifier, password: last.blockToken.password },
          }),
          connectTimeoutMs: options.dataNodeConnectTimeoutMs ?? 20_000,
          requestTimeoutMs: options.dataNodeSocketTimeoutMs
            ?? this.#configuration.getInt('dfs.client.socket-timeout', 60_000),
        });
        const request = new ProtobufWriter().writeMessage(1, encodeExtendedBlock(last)).toBuffer();
        const response = await rpc.callProtobuf(createClientDatanodeMethodHeader('getReplicaVisibleLength'), request);
        const reader = new ProtobufReader(response.payload);
        let length: bigint | undefined;
        for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
          if (field.fieldNumber === 1) length = BigInt.asIntN(64, reader.readUInt64(field));
          else reader.skipField(field);
        }
        if (length === undefined || length < 0n) throw new IOException('DataNode returned no visible block length');
        return { fileLength: located.fileLength + length, lastBlock: { ...last, numBytes: length } };
      } catch (error) {
        if (error instanceof RemoteRpcException
          && error.remoteClassName.endsWith('.ReplicaNotFoundException')) missing += 1;
        errors.push(error instanceof Error ? error : new IOException(String(error)));
      } finally {
        rpc?.close();
      }
    }
    if (missing > 0 && missing === last.locations.length) {
      return { fileLength: located.fileLength, lastBlock: { ...last, numBytes: 0n } };
    }
    throw new IOException(`Could not read the visible length of HDFS block ${last.blockId}`, {
      cause: new AggregateError(errors),
    });
  }

  /** Returns the file that a read session is pinned to, and opens it on first use. */
  private openForRead(
    path: Path, start: bigint, length: bigint, options: HdfsReadRangeOptions, sourceState: HdfsReadSourceState,
  ): Promise<HdfsOpenedFile> {
    if (sourceState.file === undefined) {
      const opening = this.openForReadInternal(path, start, length, options, sourceState.status);
      sourceState.file = opening;
      opening.catch(() => { if (sourceState.file === opening) delete sourceState.file; });
    }
    return sourceState.file;
  }

  private async openForReadInternal(
    path: Path, start: bigint, length: bigint, options: HdfsReadRangeOptions, knownStatus?: FileStatus,
  ): Promise<HdfsOpenedFile> {
    const status = knownStatus ?? await this.getReadableFileStatus(path, options.rpcCall);
    const identity = { fileId: status.getFileId(), path };
    const located = await this.locateOpenedFile(identity, start, length, options);
    const erasureCodingPolicy = located.erasureCodingPolicy
      ?? (status.isErasureCoded() ? await this.getErasureCodingPolicy(identity.path, options.rpcCall) : undefined);
    if (status.isErasureCoded() && erasureCodingPolicy === undefined) {
      throw new IOException(`NameNode returned no erasure coding policy for ${path}`);
    }
    const visible = await this.resolveVisibleBlocks(located, options);
    const file: HdfsOpenedFile = {
      ...identity,
      encrypted: status.isEncrypted(),
      ...(located.fileEncryptionInfo === undefined ? {} : { encryptionInfo: located.fileEncryptionInfo }),
      ...(erasureCodingPolicy === undefined ? {} : { erasureCodingPolicy }),
      length: visible.fileLength,
      ...(visible.lastBlock === undefined ? {} : { lastBlock: visible.lastBlock }),
      blocks: [],
    };
    addLocatedBlocks(file, located.blocks, visible.lastBlock);
    return file;
  }

  private async getReadableFileStatus(path: Path, rpcOptions?: RpcCallOptions): Promise<FileStatus> {
    const status = await this.getFileInfo(path, rpcOptions);
    if (status === undefined) throw new IOException(`HDFS path does not exist: ${path}`);
    if (status.isDirectory()) throw new IOException(`HDFS path is a directory: ${path}`);
    return status;
  }

  /** Asks for more blocks than one read needs, as Hadoop does, because a stream usually reads on. */
  private getLocationWindow(length: bigint): bigint {
    const blockSize = this.#configuration.getLongBytes('dfs.blocksize', 128n * 1024n * 1024n);
    const prefetch = this.#configuration.getLongBytes('dfs.client.read.prefetch.size', 10n * blockSize);
    return length > prefetch ? length : prefetch;
  }

  /** Reads block locations again, by file ID if the file was renamed, and rejects a path that names another file by now. */
  private async refreshOpenedFile(
    file: HdfsOpenedFile, start: bigint, length: bigint, options: HdfsReadRangeOptions,
  ): Promise<void> {
    const located = await this.locateOpenedFile(file, start, length, options);
    const visible = await this.resolveVisibleBlocks(located, options);
    const { lastBlock } = visible;
    for (const block of lastBlock === undefined ? located.blocks : [...located.blocks, lastBlock]) {
      const known = file.blocks[blockIndexAtOrBefore(file.blocks, block.fileOffset)];
      if (known?.fileOffset === block.fileOffset
        && (known.blockId !== block.blockId || known.blockPoolId !== block.blockPoolId)) {
        throw new IOException(`The blocks of HDFS file ${file.path} changed while it was being read`);
      }
    }
    if (visible.fileLength < file.length && !located.underConstruction) {
      throw new IOException(`HDFS file ${file.path} was shortened from ${file.length} to ${visible.fileLength} bytes while it was being read`);
    }
    // DataNodes confirm the same open block at slightly different times, so another replica can report less.
    if (visible.fileLength < file.length) {
      addLocatedBlocks(file, located.blocks, file.lastBlock);
      return;
    }
    if (lastBlock !== undefined) file.lastBlock = lastBlock;
    addLocatedBlocks(file, located.blocks, lastBlock);
  }

  private async locateOpenedFile(
    file: Pick<HdfsOpenedFile, 'path' | 'fileId'>, start: bigint, length: bigint, options: HdfsReadRangeOptions,
  ): Promise<HdfsLocatedBlocks> {
    const paths = [file.path];
    if (file.fileId !== 0n && !isRawHdfsPath(file.path) && !isSnapshotHdfsPath(file.path)) {
      const inode = this.#resolvePath(`/.reserved/.inodes/${file.fileId}`);
      if (!inode.equals(file.path)) paths.push(inode);
    }
    for (const path of paths) {
      try {
        // The status comes second, so that a file which was replaced before its blocks were listed is noticed.
        const located = await this.getBlockLocations(path, start, this.getLocationWindow(length), options.rpcCall);
        const status = await this.getFileInfo(path, options.rpcCall);
        if (status?.getFileId() !== file.fileId) continue;
        if (located === undefined) throw new IOException(`NameNode returned no block locations for ${path}`);
        file.path = path;
        return located;
      } catch (error) {
        if (!(error instanceof RemoteRpcException) || !error.remoteClassName.endsWith('.FileNotFoundException')) throw error;
      }
    }
    throw new IOException(`HDFS file ${paths[0]} was replaced or deleted while it was being read`);
  }

  private async getOpenedFileBlock(
    file: HdfsOpenedFile, position: bigint, length: bigint, options: HdfsReadRangeOptions,
  ): Promise<HdfsLocatedBlock> {
    let block = findLocatedBlock(file, position);
    if (block === undefined) {
      await this.refreshOpenedFile(file, position, length, options);
      block = findLocatedBlock(file, position);
    }
    if (block === undefined) {
      const gap = (file.blocks.at(-1)?.fileOffset ?? 0n) > position;
      throw new IOException(`HDFS block map ${gap ? 'has a gap' : 'ended'} at file offset ${position}`);
    }
    return block;
  }

  private async readRangeInternal(
    path: Path | string,
    offset: number | bigint,
    length: number | bigint | undefined,
    options: HdfsReadRangeOptions,
    sourceState: HdfsReadSourceState,
  ): Promise<Buffer> {
    const sourcePath = this.#resolvePath(path);
    const start = toNonNegativeBigInt(offset, 'file offset');
    const requestedLength = length === undefined ? undefined : toNonNegativeBigInt(length, 'read length');
    if (requestedLength === 0n) {
      if (sourceState.file === undefined) await this.getReadableFileStatus(sourcePath, options.rpcCall);
      return Buffer.alloc(0);
    }
    const maximumLocationLength = BigInt(bufferConstants.MAX_LENGTH);
    const locationLength = requestedLength === undefined || requestedLength > maximumLocationLength
      ? maximumLocationLength : requestedLength;
    const reopened = sourceState.file !== undefined;
    const file = await this.openForRead(sourcePath, start, locationLength, options, sourceState);
    const raw = isRawHdfsPath(sourcePath) || sourceState.readEncryptedDataAsIs === true;
    const encryptionInfo = raw ? undefined : file.encryptionInfo;
    if (!raw && file.encrypted && encryptionInfo === undefined) {
      throw new IOException(`HDFS encryption metadata is missing for ${sourcePath}`);
    }
    if (start >= file.length) return Buffer.alloc(0);
    const available = file.length - start;
    const readLength = requestedLength === undefined || requestedLength > available ? available : requestedLength;
    if (readLength > BigInt(bufferConstants.MAX_LENGTH)) {
      throw new RangeError(`HDFS range read exceeds the Node buffer limit: ${readLength}`);
    }
    const { erasureCodingPolicy } = file;
    const end = start + readLength;

    const dataTransferProtection = await this.getDataTransferProtection(options.rpcCall);
    const useDataNodeHostname = options.useDataNodeHostname
      ?? this.#configuration.getBoolean('dfs.client.use.datanode.hostname', false);
    const blockReadOptions = {
      clientName: this.#clientName,
      ...(dataTransferProtection === undefined ? {} : { dataTransferProtection }),
      ...(options.verifyChecksum === undefined ? {} : { verifyChecksum: options.verifyChecksum }),
      ...(options.dataNodeConnectTimeoutMs === undefined ? {} : { connectTimeoutMs: options.dataNodeConnectTimeoutMs }),
      socketTimeoutMs: options.dataNodeSocketTimeoutMs ?? this.#configuration.getInt('dfs.client.socket-timeout', 60_000),
      ...(options.maximumPacketSize === undefined ? {} : { maximumPacketSize: options.maximumPacketSize }),
    };
    const reportedCorruption = new Set<string>();
    const reportCorruption: HdfsCorruptionReporter = async (badBlocks) => {
      const fresh = badBlocks.filter((block) => !reportedCorruption.has(`${getReadBlockKey(block)}:${block.locations[0]?.datanodeUuid}`));
      if (fresh.length === 0) return;
      try {
        await this.reportBadBlocks(fresh, options.rpcCall);
        for (const block of fresh) reportedCorruption.add(`${getReadBlockKey(block)}:${block.locations[0]?.datanodeUuid}`);
      } catch {
        // Reporting a failed replica must not prevent a successful read.
      }
    };
    const readBlock = (block: HdfsLocatedBlock, blockOffset: bigint, rangeLength: bigint): Promise<Buffer> => {
      if (block.corrupt) throw new IOException(`NameNode marked block ${block.blockId} as corrupt`);
      return erasureCodingPolicy === undefined
        ? readContiguousBlockRange(
          block, blockOffset, rangeLength, blockReadOptions, useDataNodeHostname, sourceState, reportCorruption,
        )
        : readStripedBlockGroupRange(
          block, erasureCodingPolicy, blockOffset, rangeLength, blockReadOptions, useDataNodeHostname,
          sourceState, reportCorruption,
        );
    };
    const output: Buffer[] = [];
    let position = start;
    while (position < end) {
      const known = findLocatedBlock(file, position);
      const block = known ?? (await this.getOpenedFileBlock(file, position, end - position, options));
      const blockOffset = position - block.fileOffset;
      const rangeLength = minBigInt(block.numBytes - blockOffset, end - position);
      try {
        output.push(await readBlock(block, blockOffset, rangeLength));
      } catch (error) {
        // Remembered locations and block tokens go stale; ones that this read just fetched do not.
        if (known === undefined || !reopened) throw error;
        await this.refreshOpenedFile(file, position, end - position, options);
        const current = findLocatedBlock(file, position);
        if (current === undefined || current.numBytes < blockOffset + rangeLength) throw error;
        output.push(await readBlock(current, blockOffset, rangeLength));
      }
      position += rangeLength;
    }
    const bytes = output.length === 1 ? output[0]! : Buffer.concat(output, Number(readLength));
    if (encryptionInfo === undefined) return bytes;
    if (sourceState.decryption === undefined) {
      const decryption = { info: encryptionInfo, key: this.getDataEncryptionKey(encryptionInfo, options.rpcCall) };
      sourceState.decryption = decryption;
      // A KMS failure can be temporary, so the next read has to ask again.
      decryption.key.catch(() => { if (sourceState.decryption === decryption) delete sourceState.decryption; });
    }
    return transformHdfsCtrRange(bytes, start, encryptionInfo, await sourceState.decryption.key);
  }

  private async getDataEncryptionKey(info: HdfsFileEncryptionInfo, options: RpcCallOptions = {}): Promise<Buffer> {
    this.#keyProviderUri ??= this.discoverKeyProviderUri(options).catch((error: unknown) => {
      this.#keyProviderUri = undefined;
      throw error;
    });
    return decryptHdfsDataEncryptionKey(info, await this.#keyProviderUri, this.#configuration, this.#effectiveUser);
  }

  private async discoverKeyProviderUri(options: RpcCallOptions): Promise<string> {
    const configured = this.#configuration.getTrimmed('hadoop.security.key.provider.path');
    if (!this.#configuration.getBoolean('dfs.client.ignore.namenode.default.kms.uri', false)) {
      const advertised = (await this.getServerDefaults(options)).keyProviderUri?.trim();
      if (advertised !== undefined && advertised.length > 0) return advertised;
    }
    if (configured === undefined || configured.length === 0) {
      throw new IOException('Encrypted HDFS files require a configured or advertised KMS URI');
    }
    return configured;
  }

  private async createFileCipher(
    path: Path, offset: bigint, options: RpcCallOptions, suppliedInfo?: HdfsFileEncryptionInfo,
  ): Promise<ReturnType<typeof createCipheriv>> {
    const info = suppliedInfo ?? (await this.getBlockLocations(path, 0n, 0n, options))?.fileEncryptionInfo;
    if (info === undefined) throw new IOException(`NameNode returned no encryption metadata for ${path}`);
    const key = await this.getDataEncryptionKey(info, options);
    try {
      return createHdfsCtrCipher(info, key, offset);
    } finally {
      key.fill(0);
    }
  }

  private async seekToNewSourceInternal(
    path: Path,
    position: number | bigint,
    sourceState: HdfsReadSourceState,
  ): Promise<boolean> {
    const target = toNonNegativeBigInt(position, 'file position');
    const file = await this.openForRead(path, target, 1n, {}, sourceState);
    if (target >= file.length) {
      throw new IOException(`Cannot seek to a new source at or beyond end of file: ${target}`);
    }
    const block = await this.getOpenedFileBlock(file, target, 1n, {});

    let selectedBlock: HdfsLocatedBlock | undefined = block;
    if (file.erasureCodingPolicy !== undefined) {
      const shardIndex = mapHdfsStripedLogicalOffset(file.erasureCodingPolicy, target - block.fileOffset).dataShardIndex;
      selectedBlock = expandHdfsStripedBlockGroup(block, file.erasureCodingPolicy)[shardIndex];
    }
    if (selectedBlock === undefined) return false;
    return selectNewReadSource(selectedBlock, sourceState);
  }

  async getListing(
    path: Path | string,
    startAfter: Uint8Array = Buffer.alloc(0),
    needLocation = false,
    options: RpcCallOptions = {},
  ): Promise<HdfsDirectoryListing | undefined> {
    const sourcePath = this.#resolvePath(path);
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeBytes(2, startAfter)
      .writeBool(3, needLocation)
      .toBuffer();
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('getListing'),
      request,
      options,
    );
    return decodeGetListingResponse(response.payload, sourcePath, needLocation);
  }

  async getBatchedListing(
    paths: readonly (Path | string)[],
    startAfter: Uint8Array = Buffer.alloc(0),
    needLocation = false,
    options: RpcCallOptions = {},
  ): Promise<HdfsBatchedListing> {
    const sourcePaths = paths.map((path) => this.#resolvePath(path));
    const request = new ProtobufWriter();
    for (const path of sourcePaths) request.writeString(1, path.toString());
    request.writeBytes(2, startAfter).writeBool(3, needLocation);
    const response = await this.#rpc.callProtobuf(createMethodHeader('getBatchedListing'), request.toBuffer(), options);
    return decodeBatchedListingResponse(response.payload, sourcePaths, needLocation);
  }

  async *listBatchedStatus(
    paths: readonly (Path | string)[], needLocation = false, options: RpcCallOptions = {},
  ): AsyncGenerator<HdfsBatchedListingEntry> {
    const sourcePaths = paths.map((path) => this.#resolvePath(path));
    let startAfter: Uint8Array = Buffer.alloc(0);
    while (true) {
      const page = await this.getBatchedListing(sourcePaths, startAfter, needLocation, options);
      for (const listing of page.listings) yield listing;
      if (!page.hasMore) return;
      if (page.startAfter.length === 0 || page.startAfter.equals(Buffer.from(startAfter))) {
        throw new IOException('HDFS batched listing did not advance its pagination cursor');
      }
      startAfter = page.startAfter;
    }
  }

  async *listLocatedStatus(path: Path | string, options: RpcCallOptions = {}): AsyncGenerator<HdfsLocatedFileStatus> {
    const sourcePath = this.#resolvePath(path);
    let startAfter: Uint8Array = Buffer.alloc(0);
    while (true) {
      const listing = await this.getListing(sourcePath, startAfter, true, options);
      if (listing === undefined) throw new IOException(`HDFS path does not exist: ${sourcePath}`);
      for (const status of listing.locatedListing ?? []) yield status;
      if (listing.remainingEntries === 0) return;
      if (listing.lastName.byteLength === 0 || Buffer.from(listing.lastName).equals(Buffer.from(startAfter))) {
        throw new IOException('HDFS located listing did not advance its pagination cursor');
      }
      startAfter = listing.lastName;
    }
  }

  async listStatus(path: Path | string, options: RpcCallOptions = {}): Promise<FileStatus[] | undefined> {
    const sourcePath = this.#resolvePath(path);
    const statuses: FileStatus[] = [];
    let startAfter: Uint8Array = Buffer.alloc(0);
    while (true) {
      const listing = await this.getListing(sourcePath, startAfter, false, options);
      if (listing === undefined) return statuses.length === 0 ? undefined : statuses;
      if (listing.partialListing.length === 0 && listing.remainingEntries > 0) {
        throw new IOException('HDFS directory listing has remaining entries but returned an empty page');
      }
      statuses.push(...listing.partialListing);
      if (listing.remainingEntries === 0) return statuses;
      if (listing.lastName.byteLength === 0 || Buffer.from(listing.lastName).equals(Buffer.from(startAfter))) {
        throw new IOException('HDFS directory listing did not advance its pagination cursor');
      }
      startAfter = listing.lastName;
    }
  }

  async allowSnapshot(path: Path | string, options: RpcCallOptions = {}): Promise<void> {
    const snapshotRoot = this.#resolvePath(path);
    await this.#rpc.callProtobuf(
      createMethodHeader('allowSnapshot'),
      new ProtobufWriter().writeString(1, snapshotRoot.toString()).toBuffer(),
      options,
    );
  }

  async disallowSnapshot(path: Path | string, options: RpcCallOptions = {}): Promise<void> {
    const snapshotRoot = this.#resolvePath(path);
    await this.#rpc.callProtobuf(
      createMethodHeader('disallowSnapshot'),
      new ProtobufWriter().writeString(1, snapshotRoot.toString()).toBuffer(),
      options,
    );
  }

  async createSnapshot(
    path: Path | string,
    snapshotName?: string,
    options: RpcCallOptions = {},
  ): Promise<Path> {
    const snapshotRoot = this.#resolvePath(path);
    const request = new ProtobufWriter().writeString(1, snapshotRoot.toString());
    if (snapshotName !== undefined) request.writeString(2, snapshotName);
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('createSnapshot'),
      request.toBuffer(),
      options,
    );
    const reader = new ProtobufReader(response.payload);
    let snapshotPath: string | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) snapshotPath = reader.readString(field);
      else reader.skipField(field);
    }
    if (snapshotPath === undefined) throw new IOException('CreateSnapshotResponseProto is missing snapshotPath');
    return new Path(snapshotPath);
  }

  async renameSnapshot(
    path: Path | string,
    oldName: string,
    newName: string,
    options: RpcCallOptions = {},
  ): Promise<void> {
    const snapshotRoot = this.#resolvePath(path);
    await this.#rpc.callProtobuf(
      createMethodHeader('renameSnapshot'),
      new ProtobufWriter()
        .writeString(1, snapshotRoot.toString())
        .writeString(2, oldName)
        .writeString(3, newName)
        .toBuffer(),
      options,
    );
  }

  async deleteSnapshot(path: Path | string, snapshotName: string, options: RpcCallOptions = {}): Promise<void> {
    const snapshotRoot = this.#resolvePath(path);
    await this.#rpc.callProtobuf(
      createMethodHeader('deleteSnapshot'),
      new ProtobufWriter().writeString(1, snapshotRoot.toString()).writeString(2, snapshotName).toBuffer(),
      options,
    );
  }

  async getSnapshotListing(path: Path | string, options: RpcCallOptions = {}): Promise<readonly HdfsSnapshotListingEntry[]> {
    const snapshotRoot = this.#resolvePath(path);
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('getSnapshotListing'),
      new ProtobufWriter().writeString(1, snapshotRoot.toString()).toBuffer(),
      options,
    );
    return decodeSnapshotListingResponse(response.payload, snapshotRoot);
  }

  async getSnapshotDiffReport(
    path: Path | string, from: string, to: string, options: RpcCallOptions = {},
  ): Promise<HdfsSnapshotDiffReport> {
    const root = this.#resolvePath(path);
    const withoutListing = async (): Promise<HdfsSnapshotDiffReport> => {
      const request = new ProtobufWriter().writeString(1, root.toString())
        .writeString(2, from).writeString(3, to).toBuffer();
      const response = await this.#rpc.callProtobuf(createMethodHeader('getSnapshotDiffReport'), request, options);
      return decodeSnapshotDiffReportResponse(response.payload);
    };
    return collectSnapshotDiffReport(root.toString(), from, to, withoutListing,
      (cursor) => this.getSnapshotDiffReportListing(root, from, to, cursor, options),
      (error) => error instanceof RemoteRpcException && (error.errorDetail === RpcErrorCodeProto.ERROR_NO_SUCH_METHOD
        || error.remoteClassName.endsWith('RpcNoSuchMethodException')
        || error.remoteClassName.endsWith('UnsupportedOperationException')));
  }

  async getSnapshotDiffReportListing(
    path: Path | string, from: string, to: string,
    cursor: HdfsSnapshotDiffCursor = { startPath: Buffer.alloc(0), index: -1 }, options: RpcCallOptions = {},
  ): Promise<HdfsSnapshotDiffListing> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString())
      .writeString(2, from).writeString(3, to).writeMessage(4, encodeSnapshotDiffCursor(cursor)).toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('getSnapshotDiffReportListing'), request, options);
    return decodeSnapshotDiffListingResponse(response.payload);
  }

  async getSnapshottableDirectoryListing(
    options: RpcCallOptions = {},
  ): Promise<readonly HdfsSnapshottableDirectoryListingEntry[]> {
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('getSnapshottableDirListing'),
      Buffer.alloc(0),
      options,
    );
    return decodeSnapshottableDirectoryListingResponse(response.payload);
  }

  mkdirs(
    path: Path | string,
    maskedPermission: FsPermission,
    createParent = true,
    options: RpcCallOptions = {},
  ): Promise<boolean> {
    const sourcePath = this.#resolvePath(path);
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeMessage(2, encodeFsPermission(maskedPermission))
      .writeBool(3, createParent);
    const unmaskedPermission = maskedPermission.getUnmasked();
    if (unmaskedPermission !== undefined) request.writeMessage(4, encodeFsPermission(unmaskedPermission));
    return this.#rpc.callProtobuf(
      createMethodHeader('mkdirs'),
      request.toBuffer(),
      options,
    ).then((response) => decodeMkdirsResponse(response.payload));
  }

  async access(path: Path | string, action: FsAction, options: RpcCallOptions = {}): Promise<void> {
    if (!isFsAction(action)) throw new RangeError(`Invalid HDFS access action: ${action}`);
    const request = new ProtobufWriter()
      .writeString(1, this.#resolvePath(path).toString())
      .writeEnum(2, action)
      .toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('checkAccess'), request, options);
  }

  async setSafeMode(
    action: SafeModeAction,
    checked = false,
    options: RpcCallOptions = {},
  ): Promise<boolean> {
    if (!isSafeModeAction(action)) throw new RangeError(`Invalid HDFS safe mode action: ${action}`);
    const request = new ProtobufWriter()
      .writeEnum(1, action)
      .writeBool(2, checked)
      .toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('setSafeMode'), request, options);
    return decodeRequiredBooleanResponse(response.payload, 'SetSafeModeResponseProto');
  }

  async saveNamespace(
    timeWindow: number | bigint = 0,
    txGap: number | bigint = 0,
    options: RpcCallOptions = {},
  ): Promise<boolean> {
    const request = new ProtobufWriter()
      .writeUInt64(1, toNonNegativeBigInt(timeWindow, 'checkpoint time window'))
      .writeUInt64(2, toNonNegativeBigInt(txGap, 'checkpoint transaction gap'))
      .toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('saveNamespace'), request, options);
    return decodeSaveNamespaceResponse(response.payload);
  }

  async create(path: Path | string, options: HdfsCreateOptions = {}): Promise<FileStatus | undefined> {
    const status = await this.createWithStatus(path, options);
    return status === undefined ? undefined : toFileStatus(status);
  }

  private async createWithStatus(
    path: Path | string, options: HdfsCreateOptions,
  ): Promise<HdfsFileStatusWireValue | undefined> {
    const sourcePath = this.#resolvePath(path);
    const permission = (options.permission ?? FsPermission.getFileDefault())
      .applyUMask(FsPermission.getUMask(this.#configuration));
    const replication = options.replication ?? this.#configuration.getInt('dfs.replication', 3);
    const blockSize = toNonNegativeBigInt(
      options.blockSize ?? this.#configuration.getLongBytes('dfs.blocksize', 128n * 1024n * 1024n),
      'block size',
    );
    if (!Number.isInteger(replication) || replication < 1 || replication > 0x7fff) {
      throw new RangeError(`Invalid HDFS replication factor: ${replication}`);
    }
    if (blockSize === 0n) throw new RangeError('HDFS block size must be greater than zero');

    let createFlag = 0x01;
    if (options.overwrite ?? true) createFlag |= 0x02;
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeMessage(2, encodeFsPermission(permission))
      .writeString(3, this.#clientName)
      .writeUInt32(4, createFlag)
      .writeBool(5, options.createParent ?? true)
      .writeUInt32(6, replication)
      .writeUInt64(7, blockSize)
      .writeEnum(8, 2);
    const unmaskedPermission = permission.getUnmasked();
    if (unmaskedPermission !== undefined) request.writeMessage(9, encodeFsPermission(unmaskedPermission));
    if (options.erasureCodingPolicy !== undefined) request.writeString(10, options.erasureCodingPolicy);
    if (options.storagePolicy !== undefined) request.writeString(11, options.storagePolicy);
    const response = await this.#rpc.callProtobuf(createMethodHeader('create'), request.toBuffer(), options.rpcCall);
    return decodeGetFileInfoWireResponse(response.payload, sourcePath);
  }

  async createOutputStream(
    path: Path | string,
    options: HdfsCreateOutputOptions = {},
  ): Promise<HdfsWritableOutputStream> {
    const sourcePath = this.#resolvePath(path);
    const settings = resolveHdfsWriteOptions(this.#configuration, this.#clientName, options);
    const created = await this.createWithStatus(sourcePath, options);
    const fileStatus = created === undefined
      ? await this.getFileInfo(sourcePath, options.rpcCall) : toFileStatus(created);
    if (fileStatus === undefined) throw new IOException(`NameNode returned no status for the created file ${sourcePath}`);
    let cipher: ReturnType<typeof createCipheriv> | undefined;
    try {
      if (!isRawHdfsPath(sourcePath) && fileStatus.isEncrypted()) {
        cipher = await this.createFileCipher(sourcePath, 0n, options.rpcCall ?? {}, created?.fileEncryptionInfo);
      }
      const output = await this.createOutputStreamForStatus(sourcePath, fileStatus, options, settings);
      return cipher === undefined ? output : new HdfsEncryptedOutputStream(output, cipher);
    } catch (error) {
      cipher?.final();
      try {
        if (!await this.complete(sourcePath, { fileId: fileStatus.getFileId() }, options.rpcCall)) {
          throw new IOException('NameNode did not release the empty file');
        }
      } catch (cleanupError) {
        throw new IOException('HDFS create initialization failed and the empty file could not be closed', {
          cause: new AggregateError([error, cleanupError]),
        });
      }
      throw error;
    }
  }

  async appendOutputStream(
    path: Path | string,
    options: HdfsAppendOutputOptions = {},
  ): Promise<HdfsWritableOutputStream> {
    const sourcePath = this.#resolvePath(path);
    const settings = resolveHdfsWriteOptions(this.#configuration, this.#clientName, options);
    const rpcOptions = options.rpcCall ?? {};
    const currentStatus = await this.getFileInfo(sourcePath, rpcOptions);
    if (currentStatus === undefined) throw new IOException(`HDFS path does not exist: ${sourcePath}`);
    if (currentStatus.isDirectory()) throw new IOException(`HDFS path is a directory: ${sourcePath}`);
    const newBlock = options.newBlock ?? currentStatus.isErasureCoded();
    if (currentStatus.isErasureCoded() && !newBlock) {
      throw new IOException(`HDFS append to an erasure-coded file requires a new block group: ${sourcePath}`);
    }
    const result = await this.append(sourcePath, { rpcCall: rpcOptions, newBlock });
    let fileStatus = result.fileStatus;
    let cipher: ReturnType<typeof createCipheriv> | undefined;
    try {
      fileStatus ??= await this.getFileInfo(sourcePath, rpcOptions);
      if (fileStatus === undefined || fileStatus.isDirectory()) {
        throw new IOException(`NameNode returned no regular file status for ${sourcePath}`);
      }
      if (fileStatus.isErasureCoded() && !newBlock) {
        throw new IOException(`HDFS append to an erasure-coded file requires a new block group: ${sourcePath}`);
      }
      if (!isRawHdfsPath(sourcePath) && (fileStatus.isEncrypted() || result.fileEncryptionInfo !== undefined)) {
        cipher = await this.createFileCipher(sourcePath, fileStatus.getLen(), rpcOptions, result.fileEncryptionInfo);
      }
      let previousBlock = result.lastBlock;
      if (previousBlock === undefined && fileStatus.getLen() > 0n) {
        const locatedBlocks = await this.getBlockLocations(sourcePath, fileStatus.getLen() - 1n, 1n, rpcOptions);
        previousBlock = locatedBlocks?.lastBlock ?? locatedBlocks?.blocks.at(-1);
        if (previousBlock === undefined) throw new IOException(`NameNode returned no last block for ${sourcePath}`);
      }
      const output = await this.createOutputStreamForStatus(
        sourcePath, fileStatus, options, settings, fileStatus.getLen(), previousBlock,
        !newBlock && result.lastBlock !== undefined
          && result.lastBlock.numBytes < fileStatus.getBlockSize() ? result.lastBlock : undefined,
      );
      return cipher === undefined ? output : new HdfsEncryptedOutputStream(output, cipher);
    } catch (error) {
      cipher?.final();
      try {
        const completed = await this.complete(sourcePath, {
          fileId: fileStatus?.getFileId() ?? 0n,
          ...(result.lastBlock === undefined ? {} : { lastBlock: result.lastBlock }),
        }, rpcOptions);
        if (!completed) throw new IOException('NameNode did not release the appended file');
      } catch (cleanupError) {
        throw new IOException('HDFS append initialization failed and the file could not be closed', {
          cause: new AggregateError([error, cleanupError]),
        });
      }
      throw error;
    }
  }

  async append(path: Path | string, options: HdfsAppendOptions = {}): Promise<HdfsAppendResult> {
    const sourcePath = this.#resolvePath(path);
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeString(2, this.#clientName)
      .writeUInt32(3, 0x04 | (options.newBlock === true ? 0x20 : 0))
      .toBuffer();
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('append'),
      request,
      options.rpcCall,
    );
    const reader = new ProtobufReader(response.payload);
    let lastBlock: HdfsLocatedBlock | undefined;
    let fileStatus: FileStatus | undefined;
    let fileEncryptionInfo: HdfsFileEncryptionInfo | undefined;
    let field: ReturnType<ProtobufReader['nextField']>;
    while ((field = reader.nextField()) !== null) {
      if (field.fieldNumber === 1) lastBlock = decodeLocatedBlock(reader.readBytes(field));
      else if (field.fieldNumber === 2) {
        const status = decodeHdfsFileStatus(reader.readMessage(field), sourcePath, false);
        fileStatus = toFileStatus(status);
        fileEncryptionInfo = status.fileEncryptionInfo;
      } else reader.skipField(field);
    }
    return {
      ...(lastBlock === undefined ? {} : { lastBlock }),
      ...(fileStatus === undefined ? {} : { fileStatus }),
      ...(fileEncryptionInfo === undefined ? {} : { fileEncryptionInfo }),
    };
  }

  async getAdditionalDatanode(
    path: Path | string,
    block: HdfsLocatedBlock,
    options: HdfsAdditionalDatanodeOptions = {},
    rpcOptions: RpcCallOptions = {},
  ): Promise<HdfsLocatedBlock> {
    const nodes = options.existingNodes ?? block.locations;
    const storageIds = options.existingStorageIds ?? nodes.map((node) => {
      const index = block.locations.findIndex((location) => location.datanodeUuid === node.datanodeUuid);
      const storageId = block.storageIds[index];
      if (storageId === undefined) throw new IOException(`HDFS pipeline storage is missing for ${node.datanodeUuid}`);
      return storageId;
    });
    const count = options.numAdditionalNodes ?? 1;
    if (!Number.isSafeInteger(count) || count < 0 || count > 0x7fffffff || storageIds.length !== nodes.length
      || new Set(nodes.map((node) => node.datanodeUuid)).size !== nodes.length) {
      throw new RangeError('Invalid HDFS additional DataNode request');
    }
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString())
      .writeMessage(2, encodeExtendedBlock(block));
    for (const node of nodes) request.writeMessage(3, encodeDatanodeInfo(node));
    for (const node of options.excludedNodes ?? []) request.writeMessage(4, encodeDatanodeInfo(node));
    request.writeUInt32(5, count).writeString(6, this.#clientName);
    for (const storageId of storageIds) request.writeString(7, storageId);
    request.writeUInt64(8, toNonNegativeBigInt(options.fileId ?? 0n, 'file ID'));
    const response = await this.#rpc.callProtobuf(createMethodHeader('getAdditionalDatanode'), request.toBuffer(), rpcOptions);
    const reader = new ProtobufReader(response.payload);
    let result: HdfsLocatedBlock | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) result = decodeLocatedBlock(reader.readBytes(field));
      else reader.skipField(field);
    }
    if (result === undefined || result.blockPoolId !== block.blockPoolId || result.blockId !== block.blockId) {
      throw new IOException('NameNode returned an invalid HDFS pipeline block');
    }
    return result;
  }

  async updateBlockForPipeline(block: HdfsLocatedBlock, rpcOptions: RpcCallOptions = {}): Promise<HdfsLocatedBlock> {
    const request = new ProtobufWriter()
      .writeMessage(1, encodeExtendedBlock(block))
      .writeString(2, this.#clientName)
      .toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('updateBlockForPipeline'), request, rpcOptions);
    const reader = new ProtobufReader(response.payload);
    let updated: HdfsLocatedBlock | undefined;
    let field: ReturnType<ProtobufReader['nextField']>;
    while ((field = reader.nextField()) !== null) {
      if (field.fieldNumber === 1) updated = decodeLocatedBlock(reader.readBytes(field));
      else reader.skipField(field);
    }
    if (updated === undefined || updated.blockId !== block.blockId || updated.blockPoolId !== block.blockPoolId
      || updated.generationStamp <= block.generationStamp) {
      throw new IOException('NameNode returned an invalid HDFS pipeline block');
    }
    return updated;
  }

  async updatePipeline(
    oldBlock: HdfsLocatedBlock,
    newBlock: HdfsLocatedBlock,
    rpcOptions: RpcCallOptions = {},
  ): Promise<void> {
    const request = new ProtobufWriter()
      .writeString(1, this.#clientName)
      .writeMessage(2, encodeExtendedBlock(oldBlock))
      .writeMessage(3, encodeExtendedBlock(newBlock));
    for (const node of newBlock.locations) request.writeMessage(4, encodeDatanodeId(node));
    for (const storageId of newBlock.storageIds) request.writeString(5, storageId);
    await this.#rpc.callProtobuf(createMethodHeader('updatePipeline'), request.toBuffer(), rpcOptions);
  }

  private async createOutputStreamForStatus(
    sourcePath: Path,
    fileStatus: FileStatus | undefined,
    options: HdfsCreateOutputOptions,
    settings: ResolvedHdfsWriteOptions,
    initialPosition = 0n,
    previousBlock?: HdfsLocatedBlock,
    appendBlock?: HdfsLocatedBlock,
  ): Promise<HdfsOutputStream | HdfsStripedOutputStream> {
    const fileId = fileStatus?.getFileId() ?? 0n;
    const blockSize = fileStatus !== undefined && fileStatus.getBlockSize() > 0n
      ? fileStatus.getBlockSize()
      : settings.configuredBlockSize;
    const erasureCoded = fileStatus?.isErasureCoded() === true
      || (options.erasureCodingPolicy !== undefined && !isHdfsReplicationPolicyName(options.erasureCodingPolicy));
    const policy = erasureCoded || fileStatus === undefined
      ? await this.getErasureCodingPolicy(sourcePath, options.rpcCall)
      : undefined;
    if (erasureCoded && policy === undefined) {
      throw new IOException(`HDFS erasure coding policy is unavailable for ${sourcePath}`);
    }
    const dataTransferProtection = await this.getDataTransferProtection(options.rpcCall);
    const releaseLeaseRenewal = this.#beginLeaseRenewal();
    const streamOptions = {
      fileId,
      blockSize,
      initialPosition,
      ...(previousBlock === undefined ? {} : { previousBlock }),
      ...(appendBlock === undefined ? {} : { appendBlock }),
      blockWriter: {
        ...settings.blockWriter,
        ...(dataTransferProtection === undefined ? {} : { dataTransferProtection }),
      },
      addBlock: (previousBlock?: HdfsLocatedBlock, excludedNodes: readonly HdfsDataNodeInfo[] = []) => this.addNextBlock(sourcePath, {
        fileId,
        ...(previousBlock === undefined ? {} : { previousBlock }),
        excludedNodes,
      }, settings, options.rpcCall),
      blockWriteRetries: settings.blockWriteRetries,
      fsync: (lastBlockLength: bigint) => this.fsync(sourcePath, { fileId, lastBlockLength }, options.rpcCall),
      updateBlockForPipeline: (block: HdfsLocatedBlock) => this.updateBlockForPipeline(block, options.rpcCall),
      updatePipeline: (oldBlock: HdfsLocatedBlock, newBlock: HdfsLocatedBlock) => this.updatePipeline(oldBlock, newBlock, options.rpcCall),
      releaseLease: releaseLeaseRenewal,
      complete: async (lastBlock?: HdfsLocatedBlock) => {
        const completed = await this.complete(sourcePath, {
          fileId,
          ...(lastBlock === undefined ? {} : { lastBlock }),
        }, options.rpcCall);
        if (completed) releaseLeaseRenewal();
        return completed;
      },
      abandonBlock: (block: HdfsLocatedBlock) => this.abandonBlock(sourcePath, block, { fileId }, options.rpcCall),
      completeRetries: settings.completeRetries,
      completeRetryDelayMs: settings.completeRetryDelayMs,
      completeRetryMaxDelayMs: settings.completeRetryMaxDelayMs,
    };
    return policy === undefined
      ? new HdfsOutputStream(streamOptions)
      : new HdfsStripedOutputStream({ ...streamOptions, policy });
  }

  async addBlock(
    path: Path | string,
    options: HdfsAddBlockOptions = {},
    rpcOptions: RpcCallOptions = {},
  ): Promise<HdfsLocatedBlock> {
    const sourcePath = this.#resolvePath(path);
    const fileId = toNonNegativeBigInt(options.fileId ?? 0n, 'file ID');
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeString(2, this.#clientName);
    if (options.previousBlock !== undefined) {
      request.writeMessage(3, encodeExtendedBlock(options.previousBlock));
    }
    for (const node of options.excludedNodes ?? []) request.writeMessage(4, encodeDatanodeInfo(node));
    request.writeUInt64(5, fileId);
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('addBlock'),
      request.toBuffer(),
      rpcOptions,
    );
    const reader = new ProtobufReader(response.payload);
    let block: HdfsLocatedBlock | undefined;
    let field: ReturnType<ProtobufReader['nextField']>;
    while ((field = reader.nextField()) !== null) {
      if (field.fieldNumber === 1) block = decodeLocatedBlock(reader.readBytes(field));
      else reader.skipField(field);
    }
    if (block === undefined) throw new IOException('AddBlockResponseProto is missing required field block');
    return block;
  }

  /** Adds a block, and tries again while the DataNodes still have to report that they stored the one before it. */
  private async addNextBlock(
    path: Path, options: HdfsAddBlockOptions, settings: ResolvedHdfsWriteOptions, rpcOptions: RpcCallOptions = {},
  ): Promise<HdfsLocatedBlock> {
    let delay = settings.completeRetryDelayMs;
    for (let retries = settings.completeRetries; ; retries -= 1) {
      try {
        return await this.addBlock(path, options, rpcOptions);
      } catch (error) {
        if (retries === 0 || !(error instanceof RemoteRpcException)
          || !error.remoteClassName.endsWith('.NotReplicatedYetException')) throw error;
      }
      await sleep(delay);
      delay = Math.min(delay * 2, settings.completeRetryMaxDelayMs);
    }
  }

  async abandonBlock(
    path: Path | string,
    block: HdfsLocatedBlock,
    options: HdfsAbandonBlockOptions = {},
    rpcOptions: RpcCallOptions = {},
  ): Promise<void> {
    const sourcePath = this.#resolvePath(path);
    const fileId = toNonNegativeBigInt(options.fileId ?? 0n, 'file ID');
    const request = new ProtobufWriter()
      .writeMessage(1, encodeExtendedBlock(block))
      .writeString(2, sourcePath.toString())
      .writeString(3, this.#clientName)
      .writeUInt64(4, fileId)
      .toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('abandonBlock'), request, rpcOptions);
  }

  async fsync(
    path: Path | string,
    options: HdfsFsyncOptions = {},
    rpcOptions: RpcCallOptions = {},
  ): Promise<void> {
    const sourcePath = this.#resolvePath(path);
    const fileId = toNonNegativeBigInt(options.fileId ?? 0n, 'file ID');
    const lastBlockLength = options.lastBlockLength ?? -1n;
    if (lastBlockLength < -1) throw new RangeError(`Invalid synchronized block length: ${lastBlockLength}`);
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeString(2, this.#clientName)
      .writeSInt64(3, lastBlockLength)
      .writeUInt64(4, fileId)
      .toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('fsync'), request, rpcOptions);
  }

  async complete(
    path: Path | string,
    options: HdfsCompleteOptions = {},
    rpcOptions: RpcCallOptions = {},
  ): Promise<boolean> {
    const sourcePath = this.#resolvePath(path);
    const fileId = toNonNegativeBigInt(options.fileId ?? 0n, 'file ID');
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeString(2, this.#clientName);
    if (options.lastBlock !== undefined) {
      request.writeMessage(3, encodeExtendedBlock(options.lastBlock));
    }
    request.writeUInt64(4, fileId);
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('complete'),
      request.toBuffer(),
      rpcOptions,
    );
    return decodeRequiredBooleanResponse(response.payload, 'CompleteResponseProto');
  }

  delete(path: Path | string, recursive: boolean, options: RpcCallOptions = {}): Promise<boolean> {
    const sourcePath = this.#resolvePath(path);
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeBool(2, recursive)
      .toBuffer();
    return this.#rpc.callProtobuf(
      createMethodHeader('delete'),
      request,
      options,
    ).then((response) => decodeRequiredBooleanResponse(response.payload, 'DeleteResponseProto'));
  }

  rename(source: Path | string, destination: Path | string, options: RpcCallOptions = {}): Promise<boolean> {
    const sourcePath = this.#resolvePath(source);
    const destinationPath = this.#resolvePath(destination);
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeString(2, destinationPath.toString())
      .toBuffer();
    return this.#rpc.callProtobuf(
      createMethodHeader('rename'),
      request,
      options,
    ).then((response) => decodeRequiredBooleanResponse(response.payload, 'RenameResponseProto'));
  }

  async rename2(
    source: Path | string,
    destination: Path | string,
    overwriteDestination = false,
    moveToTrash = false,
    options: RpcCallOptions = {},
  ): Promise<void> {
    const request = new ProtobufWriter()
      .writeString(1, this.#resolvePath(source).toString())
      .writeString(2, this.#resolvePath(destination).toString())
      .writeBool(3, overwriteDestination)
      .writeBool(4, moveToTrash)
      .toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('rename2'), request, options);
  }

  async concat(target: Path | string, sources: readonly (Path | string)[], options: RpcCallOptions = {}): Promise<void> {
    if (sources.length === 0 || sources.length > 1_048_576) {
      throw new RangeError(`Invalid HDFS concat source count: ${sources.length}`);
    }
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(target).toString());
    for (const source of sources) request.writeString(2, this.#resolvePath(source).toString());
    await this.#rpc.callProtobuf(createMethodHeader('concat'), request.toBuffer(), options);
  }

  async truncate(path: Path | string, newLength: number | bigint, options: RpcCallOptions = {}): Promise<boolean> {
    const length = toNonNegativeBigInt(newLength, 'HDFS truncate length');
    const request = new ProtobufWriter()
      .writeString(1, this.#resolvePath(path).toString())
      .writeUInt64(2, length)
      .writeString(3, this.#clientName)
      .toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('truncate'), request, options);
    return decodeRequiredBooleanResponse(response.payload, 'TruncateResponseProto');
  }

  async setPermission(path: Path | string, permission: FsPermission, options: RpcCallOptions = {}): Promise<void> {
    const sourcePath = this.#resolvePath(path);
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeMessage(2, encodeFsPermission(permission))
      .toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('setPermission'), request, options);
  }

  async modifyAclEntries(path: Path | string, aclSpec: readonly AclEntry[], options: RpcCallOptions = {}): Promise<void> {
    await this.#callAclSpec('modifyAclEntries', path, aclSpec, options);
  }

  async removeAclEntries(path: Path | string, aclSpec: readonly AclEntry[], options: RpcCallOptions = {}): Promise<void> {
    await this.#callAclSpec('removeAclEntries', path, aclSpec, options);
  }

  async removeDefaultAcl(path: Path | string, options: RpcCallOptions = {}): Promise<void> {
    await this.#callAclPath('removeDefaultAcl', path, options);
  }

  async removeAcl(path: Path | string, options: RpcCallOptions = {}): Promise<void> {
    await this.#callAclPath('removeAcl', path, options);
  }

  async setAcl(path: Path | string, aclSpec: readonly AclEntry[], options: RpcCallOptions = {}): Promise<void> {
    await this.#callAclSpec('setAcl', path, aclSpec, options);
  }

  async addCacheDirective(info: HdfsCacheDirectiveInfo, force = false, options: RpcCallOptions = {}): Promise<bigint> {
    const request = encodeHdfsCacheDirectiveRequest(this.#resolveCacheDirective(info), force);
    const response = await this.#rpc.callProtobuf(createMethodHeader('addCacheDirective'), request, options);
    return decodeRequiredLongResponse(response.payload, 'AddCacheDirectiveResponseProto', true);
  }

  async modifyCacheDirective(info: HdfsCacheDirectiveInfo, force = false, options: RpcCallOptions = {}): Promise<void> {
    const request = encodeHdfsCacheDirectiveRequest(this.#resolveCacheDirective(info), force);
    await this.#rpc.callProtobuf(createMethodHeader('modifyCacheDirective'), request, options);
  }

  async removeCacheDirective(id: bigint, options: RpcCallOptions = {}): Promise<void> {
    const request = new ProtobufWriter().writeInt64(1, id).toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('removeCacheDirective'), request, options);
  }

  async listCacheDirectives(
    filter: HdfsCacheDirectiveInfo = {}, previous = 0n, options: RpcCallOptions = {},
  ): Promise<HdfsCachePage<HdfsCacheDirectiveEntry>> {
    const request = encodeHdfsCacheDirectiveListRequest(previous, this.#resolveCacheDirective(filter));
    const response = await this.#rpc.callProtobuf(createMethodHeader('listCacheDirectives'), request, options);
    return decodeHdfsCacheDirectivePage(response.payload);
  }

  async addCachePool(info: HdfsCachePoolInfo, options: RpcCallOptions = {}): Promise<void> {
    await this.#rpc.callProtobuf(createMethodHeader('addCachePool'), encodeHdfsCachePoolRequest(info), options);
  }

  async modifyCachePool(info: HdfsCachePoolInfo, options: RpcCallOptions = {}): Promise<void> {
    await this.#rpc.callProtobuf(createMethodHeader('modifyCachePool'), encodeHdfsCachePoolRequest(info), options);
  }

  async removeCachePool(poolName: string, options: RpcCallOptions = {}): Promise<void> {
    const request = new ProtobufWriter().writeString(1, poolName).toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('removeCachePool'), request, options);
  }

  async listCachePools(previous = '', options: RpcCallOptions = {}): Promise<HdfsCachePage<HdfsCachePoolEntry>> {
    const request = new ProtobufWriter().writeString(1, previous).toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('listCachePools'), request, options);
    return decodeHdfsCachePoolPage(response.payload);
  }

  #resolveCacheDirective(info: HdfsCacheDirectiveInfo): HdfsCacheDirectiveInfo {
    return info.path === undefined ? info : { ...info, path: this.#resolvePath(info.path).toString() };
  }

  async getAclStatus(path: Path | string, options: RpcCallOptions = {}): Promise<AclStatus> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString()).toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('getAclStatus'), request, options);
    const reader = new ProtobufReader(response.payload);
    let status: AclStatus | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) status = decodeAclStatusProto(reader.readBytes(field));
      else reader.skipField(field);
    }
    if (status === undefined) throw new IOException('GetAclStatusResponseProto is missing result');
    return status;
  }

  async setXAttr(
    path: Path | string,
    xAttr: XAttr,
    flags: readonly XAttrSetFlag[] = defaultXAttrSetFlags,
    options: RpcCallOptions = {},
  ): Promise<void> {
    const request = new ProtobufWriter()
      .writeString(1, this.#resolvePath(path).toString())
      .writeMessage(2, encodeXAttrProto(xAttr));
    const flagMask = validateXAttrSetFlags(flags).reduce((mask, flag) => mask | flag, 0);
    request.writeUInt32(3, flagMask);
    await this.#rpc.callProtobuf(createMethodHeader('setXAttr'), request.toBuffer(), options);
  }

  async getXAttrs(
    path: Path | string,
    names?: readonly XAttrName[],
    options: RpcCallOptions = {},
  ): Promise<readonly XAttr[]> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString());
    for (const name of names ?? []) request.writeMessage(2, encodeXAttrProto(name));
    const response = await this.#rpc.callProtobuf(createMethodHeader('getXAttrs'), request.toBuffer(), options);
    const reader = new ProtobufReader(response.payload);
    const attrs: XAttr[] = [];
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) attrs.push(decodeXAttrProtoReader(reader.readMessage(field)));
      else reader.skipField(field);
    }
    return attrs;
  }

  async listXAttrs(path: Path | string, options: RpcCallOptions = {}): Promise<readonly XAttrName[]> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString()).toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('listXAttrs'), request, options);
    const reader = new ProtobufReader(response.payload);
    const names: XAttrName[] = [];
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) {
        const { namespace, name } = decodeXAttrProtoReader(reader.readMessage(field));
        names.push({ namespace, name });
      } else reader.skipField(field);
    }
    return names;
  }

  async removeXAttr(path: Path | string, xAttr: XAttrName, options: RpcCallOptions = {}): Promise<void> {
    const request = new ProtobufWriter()
      .writeString(1, this.#resolvePath(path).toString())
      .writeMessage(2, encodeXAttrProto(xAttr))
      .toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('removeXAttr'), request, options);
  }

  async #callAclPath(methodName: string, path: Path | string, options: RpcCallOptions): Promise<void> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString()).toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader(methodName), request, options);
  }

  async #callAclSpec(
    methodName: string,
    path: Path | string,
    aclSpec: readonly AclEntry[],
    options: RpcCallOptions,
  ): Promise<void> {
    const request = new ProtobufWriter().writeString(1, this.#resolvePath(path).toString());
    for (const entry of aclSpec) request.writeMessage(2, encodeAclEntryProto(entry));
    await this.#rpc.callProtobuf(createMethodHeader(methodName), request.toBuffer(), options);
  }

  async setReplication(path: Path | string, replication: number, options: RpcCallOptions = {}): Promise<boolean> {
    if (!Number.isInteger(replication) || replication < -0x8000 || replication > 0x7fff) {
      throw new RangeError(`HDFS replication factor must fit in a signed 16-bit value: ${replication}`);
    }
    const request = new ProtobufWriter()
      .writeString(1, this.#resolvePath(path).toString())
      .writeUInt32(2, replication >>> 0)
      .toBuffer();
    const response = await this.#rpc.callProtobuf(createMethodHeader('setReplication'), request, options);
    return decodeRequiredBooleanResponse(response.payload, 'SetReplicationResponseProto');
  }

  async setOwner(
    path: Path | string,
    owner?: string,
    group?: string,
    options: RpcCallOptions = {},
  ): Promise<void> {
    const sourcePath = this.#resolvePath(path);
    const request = new ProtobufWriter().writeString(1, sourcePath.toString());
    if (owner !== undefined) request.writeString(2, owner);
    if (group !== undefined) request.writeString(3, group);
    await this.#rpc.callProtobuf(createMethodHeader('setOwner'), request.toBuffer(), options);
  }

  async setTimes(
    path: Path | string,
    modificationTime: number | bigint,
    accessTime: number | bigint,
    options: RpcCallOptions = {},
  ): Promise<void> {
    const sourcePath = this.#resolvePath(path);
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeInt64(2, modificationTime)
      .writeInt64(3, accessTime)
      .toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('setTimes'), request, options);
  }

  #beginLeaseRenewal(): () => void {
    this.#activeLeaseCount += 1;
    if (this.#leaseRenewalTimer === undefined) {
      const hdfsTimeoutMs = this.#configuration.getInt('dfs.client.socket-timeout', 60_000);
      const intervalMs = Math.max(
        1,
        Math.floor(Math.min(defaultLeaseSoftLimitPeriodMs, Math.max(1, hdfsTimeoutMs)) / 2),
      );
      this.#leaseRenewalTimer = setInterval(() => {
        if (this.#leaseRenewalInFlight) return;
        this.#leaseRenewalInFlight = true;
        void this.renewLease()
          .catch(() => undefined)
          .finally(() => { this.#leaseRenewalInFlight = false; });
      }, intervalMs);
      this.#leaseRenewalTimer.unref();
    }
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.#activeLeaseCount = Math.max(0, this.#activeLeaseCount - 1);
      if (this.#activeLeaseCount === 0 && this.#leaseRenewalTimer !== undefined) {
        clearInterval(this.#leaseRenewalTimer);
        this.#leaseRenewalTimer = undefined;
      }
    };
  }

  #resolvePath(path: Path | string): Path {
    const candidate = toHdfsPath(path);
    return candidate.isAbsolute() ? candidate : new Path(this.#workingDirectory, candidate);
  }
}

function createMethodHeader(methodName: string) {
  return {
    methodName,
    declaringClassProtocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
    clientProtocolVersion: CLIENT_NAMENODE_PROTOCOL_VERSION,
  };
}

function isRawHdfsPath(path: Path): boolean {
  const value = path.toUri().path;
  return value === '/.reserved/raw' || value.startsWith('/.reserved/raw/');
}

function isSnapshotHdfsPath(path: Path): boolean {
  return path.toUri().path.split('/').includes('.snapshot');
}

function addLocatedBlocks(file: HdfsOpenedFile, blocks: readonly HdfsLocatedBlock[], lastBlock?: HdfsLocatedBlock): void {
  const insert = (block: HdfsLocatedBlock): void => {
    const index = blockIndexAtOrBefore(file.blocks, block.fileOffset);
    if (file.blocks[index]?.fileOffset === block.fileOffset) file.blocks[index] = block;
    else file.blocks.splice(index + 1, 0, block);
  };
  for (const block of blocks) insert(block);
  // The DataNode's visible length takes precedence for the open last block.
  if (lastBlock !== undefined) insert(lastBlock);
}

function blockIndexAtOrBefore(blocks: readonly HdfsLocatedBlock[], position: bigint): number {
  let low = 0, high = blocks.length;
  while (low < high) {
    const middle = Math.floor((low + high) / 2);
    if (blocks[middle]!.fileOffset <= position) low = middle + 1;
    else high = middle;
  }
  return low - 1;
}

function findLocatedBlock(file: HdfsOpenedFile, position: bigint): HdfsLocatedBlock | undefined {
  const block = file.blocks[blockIndexAtOrBefore(file.blocks, position)];
  return block !== undefined && position < block.fileOffset + block.numBytes ? block : undefined;
}

function decodeGetFileInfoResponse(data: Uint8Array, path: Path): FileStatus | undefined {
  const status = decodeGetFileInfoWireResponse(data, path);
  return status === undefined ? undefined : toFileStatus(status);
}

function decodeGetFileInfoWireResponse(data: Uint8Array, path: Path): HdfsFileStatusWireValue | undefined {
  const reader = new ProtobufReader(data);
  let status: HdfsFileStatusWireValue | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) status = decodeHdfsFileStatus(reader.readMessage(field), path, false);
    else reader.skipField(field);
  }
  return status;
}

function decodeGetServerDefaultsResponse(data: Uint8Array): HdfsServerDefaults {
  const response = new ProtobufReader(data);
  let defaults: HdfsServerDefaults | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = response.nextField()) !== null) {
    if (field.fieldNumber === 1) defaults = decodeServerDefaults(response.readMessage(field));
    else response.skipField(field);
  }
  if (defaults === undefined) throw new IOException('GetServerDefaultsResponseProto is missing serverDefaults');
  return defaults;
}

function decodeServerDefaults(reader: ProtobufReader): HdfsServerDefaults {
  let blockSize: bigint | undefined;
  let bytesPerChecksum: number | undefined;
  let writePacketSize: number | undefined;
  let replication: number | undefined;
  let fileBufferSize: number | undefined;
  let encryptDataTransfer = false;
  let trashInterval = 0n;
  let checksumType: ChecksumType = ChecksumType.CRC32;
  let keyProviderUri: string | undefined;
  let policyId = 0;
  let snapshotTrashRootEnabled = false;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: blockSize = reader.readUInt64(field); break;
      case 2: bytesPerChecksum = reader.readUInt32(field); break;
      case 3: writePacketSize = reader.readUInt32(field); break;
      case 4: replication = reader.readUInt32(field); break;
      case 5: fileBufferSize = reader.readUInt32(field); break;
      case 6: encryptDataTransfer = reader.readBool(field); break;
      case 7: trashInterval = reader.readUInt64(field); break;
      case 8: checksumType = decodeChecksumTypeProto(reader.readEnum(field)); break;
      case 9: keyProviderUri = reader.readString(field); break;
      case 10: policyId = reader.readUInt32(field); break;
      case 11: snapshotTrashRootEnabled = reader.readBool(field); break;
      default: reader.skipField(field);
    }
  }
  if (blockSize === undefined || bytesPerChecksum === undefined || writePacketSize === undefined
    || replication === undefined || fileBufferSize === undefined) {
    throw new IOException('FsServerDefaultsProto is missing a required field');
  }
  if (blockSize === 0n || bytesPerChecksum === 0 || writePacketSize === 0 || replication === 0 || fileBufferSize === 0) {
    throw new IOException('FsServerDefaultsProto contains a zero-valued required setting');
  }
  return {
    blockSize,
    bytesPerChecksum,
    writePacketSize,
    replication,
    fileBufferSize,
    encryptDataTransfer,
    trashInterval,
    checksumType,
    ...(keyProviderUri === undefined ? {} : { keyProviderUri }),
    policyId,
    snapshotTrashRootEnabled,
  };
}

function decodeChecksumTypeProto(value: number): ChecksumType {
  if (value === ChecksumType.NULL || value === ChecksumType.CRC32 || value === ChecksumType.CRC32C) {
    return value;
  }
  throw new IOException(`FsServerDefaultsProto has unknown checksum type ${value}`);
}

type HdfsCorruptionReporter = (blocks: readonly HdfsLocatedBlock[]) => Promise<void>;

async function readContiguousBlockRange(
  block: HdfsLocatedBlock,
  start: bigint,
  length: bigint,
  options: HdfsBlockReadOptions,
  useDataNodeHostname: boolean,
  sourceState?: HdfsReadSourceState,
  reportCorruption?: HdfsCorruptionReporter,
): Promise<Buffer> {
  const read = await readAnyBlockReplica(block, start, length, options, useDataNodeHostname, sourceState, reportCorruption);
  if (read.bytes !== undefined) return read.bytes;
  throw new IOException(`Could not read block ${block.blockId} from any DataNode replica`, { cause: read.lastError });
}

export async function readStripedBlockGroupRange(
  blockGroup: HdfsLocatedBlock,
  policy: HdfsErasureCodingPolicy,
  start: bigint,
  length: bigint,
  options: HdfsBlockReadOptions,
  useDataNodeHostname: boolean,
  sourceState?: HdfsReadSourceState,
  reportCorruption?: HdfsCorruptionReporter,
): Promise<Buffer> {
  if (start < 0n || length < 0n || start + length > blockGroup.numBytes) {
    throw new RangeError(`HDFS striped read range exceeds block group ${blockGroup.blockId}`);
  }
  const internalBlocks = expandHdfsStripedBlockGroup(blockGroup, policy);
  const cellSize = BigInt(policy.cellSize);
  const end = start + length;
  const output: Buffer[] = [];
  let logicalOffset = start;
  while (logicalOffset < end) {
    const mapping = mapHdfsStripedLogicalOffset(policy, logicalOffset);
    const bytesInCell = cellSize - BigInt(mapping.offsetWithinCell);
    const segmentLength = minBigInt(bytesInCell, end - logicalOffset);
    const dataBlock = internalBlocks[mapping.dataShardIndex];
    let data: Buffer | undefined;
    if (dataBlock !== undefined) {
      data = (await readAnyBlockReplica(
        dataBlock,
        mapping.internalBlockOffset,
        segmentLength,
        options,
        useDataNodeHostname,
        sourceState,
        reportCorruption,
        true,
      )).bytes;
    }
    if (data === undefined) {
      // Each byte is coded on its own, so only the requested part of the other cells is needed.
      const availableShards: (Buffer | undefined)[] = [];
      let availableCount = 0;
      for (let internalBlockIndex = 0; internalBlockIndex < internalBlocks.length; internalBlockIndex += 1) {
        const internalBlockLength = getHdfsStripedInternalBlockLength(
          blockGroup.numBytes,
          policy,
          internalBlockIndex,
        );
        const shardLength = internalBlockLength <= mapping.internalBlockOffset
          ? 0n
          : minBigInt(segmentLength, internalBlockLength - mapping.internalBlockOffset);
        // Decoding uses the first shards that suffice. An empty one stands for a later shard that nobody needs.
        if (shardLength === 0n || availableCount >= policy.schema.dataUnits) {
          availableShards.push(Buffer.alloc(0));
          availableCount += 1;
          continue;
        }
        const internalBlock = internalBlocks[internalBlockIndex];
        if (internalBlock === undefined || internalBlockIndex === mapping.dataShardIndex) {
          availableShards.push(undefined);
          continue;
        }
        const shard = (await readAnyBlockReplica(
          internalBlock,
          mapping.internalBlockOffset,
          shardLength,
          options,
          useDataNodeHostname,
          sourceState,
          reportCorruption,
          true,
        )).bytes;
        availableShards.push(shard);
        if (shard !== undefined) availableCount += 1;
      }
      data = reconstructHdfsErasureCodingShards(policy, availableShards)[mapping.dataShardIndex];
      if (data === undefined || BigInt(data.byteLength) !== segmentLength) {
        throw new IOException(`Could not recover data shard ${mapping.dataShardIndex} in HDFS block group ${blockGroup.blockId}`);
      }
    }
    output.push(data);
    logicalOffset += segmentLength;
  }
  return Buffer.concat(output, Number(length));
}

async function readAnyBlockReplica(
  block: HdfsLocatedBlock,
  start: bigint,
  length: bigint,
  options: HdfsBlockReadOptions,
  useDataNodeHostname: boolean,
  sourceState?: HdfsReadSourceState,
  reportCorruption?: HdfsCorruptionReporter,
  striped = false,
): Promise<{ readonly bytes?: Buffer; readonly lastError?: unknown }> {
  let lastError: unknown;
  const corruptReplicas: HdfsLocatedBlock[] = [];
  const reportFailures = async (): Promise<void> => {
    if (reportCorruption !== undefined && corruptReplicas.length > 0) {
      await reportCorruption(corruptReplicas).catch(() => undefined);
    }
  };
  const key = getReadBlockKey(block);
  const preferredDataNodeUuid = sourceState?.preferredDataNodeByBlock.get(key);
  const locations = preferredDataNodeUuid === undefined
    ? block.locations
    : [
      ...block.locations.filter((location) => location.datanodeUuid === preferredDataNodeUuid),
      ...block.locations.filter((location) => location.datanodeUuid !== preferredDataNodeUuid),
    ];
  for (const datanode of locations) {
    const host = useDataNodeHostname ? datanode.hostName : datanode.ipAddress;
    const replicaIndex = block.locations.indexOf(datanode);
    try {
      const bytes = await readDataNodeBlock(
        getBlockReplicaForRead(block, replicaIndex),
        start,
        length,
        host,
        datanode.xferPort,
        options,
      );
      if (sourceState !== undefined) rememberReadSource(sourceState, key, datanode.datanodeUuid);
      await reportFailures();
      return { bytes };
    } catch (error) {
      lastError = error;
      if (error instanceof ChecksumException) corruptReplicas.push(getBlockReplicaForRead(block, replicaIndex));
    }
  }
  if (striped || block.locations.length === 1 || corruptReplicas.length < block.locations.length) await reportFailures();
  return { lastError };
}

function selectNewReadSource(block: HdfsLocatedBlock, sourceState: HdfsReadSourceState): boolean {
  const key = getReadBlockKey(block);
  const currentDataNodeUuid = sourceState.currentDataNodeUuid;
  const candidate = currentDataNodeUuid === undefined
    ? block.locations[0]
    : block.locations.find((location) => location.datanodeUuid !== currentDataNodeUuid);
  if (candidate === undefined) return false;
  rememberReadSource(sourceState, key, candidate.datanodeUuid);
  return true;
}

function rememberReadSource(sourceState: HdfsReadSourceState, blockKey: string, dataNodeUuid: string): void {
  const previousIndex = sourceState.recentBlockKeys.indexOf(blockKey);
  if (previousIndex >= 0) sourceState.recentBlockKeys.splice(previousIndex, 1);
  sourceState.recentBlockKeys.push(blockKey);
  if (sourceState.recentBlockKeys.length > 64) {
    const expiredBlockKey = sourceState.recentBlockKeys.shift()!;
    sourceState.preferredDataNodeByBlock.delete(expiredBlockKey);
  }
  sourceState.currentDataNodeUuid = dataNodeUuid;
  sourceState.preferredDataNodeByBlock.set(blockKey, dataNodeUuid);
}

function getReadBlockKey(block: HdfsLocatedBlock): string {
  return `${block.blockPoolId}:${block.blockId}:${block.generationStamp}`;
}

function getBlockReplicaForRead(block: HdfsLocatedBlock, replicaIndex: number): HdfsLocatedBlock {
  if (block.locations.length === 1 && block.blockTokens === undefined) return block;
  const token = block.blockTokens?.[replicaIndex] ?? block.blockToken;
  const storageType = block.storageTypes[replicaIndex];
  const storageId = block.storageIds[replicaIndex];
  const { blockTokens: _blockTokens, ...baseBlock } = block;
  return {
    ...baseBlock,
    blockToken: token,
    locations: [block.locations[replicaIndex]!],
    storageTypes: storageType === undefined ? [] : [storageType],
    storageIds: storageId === undefined ? [] : [storageId],
  };
}

function minBigInt(left: bigint, right: bigint): bigint {
  return left < right ? left : right;
}

function decodeGetListingResponse(data: Uint8Array, parentPath: Path, needLocation: boolean): HdfsDirectoryListing | undefined {
  const reader = new ProtobufReader(data);
  let listing: HdfsDirectoryListing | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) listing = decodeDirectoryListing(reader.readMessage(field), parentPath, needLocation);
    else reader.skipField(field);
  }
  return listing;
}

function decodeBatchedListingResponse(data: Uint8Array, paths: readonly Path[], needLocation: boolean): HdfsBatchedListing {
  const reader = new ProtobufReader(data);
  const listings: HdfsBatchedListingEntry[] = [];
  let hasMore: boolean | undefined;
  let startAfter: Buffer | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) listings.push(decodeBatchedListingEntry(reader.readMessage(field), paths, needLocation));
    else if (field.fieldNumber === 2) hasMore = reader.readBool(field);
    else if (field.fieldNumber === 3) startAfter = Buffer.from(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (hasMore === undefined || startAfter === undefined) {
    throw new IOException('GetBatchedListingResponseProto is missing required fields');
  }
  return { listings, hasMore, startAfter };
}

function decodeBatchedListingEntry(reader: ProtobufReader, paths: readonly Path[], needLocation: boolean): HdfsBatchedListingEntry {
  const statuses: Buffer[] = [];
  let parentIndex: number | undefined;
  let exception: HdfsBatchedListingEntry['exception'];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) statuses.push(Buffer.from(reader.readBytes(field)));
    else if (field.fieldNumber === 2) parentIndex = reader.readUInt32(field);
    else if (field.fieldNumber === 3) {
      const remote = reader.readMessage(field);
      let className: string | undefined;
      let message: string | undefined;
      let remoteField: ReturnType<ProtobufReader['nextField']>;
      while ((remoteField = remote.nextField()) !== null) {
        if (remoteField.fieldNumber === 1) className = remote.readString(remoteField);
        else if (remoteField.fieldNumber === 2) message = remote.readString(remoteField);
        else remote.skipField(remoteField);
      }
      if (className === undefined) throw new IOException('RemoteExceptionProto is missing className');
      exception = { className, ...(message === undefined ? {} : { message }) };
    } else reader.skipField(field);
  }
  if (parentIndex === undefined || paths[parentIndex] === undefined) {
    throw new IOException('BatchedDirectoryListingProto has an invalid parent index');
  }
  const decoded = statuses.map((status) => decodeHdfsFileStatus(new ProtobufReader(status), paths[parentIndex!]!, true));
  return {
    parentIndex,
    partialListing: decoded.map(toFileStatus),
    ...(needLocation ? { locatedListing: decoded.map(toLocatedFileStatus) } : {}),
    ...(exception === undefined ? {} : { exception }),
  };
}

function decodeDirectoryListing(reader: ProtobufReader, parentPath: Path, needLocation: boolean): HdfsDirectoryListing {
  const partialListing: FileStatus[] = [];
  const locatedListing: HdfsLocatedFileStatus[] = [];
  let remainingEntries: number | undefined;
  let lastName = Buffer.alloc(0);
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) {
      const status = decodeHdfsFileStatus(reader.readMessage(field), parentPath, true);
      partialListing.push(toFileStatus(status));
      if (needLocation) locatedListing.push(toLocatedFileStatus(status));
      lastName = Buffer.from(status.localNameBytes);
    } else if (field.fieldNumber === 2) {
      remainingEntries = reader.readUInt32(field);
    } else {
      reader.skipField(field);
    }
  }
  if (remainingEntries === undefined) throw new IOException('DirectoryListingProto is missing required field remainingEntries');
  return { partialListing, remainingEntries, lastName, ...(needLocation ? { locatedListing } : {}) };
}

function decodeSnapshotListingResponse(data: Uint8Array, snapshotRoot: Path): HdfsSnapshotListingEntry[] {
  const response = new ProtobufReader(data);
  const snapshots: HdfsSnapshotListingEntry[] = [];
  const snapshotDirectory = new Path(snapshotRoot, '.snapshot');
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = response.nextField()) !== null) {
    if (field.fieldNumber !== 1) {
      response.skipField(field);
      continue;
    }
    const listing = response.readMessage(field);
    let listingField: ReturnType<ProtobufReader['nextField']>;
    while ((listingField = listing.nextField()) !== null) {
      if (listingField.fieldNumber !== 1) {
        listing.skipField(listingField);
        continue;
      }
      const snapshot = listing.readMessage(listingField);
      let status: FileStatus | undefined;
      let snapshotId: number | undefined;
      let parentPath: Path | undefined;
      let isDeleted: boolean | undefined;
      let snapshotField: ReturnType<ProtobufReader['nextField']>;
      while ((snapshotField = snapshot.nextField()) !== null) {
        switch (snapshotField.fieldNumber) {
          case 1:
            status = toFileStatus(decodeHdfsFileStatus(snapshot.readMessage(snapshotField), snapshotDirectory, true));
            break;
          case 2:
            snapshotId = snapshot.readUInt32(snapshotField);
            break;
          case 3:
            parentPath = new Path(Buffer.from(snapshot.readBytes(snapshotField)).toString('utf8'));
            break;
          case 4:
            isDeleted = snapshot.readBool(snapshotField);
            break;
          default:
            snapshot.skipField(snapshotField);
        }
      }
      if (status === undefined || snapshotId === undefined || parentPath === undefined || isDeleted === undefined) {
        throw new IOException('SnapshotStatusProto is missing a required field');
      }
      snapshots.push({ status, snapshotId, parentPath, isDeleted });
    }
  }
  return snapshots;
}

function decodeSnapshottableDirectoryListingResponse(data: Uint8Array): HdfsSnapshottableDirectoryListingEntry[] {
  const response = new ProtobufReader(data);
  const directories: HdfsSnapshottableDirectoryListingEntry[] = [];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = response.nextField()) !== null) {
    if (field.fieldNumber !== 1) {
      response.skipField(field);
      continue;
    }
    const listing = response.readMessage(field);
    let listingField: ReturnType<ProtobufReader['nextField']>;
    while ((listingField = listing.nextField()) !== null) {
      if (listingField.fieldNumber !== 1) {
        listing.skipField(listingField);
        continue;
      }
      const directory = listing.readMessage(listingField);
      let statusBytes: Buffer | undefined;
      let snapshotQuota: number | undefined;
      let snapshotNumber: number | undefined;
      let parentPath: Path | undefined;
      let directoryField: ReturnType<ProtobufReader['nextField']>;
      while ((directoryField = directory.nextField()) !== null) {
        switch (directoryField.fieldNumber) {
          case 1:
            statusBytes = Buffer.from(directory.readBytes(directoryField));
            break;
          case 2:
            snapshotQuota = directory.readUInt32(directoryField);
            break;
          case 3:
            snapshotNumber = directory.readUInt32(directoryField);
            break;
          case 4:
            parentPath = new Path(Buffer.from(directory.readBytes(directoryField)).toString('utf8') || '/');
            break;
          default:
            directory.skipField(directoryField);
        }
      }
      if (statusBytes === undefined || snapshotQuota === undefined || snapshotNumber === undefined || parentPath === undefined) {
        throw new IOException('SnapshottableDirectoryStatusProto is missing a required field');
      }
      directories.push({
        status: toFileStatus(decodeHdfsFileStatus(new ProtobufReader(statusBytes), parentPath, true)),
        snapshotQuota,
        snapshotNumber,
        parentPath,
      });
    }
  }
  return directories;
}

function toFileStatus(status: HdfsFileStatusWireValue): FileStatus {
  return new FileStatus({
    path: status.path,
    length: status.length,
    fileId: status.fileId,
    directory: status.fileType === HdfsFileTypeProto.IS_DIR,
    replication: status.replication,
    blockSize: status.blockSize,
    modificationTime: status.modificationTime,
    accessTime: status.accessTime,
    permission: status.permission,
    owner: status.owner,
    group: status.group,
    ...(status.symlink === undefined ? {} : { symlink: status.symlink }),
    hasAcl: (status.flags & 0x01) !== 0,
    encrypted: (status.flags & 0x02) !== 0 || status.fileEncryptionInfo !== undefined,
    erasureCoded: (status.flags & 0x04) !== 0,
    snapshotEnabled: (status.flags & 0x08) !== 0,
  });
}

function toLocatedFileStatus(status: HdfsFileStatusWireValue): HdfsLocatedFileStatus {
  return { status: toFileStatus(status), ...(status.locations === undefined ? {} : { locations: status.locations }) };
}

function decodeHdfsFileStatus(reader: ProtobufReader, requestedPath: Path, appendLocalName: boolean): HdfsFileStatusWireValue {
  let fileType: number | undefined;
  let pathBytes: Buffer | undefined;
  let length: bigint | undefined;
  let fileId = 0n;
  let permissionValue: number | undefined;
  let owner: string | undefined;
  let group: string | undefined;
  let modificationTime: bigint | undefined;
  let accessTime: bigint | undefined;
  let symlinkBytes: Buffer | undefined;
  let replication = 0;
  let blockSize = 0n;
  let flags = 0;
  let fileEncryptionInfo: HdfsFileEncryptionInfo | undefined;
  let locations: HdfsLocatedBlocks | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: fileType = reader.readEnum(field); break;
      case 2: pathBytes = reader.readBytes(field); break;
      case 3: length = reader.readUInt64(field); break;
      case 4: permissionValue = decodeFsPermission(reader.readMessage(field)); break;
      case 5: owner = reader.readString(field); break;
      case 6: group = reader.readString(field); break;
      case 7: modificationTime = reader.readUInt64(field); break;
      case 8: accessTime = reader.readUInt64(field); break;
      case 9: symlinkBytes = reader.readBytes(field); break;
      case 10: replication = reader.readUInt32(field); break;
      case 11: blockSize = reader.readUInt64(field); break;
      case 12: locations = decodeLocatedBlocks(reader.readMessage(field)); break;
      case 13: fileId = BigInt.asIntN(64, reader.readUInt64(field)); break;
      case 15: fileEncryptionInfo = decodeHdfsFileEncryptionInfo(reader.readBytes(field)); break;
      case 18: flags = reader.readUInt32(field); break;
      default: reader.skipField(field);
    }
  }
  if (fileType === undefined || pathBytes === undefined || length === undefined
    || permissionValue === undefined || owner === undefined || group === undefined
    || modificationTime === undefined || accessTime === undefined) {
    throw new IOException('HdfsFileStatusProto is missing required fields');
  }
  if (fileType !== HdfsFileTypeProto.IS_DIR
    && fileType !== HdfsFileTypeProto.IS_FILE
    && fileType !== HdfsFileTypeProto.IS_SYMLINK) {
    throw new IOException(`HdfsFileStatusProto has unknown file type ${fileType}`);
  }
  const localName = decodeUtf8(pathBytes, 'HdfsFileStatusProto.path');
  const symlink = fileType === HdfsFileTypeProto.IS_SYMLINK
    ? new Path(decodeUtf8(symlinkBytes ?? missingSymlink(), 'HdfsFileStatusProto.symlink'))
    : undefined;
  return {
    path: appendLocalName && localName.length > 0 ? new Path(requestedPath, localName) : requestedPath,
    localName,
    localNameBytes: pathBytes,
    fileType,
    length,
    fileId,
    permission: new FsPermission(permissionValue & 0x0fff),
    owner,
    group,
    modificationTime,
    accessTime,
    ...(symlink === undefined ? {} : { symlink }),
    replication,
    blockSize,
    flags,
    ...(fileEncryptionInfo === undefined ? {} : { fileEncryptionInfo }),
    ...(locations === undefined ? {} : { locations }),
  };
}

function decodeFsPermission(reader: ProtobufReader): number {
  let permission: number | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) permission = reader.readUInt32(field);
    else reader.skipField(field);
  }
  if (permission === undefined) throw new IOException('FsPermissionProto is missing required field perm');
  return permission;
}

function decodeMkdirsResponse(data: Uint8Array): boolean {
  return decodeRequiredBooleanResponse(data, 'MkdirsResponseProto');
}

function decodeRequiredBooleanResponse(data: Uint8Array, messageName: string): boolean {
  const reader = new ProtobufReader(data);
  let result: boolean | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) result = reader.readBool(field);
    else reader.skipField(field);
  }
  if (result === undefined) throw new IOException(`${messageName} is missing required field result`);
  return result;
}

function decodeRequiredLongResponse(data: Uint8Array, messageName: string, signed: boolean): bigint {
  const reader = new ProtobufReader(data);
  let value: bigint | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) value = signed ? reader.readInt64(field) : reader.readUInt64(field);
    else reader.skipField(field);
  }
  if (value === undefined) throw new IOException(`${messageName} is missing its required value`);
  return value;
}

function decodeSaveNamespaceResponse(data: Uint8Array): boolean {
  const reader = new ProtobufReader(data);
  let saved = true;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) saved = reader.readBool(field);
    else reader.skipField(field);
  }
  return saved;
}

function encodeFsPermission(permission: FsPermission): Buffer {
  return new ProtobufWriter().writeUInt32(1, permission.toShort()).toBuffer();
}

const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

function decodeUtf8(bytes: Uint8Array, fieldName: string): string {
  try {
    return utf8Decoder.decode(bytes);
  } catch (error) {
    throw new IOException(`Invalid UTF-8 in ${fieldName}`, { cause: error });
  }
}

function missingSymlink(): never {
  throw new IOException('HdfsFileStatusProto is missing symlink target');
}

function toNonNegativeBigInt(value: number | bigint, name: string): bigint {
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new RangeError(`${name} must be a safe integer or bigint: ${value}`);
  }
  const result = typeof value === 'bigint' ? value : BigInt(value);
  if (result < 0n) throw new RangeError(`${name} must not be negative: ${result}`);
  return result;
}

function quotaToWire(value: number | bigint, name: string): bigint {
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new RangeError(`${name} must be a safe integer or bigint: ${value}`);
  }
  const quota = typeof value === 'bigint' ? value : BigInt(value);
  if (quota < -1n || quota > HDFS_QUOTA_DONT_SET) {
    throw new RangeError(`${name} is outside the supported HDFS quota range: ${quota}`);
  }
  return BigInt.asUintN(64, quota);
}

function toHdfsPath(value: Path | string): Path {
  const path = value instanceof Path ? value : new Path(value);
  const uri = path.toUri();
  if (uri.scheme !== undefined && uri.scheme.toLowerCase() !== 'hdfs') {
    throw new IOException(`Expected an HDFS path, received scheme ${uri.scheme}`);
  }
  return new Path(null, null, uri.path.length === 0 ? '/' : uri.path);
}

function toAbsoluteHdfsPath(value: Path | string): Path {
  const path = toHdfsPath(value);
  if (!path.isAbsolute()) throw new RangeError(`HDFS working directory must be absolute: ${value}`);
  return path;
}

function decodeChecksumType(value: string): ChecksumType {
  switch (value.toUpperCase()) {
    case 'NULL': return ChecksumType.NULL;
    case 'CRC32': return ChecksumType.CRC32;
    case 'CRC32C': return ChecksumType.CRC32C;
    default: throw new IOException(`Unsupported HDFS checksum type: ${value}`);
  }
}

function resolveHdfsWriteOptions(
  configuration: HdfsConfiguration,
  clientName: string,
  options: HdfsCreateOutputOptions,
): ResolvedHdfsWriteOptions {
  const configuredBlockSize = toNonNegativeBigInt(
    options.blockSize ?? configuration.getLongBytes('dfs.blocksize', 128n * 1024n * 1024n),
    'block size',
  );
  const checksum = new DataChecksum(
    decodeChecksumType(configuration.getTrimmed('dfs.checksum.type', 'CRC32C')),
    configuration.getInt('dfs.bytes-per-checksum', 512),
  );
  const blockWriter = {
    clientName,
    checksum,
    packetSize: configuration.getInt('dfs.client-write-packet-size', 65_536),
    connectTimeoutMs: options.dataNodeConnectTimeoutMs ?? 20_000,
    socketTimeoutMs: options.dataNodeSocketTimeoutMs
      ?? configuration.getInt('dfs.client.socket-timeout', 60_000),
    useDataNodeHostname: options.useDataNodeHostname
      ?? configuration.getBoolean('dfs.client.use.datanode.hostname', false),
  };
  validateHdfsDataNodeBlockWriterOptions({ ...blockWriter, blockSize: configuredBlockSize });
  const blockWriteRetries = configuration.getInt('dfs.client.block.write.retries', defaultHdfsBlockWriteRetries);
  validateHdfsBlockWriteRetries(blockWriteRetries);
  const completeRetries = options.completeRetries
    ?? configuration.getInt('dfs.client.block.write.locateFollowingBlock.retries', 5);
  const completeRetryDelayMs = options.completeRetryDelayMs
    ?? configuration.getInt('dfs.client.block.write.locateFollowingBlock.initial.delay.ms', 400);
  const completeRetryMaxDelayMs = options.completeRetryMaxDelayMs
    ?? configuration.getInt('dfs.client.block.write.locateFollowingBlock.max.delay.ms', 60_000);
  validateCompletionRetryOptions(completeRetries, completeRetryDelayMs, completeRetryMaxDelayMs);
  return {
    configuredBlockSize,
    blockWriter,
    blockWriteRetries,
    completeRetries,
    completeRetryDelayMs,
    completeRetryMaxDelayMs,
  };
}

function validateCompletionRetryOptions(retries: number, delayMs: number, maximumDelayMs: number): void {
  if (!Number.isSafeInteger(retries) || retries < 0) {
    throw new RangeError(`Invalid HDFS completion retry count: ${retries}`);
  }
  if (!Number.isSafeInteger(delayMs) || delayMs < 0) {
    throw new RangeError(`Invalid HDFS completion retry delay: ${delayMs}`);
  }
  if (!Number.isSafeInteger(maximumDelayMs) || maximumDelayMs < delayMs) {
    throw new RangeError(`Invalid maximum HDFS completion retry delay: ${maximumDelayMs}`);
  }
}
