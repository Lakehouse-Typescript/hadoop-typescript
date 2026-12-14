import { constants as bufferConstants } from 'node:buffer';
import { randomUUID } from 'node:crypto';
import { userInfo as getSystemUserInfo } from 'node:os';
import { HdfsConfiguration } from '../../common/config/index.js';
import { ChecksumType, DataChecksum, IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { HadoopRpcClient, type HadoopRpcClientOptions, type RpcCallOptions } from '../../common/ipc/index.js';
import { FileStatus } from '../../common/fs/file-status.js';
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
import { HdfsOutputStream } from './hdfs-output-stream.js';
import { HdfsStripedOutputStream } from './hdfs-striped-output-stream.js';
import { SafeModeAction, isSafeModeAction } from '../protocol/safe-mode.js';
import {
  validateHdfsDataNodeBlockWriterOptions,
  type HdfsDataNodeBlockWriterOptions,
} from './data-node-writer.js';
import {
  decodeGetBlockLocationsResponse,
  decodeLocatedBlock,
  encodeExtendedBlock,
  expandHdfsStripedBlockGroup,
  HdfsStorageType,
  type HdfsLocatedBlock,
  type HdfsLocatedBlocks,
} from '../protocol/block-locations.js';
import { decodeAclStatusProto, encodeAclEntryProto } from '../protocol/acl.js';
import { decodeXAttrProtoReader, encodeXAttrProto } from '../protocol/xattr.js';
import { decodeGetContentSummaryResponse } from '../protocol/content-summary.js';
import { decodeGetQuotaUsageResponse } from '../protocol/quota-usage.js';
import { HDFS_QUOTA_DONT_SET } from '../protocol/quota-constants.js';
import { decodeBlockStoragePolicyProto, type HdfsBlockStoragePolicy } from '../protocol/storage-policy.js';
import {
  decodeHdfsErasureCodingPolicyProto,
  type HdfsErasureCodingPolicy,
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
}

export interface HdfsAppendResult {
  readonly lastBlock?: HdfsLocatedBlock;
  readonly fileStatus?: FileStatus;
}

export interface HdfsAddBlockOptions {
  readonly fileId?: number | bigint;
  readonly previousBlock?: HdfsLocatedBlock;
}

export interface HdfsAbandonBlockOptions {
  readonly fileId?: number | bigint;
}

export interface HdfsCompleteOptions {
  readonly fileId?: number | bigint;
  readonly lastBlock?: HdfsLocatedBlock;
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
  currentDataNodeUuid?: string;
  readonly preferredDataNodeByBlock: Map<string, string>;
  readonly recentBlockKeys: string[];
}

interface HdfsReadSession {
  readAt(offset: number | bigint, length: number | bigint): Promise<Buffer>;
  seekToNewSource(position: number | bigint): Promise<boolean>;
}

interface ResolvedHdfsWriteOptions {
  readonly configuredBlockSize: bigint;
  readonly blockWriter: Omit<HdfsDataNodeBlockWriterOptions, 'blockSize'>;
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
}

export interface HdfsDirectoryListing {
  readonly partialListing: readonly FileStatus[];
  readonly remainingEntries: number;
  readonly lastName: Buffer;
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

/** HDFS NameNode metadata operations over Hadoop RPC. */
export class HdfsNameNodeClient {
  readonly #rpc: HadoopRpcClient;
  readonly #workingDirectory: Path;
  readonly #configuration: HdfsConfiguration;
  readonly #clientName: string;
  #activeLeaseCount = 0;
  #leaseRenewalTimer: NodeJS.Timeout | undefined;
  #leaseRenewalInFlight = false;

  private constructor(
    rpc: HadoopRpcClient,
    workingDirectory: Path,
    configuration: HdfsConfiguration,
    clientName: string,
  ) {
    this.#rpc = rpc;
    this.#workingDirectory = workingDirectory;
    this.#configuration = configuration;
    this.#clientName = clientName;
  }

  static async connect(options: HdfsNameNodeClientOptions): Promise<HdfsNameNodeClient> {
    const { workingDirectory, configuration = new HdfsConfiguration(), ...rpcOptions } = options;
    const rpc = await HadoopRpcClient.connect({
      ...rpcOptions,
      protocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
    });
    const effectiveUser = rpcOptions.userInfo?.effectiveUser ?? getSystemUserInfo().username;
    const defaultWorkingDirectory = new Path(`/user/${effectiveUser.split(/[\/@]/, 1)[0]}`);
    const resolvedWorkingDirectory = workingDirectory === undefined
      ? defaultWorkingDirectory
      : toAbsoluteHdfsPath(workingDirectory);
    const clientName = `HadoopTS_${process.pid}_${randomUUID()}`;
    return new HdfsNameNodeClient(rpc, resolvedWorkingDirectory, configuration, clientName);
  }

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
    policyName: string,
    options: RpcCallOptions = {},
  ): Promise<void> {
    const request = new ProtobufWriter()
      .writeString(1, this.#resolvePath(path).toString())
      .writeString(2, policyName)
      .toBuffer();
    await this.#rpc.callProtobuf(createMethodHeader('setErasureCodingPolicy'), request, options);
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
  createReadSession(path: Path | string): HdfsReadSession {
    const sourcePath = this.#resolvePath(path);
    const sourceState: HdfsReadSourceState = {
      preferredDataNodeByBlock: new Map(),
      recentBlockKeys: [],
    };
    return {
      readAt: (offset, length) => this.readRangeInternal(sourcePath, offset, length, {}, sourceState),
      seekToNewSource: (position) => this.seekToNewSourceInternal(sourcePath, position, sourceState),
    };
  }

  async readRange(
    path: Path | string,
    offset: number | bigint = 0n,
    length?: number | bigint,
    options: HdfsReadRangeOptions = {},
  ): Promise<Buffer> {
    return this.readRangeInternal(path, offset, length, options);
  }

  private async readRangeInternal(
    path: Path | string,
    offset: number | bigint,
    length: number | bigint | undefined,
    options: HdfsReadRangeOptions,
    sourceState?: HdfsReadSourceState,
  ): Promise<Buffer> {
    const sourcePath = this.#resolvePath(path);
    const start = toNonNegativeBigInt(offset, 'file offset');
    const requestedLength = length === undefined ? undefined : toNonNegativeBigInt(length, 'read length');
    const fileStatus = await this.getFileInfo(sourcePath, options.rpcCall);
    if (fileStatus === undefined) throw new IOException(`HDFS path does not exist: ${sourcePath}`);
    if (fileStatus.isDirectory()) throw new IOException(`HDFS path is a directory: ${sourcePath}`);
    if (fileStatus.isEncrypted()) throw new IOException(`HDFS range reads for encrypted files are not available: ${sourcePath}`);
    if (start >= fileStatus.getLen()) return Buffer.alloc(0);

    const available = fileStatus.getLen() - start;
    const readLength = requestedLength === undefined || requestedLength > available ? available : requestedLength;
    if (readLength > BigInt(bufferConstants.MAX_LENGTH)) {
      throw new RangeError(`HDFS range read exceeds the Node buffer limit: ${readLength}`);
    }
    if (readLength === 0n) return Buffer.alloc(0);

    const locatedBlocks = await this.getBlockLocations(sourcePath, start, readLength, options.rpcCall);
    if (locatedBlocks === undefined) throw new IOException(`NameNode returned no block locations for ${sourcePath}`);
    let erasureCodingPolicy = locatedBlocks.erasureCodingPolicy;
    if (fileStatus.isErasureCoded() && erasureCodingPolicy === undefined) {
      erasureCodingPolicy = await this.getErasureCodingPolicy(sourcePath, options.rpcCall);
    }
    if (fileStatus.isErasureCoded() && erasureCodingPolicy === undefined) {
      throw new IOException(`NameNode returned no erasure coding policy for ${sourcePath}`);
    }
    const end = start + readLength;
    const blocks = [...locatedBlocks.blocks];
    if (locatedBlocks.lastBlock !== undefined && !blocks.some((block) => (
      block.blockPoolId === locatedBlocks.lastBlock!.blockPoolId
      && block.blockId === locatedBlocks.lastBlock!.blockId
      && block.generationStamp === locatedBlocks.lastBlock!.generationStamp
    ))) {
      blocks.push(locatedBlocks.lastBlock);
    }
    blocks.sort((left, right) => left.fileOffset < right.fileOffset ? -1 : left.fileOffset > right.fileOffset ? 1 : 0);

    const blockReadOptions = {
      clientName: this.#clientName,
      ...(options.verifyChecksum === undefined ? {} : { verifyChecksum: options.verifyChecksum }),
      ...(options.dataNodeConnectTimeoutMs === undefined ? {} : { connectTimeoutMs: options.dataNodeConnectTimeoutMs }),
      ...(options.dataNodeSocketTimeoutMs === undefined ? {} : { socketTimeoutMs: options.dataNodeSocketTimeoutMs }),
      ...(options.maximumPacketSize === undefined ? {} : { maximumPacketSize: options.maximumPacketSize }),
    };
    const output: Buffer[] = [];
    let nextFileOffset = start;
    for (const block of blocks) {
      const blockStart = block.fileOffset;
      const blockEnd = blockStart + block.numBytes;
      const rangeStart = blockStart > start ? blockStart : start;
      const rangeEnd = blockEnd < end ? blockEnd : end;
      if (rangeStart >= rangeEnd) continue;
      if (rangeStart > nextFileOffset) throw new IOException(`HDFS block map has a gap at file offset ${nextFileOffset}`);
      if (rangeEnd <= nextFileOffset) continue;
      const effectiveStart = nextFileOffset > rangeStart ? nextFileOffset : rangeStart;
      const rangeLength = rangeEnd - effectiveStart;
      if (block.corrupt) throw new IOException(`NameNode marked block ${block.blockId} as corrupt`);
      const blockBytes = erasureCodingPolicy === undefined
        ? await readContiguousBlockRange(
          block,
          effectiveStart - blockStart,
          rangeLength,
          blockReadOptions,
          options.useDataNodeHostname === true,
          sourceState,
        )
        : await readStripedBlockGroupRange(
          block,
          erasureCodingPolicy,
          effectiveStart - blockStart,
          rangeLength,
          blockReadOptions,
          options.useDataNodeHostname === true,
          sourceState,
        );
      output.push(blockBytes);
      nextFileOffset = effectiveStart + rangeLength;
      if (nextFileOffset >= end) break;
    }
    if (nextFileOffset < end) throw new IOException(`HDFS block map ended at file offset ${nextFileOffset}, before ${end}`);
    return Buffer.concat(output, Number(readLength));
  }

  private async seekToNewSourceInternal(
    path: Path,
    position: number | bigint,
    sourceState: HdfsReadSourceState,
  ): Promise<boolean> {
    const target = toNonNegativeBigInt(position, 'file position');
    const fileStatus = await this.getFileInfo(path);
    if (fileStatus === undefined) throw new IOException(`HDFS path does not exist: ${path}`);
    if (fileStatus.isDirectory()) throw new IOException(`HDFS path is a directory: ${path}`);
    if (target >= fileStatus.getLen()) {
      throw new IOException(`Cannot seek to a new source at or beyond end of file: ${target}`);
    }

    const locatedBlocks = await this.getBlockLocations(path, target, 1n);
    if (locatedBlocks === undefined) throw new IOException(`NameNode returned no block locations for ${path}`);
    const blocks = [...locatedBlocks.blocks];
    if (locatedBlocks.lastBlock !== undefined && !blocks.some((block) => (
      block.blockPoolId === locatedBlocks.lastBlock!.blockPoolId
      && block.blockId === locatedBlocks.lastBlock!.blockId
      && block.generationStamp === locatedBlocks.lastBlock!.generationStamp
    ))) {
      blocks.push(locatedBlocks.lastBlock);
    }
    const block = blocks.find((candidate) => (
      candidate.fileOffset <= target && target < candidate.fileOffset + candidate.numBytes
    ));
    if (block === undefined) throw new IOException(`NameNode returned no block for file position ${target}`);

    let selectedBlock: HdfsLocatedBlock | undefined = block;
    if (fileStatus.isErasureCoded()) {
      const policy = locatedBlocks.erasureCodingPolicy ?? await this.getErasureCodingPolicy(path);
      if (policy === undefined) throw new IOException(`NameNode returned no erasure coding policy for ${path}`);
      const shardIndex = mapHdfsStripedLogicalOffset(policy, target - block.fileOffset).dataShardIndex;
      selectedBlock = expandHdfsStripedBlockGroup(block, policy)[shardIndex];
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
    return decodeGetListingResponse(response.payload, sourcePath);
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
      .writeUInt64(7, blockSize);
    const unmaskedPermission = permission.getUnmasked();
    if (unmaskedPermission !== undefined) request.writeMessage(9, encodeFsPermission(unmaskedPermission));
    if (options.erasureCodingPolicy !== undefined) request.writeString(10, options.erasureCodingPolicy);
    if (options.storagePolicy !== undefined) request.writeString(11, options.storagePolicy);
    const response = await this.#rpc.callProtobuf(createMethodHeader('create'), request.toBuffer(), options.rpcCall);
    return decodeGetFileInfoResponse(response.payload, sourcePath);
  }

  async createOutputStream(
    path: Path | string,
    options: HdfsCreateOutputOptions = {},
  ): Promise<HdfsOutputStream | HdfsStripedOutputStream> {
    const sourcePath = this.#resolvePath(path);
    const settings = resolveHdfsWriteOptions(this.#configuration, this.#clientName, options);
    const fileStatus = await this.create(sourcePath, options);
    return this.createOutputStreamForStatus(sourcePath, fileStatus, options, settings);
  }

  async appendOutputStream(
    path: Path | string,
    options: HdfsCreateOutputOptions = {},
  ): Promise<HdfsOutputStream | HdfsStripedOutputStream> {
    const sourcePath = this.#resolvePath(path);
    const settings = resolveHdfsWriteOptions(this.#configuration, this.#clientName, options);
    const rpcOptions = options.rpcCall ?? {};
    const currentStatus = await this.getFileInfo(sourcePath, rpcOptions);
    if (currentStatus === undefined) throw new IOException(`HDFS path does not exist: ${sourcePath}`);
    if (currentStatus.isDirectory()) throw new IOException(`HDFS path is a directory: ${sourcePath}`);
    if (currentStatus.isEncrypted()) {
      throw new IOException(`HDFS append is unavailable for encrypted files: ${sourcePath}`);
    }
    const result = await this.append(sourcePath, { rpcCall: rpcOptions });
    const fileStatus = result.fileStatus ?? await this.getFileInfo(sourcePath, rpcOptions);
    if (fileStatus === undefined) throw new IOException(`HDFS path does not exist: ${sourcePath}`);
    if (fileStatus.isDirectory()) throw new IOException(`HDFS path is a directory: ${sourcePath}`);
    let previousBlock = result.lastBlock;
    if (previousBlock === undefined && fileStatus.getLen() > 0n) {
      const locatedBlocks = await this.getBlockLocations(
        sourcePath,
        fileStatus.getLen() - 1n,
        1n,
        rpcOptions,
      );
      previousBlock = locatedBlocks?.lastBlock ?? locatedBlocks?.blocks.at(-1);
    }
    return this.createOutputStreamForStatus(
      sourcePath,
      fileStatus,
      options,
      settings,
      fileStatus.getLen(),
      previousBlock,
    );
  }

  async append(path: Path | string, options: HdfsAppendOptions = {}): Promise<HdfsAppendResult> {
    const sourcePath = this.#resolvePath(path);
    const request = new ProtobufWriter()
      .writeString(1, sourcePath.toString())
      .writeString(2, this.#clientName)
      .writeUInt32(3, 0x04 | 0x20)
      .toBuffer();
    const response = await this.#rpc.callProtobuf(
      createMethodHeader('append'),
      request,
      options.rpcCall,
    );
    const reader = new ProtobufReader(response.payload);
    let lastBlock: HdfsLocatedBlock | undefined;
    let fileStatus: FileStatus | undefined;
    let field: ReturnType<ProtobufReader['nextField']>;
    while ((field = reader.nextField()) !== null) {
      if (field.fieldNumber === 1) lastBlock = decodeLocatedBlock(reader.readBytes(field));
      else if (field.fieldNumber === 2) {
        fileStatus = toFileStatus(decodeHdfsFileStatus(reader.readMessage(field), sourcePath, false));
      } else reader.skipField(field);
    }
    return {
      ...(lastBlock === undefined ? {} : { lastBlock }),
      ...(fileStatus === undefined ? {} : { fileStatus }),
    };
  }

  private async createOutputStreamForStatus(
    sourcePath: Path,
    fileStatus: FileStatus | undefined,
    options: HdfsCreateOutputOptions,
    settings: ResolvedHdfsWriteOptions,
    initialPosition = 0n,
    previousBlock?: HdfsLocatedBlock,
  ): Promise<HdfsOutputStream | HdfsStripedOutputStream> {
    const fileId = fileStatus?.getFileId() ?? 0n;
    const blockSize = fileStatus !== undefined && fileStatus.getBlockSize() > 0n
      ? fileStatus.getBlockSize()
      : settings.configuredBlockSize;
    const erasureCoded = fileStatus?.isErasureCoded() === true || options.erasureCodingPolicy !== undefined;
    const policy = erasureCoded || fileStatus === undefined
      ? await this.getErasureCodingPolicy(sourcePath, options.rpcCall)
      : undefined;
    if (erasureCoded && policy === undefined) {
      throw new IOException(`HDFS erasure coding policy is unavailable for ${sourcePath}`);
    }
    const releaseLeaseRenewal = this.#beginLeaseRenewal();
    const streamOptions = {
      fileId,
      blockSize,
      initialPosition,
      ...(previousBlock === undefined ? {} : { previousBlock }),
      blockWriter: settings.blockWriter,
      addBlock: (previousBlock?: HdfsLocatedBlock) => this.addBlock(sourcePath, {
        fileId,
        ...(previousBlock === undefined ? {} : { previousBlock }),
      }, options.rpcCall),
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

function decodeGetFileInfoResponse(data: Uint8Array, path: Path): FileStatus | undefined {
  const reader = new ProtobufReader(data);
  let status: HdfsFileStatusWireValue | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) status = decodeHdfsFileStatus(reader.readMessage(field), path, false);
    else reader.skipField(field);
  }
  return status === undefined ? undefined : toFileStatus(status);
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

async function readContiguousBlockRange(
  block: HdfsLocatedBlock,
  start: bigint,
  length: bigint,
  options: HdfsBlockReadOptions,
  useDataNodeHostname: boolean,
  sourceState?: HdfsReadSourceState,
): Promise<Buffer> {
  const read = await readAnyBlockReplica(block, start, length, options, useDataNodeHostname, sourceState);
  if (read.bytes !== undefined) return read.bytes;
  throw new IOException(`Could not read block ${block.blockId} from any DataNode replica`, { cause: read.lastError });
}

async function readStripedBlockGroupRange(
  blockGroup: HdfsLocatedBlock,
  policy: HdfsErasureCodingPolicy,
  start: bigint,
  length: bigint,
  options: HdfsBlockReadOptions,
  useDataNodeHostname: boolean,
  sourceState?: HdfsReadSourceState,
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
      )).bytes;
    }
    if (data === undefined) {
      const stripeCellOffset = mapping.stripeIndex * cellSize;
      const availableShards: (Buffer | undefined)[] = [];
      for (let internalBlockIndex = 0; internalBlockIndex < internalBlocks.length; internalBlockIndex += 1) {
        const internalBlockLength = getHdfsStripedInternalBlockLength(
          blockGroup.numBytes,
          policy,
          internalBlockIndex,
        );
        const shardLength = internalBlockLength <= stripeCellOffset
          ? 0n
          : minBigInt(cellSize, internalBlockLength - stripeCellOffset);
        if (shardLength === 0n) {
          availableShards.push(Buffer.alloc(0));
          continue;
        }
        const internalBlock = internalBlocks[internalBlockIndex];
        if (internalBlock === undefined) {
          availableShards.push(undefined);
          continue;
        }
        const shard = (await readAnyBlockReplica(
          internalBlock,
          stripeCellOffset,
          shardLength,
          options,
          useDataNodeHostname,
          sourceState,
        )).bytes;
        availableShards.push(shard);
      }
      const recovered = reconstructHdfsErasureCodingShards(policy, availableShards);
      const recoveredData = recovered[mapping.dataShardIndex];
      const startInCell = mapping.offsetWithinCell;
      const endInCell = startInCell + Number(segmentLength);
      if (recoveredData === undefined || recoveredData.byteLength < endInCell) {
        throw new IOException(`Could not recover data shard ${mapping.dataShardIndex} in HDFS block group ${blockGroup.blockId}`);
      }
      data = recoveredData.subarray(startInCell, endInCell);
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
): Promise<{ readonly bytes?: Buffer; readonly lastError?: unknown }> {
  let lastError: unknown;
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
      return { bytes };
    } catch (error) {
      lastError = error;
    }
  }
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

function decodeGetListingResponse(data: Uint8Array, parentPath: Path): HdfsDirectoryListing | undefined {
  const reader = new ProtobufReader(data);
  let listing: HdfsDirectoryListing | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) listing = decodeDirectoryListing(reader.readMessage(field), parentPath);
    else reader.skipField(field);
  }
  return listing;
}

function decodeDirectoryListing(reader: ProtobufReader, parentPath: Path): HdfsDirectoryListing {
  const partialListing: FileStatus[] = [];
  let remainingEntries: number | undefined;
  let lastName = Buffer.alloc(0);
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) {
      const status = decodeHdfsFileStatus(reader.readMessage(field), parentPath, true);
      partialListing.push(toFileStatus(status));
      lastName = Buffer.from(status.localNameBytes);
    } else if (field.fieldNumber === 2) {
      remainingEntries = reader.readUInt32(field);
    } else {
      reader.skipField(field);
    }
  }
  if (remainingEntries === undefined) throw new IOException('DirectoryListingProto is missing required field remainingEntries');
  return { partialListing, remainingEntries, lastName };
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
            parentPath = new Path(Buffer.from(directory.readBytes(directoryField)).toString('utf8'));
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
    encrypted: (status.flags & 0x02) !== 0,
    erasureCoded: (status.flags & 0x04) !== 0,
    snapshotEnabled: (status.flags & 0x08) !== 0,
  });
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
      case 13: fileId = reader.readUInt64(field); break;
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
    path: appendLocalName ? new Path(requestedPath, localName) : requestedPath,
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

function decodeUtf8(bytes: Uint8Array, fieldName: string): string {
  try {
    return new TextDecoder('utf-8', { fatal: true }).decode(bytes);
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
