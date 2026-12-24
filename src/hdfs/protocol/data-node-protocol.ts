import { IOException, ProtobufReader, ProtobufWireType, ProtobufWriter } from '../../common/io/index.js';
import type { ProtobufRpcRequestHeader } from '../../common/ipc/index.js';
import {
  decodeHdfsExportedBlockKeys, encodeHdfsExportedBlockKeys, type HdfsExportedBlockKeys,
} from './block-token.js';
import {
  decodeExtendedBlock, encodeExtendedBlock, encodeLocatedBlockProto, HdfsStorageType,
  type HdfsDataNodeInfo, type HdfsLocatedBlock,
} from './block-locations.js';
import {
  decodeHdfsErasureCodingPolicyProto, encodeHdfsErasureCodingPolicyProto, type HdfsErasureCodingPolicy,
} from './erasure-coding-policy.js';
import { getHdfsStripedInternalBlockLength } from './erasure-coding-codec.js';
import {
  decodeRecoveringBlockProto,
  encodeRecoveringBlockProto,
  type HdfsRecoveringBlock,
} from './inter-datanode-protocol.js';

export const DATA_NODE_PROTOCOL_NAME = 'org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol';
export const DATA_NODE_PROTOCOL_VERSION = 1n;
export const DATA_NODE_LIFELINE_PROTOCOL_NAME = 'org.apache.hadoop.hdfs.server.protocol.DatanodeLifelineProtocol';
export const DATA_NODE_LIFELINE_PROTOCOL_VERSION = 1n;
export const HDFS_SOFTWARE_VERSION = '3.5.0';
export const HDFS_NAMENODE_LAYOUT_VERSION = -67;
export const HDFS_DATANODE_LAYOUT_VERSION = -57;

export interface HdfsStorageInfo {
  readonly layoutVersion: number;
  readonly namespaceId: number;
  readonly clusterId: string;
  readonly cTime: bigint;
}

export interface HdfsNamespaceInfo {
  readonly buildVersion: string;
  readonly blockPoolId: string;
  readonly storageInfo: HdfsStorageInfo;
  readonly softwareVersion: string;
  readonly capabilities: bigint;
  readonly state?: number;
}

export interface HdfsDataNodeStorageReport {
  readonly storageUuid: string;
  readonly storageType: HdfsStorageType;
  readonly capacity: bigint;
  readonly dfsUsed: bigint;
  readonly remaining: bigint;
  readonly blockPoolUsed: bigint;
  readonly failed?: boolean;
  readonly storageState?: HdfsDataNodeStorageState;
  readonly nonDfsUsed?: bigint;
  readonly mount?: string;
}

export enum HdfsDataNodeStorageState {
  NORMAL = 0,
  READ_ONLY_SHARED = 1,
}

export interface HdfsDataNodeHeartbeat {
  readonly info: HdfsDataNodeInfo;
  readonly storageInfo: HdfsStorageInfo;
  readonly reports: readonly HdfsDataNodeStorageReport[];
  readonly xceiverCount: number;
  readonly xmitsInProgress: number;
  readonly cacheCapacity: bigint;
  readonly cacheUsed: bigint;
  /** Whether the DataNode asks for a lease to send a full block report. */
  readonly requestsBlockReportLease: boolean;
}

export interface HdfsDataNodeRegistration {
  readonly info: HdfsDataNodeInfo;
  readonly storageInfo: HdfsStorageInfo;
  readonly softwareVersion: string;
  readonly blockKeys: HdfsExportedBlockKeys;
}

export interface HdfsDataNodeBlockReport {
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
  readonly state?: HdfsDataNodeReplicaState;
}

export enum HdfsDataNodeReplicaState {
  FINALIZED = 0,
  RBW = 1,
  RWR = 2,
  RUR = 3,
  TEMPORARY = 4,
}

export interface HdfsDataNodeFullBlockReport {
  readonly info: HdfsDataNodeInfo;
  readonly storageInfo: HdfsStorageInfo;
  readonly blockPoolId: string;
  readonly reports: readonly HdfsDataNodeStorageBlockReport[];
  readonly context?: HdfsBlockReportContext;
}

export interface HdfsBlockReportContext {
  /** The number of requests that make up the whole report. */
  readonly totalRpcs: number;
  readonly currentRpc: number;
  readonly reportId: bigint;
  /** The lease that the NameNode granted in a heartbeat response, or 0. */
  readonly leaseId: bigint;
}

export interface HdfsDataNodeStorageBlockReport {
  readonly storageUuid: string;
  readonly storageType: HdfsStorageType;
  readonly storageState?: HdfsDataNodeStorageState;
  readonly blocks: readonly HdfsDataNodeBlockReport[];
}

export enum HdfsReceivedDeletedBlockStatus {
  RECEIVING = 1,
  RECEIVED = 2,
  DELETED = 3,
}

export enum HdfsDataNodeErrorCode {
  NOTIFY = 0,
  DISK_ERROR = 1,
  INVALID_BLOCK = 2,
  FATAL_DISK_ERROR = 3,
}

export interface HdfsDataNodeIncrementalBlockReport {
  readonly info: HdfsDataNodeInfo;
  readonly storageInfo: HdfsStorageInfo;
  readonly blockPoolId: string;
  readonly reports: readonly {
    readonly storageUuid: string;
    readonly storageType?: HdfsStorageType;
    readonly storageState?: HdfsDataNodeStorageState;
    readonly blocks: readonly {
      readonly block: HdfsDataNodeBlockReport;
      readonly status: HdfsReceivedDeletedBlockStatus;
      readonly deleteHint?: string;
    }[];
  }[];
}

export interface HdfsDataNodeInvalidation {
  readonly blockPoolId: string;
  readonly blocks: readonly HdfsDataNodeBlockReport[];
}

export interface HdfsDataNodeTransferTarget {
  readonly info: HdfsDataNodeInfo;
  readonly storageUuid: string;
  readonly storageType: number;
}

export interface HdfsDataNodeTransferBlock {
  readonly block: HdfsDataNodeBlockReport;
  readonly targets: readonly HdfsDataNodeTransferTarget[];
}

export interface HdfsDataNodeBlockTransfer {
  readonly blockPoolId: string;
  readonly blocks: readonly HdfsDataNodeTransferBlock[];
}

export interface HdfsDataNodeErasureCodingReconstruction {
  readonly blockPoolId: string;
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
  readonly policy: HdfsErasureCodingPolicy;
  readonly sources: readonly { readonly index: number; readonly info: HdfsDataNodeInfo }[];
  readonly targets: readonly (HdfsDataNodeTransferTarget & { readonly index: number })[];
}

export interface HdfsDataNodeRecoveryTarget {
  readonly info: HdfsDataNodeInfo;
  readonly storageUuid: string;
}

export interface HdfsCommitBlockSynchronizationRequest {
  readonly blockPoolId: string;
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
  readonly newGenerationStamp: bigint;
  readonly newLength: bigint;
  readonly closeFile: boolean;
  readonly deleteBlock: boolean;
  readonly targets: readonly HdfsDataNodeRecoveryTarget[];
}

export interface HdfsDataNodeHeartbeatCommands {
  readonly register: boolean;
  readonly invalidations: readonly HdfsDataNodeInvalidation[];
  readonly transfers: readonly HdfsDataNodeBlockTransfer[];
  readonly recoveries: readonly HdfsRecoveringBlock[];
  readonly reconstructions: readonly HdfsDataNodeErasureCodingReconstruction[];
  readonly cacheCommands: readonly HdfsDataNodeCacheCommand[];
  readonly blockKeys?: HdfsExportedBlockKeys;
}

export interface HdfsDataNodeCacheCommand {
  readonly action: 'CACHE' | 'UNCACHE';
  readonly blockPoolId: string;
  readonly blockIds: readonly bigint[];
}

export function encodeDataNodeCacheReportRequest(
  info: HdfsDataNodeInfo, blockPoolId: string, blockIds: readonly bigint[], namespaceInfo: HdfsNamespaceInfo,
): Buffer {
  const request = new ProtobufWriter().writeMessage(1, encodeDatanodeRegistration(info, namespaceInfo))
    .writeString(2, blockPoolId);
  writePackedBlockIds(request, 3, blockIds);
  return request.toBuffer();
}

export function decodeDataNodeCacheReportRequest(data: Uint8Array): {
  readonly registration: HdfsDataNodeRegistration; readonly blockPoolId: string; readonly blockIds: readonly bigint[];
} {
  const reader = new ProtobufReader(data);
  let registration: HdfsDataNodeRegistration | undefined, blockPoolId: string | undefined;
  const blockIds: bigint[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) registration = decodeDatanodeRegistration(reader.readMessage(field));
    else if (field.fieldNumber === 2) blockPoolId = reader.readString(field);
    else if (field.fieldNumber === 3) readPackedBlockIds(reader, field, blockIds);
    else reader.skipField(field);
  }
  if (registration === undefined || blockPoolId === undefined) throw new IOException('CacheReportRequestProto is incomplete');
  return { registration, blockPoolId, blockIds };
}

export function decodeDataNodeCacheReportResponse(data: Uint8Array): HdfsDataNodeCacheCommand | undefined {
  const reader = new ProtobufReader(data);
  let command: HdfsDataNodeCacheCommand | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      const decoded = decodeDatanodeCommand(reader.readMessage(field));
      if (decoded?.kind === 'CACHE_COMMAND') command = decoded.value;
    } else reader.skipField(field);
  }
  return command;
}

function writePackedBlockIds(writer: ProtobufWriter, field: number, ids: readonly bigint[]): void {
  if (ids.length === 0) return;
  const bytes: number[] = [];
  for (const id of ids) {
    let value = BigInt.asUintN(64, id);
    while (value > 0x7fn) {
      bytes.push(Number(value & 0x7fn) | 0x80);
      value >>= 7n;
    }
    bytes.push(Number(value));
  }
  writer.writeBytes(field, Buffer.from(bytes));
}

function readPackedBlockIds(
  reader: ProtobufReader, field: NonNullable<ReturnType<ProtobufReader['nextField']>>, ids: bigint[],
): void {
  if (field.wireType === ProtobufWireType.LENGTH_DELIMITED) {
    const packed = reader.readMessage(field);
    while (!packed.isAtEnd) ids.push(packed.readRawVarint());
  } else ids.push(reader.readUInt64(field));
}

export function createDataNodeProtocolMethodHeader(methodName: string): ProtobufRpcRequestHeader {
  return {
    methodName,
    declaringClassProtocolName: DATA_NODE_PROTOCOL_NAME,
    clientProtocolVersion: DATA_NODE_PROTOCOL_VERSION,
  };
}

export function encodeDataNodeReportBadBlocksRequest(blocks: readonly HdfsLocatedBlock[]): Buffer {
  const request = new ProtobufWriter();
  for (const block of blocks) request.writeMessage(1, encodeLocatedBlockProto(block));
  return request.toBuffer();
}

export function encodeVersionRequest(): Buffer {
  return Buffer.alloc(0);
}

export function encodeVersionResponse(info: HdfsNamespaceInfo): Buffer {
  const namespaceInfo = new ProtobufWriter()
    .writeString(1, info.buildVersion)
    .writeUInt32(2, 0)
    .writeString(3, info.blockPoolId)
    .writeMessage(4, encodeStorageInfo(info.storageInfo))
    .writeString(5, info.softwareVersion)
    .writeUInt64(6, info.capabilities);
  if (info.state !== undefined) namespaceInfo.writeEnum(7, info.state);
  return new ProtobufWriter().writeMessage(1, namespaceInfo).toBuffer();
}

export function decodeVersionResponse(data: Uint8Array): HdfsNamespaceInfo {
  const root = new ProtobufReader(data);
  let namespaceInfo: ProtobufReader | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = root.nextField()) !== null) {
    if (field.fieldNumber === 1) namespaceInfo = root.readMessage(field);
    else root.skipField(field);
  }
  if (namespaceInfo === undefined) throw new IOException('VersionResponseProto is missing namespace info');

  let buildVersion: string | undefined;
  let hasUnused = false;
  let blockPoolId: string | undefined;
  let storageInfo: HdfsStorageInfo | undefined;
  let softwareVersion: string | undefined;
  let capabilities = 0n;
  let state: number | undefined;
  while ((field = namespaceInfo.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: buildVersion = namespaceInfo.readString(field); break;
      case 2: namespaceInfo.readUInt32(field); hasUnused = true; break;
      case 3: blockPoolId = namespaceInfo.readString(field); break;
      case 4: storageInfo = decodeStorageInfo(namespaceInfo.readMessage(field)); break;
      case 5: softwareVersion = namespaceInfo.readString(field); break;
      case 6: capabilities = namespaceInfo.readUInt64(field); break;
      case 7: state = namespaceInfo.readEnum(field); break;
      default: namespaceInfo.skipField(field);
    }
  }
  if (buildVersion === undefined || !hasUnused || blockPoolId === undefined
    || storageInfo === undefined || softwareVersion === undefined) {
    throw new IOException('NamespaceInfoProto is missing required fields');
  }
  return {
    buildVersion,
    blockPoolId,
    storageInfo,
    softwareVersion,
    capabilities,
    ...(state === undefined ? {} : { state }),
  };
}

export function encodeRegisterDatanodeRequest(info: HdfsDataNodeInfo, namespaceInfo: HdfsNamespaceInfo): Buffer {
  return new ProtobufWriter().writeMessage(1, encodeDatanodeRegistration(info, namespaceInfo)).toBuffer();
}

export function encodeSendHeartbeatRequest(
  info: HdfsDataNodeInfo,
  reports: readonly HdfsDataNodeStorageReport[],
  namespaceInfo: HdfsNamespaceInfo,
  metrics: {
    readonly xceiverCount?: number; readonly xmitsInProgress?: number;
    readonly cacheCapacity?: bigint; readonly cacheUsed?: bigint;
  } = {},
): Buffer {
  const request = new ProtobufWriter().writeMessage(1, encodeDatanodeRegistration(info, namespaceInfo));
  for (const report of reports) {
    request.writeMessage(2, encodeStorageReport(report));
  }
  if (metrics.xmitsInProgress !== undefined) request.writeUInt32(3, metrics.xmitsInProgress);
  if (metrics.xceiverCount !== undefined) request.writeUInt32(4, metrics.xceiverCount);
  if (metrics.cacheCapacity !== undefined) request.writeUInt64(6, metrics.cacheCapacity);
  if (metrics.cacheUsed !== undefined) request.writeUInt64(7, metrics.cacheUsed);
  return request.toBuffer();
}

export function encodeBlockReportRequest(
  info: HdfsDataNodeInfo,
  blockPoolId: string,
  storageUuid: string,
  blocks: readonly HdfsDataNodeBlockReport[],
  namespaceInfo: HdfsNamespaceInfo,
  storageType = HdfsStorageType.DISK,
): Buffer {
  const storage = new ProtobufWriter()
    .writeString(1, storageUuid)
    .writeEnum(3, storageType);
  const storageReport = new ProtobufWriter().writeMessage(1, storage);
  const finalized = blocks.filter((block) => (
    block.state === undefined || block.state === HdfsDataNodeReplicaState.FINALIZED
  ));
  const underConstruction = blocks.filter((block) => (
    block.state !== undefined && block.state !== HdfsDataNodeReplicaState.FINALIZED
  ));
  storageReport
    .writeUInt64(2, finalized.length)
    .writeUInt64(2, underConstruction.length);
  for (const block of finalized) {
    storageReport
      .writeUInt64(2, block.blockId)
      .writeUInt64(2, block.numBytes)
      .writeUInt64(2, block.generationStamp);
  }
  storageReport
    .writeInt64(2, -1n)
    .writeInt64(2, -1n)
    .writeInt64(2, -1n);
  for (const block of underConstruction) {
    storageReport
      .writeUInt64(2, block.blockId)
      .writeUInt64(2, block.numBytes)
      .writeUInt64(2, block.generationStamp)
      .writeUInt64(2, block.state!);
  }
  const context = new ProtobufWriter()
    .writeInt32(1, 1)
    .writeInt32(2, 0)
    .writeInt64(3, BigInt(Date.now()))
    .writeUInt64(4, 0n);
  return new ProtobufWriter()
    .writeMessage(1, encodeDatanodeRegistration(info, namespaceInfo))
    .writeString(2, blockPoolId)
    .writeMessage(3, storageReport)
    .writeMessage(4, context)
    .toBuffer();
}

export function decodeBlockReportRequest(data: Uint8Array): HdfsDataNodeFullBlockReport {
  const root = new ProtobufReader(data);
  let registration: ProtobufReader | undefined;
  let decodedRegistration: HdfsDataNodeRegistration | undefined;
  let blockPoolId: string | undefined;
  const reports: HdfsDataNodeStorageBlockReport[] = [];
  let context: HdfsBlockReportContext | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = root.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: registration = root.readMessage(field); decodedRegistration = decodeDatanodeRegistration(registration); break;
      case 2: blockPoolId = root.readString(field); break;
      case 3: {
        reports.push(decodeStorageBlockReport(root.readMessage(field)));
        break;
      }
      case 4: context = decodeBlockReportContext(root.readMessage(field)); break;
      default: root.skipField(field);
    }
  }
  if (registration === undefined || decodedRegistration === undefined || blockPoolId === undefined || reports.length === 0) {
    throw new IOException('BlockReportRequestProto is missing required fields');
  }
  if (new Set(reports.map((report) => report.storageUuid)).size !== reports.length) {
    throw new IOException('BlockReportRequestProto repeats a storage UUID');
  }
  return {
    info: decodedRegistration.info,
    storageInfo: decodedRegistration.storageInfo,
    blockPoolId,
    reports,
    ...(context === undefined ? {} : { context }),
  };
}

function decodeBlockReportContext(message: ProtobufReader): HdfsBlockReportContext {
  let totalRpcs: number | undefined;
  let currentRpc: number | undefined;
  let reportId: bigint | undefined;
  let leaseId = 0n;
  for (let field = message.nextField(); field !== null; field = message.nextField()) {
    if (field.fieldNumber === 1) totalRpcs = message.readInt32(field);
    else if (field.fieldNumber === 2) currentRpc = message.readInt32(field);
    else if (field.fieldNumber === 3) reportId = message.readUInt64(field);
    else if (field.fieldNumber === 4) leaseId = message.readUInt64(field);
    else message.skipField(field);
  }
  if (totalRpcs === undefined || currentRpc === undefined || reportId === undefined) {
    throw new IOException('BlockReportContextProto is missing required fields');
  }
  return { totalRpcs, currentRpc, reportId, leaseId };
}

export function encodeBlockReceivedAndDeletedRequest(
  info: HdfsDataNodeInfo, namespaceInfo: HdfsNamespaceInfo, blockPoolId: string,
  reports: HdfsDataNodeIncrementalBlockReport['reports'],
): Buffer {
  const request = new ProtobufWriter().writeMessage(1, encodeDatanodeRegistration(info, namespaceInfo))
    .writeString(2, blockPoolId);
  for (const report of reports) {
    const storage = new ProtobufWriter().writeString(1, report.storageUuid);
    if (report.storageState !== undefined) storage.writeEnum(2, report.storageState);
    if (report.storageType !== undefined) storage.writeEnum(3, report.storageType);
    const entry = new ProtobufWriter().writeString(1, report.storageUuid).writeMessage(3, storage);
    for (const change of report.blocks) {
      const block = new ProtobufWriter().writeUInt64(1, change.block.blockId)
        .writeUInt64(2, change.block.generationStamp).writeUInt64(3, change.block.numBytes);
      const info = new ProtobufWriter().writeMessage(1, block).writeEnum(3, change.status);
      if (change.deleteHint !== undefined) info.writeString(2, change.deleteHint);
      entry.writeMessage(2, info);
    }
    request.writeMessage(3, entry);
  }
  return request.toBuffer();
}

export function decodeBlockReceivedAndDeletedRequest(data: Uint8Array): HdfsDataNodeIncrementalBlockReport {
  const root = new ProtobufReader(data);
  let registration: HdfsDataNodeRegistration | undefined;
  let blockPoolId: string | undefined;
  const reports: HdfsDataNodeIncrementalBlockReport['reports'][number][] = [];
  for (let field = root.nextField(); field !== null; field = root.nextField()) {
    if (field.fieldNumber === 1) registration = decodeDatanodeRegistration(root.readMessage(field));
    else if (field.fieldNumber === 2) blockPoolId = root.readString(field);
    else if (field.fieldNumber === 3) reports.push(decodeStorageReceivedDeletedBlocks(root.readMessage(field)));
    else root.skipField(field);
  }
  if (registration === undefined || blockPoolId === undefined) {
    throw new IOException('BlockReceivedAndDeletedRequestProto is missing required fields');
  }
  return { info: registration.info, storageInfo: registration.storageInfo, blockPoolId, reports };
}

export function decodeRegisterDatanodeRequest(data: Uint8Array): HdfsDataNodeRegistration {
  const root = new ProtobufReader(data);
  let registration: ProtobufReader | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = root.nextField()) !== null) {
    if (field.fieldNumber === 1) registration = root.readMessage(field);
    else root.skipField(field);
  }
  if (registration === undefined) throw new IOException('RegisterDatanodeRequestProto is missing registration');
  return decodeDatanodeRegistration(registration);
}

export function decodeDataNodeErrorReportRequest(data: Uint8Array): {
  readonly registration: HdfsDataNodeRegistration;
  readonly errorCode: number;
  readonly message: string;
} {
  const root = new ProtobufReader(data);
  let registration: HdfsDataNodeRegistration | undefined;
  let errorCode: number | undefined;
  let message: string | undefined;
  for (let field = root.nextField(); field !== null; field = root.nextField()) {
    if (field.fieldNumber === 1) registration = decodeDatanodeRegistration(root.readMessage(field));
    else if (field.fieldNumber === 2) errorCode = root.readUInt32(field);
    else if (field.fieldNumber === 3) message = root.readString(field);
    else root.skipField(field);
  }
  if (registration === undefined || errorCode === undefined || message === undefined) {
    throw new IOException('ErrorReportRequestProto is missing required fields');
  }
  return { registration, errorCode, message };
}

export function decodeSendHeartbeatRequest(data: Uint8Array): HdfsDataNodeHeartbeat {
  const root = new ProtobufReader(data);
  let registration: ProtobufReader | undefined;
  let decodedRegistration: HdfsDataNodeRegistration | undefined;
  const reports: HdfsDataNodeStorageReport[] = [];
  let xceiverCount = 0;
  let xmitsInProgress = 0;
  let cacheCapacity = 0n;
  let cacheUsed = 0n;
  let requestsBlockReportLease = false;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = root.nextField()) !== null) {
    if (field.fieldNumber === 1) {
      registration = root.readMessage(field);
      decodedRegistration = decodeDatanodeRegistration(registration);
    }
    else if (field.fieldNumber === 2) reports.push(decodeStorageReport(root.readMessage(field)));
    else if (field.fieldNumber === 3) xmitsInProgress = root.readUInt32(field);
    else if (field.fieldNumber === 4) xceiverCount = root.readUInt32(field);
    else if (field.fieldNumber === 6) cacheCapacity = root.readUInt64(field);
    else if (field.fieldNumber === 7) cacheUsed = root.readUInt64(field);
    else if (field.fieldNumber === 9) requestsBlockReportLease = root.readBool(field);
    else root.skipField(field);
  }
  if (registration === undefined || decodedRegistration === undefined) {
    throw new IOException('HeartbeatRequestProto is missing registration');
  }
  return {
    info: decodedRegistration.info, storageInfo: decodedRegistration.storageInfo, reports,
    xceiverCount, xmitsInProgress, cacheCapacity, cacheUsed, requestsBlockReportLease,
  };
}

export function encodeRegisterDatanodeResponse(data: Uint8Array, keys?: HdfsExportedBlockKeys): Buffer {
  if (keys !== undefined) {
    const registration = decodeRegisterDatanodeRequest(data);
    return new ProtobufWriter().writeMessage(1, encodeDatanodeRegistration(
      registration.info, { storageInfo: registration.storageInfo }, keys, registration.softwareVersion,
    )).toBuffer();
  }
  const request = new ProtobufReader(data);
  let registration: Buffer | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = request.nextField()) !== null) {
    if (field.fieldNumber === 1) registration = request.readBytes(field);
    else request.skipField(field);
  }
  if (registration === undefined) throw new IOException('RegisterDatanodeRequestProto is missing registration');
  return new ProtobufWriter().writeMessage(1, registration).toBuffer();
}

export function decodeSendHeartbeatResponse(data: Uint8Array): HdfsDataNodeHeartbeatCommands {
  const root = new ProtobufReader(data);
  let hasHaStatus = false;
  let register = false;
  const invalidations: HdfsDataNodeInvalidation[] = [];
  const transfers: HdfsDataNodeBlockTransfer[] = [];
  const recoveries: HdfsRecoveringBlock[] = [];
  const reconstructions: HdfsDataNodeErasureCodingReconstruction[] = [];
  const cacheCommands: HdfsDataNodeCacheCommand[] = [];
  let blockKeys: HdfsExportedBlockKeys | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = root.nextField()) !== null) {
    if (field.fieldNumber === 1) {
      const command = decodeDatanodeCommand(root.readMessage(field));
      if (command?.kind === 'REGISTER') register = true;
      else if (command?.kind === 'INVALIDATE') invalidations.push(command.value);
      else if (command?.kind === 'TRANSFER') transfers.push(command.value);
      else if (command?.kind === 'RECOVERY') recoveries.push(...command.value);
      else if (command?.kind === 'RECONSTRUCT') reconstructions.push(...command.value);
      else if (command?.kind === 'CACHE_COMMAND') cacheCommands.push(command.value);
      else if (command?.kind === 'KEY_UPDATE') blockKeys = command.value;
    } else if (field.fieldNumber === 2) {
      const haStatus = root.readMessage(field);
      let hasState = false;
      let hasTxId = false;
      let statusField: ReturnType<ProtobufReader['nextField']>;
      while ((statusField = haStatus.nextField()) !== null) {
        if (statusField.fieldNumber === 1) { haStatus.readEnum(statusField); hasState = true; }
        else if (statusField.fieldNumber === 2) { haStatus.readUInt64(statusField); hasTxId = true; }
        else haStatus.skipField(statusField);
      }
      if (!hasState || !hasTxId) throw new IOException('NNHAStatusHeartbeatProto is missing required fields');
      hasHaStatus = true;
    } else root.skipField(field);
  }
  if (!hasHaStatus) throw new IOException('HeartbeatResponseProto is missing haStatus');
  return { register, invalidations, transfers, recoveries, reconstructions, cacheCommands, ...(blockKeys === undefined ? {} : { blockKeys }) };
}

export function encodeSendHeartbeatResponse(
  invalidations: readonly HdfsDataNodeInvalidation[] = [],
  transfers: readonly HdfsDataNodeBlockTransfer[] = [],
  recoveries: readonly HdfsRecoveringBlock[] = [],
  register = false,
  reconstructions: readonly HdfsDataNodeErasureCodingReconstruction[] = [],
  blockKeys?: HdfsExportedBlockKeys,
  cacheCommands: readonly HdfsDataNodeCacheCommand[] = [],
  blockReportLeaseId?: bigint,
): Buffer {
  const haStatus = new ProtobufWriter().writeEnum(1, 0).writeUInt64(2, 0n);
  const response = new ProtobufWriter().writeMessage(2, haStatus);
  if (blockReportLeaseId !== undefined) response.writeUInt64(5, blockReportLeaseId);
  if (register) {
    return response.writeMessage(1, new ProtobufWriter()
      .writeEnum(1, 5)
      .writeMessage(7, Buffer.alloc(0))).toBuffer();
  }
  if (blockKeys !== undefined) {
    response.writeMessage(1, new ProtobufWriter().writeEnum(1, 4)
      .writeMessage(6, new ProtobufWriter().writeMessage(1, encodeHdfsExportedBlockKeys(blockKeys))));
  }
  for (const command of cacheCommands) {
    const blockIds = new ProtobufWriter().writeEnum(1, command.action === 'CACHE' ? 1 : 2)
      .writeString(2, command.blockPoolId);
    writePackedBlockIds(blockIds, 3, command.blockIds);
    response.writeMessage(1, new ProtobufWriter().writeEnum(1, 8).writeMessage(8, blockIds));
  }
  for (const invalidation of invalidations) {
    const blockCommand = new ProtobufWriter()
      .writeEnum(1, 2)
      .writeString(2, invalidation.blockPoolId);
    for (const block of invalidation.blocks) {
      blockCommand.writeMessage(3, new ProtobufWriter()
        .writeUInt64(1, block.blockId)
        .writeUInt64(2, block.generationStamp)
        .writeUInt64(3, block.numBytes));
    }
    response.writeMessage(1, new ProtobufWriter()
      .writeEnum(1, 1)
      .writeMessage(3, blockCommand));
  }
  for (const transfer of transfers) {
    const blockCommand = new ProtobufWriter()
      .writeEnum(1, 1)
      .writeString(2, transfer.blockPoolId);
    for (const blockTransfer of transfer.blocks) {
      blockCommand.writeMessage(3, new ProtobufWriter()
        .writeUInt64(1, blockTransfer.block.blockId)
        .writeUInt64(2, blockTransfer.block.generationStamp)
        .writeUInt64(3, blockTransfer.block.numBytes));
      const datanodes = new ProtobufWriter();
      const storageUuids = new ProtobufWriter();
      const storageTypes = new ProtobufWriter();
      for (const target of blockTransfer.targets) {
        datanodes.writeMessage(1, encodeDatanodeInfo(target.info));
        storageUuids.writeString(1, target.storageUuid);
        storageTypes.writeEnum(1, target.storageType);
      }
      blockCommand
        .writeMessage(4, datanodes)
        .writeMessage(5, storageUuids)
        .writeMessage(6, storageTypes);
    }
    response.writeMessage(1, new ProtobufWriter()
      .writeEnum(1, 1)
      .writeMessage(3, blockCommand));
  }
  if (recoveries.length > 0) {
    const recoveryCommand = new ProtobufWriter();
    for (const recovery of recoveries) {
      recoveryCommand.writeMessage(1, encodeRecoveringBlockProto(recovery));
    }
    response.writeMessage(1, new ProtobufWriter()
      .writeEnum(1, 2)
      .writeMessage(4, recoveryCommand));
  }
  if (reconstructions.length > 0) {
    const command = new ProtobufWriter();
    for (const reconstruction of reconstructions) {
      command.writeMessage(1, encodeErasureCodingReconstruction(reconstruction));
    }
    response.writeMessage(1, new ProtobufWriter().writeEnum(1, 9).writeMessage(9, command));
  }
  return response.toBuffer();
}

export function encodeBlockReportResponse(): Buffer {
  return Buffer.alloc(0);
}

export function encodeCommitBlockSynchronizationRequest(
  request: HdfsCommitBlockSynchronizationRequest,
): Buffer {
  const message = new ProtobufWriter()
    .writeMessage(1, new ProtobufWriter()
      .writeString(1, request.blockPoolId)
      .writeUInt64(2, request.blockId)
      .writeUInt64(3, request.generationStamp)
      .writeUInt64(4, request.numBytes))
    .writeUInt64(2, request.newGenerationStamp)
    .writeUInt64(3, request.newLength)
    .writeBool(4, request.closeFile)
    .writeBool(5, request.deleteBlock);
  for (const target of request.targets) {
    message
      .writeMessage(6, encodeDatanodeId(target.info))
      .writeString(7, target.storageUuid);
  }
  return message.toBuffer();
}

function encodeStorageInfo(info: HdfsStorageInfo): Buffer {
  return new ProtobufWriter()
    .writeUInt32(1, info.layoutVersion >>> 0)
    .writeUInt32(2, info.namespaceId)
    .writeString(3, info.clusterId)
    .writeUInt64(4, info.cTime)
    .toBuffer();
}

function decodeStorageInfo(message: ProtobufReader): HdfsStorageInfo {
  let layoutVersion: number | undefined;
  let namespaceId: number | undefined;
  let clusterId: string | undefined;
  let cTime: bigint | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: layoutVersion = message.readInt32(field); break;
      case 2: namespaceId = message.readUInt32(field); break;
      case 3: clusterId = message.readString(field); break;
      case 4: cTime = message.readUInt64(field); break;
      default: message.skipField(field);
    }
  }
  if (layoutVersion === undefined || namespaceId === undefined || clusterId === undefined || cTime === undefined) {
    throw new IOException('StorageInfoProto is missing required fields');
  }
  return { layoutVersion, namespaceId, clusterId, cTime };
}

function encodeDatanodeRegistration(
  info: HdfsDataNodeInfo, namespaceInfo: Pick<HdfsNamespaceInfo, 'storageInfo'>,
  blockKeys?: HdfsExportedBlockKeys, softwareVersion = HDFS_SOFTWARE_VERSION,
): Buffer {
  const storageInfo = new ProtobufWriter()
    .writeUInt32(1, HDFS_DATANODE_LAYOUT_VERSION >>> 0)
    .writeUInt32(2, namespaceInfo.storageInfo.namespaceId)
    .writeString(3, namespaceInfo.storageInfo.clusterId)
    .writeUInt64(4, namespaceInfo.storageInfo.cTime);
  const keys = encodeHdfsExportedBlockKeys(blockKeys ?? {
    enabled: false, updateInterval: 0n, tokenLifetime: 0n,
    currentKey: { id: 0, expiryDate: 0n, key: Buffer.alloc(0) }, allKeys: [],
  });
  return new ProtobufWriter()
    .writeMessage(1, encodeDatanodeId(info))
    .writeMessage(2, storageInfo)
    .writeMessage(3, keys)
    .writeString(4, softwareVersion)
    .toBuffer();
}

function encodeDatanodeId(info: HdfsDataNodeInfo): Buffer {
  return new ProtobufWriter()
    .writeString(1, info.ipAddress)
    .writeString(2, info.hostName)
    .writeString(3, info.datanodeUuid)
    .writeUInt32(4, info.xferPort)
    .writeUInt32(5, info.infoPort)
    .writeUInt32(6, info.ipcPort)
    .toBuffer();
}

function decodeDatanodeRegistration(registration: ProtobufReader): HdfsDataNodeRegistration {
  let info: HdfsDataNodeInfo | undefined;
  let storageInfo: HdfsStorageInfo | undefined;
  let softwareVersion: string | undefined;
  let blockKeys: HdfsExportedBlockKeys | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = registration.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: info = decodeDatanodeIdMessage(registration.readMessage(field)); break;
      case 2: storageInfo = decodeStorageInfo(registration.readMessage(field)); break;
      case 3: blockKeys = decodeHdfsExportedBlockKeys(registration.readBytes(field)); break;
      case 4: softwareVersion = registration.readString(field); break;
      default: registration.skipField(field);
    }
  }
  if (info === undefined || storageInfo === undefined || blockKeys === undefined || softwareVersion === undefined) {
    throw new IOException('DatanodeRegistrationProto is missing required fields');
  }
  return { info, storageInfo, softwareVersion, blockKeys };
}

function decodeDatanodeIdMessage(message: ProtobufReader): HdfsDataNodeInfo {
  let ipAddress: string | undefined;
  let hostName: string | undefined;
  let datanodeUuid: string | undefined;
  let xferPort: number | undefined;
  let infoPort: number | undefined;
  let ipcPort: number | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: ipAddress = message.readString(field); break;
      case 2: hostName = message.readString(field); break;
      case 3: datanodeUuid = message.readString(field); break;
      case 4: xferPort = message.readUInt32(field); break;
      case 5: infoPort = message.readUInt32(field); break;
      case 6: ipcPort = message.readUInt32(field); break;
      default: message.skipField(field);
    }
  }
  if (ipAddress === undefined || hostName === undefined || datanodeUuid === undefined
    || xferPort === undefined || infoPort === undefined || ipcPort === undefined) {
    throw new IOException('DatanodeIDProto is missing required fields');
  }
  return { ipAddress, hostName, datanodeUuid, xferPort, infoPort, ipcPort };
}

export function encodeStorageReport(report: HdfsDataNodeStorageReport): Buffer {
  const storage = new ProtobufWriter()
    .writeString(1, report.storageUuid)
    .writeEnum(3, report.storageType);
  if (report.storageState !== undefined) storage.writeEnum(2, report.storageState);
  const writer = new ProtobufWriter()
    .writeString(1, report.storageUuid)
    .writeUInt64(3, report.capacity)
    .writeUInt64(4, report.dfsUsed)
    .writeUInt64(5, report.remaining)
    .writeUInt64(6, report.blockPoolUsed)
    .writeMessage(7, storage);
  if (report.failed !== undefined) writer.writeBool(2, report.failed);
  if (report.nonDfsUsed !== undefined) writer.writeUInt64(8, report.nonDfsUsed);
  if (report.mount !== undefined) writer.writeString(9, report.mount);
  return writer.toBuffer();
}

export function decodeStorageReport(message: ProtobufReader): HdfsDataNodeStorageReport {
  let storageUuid: string | undefined;
  let capacity = 0n;
  let dfsUsed = 0n;
  let remaining = 0n;
  let blockPoolUsed = 0n;
  let storageType = HdfsStorageType.DISK;
  let failed: boolean | undefined;
  let storageState: HdfsDataNodeStorageState | undefined;
  let nonDfsUsed: bigint | undefined;
  let mount: string | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: storageUuid = message.readString(field); break;
      case 2: failed = message.readBool(field); break;
      case 3: capacity = message.readUInt64(field); break;
      case 4: dfsUsed = message.readUInt64(field); break;
      case 5: remaining = message.readUInt64(field); break;
      case 6: blockPoolUsed = message.readUInt64(field); break;
      case 7: {
        const storage = decodeStorageDescriptor(message.readMessage(field));
        storageUuid = storage.storageUuid;
        storageType = storage.storageType;
        storageState = storage.storageState;
        break;
      }
      case 8: nonDfsUsed = message.readUInt64(field); break;
      case 9: mount = message.readString(field); break;
      default: message.skipField(field);
    }
  }
  if (storageUuid === undefined || storageUuid.length === 0) {
    throw new IOException('StorageReportProto is missing storageUuid');
  }
  return {
    storageUuid, storageType, capacity, dfsUsed, remaining, blockPoolUsed,
    ...(failed === undefined ? {} : { failed }),
    ...(storageState === undefined ? {} : { storageState }),
    ...(nonDfsUsed === undefined ? {} : { nonDfsUsed }),
    ...(mount === undefined ? {} : { mount }),
  };
}

function decodeStorageBlockReport(message: ProtobufReader): {
  readonly storageUuid: string;
  readonly storageType: HdfsStorageType;
  readonly storageState?: HdfsDataNodeStorageState;
  readonly blocks: readonly HdfsDataNodeBlockReport[];
} {
  let storageUuid: string | undefined;
  let storageType = HdfsStorageType.DISK;
  let storageState: HdfsDataNodeStorageState | undefined;
  const encodedBlocks: bigint[] = [];
  const blockBuffers: Buffer[] = [];
  let numberOfBlocks: bigint | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    if (field.fieldNumber === 1) {
      const storage = decodeStorageDescriptor(message.readMessage(field));
      storageUuid = storage.storageUuid;
      storageType = storage.storageType;
      storageState = storage.storageState;
    }
    else if (field.fieldNumber === 2) {
      if (field.wireType === 2) {
        for (const value of decodePackedUInt64(message.readBytes(field))) encodedBlocks.push(value);
      }
      else encodedBlocks.push(message.readUInt64(field));
    } else if (field.fieldNumber === 3) numberOfBlocks = message.readUInt64(field);
    else if (field.fieldNumber === 4) blockBuffers.push(message.readBytes(field));
    else message.skipField(field);
  }
  if (storageUuid === undefined || storageUuid.length === 0) {
    throw new IOException('StorageBlockReportProto is missing storageUuid');
  }
  if (numberOfBlocks !== undefined) {
    if (encodedBlocks.length !== 0 || numberOfBlocks > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new IOException('Storage block report has inconsistent buffer fields');
    }
    const values = decodePackedUInt64(Buffer.concat(blockBuffers));
    if (BigInt(values.length) !== numberOfBlocks * 4n) {
      throw new IOException('Storage block report buffer has an invalid block count');
    }
    const blocks: HdfsDataNodeBlockReport[] = [];
    for (let index = 0; index < values.length; index += 4) {
      const encodedId = values[index]!;
      const state = values[index + 3]! & 0xfn;
      if (state > BigInt(HdfsDataNodeReplicaState.TEMPORARY)) {
        throw new IOException(`Storage block report has an invalid replica state: ${state}`);
      }
      blocks.push({
        blockId: BigInt.asUintN(64, (encodedId >> 1n) ^ -(encodedId & 1n)),
        numBytes: values[index + 1]! & 0xffff_ffff_ffffn,
        generationStamp: values[index + 2]!,
        state: Number(state) as HdfsDataNodeReplicaState,
      });
    }
    return { storageUuid, storageType, blocks, ...(storageState === undefined ? {} : { storageState }) };
  }
  if (blockBuffers.length !== 0) throw new IOException('Storage block report is missing numberOfBlocks');
  if (encodedBlocks.length < 2) throw new IOException('Storage block report is missing finalized and under-construction counts');
  const finalizedCountValue = BigInt.asIntN(64, encodedBlocks[0]!);
  const underConstructionCountValue = BigInt.asIntN(64, encodedBlocks[1]!);
  if (finalizedCountValue < 0n || underConstructionCountValue < 0n
    || finalizedCountValue > BigInt(Number.MAX_SAFE_INTEGER)
    || underConstructionCountValue > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new IOException('Storage block report has invalid block counts');
  }
  const finalizedCount = Number(finalizedCountValue);
  const underConstructionCount = Number(underConstructionCountValue);
  const expectedValues = 2 + finalizedCount * 3 + 3 + underConstructionCount * 4;
  const emptyReport = finalizedCount === 0 && underConstructionCount === 0 && encodedBlocks.length === 2;
  if (!emptyReport && encodedBlocks.length !== expectedValues) {
    throw new IOException(`Storage block report contains ${encodedBlocks.length} values; expected ${expectedValues}`);
  }
  const blocks: HdfsDataNodeBlockReport[] = [];
  for (let index = 2; index < 2 + finalizedCount * 3; index += 3) {
    blocks.push({
      blockId: BigInt.asUintN(64, encodedBlocks[index]!),
      numBytes: BigInt.asUintN(64, encodedBlocks[index + 1]!),
      generationStamp: BigInt.asUintN(64, encodedBlocks[index + 2]!),
    });
  }
  const delimiterOffset = 2 + finalizedCount * 3;
  if (emptyReport) return { storageUuid, storageType, blocks, ...(storageState === undefined ? {} : { storageState }) };
  if (BigInt.asIntN(64, encodedBlocks[delimiterOffset]!) !== -1n
    || BigInt.asIntN(64, encodedBlocks[delimiterOffset + 1]!) !== -1n
    || BigInt.asIntN(64, encodedBlocks[delimiterOffset + 2]!) !== -1n) {
    throw new IOException('Storage block report has an invalid under-construction delimiter');
  }
  for (let index = delimiterOffset + 3; index < encodedBlocks.length; index += 4) {
    const state = BigInt.asIntN(64, encodedBlocks[index + 3]!);
    if (state < BigInt(HdfsDataNodeReplicaState.RBW)
      || state > BigInt(HdfsDataNodeReplicaState.TEMPORARY)) {
      throw new IOException(`Storage block report has an invalid replica state: ${state}`);
    }
    blocks.push({
      blockId: BigInt.asUintN(64, encodedBlocks[index]!),
      numBytes: BigInt.asUintN(64, encodedBlocks[index + 1]!),
      generationStamp: BigInt.asUintN(64, encodedBlocks[index + 2]!),
      state: Number(state) as HdfsDataNodeReplicaState,
    });
  }
  return { storageUuid, storageType, blocks, ...(storageState === undefined ? {} : { storageState }) };
}

function decodeStorageReceivedDeletedBlocks(message: ProtobufReader): HdfsDataNodeIncrementalBlockReport['reports'][number] {
  let legacyStorageUuid: string | undefined;
  let storageUuid: string | undefined;
  let storageType: HdfsStorageType | undefined;
  let storageState: HdfsDataNodeStorageState | undefined;
  const blocks: HdfsDataNodeIncrementalBlockReport['reports'][number]['blocks'][number][] = [];
  for (let field = message.nextField(); field !== null; field = message.nextField()) {
    if (field.fieldNumber === 1) legacyStorageUuid = message.readString(field);
    else if (field.fieldNumber === 2) {
      const entry = message.readMessage(field);
      let block: HdfsDataNodeBlockReport | undefined;
      let status: HdfsReceivedDeletedBlockStatus | undefined;
      let deleteHint: string | undefined;
      for (let tag = entry.nextField(); tag !== null; tag = entry.nextField()) {
        if (tag.fieldNumber === 1) block = decodeBlockProto(entry.readMessage(tag));
        else if (tag.fieldNumber === 2) deleteHint = entry.readString(tag);
        else if (tag.fieldNumber === 3) status = entry.readEnum(tag) as HdfsReceivedDeletedBlockStatus;
        else entry.skipField(tag);
      }
      if (block === undefined || status === undefined || ![1, 2, 3].includes(status)) {
        throw new IOException('ReceivedDeletedBlockInfoProto is missing a valid block or status');
      }
      blocks.push({ block, status, ...(deleteHint === undefined ? {} : { deleteHint }) });
    } else if (field.fieldNumber === 3) {
      const storage = decodeStorageDescriptor(message.readMessage(field));
      storageUuid = storage.storageUuid;
      storageType = storage.storageType;
      storageState = storage.storageState;
    } else message.skipField(field);
  }
  storageUuid ??= legacyStorageUuid;
  if (storageUuid === undefined || storageUuid.length === 0) throw new IOException('Incremental report is missing storage UUID');
  return {
    storageUuid, blocks,
    ...(storageType === undefined ? {} : { storageType }),
    ...(storageState === undefined ? {} : { storageState }),
  };
}

function encodeErasureCodingReconstruction(value: HdfsDataNodeErasureCodingReconstruction): Buffer {
  const sources = new ProtobufWriter();
  const targets = new ProtobufWriter();
  const storageUuids = new ProtobufWriter();
  const storageTypes = new ProtobufWriter();
  for (const source of value.sources) sources.writeMessage(1, encodeDatanodeInfo(source.info));
  const orderedTargets = [...value.targets].sort((left, right) => left.index - right.index);
  for (const target of orderedTargets) {
    targets.writeMessage(1, encodeDatanodeInfo(target.info));
    storageUuids.writeString(1, target.storageUuid);
    storageTypes.writeEnum(1, target.storageType);
  }
  const live = new Set(value.sources.map((source) => source.index));
  const targetIndices = new Set(orderedTargets.map((target) => target.index));
  const excluded: number[] = [];
  for (let index = 0; index < value.policy.schema.dataUnits + value.policy.schema.parityUnits; index += 1) {
    if (!live.has(index) && !targetIndices.has(index)) excluded.push(index);
  }
  return new ProtobufWriter()
    .writeMessage(1, encodeExtendedBlock(value))
    .writeMessage(2, sources)
    .writeMessage(3, targets)
    .writeMessage(4, storageUuids)
    .writeMessage(5, storageTypes)
    .writeBytes(6, Buffer.from(value.sources.map((source) => source.index)))
    .writeMessage(7, encodeHdfsErasureCodingPolicyProto(value.policy))
    .writeBytes(8, Buffer.from(excluded))
    .toBuffer();
}

function decodeErasureCodingReconstruction(message: ProtobufReader): HdfsDataNodeErasureCodingReconstruction {
  let block: ReturnType<typeof decodeExtendedBlock> | undefined;
  let policy: HdfsErasureCodingPolicy | undefined;
  let sources: HdfsDataNodeInfo[] | undefined;
  let targets: HdfsDataNodeInfo[] | undefined;
  let storageUuids: string[] | undefined;
  let storageTypes: number[] | undefined;
  let liveIndices: Buffer | undefined;
  let excludedIndices: Buffer = Buffer.alloc(0);
  for (let field = message.nextField(); field !== null; field = message.nextField()) {
    if (field.fieldNumber === 1) block = decodeExtendedBlock(message.readMessage(field));
    else if (field.fieldNumber === 2) sources = decodeDatanodeInfoGroup(message.readMessage(field));
    else if (field.fieldNumber === 3) targets = decodeDatanodeInfoGroup(message.readMessage(field));
    else if (field.fieldNumber === 4) storageUuids = decodeStorageUuidGroup(message.readMessage(field));
    else if (field.fieldNumber === 5) storageTypes = decodeStorageTypeGroup(message.readMessage(field));
    else if (field.fieldNumber === 6) liveIndices = message.readBytes(field);
    else if (field.fieldNumber === 7) policy = decodeHdfsErasureCodingPolicyProto(message.readBytes(field));
    else if (field.fieldNumber === 8) excludedIndices = message.readBytes(field);
    else message.skipField(field);
  }
  if (block === undefined || policy === undefined || sources === undefined || targets === undefined
    || storageUuids === undefined || storageTypes === undefined || liveIndices === undefined
    || sources.length !== liveIndices.length || targets.length !== storageUuids.length
    || targets.length !== storageTypes.length || targets.length === 0) {
    throw new IOException('BlockECReconstructionInfoProto has inconsistent required fields');
  }
  const totalUnits = policy.schema.dataUnits + policy.schema.parityUnits;
  if ([...liveIndices, ...excludedIndices].some((index) => index >= totalUnits)) {
    throw new IOException('BlockECReconstructionInfoProto contains an invalid block index');
  }
  const unavailable = new Set([...liveIndices, ...excludedIndices]);
  const targetIndices: number[] = [];
  for (let index = 0; index < totalUnits && targetIndices.length < targets.length; index += 1) {
    if (!unavailable.has(index) && getHdfsStripedInternalBlockLength(block.numBytes, policy, index) > 0n) {
      targetIndices.push(index);
    }
  }
  if (targetIndices.length !== targets.length) {
    throw new IOException('BlockECReconstructionInfoProto has too few missing block indices');
  }
  return {
    ...block, policy,
    sources: sources.map((info, index) => ({ info, index: liveIndices![index]! })),
    targets: targets.map((info, index) => ({
      info, index: targetIndices[index]!, storageUuid: storageUuids![index]!, storageType: storageTypes![index]!,
    })),
  };
}

function decodeDatanodeCommand(message: ProtobufReader):
  | { readonly kind: 'REGISTER' }
  | { readonly kind: 'INVALIDATE'; readonly value: HdfsDataNodeInvalidation }
  | { readonly kind: 'TRANSFER'; readonly value: HdfsDataNodeBlockTransfer }
  | { readonly kind: 'RECOVERY'; readonly value: readonly HdfsRecoveringBlock[] }
  | { readonly kind: 'RECONSTRUCT'; readonly value: readonly HdfsDataNodeErasureCodingReconstruction[] }
  | { readonly kind: 'KEY_UPDATE'; readonly value: HdfsExportedBlockKeys }
  | { readonly kind: 'CACHE_COMMAND'; readonly value: HdfsDataNodeCacheCommand }
  | undefined {
  let commandType: number | undefined;
  let blockCommand: ProtobufReader | undefined;
  let recoveryCommand: ProtobufReader | undefined;
  let reconstructionCommand: ProtobufReader | undefined;
  let keyUpdate: ProtobufReader | undefined;
  let blockIdCommand: ProtobufReader | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    if (field.fieldNumber === 1) commandType = message.readEnum(field);
    else if (field.fieldNumber === 3) blockCommand = message.readMessage(field);
    else if (field.fieldNumber === 4) recoveryCommand = message.readMessage(field);
    else if (field.fieldNumber === 6) keyUpdate = message.readMessage(field);
    else if (field.fieldNumber === 8) blockIdCommand = message.readMessage(field);
    else if (field.fieldNumber === 9) reconstructionCommand = message.readMessage(field);
    else message.skipField(field);
  }
  if (commandType === 5) return { kind: 'REGISTER' };
  if (commandType === 8 && blockIdCommand !== undefined) {
    let action: number | undefined, blockPoolId: string | undefined;
    const blockIds: bigint[] = [];
    for (let tag = blockIdCommand.nextField(); tag !== null; tag = blockIdCommand.nextField()) {
      if (tag.fieldNumber === 1) action = blockIdCommand.readEnum(tag);
      else if (tag.fieldNumber === 2) blockPoolId = blockIdCommand.readString(tag);
      else if (tag.fieldNumber === 3) readPackedBlockIds(blockIdCommand, tag, blockIds);
      else blockIdCommand.skipField(tag);
    }
    if ((action !== 1 && action !== 2) || blockPoolId === undefined) throw new IOException('Invalid BlockIdCommandProto');
    return { kind: 'CACHE_COMMAND', value: { action: action === 1 ? 'CACHE' : 'UNCACHE', blockPoolId, blockIds } };
  }
  if (commandType === 4 && keyUpdate !== undefined) {
    for (let field = keyUpdate.nextField(); field !== null; field = keyUpdate.nextField()) {
      if (field.fieldNumber === 1) return { kind: 'KEY_UPDATE', value: decodeHdfsExportedBlockKeys(keyUpdate.readBytes(field)) };
      keyUpdate.skipField(field);
    }
    throw new IOException('KeyUpdateCommandProto is missing block keys');
  }
  if (commandType === 9 && reconstructionCommand !== undefined) {
    const reconstructions: HdfsDataNodeErasureCodingReconstruction[] = [];
    for (let tag = reconstructionCommand.nextField(); tag !== null; tag = reconstructionCommand.nextField()) {
      if (tag.fieldNumber === 1) reconstructions.push(decodeErasureCodingReconstruction(reconstructionCommand.readMessage(tag)));
      else reconstructionCommand.skipField(tag);
    }
    return { kind: 'RECONSTRUCT', value: reconstructions };
  }
  if (commandType === 2 && recoveryCommand !== undefined) {
    const recoveringBlocks: HdfsRecoveringBlock[] = [];
    while ((field = recoveryCommand.nextField()) !== null) {
      if (field.fieldNumber === 1) {
        const decoded = decodeRecoveringBlockProto(recoveryCommand.readMessage(field).readRemainingBytes());
        recoveringBlocks.push({
          blockPoolId: decoded.block.blockPoolId,
          blockId: decoded.block.blockId,
          generationStamp: decoded.block.generationStamp,
          numBytes: decoded.block.numBytes,
          newGenerationStamp: decoded.newGenerationStamp,
          locations: decoded.block.locations,
          ...(decoded.truncateBlock === undefined ? {} : { truncateBlock: decoded.truncateBlock }),
        });
      } else recoveryCommand.skipField(field);
    }
    return recoveringBlocks.length === 0 ? undefined : { kind: 'RECOVERY', value: recoveringBlocks };
  }
  if (commandType !== 1 || blockCommand === undefined) return undefined;
  let action: number | undefined;
  let blockPoolId: string | undefined;
  const blocks: HdfsDataNodeBlockReport[] = [];
  const datanodeGroups: HdfsDataNodeInfo[][] = [];
  const storageUuidGroups: string[][] = [];
  const storageTypeGroups: number[][] = [];
  while ((field = blockCommand.nextField()) !== null) {
    if (field.fieldNumber === 1) action = blockCommand.readEnum(field);
    else if (field.fieldNumber === 2) blockPoolId = blockCommand.readString(field);
    else if (field.fieldNumber === 3) blocks.push(decodeBlockProto(blockCommand.readMessage(field)));
    else if (field.fieldNumber === 4) datanodeGroups.push(decodeDatanodeInfoGroup(blockCommand.readMessage(field)));
    else if (field.fieldNumber === 5) storageUuidGroups.push(decodeStorageUuidGroup(blockCommand.readMessage(field)));
    else if (field.fieldNumber === 6) storageTypeGroups.push(decodeStorageTypeGroup(blockCommand.readMessage(field)));
    else blockCommand.skipField(field);
  }
  if (blockPoolId === undefined) throw new IOException('BlockCommandProto is missing blockPoolId');
  if (action === 2) return { kind: 'INVALIDATE', value: { blockPoolId, blocks } };
  if (action !== 1) return undefined;
  if (datanodeGroups.length !== blocks.length) {
    throw new IOException('Block transfer command has a different number of target groups and blocks');
  }
  return {
    kind: 'TRANSFER',
    value: {
      blockPoolId,
      blocks: blocks.map((block, index) => {
        const datanodes = datanodeGroups[index]!;
        const storageUuids = storageUuidGroups[index] ?? [];
        const storageTypes = storageTypeGroups[index] ?? [];
        if (storageUuids.length > datanodes.length || storageTypes.length > datanodes.length) {
          throw new IOException('Block transfer command has more target properties than DataNodes');
        }
        return {
          block,
          targets: datanodes.map((info, targetIndex) => ({
            info,
            storageUuid: storageUuids[targetIndex] ?? '',
            storageType: storageTypes[targetIndex] ?? 1,
          })),
        };
      }),
    },
  };
}

function decodeDatanodeInfoGroup(message: ProtobufReader): HdfsDataNodeInfo[] {
  const datanodes: HdfsDataNodeInfo[] = [];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    if (field.fieldNumber === 1) datanodes.push(decodeDatanodeInfo(message.readMessage(field)));
    else message.skipField(field);
  }
  return datanodes;
}

function decodeDatanodeInfo(message: ProtobufReader): HdfsDataNodeInfo {
  let id: HdfsDataNodeInfo | undefined;
  let networkLocation: string | undefined;
  let upgradeDomain: string | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    if (field.fieldNumber === 1) id = decodeDatanodeIdMessage(message.readMessage(field));
    else if (field.fieldNumber === 8) networkLocation = message.readString(field);
    else if (field.fieldNumber === 14) upgradeDomain = message.readString(field);
    else message.skipField(field);
  }
  if (id === undefined) throw new IOException('DatanodeInfoProto is missing datanode ID');
  return {
    ...id,
    ...(networkLocation === undefined ? {} : { networkLocation }),
    ...(upgradeDomain === undefined ? {} : { upgradeDomain }),
  };
}

function decodeStorageUuidGroup(message: ProtobufReader): string[] {
  const storageUuids: string[] = [];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    if (field.fieldNumber === 1) storageUuids.push(message.readString(field));
    else message.skipField(field);
  }
  return storageUuids;
}

function decodeStorageTypeGroup(message: ProtobufReader): number[] {
  const storageTypes: number[] = [];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    if (field.fieldNumber === 1) storageTypes.push(message.readEnum(field));
    else message.skipField(field);
  }
  return storageTypes;
}

function encodeDatanodeInfo(info: HdfsDataNodeInfo): Buffer {
  const datanodeInfo = new ProtobufWriter().writeMessage(1, encodeDatanodeId(info));
  if (info.networkLocation !== undefined) datanodeInfo.writeString(8, info.networkLocation);
  if (info.upgradeDomain !== undefined) datanodeInfo.writeString(14, info.upgradeDomain);
  return datanodeInfo.toBuffer();
}

function decodeBlockProto(message: ProtobufReader): HdfsDataNodeBlockReport {
  let blockId: bigint | undefined;
  let generationStamp: bigint | undefined;
  let numBytes = 0n;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    if (field.fieldNumber === 1) blockId = message.readUInt64(field);
    else if (field.fieldNumber === 2) generationStamp = message.readUInt64(field);
    else if (field.fieldNumber === 3) numBytes = message.readUInt64(field);
    else message.skipField(field);
  }
  if (blockId === undefined || generationStamp === undefined) {
    throw new IOException('BlockProto is missing required fields');
  }
  return { blockId, generationStamp, numBytes };
}

function decodePackedUInt64(data: Uint8Array): bigint[] {
  const values: bigint[] = [];
  let offset = 0;
  while (offset < data.byteLength) {
    let value = 0n;
    let shift = 0n;
    let complete = false;
    for (let index = 0; index < 10; index += 1) {
      if (offset >= data.byteLength) throw new IOException('Packed uint64 field has a truncated varint');
      const byte = data[offset++]!;
      value |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) {
        if (index === 9 && byte > 1) throw new IOException('Packed uint64 field contains an out-of-range value');
        complete = true;
        break;
      }
      shift += 7n;
    }
    if (!complete) throw new IOException('Packed uint64 field contains an overlong varint');
    values.push(value);
  }
  return values;
}

function decodeStorageDescriptor(message: ProtobufReader): {
  readonly storageUuid: string;
  readonly storageType: HdfsStorageType;
  readonly storageState?: HdfsDataNodeStorageState;
} {
  let storageUuid: string | undefined;
  let storageType = HdfsStorageType.DISK;
  let storageState: HdfsDataNodeStorageState | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    if (field.fieldNumber === 1) storageUuid = message.readString(field);
    else if (field.fieldNumber === 2) {
      const value = message.readEnum(field);
      if (value !== HdfsDataNodeStorageState.NORMAL && value !== HdfsDataNodeStorageState.READ_ONLY_SHARED) {
        throw new IOException(`DatanodeStorageProto contains an invalid storage state: ${value}`);
      }
      storageState = value;
    }
    else if (field.fieldNumber === 3) storageType = message.readEnum(field) as HdfsStorageType;
    else message.skipField(field);
  }
  if (storageUuid === undefined) throw new IOException('DatanodeStorageProto is missing storageUuid');
  if (!Object.values(HdfsStorageType).some((candidate) => typeof candidate === 'number' && candidate === storageType)) {
    throw new IOException(`DatanodeStorageProto contains an invalid storage type: ${storageType}`);
  }
  return { storageUuid, storageType, ...(storageState === undefined ? {} : { storageState }) };
}
