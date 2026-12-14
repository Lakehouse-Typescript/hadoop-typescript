import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import type { ProtobufRpcRequestHeader } from '../../common/ipc/index.js';
import { HdfsStorageType, type HdfsDataNodeInfo } from './block-locations.js';
import {
  decodeRecoveringBlockProto,
  encodeRecoveringBlockProto,
  type HdfsRecoveringBlock,
} from './inter-datanode-protocol.js';

export const DATA_NODE_PROTOCOL_NAME = 'org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol';
export const DATA_NODE_PROTOCOL_VERSION = 28n;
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
}

export interface HdfsDataNodeHeartbeat {
  readonly info: HdfsDataNodeInfo;
  readonly storageInfo: HdfsStorageInfo;
  readonly reports: readonly HdfsDataNodeStorageReport[];
}

export interface HdfsDataNodeRegistration {
  readonly info: HdfsDataNodeInfo;
  readonly storageInfo: HdfsStorageInfo;
  readonly softwareVersion: string;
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
  readonly storageUuid: string;
  readonly storageType: HdfsStorageType;
  readonly blocks: readonly HdfsDataNodeBlockReport[];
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
  readonly invalidations: readonly HdfsDataNodeInvalidation[];
  readonly transfers: readonly HdfsDataNodeBlockTransfer[];
  readonly recoveries: readonly HdfsRecoveringBlock[];
}

export function createDataNodeProtocolMethodHeader(methodName: string): ProtobufRpcRequestHeader {
  return {
    methodName,
    declaringClassProtocolName: DATA_NODE_PROTOCOL_NAME,
    clientProtocolVersion: DATA_NODE_PROTOCOL_VERSION,
  };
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
): Buffer {
  const request = new ProtobufWriter().writeMessage(1, encodeDatanodeRegistration(info, namespaceInfo));
  for (const report of reports) {
    const storage = new ProtobufWriter()
      .writeString(1, report.storageUuid)
      .writeEnum(3, report.storageType);
    request.writeMessage(2, new ProtobufWriter()
      .writeString(1, report.storageUuid)
      .writeUInt64(3, report.capacity)
      .writeUInt64(4, report.dfsUsed)
      .writeUInt64(5, report.remaining)
      .writeUInt64(6, report.blockPoolUsed)
      .writeMessage(7, storage));
  }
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
  let storageUuid: string | undefined;
  let storageType: HdfsStorageType | undefined;
  let blocks: readonly HdfsDataNodeBlockReport[] | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = root.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: registration = root.readMessage(field); decodedRegistration = decodeDatanodeRegistration(registration); break;
      case 2: blockPoolId = root.readString(field); break;
      case 3: {
        const report = decodeStorageBlockReport(root.readMessage(field));
        storageUuid = report.storageUuid;
        storageType = report.storageType;
        blocks = report.blocks;
        break;
      }
      default: root.skipField(field);
    }
  }
  if (registration === undefined || decodedRegistration === undefined || blockPoolId === undefined
    || storageUuid === undefined || storageType === undefined || blocks === undefined) {
    throw new IOException('BlockReportRequestProto is missing required fields');
  }
  return {
    info: decodedRegistration.info,
    storageInfo: decodedRegistration.storageInfo,
    blockPoolId,
    storageUuid,
    storageType,
    blocks,
  };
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

export function decodeSendHeartbeatRequest(data: Uint8Array): HdfsDataNodeHeartbeat {
  const root = new ProtobufReader(data);
  let registration: ProtobufReader | undefined;
  let decodedRegistration: HdfsDataNodeRegistration | undefined;
  const reports: HdfsDataNodeStorageReport[] = [];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = root.nextField()) !== null) {
    if (field.fieldNumber === 1) {
      registration = root.readMessage(field);
      decodedRegistration = decodeDatanodeRegistration(registration);
    }
    else if (field.fieldNumber === 2) reports.push(decodeStorageReport(root.readMessage(field)));
    else root.skipField(field);
  }
  if (registration === undefined || decodedRegistration === undefined) {
    throw new IOException('HeartbeatRequestProto is missing registration');
  }
  return { info: decodedRegistration.info, storageInfo: decodedRegistration.storageInfo, reports };
}

export function encodeRegisterDatanodeResponse(data: Uint8Array): Buffer {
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
  const invalidations: HdfsDataNodeInvalidation[] = [];
  const transfers: HdfsDataNodeBlockTransfer[] = [];
  const recoveries: HdfsRecoveringBlock[] = [];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = root.nextField()) !== null) {
    if (field.fieldNumber === 1) {
      const command = decodeDatanodeCommand(root.readMessage(field));
      if (command?.kind === 'INVALIDATE') invalidations.push(command.value);
      else if (command?.kind === 'TRANSFER') transfers.push(command.value);
      else if (command?.kind === 'RECOVERY') recoveries.push(...command.value);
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
  return { invalidations, transfers, recoveries };
}

export function encodeSendHeartbeatResponse(
  invalidations: readonly HdfsDataNodeInvalidation[] = [],
  transfers: readonly HdfsDataNodeBlockTransfer[] = [],
  recoveries: readonly HdfsRecoveringBlock[] = [],
): Buffer {
  const haStatus = new ProtobufWriter().writeEnum(1, 0).writeUInt64(2, 0n);
  const response = new ProtobufWriter().writeMessage(2, haStatus);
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
      .writeMessage(6, encodeDatanodeInfo(target.info))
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

function encodeDatanodeRegistration(info: HdfsDataNodeInfo, namespaceInfo: HdfsNamespaceInfo): Buffer {
  const storageInfo = new ProtobufWriter()
    .writeUInt32(1, HDFS_DATANODE_LAYOUT_VERSION >>> 0)
    .writeUInt32(2, namespaceInfo.storageInfo.namespaceId)
    .writeString(3, namespaceInfo.storageInfo.clusterId)
    .writeUInt64(4, namespaceInfo.storageInfo.cTime);
  const currentKey = new ProtobufWriter().writeUInt32(1, 0).writeUInt64(2, 0n);
  const keys = new ProtobufWriter()
    .writeBool(1, false)
    .writeUInt64(2, 0n)
    .writeUInt64(3, 0n)
    .writeMessage(4, currentKey);
  return new ProtobufWriter()
    .writeMessage(1, encodeDatanodeId(info))
    .writeMessage(2, storageInfo)
    .writeMessage(3, keys)
    .writeString(4, HDFS_SOFTWARE_VERSION)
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
  let hasKeys = false;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = registration.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: info = decodeDatanodeIdMessage(registration.readMessage(field)); break;
      case 2: storageInfo = decodeStorageInfo(registration.readMessage(field)); break;
      case 3: registration.skipField(field); hasKeys = true; break;
      case 4: softwareVersion = registration.readString(field); break;
      default: registration.skipField(field);
    }
  }
  if (info === undefined || storageInfo === undefined || !hasKeys || softwareVersion === undefined) {
    throw new IOException('DatanodeRegistrationProto is missing required fields');
  }
  return { info, storageInfo, softwareVersion };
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

function decodeStorageReport(message: ProtobufReader): HdfsDataNodeStorageReport {
  let storageUuid: string | undefined;
  let capacity = 0n;
  let dfsUsed = 0n;
  let remaining = 0n;
  let blockPoolUsed = 0n;
  let storageType = HdfsStorageType.DISK;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: storageUuid = message.readString(field); break;
      case 3: capacity = message.readUInt64(field); break;
      case 4: dfsUsed = message.readUInt64(field); break;
      case 5: remaining = message.readUInt64(field); break;
      case 6: blockPoolUsed = message.readUInt64(field); break;
      case 7: {
        const storage = decodeStorageDescriptor(message.readMessage(field));
        storageUuid = storage.storageUuid;
        storageType = storage.storageType;
        break;
      }
      default: message.skipField(field);
    }
  }
  if (storageUuid === undefined || storageUuid.length === 0) {
    throw new IOException('StorageReportProto is missing storageUuid');
  }
  return { storageUuid, storageType, capacity, dfsUsed, remaining, blockPoolUsed };
}

function decodeStorageBlockReport(message: ProtobufReader): {
  readonly storageUuid: string;
  readonly storageType: HdfsStorageType;
  readonly blocks: readonly HdfsDataNodeBlockReport[];
} {
  let storageUuid: string | undefined;
  let storageType = HdfsStorageType.DISK;
  const encodedBlocks: bigint[] = [];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    if (field.fieldNumber === 1) {
      const storage = decodeStorageDescriptor(message.readMessage(field));
      storageUuid = storage.storageUuid;
      storageType = storage.storageType;
    }
    else if (field.fieldNumber === 2) {
      if (field.wireType === 2) encodedBlocks.push(...decodePackedUInt64(message.readBytes(field)));
      else encodedBlocks.push(message.readUInt64(field));
    } else message.skipField(field);
  }
  if (storageUuid === undefined || storageUuid.length === 0) {
    throw new IOException('StorageBlockReportProto is missing storageUuid');
  }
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
  if (emptyReport) return { storageUuid, storageType, blocks };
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
  return { storageUuid, storageType, blocks };
}

function decodeDatanodeCommand(message: ProtobufReader):
  | { readonly kind: 'INVALIDATE'; readonly value: HdfsDataNodeInvalidation }
  | { readonly kind: 'TRANSFER'; readonly value: HdfsDataNodeBlockTransfer }
  | { readonly kind: 'RECOVERY'; readonly value: readonly HdfsRecoveringBlock[] }
  | undefined {
  let commandType: number | undefined;
  let blockCommand: ProtobufReader | undefined;
  let recoveryCommand: ProtobufReader | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    if (field.fieldNumber === 1) commandType = message.readEnum(field);
    else if (field.fieldNumber === 3) blockCommand = message.readMessage(field);
    else if (field.fieldNumber === 4) recoveryCommand = message.readMessage(field);
    else message.skipField(field);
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

function decodeStorageDescriptor(message: ProtobufReader): { readonly storageUuid: string; readonly storageType: HdfsStorageType } {
  let storageUuid: string | undefined;
  let storageType = HdfsStorageType.DISK;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = message.nextField()) !== null) {
    if (field.fieldNumber === 1) storageUuid = message.readString(field);
    else if (field.fieldNumber === 3) storageType = message.readEnum(field) as HdfsStorageType;
    else message.skipField(field);
  }
  if (storageUuid === undefined) throw new IOException('DatanodeStorageProto is missing storageUuid');
  if (!Object.values(HdfsStorageType).some((candidate) => typeof candidate === 'number' && candidate === storageType)) {
    throw new IOException(`DatanodeStorageProto contains an invalid storage type: ${storageType}`);
  }
  return { storageUuid, storageType };
}
