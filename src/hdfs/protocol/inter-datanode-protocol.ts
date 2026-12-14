import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import type { ProtobufRpcRequestHeader } from '../../common/ipc/index.js';
import { decodeLocatedBlock, type HdfsLocatedBlock } from './block-locations.js';
import type { HdfsDataNodeInfo } from './block-locations.js';

export const INTER_DATANODE_PROTOCOL_NAME = 'org.apache.hadoop.hdfs.server.protocol.InterDatanodeProtocol';
export const INTER_DATANODE_PROTOCOL_VERSION = 6n;

export interface HdfsRecoveringBlock {
  readonly blockPoolId: string;
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
  readonly newGenerationStamp: bigint;
  readonly locations: readonly HdfsDataNodeInfo[];
  readonly truncateBlock?: {
    readonly blockId: bigint;
    readonly generationStamp: bigint;
    readonly numBytes: bigint;
  };
}

export interface HdfsReplicaRecoveryRequest {
  readonly block: HdfsLocatedBlock;
  readonly newGenerationStamp: bigint;
  readonly truncateBlock?: {
    readonly blockId: bigint;
    readonly generationStamp: bigint;
    readonly numBytes: bigint;
  };
}

export interface HdfsReplicaRecoveryResult {
  readonly replicaFound: boolean;
  readonly state?: number;
  readonly block?: {
    readonly blockId: bigint;
    readonly numBytes: bigint;
    readonly generationStamp: bigint;
  };
}

export interface HdfsUpdateReplicaUnderRecoveryRequest {
  readonly blockPoolId: string;
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
  readonly recoveryId: bigint;
  readonly newLength: bigint;
  readonly newBlockId?: bigint;
}

export function createInterDatanodeMethodHeader(methodName: string): ProtobufRpcRequestHeader {
  return {
    methodName,
    declaringClassProtocolName: INTER_DATANODE_PROTOCOL_NAME,
    clientProtocolVersion: INTER_DATANODE_PROTOCOL_VERSION,
  };
}

export function encodeRecoveringBlockProto(block: HdfsRecoveringBlock): Buffer {
  const extendedBlock = new ProtobufWriter()
    .writeString(1, block.blockPoolId)
    .writeUInt64(2, block.blockId)
    .writeUInt64(3, block.generationStamp)
    .writeUInt64(4, block.numBytes);
  const locatedBlock = new ProtobufWriter()
    .writeMessage(1, extendedBlock)
    .writeUInt64(2, 0xffff_ffff_ffff_ffffn);
  for (const location of block.locations) locatedBlock.writeMessage(3, encodeDatanodeInfo(location));
  locatedBlock
    .writeBool(4, false)
    .writeMessage(5, encodeEmptyBlockToken());
  const recoveringBlock = new ProtobufWriter()
    .writeUInt64(1, block.newGenerationStamp)
    .writeMessage(2, locatedBlock);
  if (block.truncateBlock !== undefined) {
    recoveringBlock.writeMessage(3, new ProtobufWriter()
      .writeUInt64(1, block.truncateBlock.blockId)
      .writeUInt64(2, block.truncateBlock.numBytes)
      .writeUInt64(3, block.truncateBlock.generationStamp));
  }
  return recoveringBlock.toBuffer();
}

export function decodeRecoveringBlockProto(data: Uint8Array): HdfsReplicaRecoveryRequest {
  const reader = new ProtobufReader(data);
  let newGenerationStamp: bigint | undefined;
  let locatedBlock: HdfsLocatedBlock | undefined;
  let truncateBlock: HdfsRecoveringBlock['truncateBlock'];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) newGenerationStamp = reader.readUInt64(field);
    else if (field.fieldNumber === 2) locatedBlock = decodeLocatedBlock(reader.readMessage(field).readRemainingBytes());
    else if (field.fieldNumber === 3) truncateBlock = decodeBlockProto(reader.readMessage(field));
    else reader.skipField(field);
  }
  if (newGenerationStamp === undefined || locatedBlock === undefined) {
    throw new IOException('RecoveringBlockProto is missing newGenStamp or block');
  }
  return {
    block: locatedBlock,
    newGenerationStamp,
    ...(truncateBlock === undefined ? {} : { truncateBlock }),
  };
}

export function encodeInitReplicaRecoveryRequest(block: HdfsRecoveringBlock): Buffer {
  return new ProtobufWriter()
    .writeMessage(1, encodeRecoveringBlockProto(block))
    .toBuffer();
}

export function decodeInitReplicaRecoveryRequest(data: Uint8Array): HdfsReplicaRecoveryRequest {
  const reader = new ProtobufReader(data);
  let recoveringBlock: Buffer | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) recoveringBlock = reader.readBytes(field);
    else reader.skipField(field);
  }
  if (recoveringBlock === undefined) throw new IOException('InitReplicaRecoveryRequestProto is missing block');
  return decodeRecoveringBlockProto(recoveringBlock);
}

export function encodeInitReplicaRecoveryResponse(
  result: HdfsReplicaRecoveryResult,
): Buffer {
  const response = new ProtobufWriter().writeBool(1, result.replicaFound);
  if (result.replicaFound) {
    if (result.state === undefined || result.block === undefined) {
      throw new IOException('A found replica requires state and block information');
    }
    response
      .writeEnum(2, result.state)
      .writeMessage(3, new ProtobufWriter()
        .writeUInt64(1, result.block.blockId)
        .writeUInt64(2, result.block.numBytes)
        .writeUInt64(3, result.block.generationStamp));
  }
  return response.toBuffer();
}

export function decodeInitReplicaRecoveryResponse(data: Uint8Array): HdfsReplicaRecoveryResult {
  const reader = new ProtobufReader(data);
  let replicaFound: boolean | undefined;
  let state: number | undefined;
  let block: HdfsReplicaRecoveryResult['block'];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) replicaFound = reader.readBool(field);
    else if (field.fieldNumber === 2) state = reader.readEnum(field);
    else if (field.fieldNumber === 3) block = decodeBlockProto(reader.readMessage(field));
    else reader.skipField(field);
  }
  if (replicaFound === undefined) throw new IOException('InitReplicaRecoveryResponseProto is missing replicaFound');
  if (!replicaFound) return { replicaFound };
  if (state === undefined || block === undefined) {
    throw new IOException('InitReplicaRecoveryResponseProto is missing replica state or block');
  }
  return { replicaFound, state, block };
}

export function encodeUpdateReplicaUnderRecoveryRequest(
  request: HdfsUpdateReplicaUnderRecoveryRequest,
): Buffer {
  const writer = new ProtobufWriter()
    .writeMessage(1, new ProtobufWriter()
      .writeString(1, request.blockPoolId)
      .writeUInt64(2, request.blockId)
      .writeUInt64(3, request.generationStamp)
      .writeUInt64(4, request.numBytes))
    .writeUInt64(2, request.recoveryId)
    .writeUInt64(3, request.newLength);
  if (request.newBlockId !== undefined) writer.writeUInt64(4, request.newBlockId);
  return writer.toBuffer();
}

export function decodeUpdateReplicaUnderRecoveryRequest(
  data: Uint8Array,
): HdfsUpdateReplicaUnderRecoveryRequest {
  const reader = new ProtobufReader(data);
  let block: { blockPoolId: string; blockId: bigint; generationStamp: bigint; numBytes: bigint } | undefined;
  let recoveryId: bigint | undefined;
  let newLength: bigint | undefined;
  let newBlockId: bigint | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) block = decodeExtendedBlock(reader.readMessage(field));
    else if (field.fieldNumber === 2) recoveryId = reader.readUInt64(field);
    else if (field.fieldNumber === 3) newLength = reader.readUInt64(field);
    else if (field.fieldNumber === 4) newBlockId = reader.readUInt64(field);
    else reader.skipField(field);
  }
  if (block === undefined || recoveryId === undefined || newLength === undefined) {
    throw new IOException('UpdateReplicaUnderRecoveryRequestProto is missing a required field');
  }
  return {
    ...block,
    recoveryId,
    newLength,
    ...(newBlockId === undefined ? {} : { newBlockId }),
  };
}

export function encodeUpdateReplicaUnderRecoveryResponse(storageUuid: string): Buffer {
  return new ProtobufWriter().writeString(1, storageUuid).toBuffer();
}

export function decodeUpdateReplicaUnderRecoveryResponse(data: Uint8Array): string | undefined {
  const reader = new ProtobufReader(data);
  let storageUuid: string | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) storageUuid = reader.readString(field);
    else reader.skipField(field);
  }
  return storageUuid;
}

function decodeBlockProto(reader: ProtobufReader): NonNullable<HdfsReplicaRecoveryResult['block']> {
  let blockId: bigint | undefined;
  let numBytes: bigint | undefined;
  let generationStamp: bigint | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) blockId = reader.readUInt64(field);
    else if (field.fieldNumber === 2) numBytes = reader.readUInt64(field);
    else if (field.fieldNumber === 3) generationStamp = reader.readUInt64(field);
    else reader.skipField(field);
  }
  if (blockId === undefined || numBytes === undefined || generationStamp === undefined) {
    throw new IOException('BlockProto is missing a required field');
  }
  return { blockId, numBytes, generationStamp };
}

function decodeExtendedBlock(reader: ProtobufReader): {
  readonly blockPoolId: string;
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
} {
  let blockPoolId: string | undefined;
  let blockId: bigint | undefined;
  let generationStamp: bigint | undefined;
  let numBytes: bigint | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) blockPoolId = reader.readString(field);
    else if (field.fieldNumber === 2) blockId = reader.readUInt64(field);
    else if (field.fieldNumber === 3) generationStamp = reader.readUInt64(field);
    else if (field.fieldNumber === 4) numBytes = reader.readUInt64(field);
    else reader.skipField(field);
  }
  if (blockPoolId === undefined || blockId === undefined || generationStamp === undefined || numBytes === undefined) {
    throw new IOException('ExtendedBlockProto is missing a required field');
  }
  return { blockPoolId, blockId, generationStamp, numBytes };
}

function encodeDatanodeInfo(info: HdfsDataNodeInfo): Buffer {
  const id = new ProtobufWriter()
    .writeString(1, info.ipAddress)
    .writeString(2, info.hostName)
    .writeString(3, info.datanodeUuid)
    .writeUInt32(4, info.xferPort)
    .writeUInt32(5, info.infoPort)
    .writeUInt32(6, info.ipcPort)
    .toBuffer();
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
