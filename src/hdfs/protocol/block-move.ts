import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  encodeBlockToken, encodeDatanodeInfo, encodeExtendedBlock,
  type HdfsDataNodeInfo, type HdfsLocatedBlock, type HdfsStorageType,
} from './block-locations.js';

export const HDFS_DATA_TRANSFER_VERSION = 28;
export const HDFS_COPY_BLOCK_OPCODE = 84;
export const HDFS_REPLACE_BLOCK_OPCODE = 83;

export type HdfsBlockMoveBlock = Pick<HdfsLocatedBlock,
  'blockPoolId' | 'blockId' | 'generationStamp' | 'numBytes' | 'blockToken'>;

function encodeBaseHeader(block: HdfsBlockMoveBlock): Buffer {
  return new ProtobufWriter().writeMessage(1, encodeExtendedBlock(block))
    .writeMessage(2, encodeBlockToken(block.blockToken)).toBuffer();
}

function encodeOperation(opcode: number, message: ProtobufWriter): Buffer {
  const header = Buffer.allocUnsafe(3);
  header.writeUInt16BE(HDFS_DATA_TRANSFER_VERSION, 0);
  header[2] = opcode;
  return Buffer.concat([header, message.toDelimitedBuffer()]);
}

export function encodeHdfsCopyBlockRequest(block: HdfsBlockMoveBlock): Buffer {
  return encodeOperation(HDFS_COPY_BLOCK_OPCODE, new ProtobufWriter().writeMessage(1, encodeBaseHeader(block)));
}

export function encodeHdfsReplaceBlockRequest(
  block: HdfsBlockMoveBlock, source: HdfsDataNodeInfo, storageType: HdfsStorageType, storageId?: string,
): Buffer {
  const request = new ProtobufWriter().writeMessage(1, encodeBaseHeader(block))
    .writeString(2, source.datanodeUuid).writeMessage(3, encodeDatanodeInfo(source)).writeEnum(4, storageType);
  if (storageId !== undefined) request.writeString(5, storageId);
  return encodeOperation(HDFS_REPLACE_BLOCK_OPCODE, request);
}

export function checkHdfsBlockMoveResponse(data: Uint8Array): 'complete' | 'inProgress' {
  const reader = new ProtobufReader(data);
  let status: number | undefined;
  let message: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) status = reader.readEnum(field);
    else if (field.fieldNumber === 5) message = reader.readString(field);
    else reader.skipField(field);
  }
  if (status === undefined) throw new IOException('BlockOpResponseProto is missing status');
  if (status === 12) return 'inProgress';
  if (status !== 0) throw new IOException(`HDFS block movement failed with status ${status}${message ? `: ${message}` : ''}`);
  return 'complete';
}
