import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { encodeExtendedBlock, type HdfsLocatedBlock } from '../protocol/block-locations.js';
import {
  decodeHdfsBlockChecksum,
  encodeHdfsBlockChecksumOptions,
  type HdfsBlockChecksum,
  type HdfsBlockChecksumMode,
} from '../protocol/block-checksum.js';
import { validateDataNodeTimeout, writeDataNodeSocket } from '../protocol/data-node-transport.js';
import { openHdfsDataTransfer } from '../protocol/data-transfer-sasl.js';
import { readDataNodeChecksumType, type HdfsBlockReadOptions } from './data-node-reader.js';

/** Requests a block checksum from a DataNode using DataTransfer v28. */
export async function readDataNodeBlockChecksum(
  block: HdfsLocatedBlock,
  length: bigint,
  host: string,
  port: number,
  mode: HdfsBlockChecksumMode,
  stripeLength: bigint | undefined,
  options: HdfsBlockReadOptions,
): Promise<HdfsBlockChecksum> {
  if (length < 0n || length > block.numBytes) throw new RangeError(`Invalid HDFS block checksum length ${length}`);
  const connectTimeout = options.connectTimeoutMs ?? 20_000;
  const socketTimeout = options.socketTimeoutMs ?? 60_000;
  validateDataNodeTimeout(connectTimeout, 'DataNode connect timeout');
  validateDataNodeTimeout(socketTimeout, 'DataNode socket timeout');
  const token = new ProtobufWriter().writeBytes(1, block.blockToken.identifier).writeBytes(2, block.blockToken.password)
    .writeString(3, block.blockToken.kind).writeString(4, block.blockToken.service);
  const base = new ProtobufWriter().writeMessage(1, encodeExtendedBlock({ ...block, numBytes: length })).writeMessage(2, token);
  const request = new ProtobufWriter().writeMessage(1, base)
    .writeMessage(2, encodeHdfsBlockChecksumOptions(mode, stripeLength)).toDelimitedBuffer();
  const header = Buffer.allocUnsafe(3);
  header.writeUInt16BE(28, 0);
  header[2] = 85;
  const { socket, input } = await openHdfsDataTransfer({
    host, port, connectTimeoutMs: connectTimeout, socketTimeoutMs: socketTimeout,
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  }, block.blockToken, options.dataTransferProtection);
  let result: HdfsBlockChecksum | undefined;
  try {
    await writeDataNodeSocket(socket, Buffer.concat([header, request]));
    const reader = new ProtobufReader(await input.readDelimitedMessage(2 * 1024 * 1024));
    let status: number | undefined;
    let message: string | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) status = reader.readEnum(field);
      else if (field.fieldNumber === 3) result = decodeHdfsBlockChecksum(reader.readBytes(field));
      else if (field.fieldNumber === 5) message = reader.readString(field);
      else reader.skipField(field);
    }
    if (status !== 0) throw new IOException(`DataNode rejected BLOCK_CHECKSUM with status ${status}${message === undefined ? '' : `: ${message}`}`);
    if (result === undefined || result.mode !== mode) throw new IOException('DataNode returned an invalid block checksum');
  } finally {
    socket.destroy();
  }
  if (result.crcType === undefined) {
    const crcType = await readDataNodeChecksumType(block, host, port, options);
    return { ...result, crcType };
  }
  return result;
}
