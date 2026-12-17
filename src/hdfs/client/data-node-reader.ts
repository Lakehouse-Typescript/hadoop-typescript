import { constants as bufferConstants } from 'node:buffer';
import { ChecksumType, DataChecksum, EOFException, IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import type { HdfsLocatedBlock } from '../protocol/block-locations.js';
import {
  type DataNodeSocketReader,
  validateDataNodeTimeout,
  writeDataNodeSocket,
} from '../protocol/data-node-transport.js';
import { openHdfsDataTransfer, type HdfsDataTransferProtection } from '../protocol/data-transfer-sasl.js';

const dataTransferVersion = 28;
const readBlockOpcode = 81;
const defaultMaximumPacketSize = 16 * 1024 * 1024;

export interface HdfsBlockReadOptions {
  readonly clientName: string;
  readonly signal?: AbortSignal;
  readonly verifyChecksum?: boolean;
  readonly connectTimeoutMs?: number;
  readonly socketTimeoutMs?: number;
  readonly maximumPacketSize?: number;
  readonly dataTransferProtection?: HdfsDataTransferProtection;
}

/** Reads the checksum type advertised by an older DataNode. */
export async function readDataNodeChecksumType(
  block: HdfsLocatedBlock,
  host: string,
  port: number,
  options: HdfsBlockReadOptions,
): Promise<ChecksumType> {
  const connectTimeout = options.connectTimeoutMs ?? 20_000;
  const socketTimeout = options.socketTimeoutMs ?? 60_000;
  validateDataNodeTimeout(connectTimeout, 'DataNode connect timeout');
  validateDataNodeTimeout(socketTimeout, 'DataNode socket timeout');
  const { socket, input } = await openHdfsDataTransfer({
    host, port, connectTimeoutMs: connectTimeout, socketTimeoutMs: socketTimeout,
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  }, block.blockToken, options.dataTransferProtection);
  try {
    await writeDataNodeSocket(socket, encodeReadBlockRequest(block, 0n, 1n, options.clientName, true));
    return decodeBlockReadResponse(await input.readDelimitedMessage(1024 * 1024)).checksum.getChecksumType();
  } finally {
    socket.destroy();
  }
}

export interface BlockPacket {
  readonly offsetInBlock: bigint;
  readonly seqno: bigint;
  readonly lastPacketInBlock: boolean;
  readonly data: Buffer;
  readonly checksums: Buffer;
}

export interface BlockReadResponse {
  readonly checksum: DataChecksum;
  readonly chunkOffset: bigint;
}

/** Reads and verifies a byte range from one HDFS block replica. */
export async function readDataNodeBlock(
  block: HdfsLocatedBlock,
  startOffset: number | bigint,
  length: number | bigint,
  datanodeHost: string,
  datanodePort: number,
  options: HdfsBlockReadOptions,
): Promise<Buffer> {
  const byteLength = toNonNegativeBigInt(length, 'read length');
  if (byteLength > BigInt(bufferConstants.MAX_LENGTH)) {
    throw new RangeError(`HDFS block read exceeds the Node buffer limit: ${byteLength}`);
  }
  const chunks: Buffer[] = [];
  for await (const chunk of readDataNodeBlockChunks(block, startOffset, byteLength, datanodeHost, datanodePort, options)) {
    chunks.push(chunk);
  }
  return Buffer.concat(chunks, Number(byteLength));
}

/** Streams a verified block range, closing the connection when iteration ends. */
export async function* readDataNodeBlockChunks(
  block: HdfsLocatedBlock,
  startOffset: number | bigint,
  length: number | bigint,
  datanodeHost: string,
  datanodePort: number,
  options: HdfsBlockReadOptions,
): AsyncGenerator<Buffer, void, unknown> {
  const blockOffset = toNonNegativeBigInt(startOffset, 'block offset');
  const byteLength = toNonNegativeBigInt(length, 'read length');
  if (byteLength === 0n) return;
  if (blockOffset + byteLength > block.numBytes) {
    throw new RangeError(`HDFS block read ends past block length ${block.numBytes}`);
  }
  if (datanodeHost.length === 0) throw new RangeError('DataNode host must not be empty');
  if (!Number.isInteger(datanodePort) || datanodePort < 1 || datanodePort > 0xffff) {
    throw new RangeError(`Invalid DataNode transfer port: ${datanodePort}`);
  }
  validateDataNodeTimeout(options.connectTimeoutMs ?? 20_000, 'DataNode connect timeout');
  validateDataNodeTimeout(options.socketTimeoutMs ?? 60_000, 'DataNode socket timeout');
  const maximumPacketSize = options.maximumPacketSize ?? defaultMaximumPacketSize;
  if (!Number.isSafeInteger(maximumPacketSize) || maximumPacketSize < 1 || maximumPacketSize > 0x7fffffff) {
    throw new RangeError(`Invalid DataNode packet size limit: ${maximumPacketSize}`);
  }

  const { socket, input } = await openHdfsDataTransfer({
    host: datanodeHost, port: datanodePort, connectTimeoutMs: options.connectTimeoutMs ?? 20_000,
    socketTimeoutMs: options.socketTimeoutMs ?? 60_000,
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  }, block.blockToken, options.dataTransferProtection);
  try {
    const verifyChecksum = options.verifyChecksum ?? true;
    await writeDataNodeSocket(socket, encodeReadBlockRequest(block, blockOffset, byteLength, options.clientName, verifyChecksum));

    const response = decodeBlockReadResponse(await input.readDelimitedMessage(1024 * 1024));
    validateChunkOffset(response.chunkOffset, blockOffset, response.checksum.getBytesPerChecksum());

    let nextExpectedPacketOffset = response.chunkOffset;
    let nextReadOffset = blockOffset;
    let expectedSequenceNumber = 0n;
    const readEnd = blockOffset + byteLength;
    while (true) {
      const packet = await readBlockPacket(input, maximumPacketSize);
      if (packet.seqno !== expectedSequenceNumber) {
        throw new IOException(`Unexpected HDFS packet sequence number ${packet.seqno}; expected ${expectedSequenceNumber}`);
      }
      expectedSequenceNumber += 1n;
      if (packet.lastPacketInBlock) {
        if (packet.data.byteLength !== 0) throw new IOException('Final HDFS block packet contains data');
        break;
      }
      if (packet.data.byteLength === 0) throw new IOException('Non-final HDFS block packet is empty');
      if (packet.offsetInBlock !== nextExpectedPacketOffset) {
        throw new IOException(`Unexpected HDFS packet offset ${packet.offsetInBlock}; expected ${nextExpectedPacketOffset}`);
      }
      nextExpectedPacketOffset += BigInt(packet.data.byteLength);
      if (nextExpectedPacketOffset > block.numBytes) throw new IOException('HDFS block packet exceeds the block length');
      if (verifyChecksum) {
        response.checksum.verifyChunkedSums(packet.data, packet.checksums, packet.offsetInBlock);
      }

      const packetEnd = packet.offsetInBlock + BigInt(packet.data.byteLength);
      const copyStart = packet.offsetInBlock > blockOffset ? packet.offsetInBlock : blockOffset;
      const copyEnd = packetEnd < readEnd ? packetEnd : readEnd;
      if (copyStart < copyEnd) {
        if (copyStart > nextReadOffset) {
          throw new IOException(`HDFS block read has a gap at offset ${nextReadOffset}`);
        }
        if (copyEnd > nextReadOffset) {
          const sliceStart = Number(nextReadOffset > copyStart ? nextReadOffset - packet.offsetInBlock : copyStart - packet.offsetInBlock);
          const sliceEnd = Number(copyEnd - packet.offsetInBlock);
          nextReadOffset = copyEnd;
          yield Buffer.from(packet.data.subarray(sliceStart, sliceEnd));
        }
      }
    }
    if (nextReadOffset !== readEnd) {
      throw new EOFException(`DataNode returned ${nextReadOffset - blockOffset} of ${byteLength} requested block bytes`);
    }
    await writeDataNodeSocket(socket, encodeClientReadStatus(verifyChecksum));
    socket.end();
  } finally {
    socket.destroy();
  }
}

function encodeReadBlockRequest(
  block: HdfsLocatedBlock,
  offset: bigint,
  length: bigint,
  clientName: string,
  sendChecksums: boolean,
): Buffer {
  const extendedBlock = new ProtobufWriter()
    .writeString(1, block.blockPoolId)
    .writeUInt64(2, block.blockId)
    .writeUInt64(3, block.generationStamp)
    .writeUInt64(4, block.numBytes)
    .toBuffer();
  const token = new ProtobufWriter()
    .writeBytes(1, block.blockToken.identifier)
    .writeBytes(2, block.blockToken.password)
    .writeString(3, block.blockToken.kind)
    .writeString(4, block.blockToken.service)
    .toBuffer();
  const baseHeader = new ProtobufWriter()
    .writeMessage(1, extendedBlock)
    .writeMessage(2, token)
    .toBuffer();
  const clientOperationHeader = new ProtobufWriter()
    .writeMessage(1, baseHeader)
    .writeString(2, clientName)
    .toBuffer();
  const cachingStrategy = new ProtobufWriter().toBuffer();
  const request = new ProtobufWriter()
    .writeMessage(1, clientOperationHeader)
    .writeUInt64(2, offset)
    .writeUInt64(3, length)
    .writeBool(4, sendChecksums)
    .writeMessage(5, cachingStrategy)
    .toDelimitedBuffer();
  const header = Buffer.allocUnsafe(3);
  header.writeUInt16BE(dataTransferVersion, 0);
  header[2] = readBlockOpcode;
  return Buffer.concat([header, request]);
}

export function decodeBlockReadResponse(data: Uint8Array): BlockReadResponse {
  const reader = new ProtobufReader(data);
  let status: number | undefined;
  let message: string | undefined;
  let checksumInfo: ProtobufReader | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: status = reader.readEnum(field); break;
      case 4: checksumInfo = reader.readMessage(field); break;
      case 5: message = reader.readString(field); break;
      default: reader.skipField(field);
    }
  }
  if (status === undefined) throw new IOException('BlockOpResponseProto is missing required field status');
  if (status !== 0) throw new IOException(`DataNode rejected the block transfer with status ${status}${message === undefined ? '' : `: ${message}`}`);
  if (checksumInfo === undefined) throw new IOException('BlockOpResponseProto is missing read checksum information');

  let checksum: DataChecksum | undefined;
  let chunkOffset: bigint | undefined;
  while ((field = checksumInfo.nextField()) !== null) {
    if (field.fieldNumber === 1) checksum = decodeChecksum(checksumInfo.readMessage(field));
    else if (field.fieldNumber === 2) chunkOffset = checksumInfo.readUInt64(field);
    else checksumInfo.skipField(field);
  }
  if (checksum === undefined || chunkOffset === undefined) {
    throw new IOException('ReadOpChecksumInfoProto is missing required fields');
  }
  return { checksum, chunkOffset };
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
    throw new IOException(`DataNode returned unsupported checksum type ${type}`);
  }
  try {
    return new DataChecksum(type, bytesPerChecksum);
  } catch (error) {
    throw new IOException('DataNode returned invalid checksum parameters', { cause: error });
  }
}

function validateChunkOffset(chunkOffset: bigint, requestedOffset: bigint, bytesPerChecksum: number): void {
  if (chunkOffset > requestedOffset || requestedOffset - chunkOffset >= BigInt(bytesPerChecksum)) {
    throw new IOException(`Invalid first checksum chunk offset ${chunkOffset} for requested offset ${requestedOffset}`);
  }
  if (chunkOffset % BigInt(bytesPerChecksum) !== 0n) {
    throw new IOException(`First checksum chunk offset ${chunkOffset} is not aligned to ${bytesPerChecksum} bytes`);
  }
}

export async function readBlockPacket(input: DataNodeSocketReader, maximumPacketSize: number): Promise<BlockPacket> {
  const fixedHeader = await input.readExactly(6);
  const payloadLength = fixedHeader.readInt32BE(0);
  const protobufHeaderLength = fixedHeader.readInt16BE(4);
  if (payloadLength < 4) throw new IOException(`Invalid HDFS packet payload length: ${payloadLength}`);
  if (protobufHeaderLength <= 0) throw new IOException(`Invalid HDFS packet header length: ${protobufHeaderLength}`);
  if (payloadLength + protobufHeaderLength > maximumPacketSize) {
    throw new IOException(`HDFS packet length ${payloadLength + protobufHeaderLength} exceeds limit ${maximumPacketSize}`);
  }
  const remainingLength = protobufHeaderLength + payloadLength - 4;
  const remaining = await input.readExactly(remainingLength);
  const header = decodePacketHeader(remaining.subarray(0, protobufHeaderLength));
  const dataPlusChecksum = remaining.subarray(protobufHeaderLength);
  if (header.dataLength < 0 || header.dataLength > dataPlusChecksum.byteLength) {
    throw new IOException(`Invalid HDFS packet data length ${header.dataLength}`);
  }
  const checksumLength = dataPlusChecksum.byteLength - header.dataLength;
  return {
    offsetInBlock: header.offsetInBlock,
    seqno: header.seqno,
    lastPacketInBlock: header.lastPacketInBlock,
    checksums: Buffer.from(dataPlusChecksum.subarray(0, checksumLength)),
    data: Buffer.from(dataPlusChecksum.subarray(checksumLength)),
  };
}

function decodePacketHeader(data: Uint8Array): {
  offsetInBlock: bigint;
  seqno: bigint;
  lastPacketInBlock: boolean;
  dataLength: number;
} {
  const reader = new ProtobufReader(data);
  let offsetInBlock: bigint | undefined;
  let seqno: bigint | undefined;
  let lastPacketInBlock: boolean | undefined;
  let dataLength: number | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: offsetInBlock = reader.readSFixed64(field); break;
      case 2: seqno = reader.readSFixed64(field); break;
      case 3: lastPacketInBlock = reader.readBool(field); break;
      case 4: dataLength = reader.readSFixed32(field); break;
      default: reader.skipField(field);
    }
  }
  if (offsetInBlock === undefined || seqno === undefined || lastPacketInBlock === undefined || dataLength === undefined) {
    throw new IOException('PacketHeaderProto is missing required fields');
  }
  return { offsetInBlock, seqno, lastPacketInBlock, dataLength };
}

function encodeClientReadStatus(verifyChecksum: boolean): Buffer {
  const status = new ProtobufWriter().writeEnum(1, verifyChecksum ? 6 : 0).toDelimitedBuffer();
  return status;
}

function toNonNegativeBigInt(value: number | bigint, name: string): bigint {
  const result = typeof value === 'bigint' ? value : BigInt(value);
  if (result < 0n || (typeof value === 'number' && !Number.isSafeInteger(value))) {
    throw new RangeError(`Invalid ${name}: ${value}`);
  }
  return result;
}
