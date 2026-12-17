import type { Duplex } from 'node:stream';
import { ChecksumType, DataChecksum, IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  type DataNodeSocketReader,
  finishDataNodeTransfer,
  readDataNodeTransferResponse,
  validateDataNodeTimeout,
  writeDataNodeSocket,
} from '../protocol/data-node-transport.js';
import { openHdfsDataTransfer, type HdfsDataTransferProtection } from '../protocol/data-transfer-sasl.js';
import {
  encodeExtendedBlock,
  encodeDatanodeId,
  encodeDatanodeInfo,
  HdfsStorageType,
  type HdfsDataNodeInfo,
  type HdfsLocatedBlock,
} from '../protocol/block-locations.js';

const dataTransferVersion = 28;
const writeBlockOpcode = 80;
const pipelineSetupAppend = 0;
const pipelineSetupCreate = 6;
const maximumPacketHeaderLength = 33;
const maximumResponseLength = 1024 * 1024;

export interface HdfsDataNodeBlockWriterOptions {
  readonly clientName: string;
  readonly sourceDataNode?: HdfsDataNodeInfo;
  readonly signal?: AbortSignal;
  readonly blockSize: bigint;
  readonly checksum: DataChecksum;
  readonly packetSize: number;
  readonly connectTimeoutMs?: number;
  readonly socketTimeoutMs?: number;
  readonly useDataNodeHostname?: boolean;
  readonly dataTransferProtection?: HdfsDataTransferProtection;
}

export function validateHdfsDataNodeBlockWriterOptions(options: HdfsDataNodeBlockWriterOptions): void {
  if ((options.clientName.length === 0) !== (options.sourceDataNode !== undefined)) {
    throw new RangeError('HDFS DataNode transfers require a source DataNode and an empty client name');
  }
  if (options.blockSize <= 0n) throw new RangeError(`Invalid HDFS block size: ${options.blockSize}`);
  validateDataNodeTimeout(options.connectTimeoutMs ?? 20_000, 'DataNode connect timeout');
  validateDataNodeTimeout(options.socketTimeoutMs ?? 60_000, 'DataNode socket timeout');
  if (!Number.isSafeInteger(options.packetSize) || options.packetSize <= maximumPacketHeaderLength) {
    throw new RangeError(`Invalid HDFS write packet size: ${options.packetSize}`);
  }
  const chunksPerPacket = Math.floor(
    (options.packetSize - maximumPacketHeaderLength)
    / (options.checksum.getBytesPerChecksum() + options.checksum.getChecksumSize()),
  );
  if (chunksPerPacket < 1) {
    throw new RangeError('HDFS write packet size must fit at least one checksum chunk');
  }
}

/** Writes one block through the NameNode-selected DataNode pipeline. */
export class HdfsDataNodeBlockWriter {
  readonly #socket: Duplex;
  readonly #input: DataNodeSocketReader;
  readonly #block: HdfsLocatedBlock;
  readonly #options: HdfsDataNodeBlockWriterOptions;
  readonly #maximumDataLength: number;
  readonly #transferResponse: Promise<Buffer | undefined> | undefined;
  #pending = Buffer.alloc(0);
  #bytesWritten = 0n;
  #nextSequenceNumber = 0n;
  #finished = false;

  private constructor(
    socket: Duplex,
    input: DataNodeSocketReader,
    block: HdfsLocatedBlock,
    options: HdfsDataNodeBlockWriterOptions,
    maximumDataLength: number,
    initialBytes: bigint,
  ) {
    this.#socket = socket;
    this.#input = input;
    this.#block = block;
    this.#options = options;
    this.#maximumDataLength = maximumDataLength;
    this.#bytesWritten = initialBytes;
    this.#transferResponse = options.sourceDataNode === undefined
      ? undefined : readDataNodeTransferResponse(input, maximumResponseLength);
  }

  static async connect(
    block: HdfsLocatedBlock,
    options: HdfsDataNodeBlockWriterOptions,
    appendGenerationStamp?: bigint,
  ): Promise<HdfsDataNodeBlockWriter> {
    if (block.locations.length === 0) throw new IOException(`Block ${block.blockId} has no DataNode locations`);
    if (block.corrupt) throw new IOException(`NameNode marked block ${block.blockId} as corrupt`);
    if (options.sourceDataNode !== undefined && (block.locations.length !== 1 || appendGenerationStamp !== undefined)) {
      throw new IOException('HDFS DataNode transfers require one target and cannot append');
    }
    if (appendGenerationStamp !== undefined
      && (appendGenerationStamp <= block.generationStamp || block.numBytes >= options.blockSize)) {
      throw new IOException(`Invalid HDFS append block ${block.blockId}`);
    }
    validateHdfsDataNodeBlockWriterOptions(options);
    const checksumSize = options.checksum.getChecksumSize();
    const chunksPerPacket = Math.floor(
      (options.packetSize - maximumPacketHeaderLength)
      / (options.checksum.getBytesPerChecksum() + checksumSize),
    );
    const maximumDataLength = chunksPerPacket * options.checksum.getBytesPerChecksum();
    const firstNode = block.locations[0]!;
    const host = options.useDataNodeHostname === true ? firstNode.hostName : firstNode.ipAddress;
    if (host.length === 0) throw new IOException(`Block ${block.blockId} has an empty DataNode host`);
    validateDataNodePort(firstNode.xferPort);

    const { socket, input } = await openHdfsDataTransfer({
      host, port: firstNode.xferPort, connectTimeoutMs: options.connectTimeoutMs ?? 20_000,
      socketTimeoutMs: options.socketTimeoutMs ?? 60_000,
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    }, block.blockToken, options.dataTransferProtection);
    try {
      await writeDataNodeSocket(socket, encodeWriteBlockRequest(block, options, appendGenerationStamp));
      if (options.sourceDataNode === undefined) {
        decodeBlockOpResponse(await input.readDelimitedMessage(maximumResponseLength), 'WRITE_BLOCK');
      }
      const writerBlock = appendGenerationStamp === undefined ? block : { ...block, generationStamp: appendGenerationStamp };
      return new HdfsDataNodeBlockWriter(
        socket, input, writerBlock, options, maximumDataLength, appendGenerationStamp === undefined ? 0n : block.numBytes,
      );
    } catch (error) {
      socket.destroy();
      throw error;
    }
  }

  getBytesWritten(): bigint {
    return this.#bytesWritten + BigInt(this.#pending.byteLength);
  }

  async write(data: Uint8Array): Promise<void> {
    this.ensureOpen();
    if (this.getBytesWritten() + BigInt(data.byteLength) > this.#options.blockSize) {
      throw new RangeError(`Write exceeds HDFS block size ${this.#options.blockSize}`);
    }
    let offset = 0;
    while (offset < data.byteLength) {
      const packetCapacity = this.getNextPacketCapacity();
      const available = packetCapacity - this.#pending.byteLength;
      if (available <= 0) {
        await this.flush();
        continue;
      }
      const count = Math.min(available, data.byteLength - offset);
      this.#pending = Buffer.concat([this.#pending, Buffer.from(data.subarray(offset, offset + count))]);
      offset += count;
      if (this.#pending.byteLength === packetCapacity) await this.flush();
    }
  }

  async flush(): Promise<void> {
    this.ensureOpen();
    if (this.#pending.byteLength === 0) return;
    const packetData = this.#pending;
    this.#pending = Buffer.alloc(0);
    await this.sendPacket(packetData, false, false);
  }

  async sync(): Promise<void> {
    this.ensureOpen();
    if (this.#pending.byteLength > 0) {
      const packetData = this.#pending;
      this.#pending = Buffer.alloc(0);
      await this.sendPacket(packetData, false, true);
    } else {
      await this.sendPacket(Buffer.alloc(0), false, true);
    }
  }

  async finish(syncBlock = false): Promise<HdfsLocatedBlock> {
    this.ensureOpen();
    try {
      await this.flush();
      await this.sendPacket(Buffer.alloc(0), true, syncBlock);
      if (this.#transferResponse !== undefined) {
        const response = await finishDataNodeTransfer(this.#socket, this.#transferResponse);
        if (response !== undefined) decodeBlockOpResponse(response, 'WRITE_BLOCK');
      }
      this.#finished = true;
      this.#socket.end();
      return { ...this.#block, numBytes: this.#bytesWritten };
    } catch (error) {
      this.#socket.destroy();
      this.#finished = true;
      throw error;
    }
  }

  close(): void {
    if (this.#finished) return;
    this.#finished = true;
    this.#socket.destroy();
  }

  private async sendPacket(data: Buffer, lastPacket: boolean, syncBlock: boolean): Promise<void> {
    const checksums = lastPacket ? Buffer.alloc(0) : this.#options.checksum.computeChunkedSums(data);
    const packet = encodePacket(
      this.#bytesWritten,
      this.#nextSequenceNumber,
      lastPacket,
      data,
      checksums,
      syncBlock,
    );
    await writeDataNodeSocket(this.#socket, packet);
    if (this.#options.sourceDataNode !== undefined) {
      this.#bytesWritten += BigInt(data.byteLength);
      this.#nextSequenceNumber += 1n;
      return;
    }
    const ack = decodePipelineAck(await this.#input.readDelimitedMessage(maximumResponseLength));
    if (ack.seqno !== this.#nextSequenceNumber) {
      throw new IOException(`Unexpected HDFS pipeline ack sequence ${ack.seqno}; expected ${this.#nextSequenceNumber}`);
    }
    if (ack.replies.length !== this.#block.locations.length) {
      throw new IOException(`HDFS pipeline ack returned ${ack.replies.length} statuses for ${this.#block.locations.length} DataNodes`);
    }
    for (let index = 0; index < ack.replies.length; index += 1) {
      const status = ack.replies[index]!;
      if (status !== 0) {
        throw new IOException(`DataNode pipeline member ${index} rejected packet ${this.#nextSequenceNumber} with status ${status}`);
      }
    }
    this.#bytesWritten += BigInt(data.byteLength);
    this.#nextSequenceNumber += 1n;
  }

  private getNextPacketCapacity(): number {
    const bytesPerChecksum = this.#options.checksum.getBytesPerChecksum();
    const offsetWithinChecksumChunk = Number(this.#bytesWritten % BigInt(bytesPerChecksum));
    if (offsetWithinChecksumChunk === 0) return this.#maximumDataLength;
    return Math.min(this.#maximumDataLength, bytesPerChecksum - offsetWithinChecksumChunk);
  }

  private ensureOpen(): void {
    if (this.#finished) throw new IOException('HDFS block writer is closed');
  }
}

function encodeWriteBlockRequest(
  block: HdfsLocatedBlock,
  options: HdfsDataNodeBlockWriterOptions,
  appendGenerationStamp?: bigint,
): Buffer {
  const extendedBlock = encodeExtendedBlock({ ...block, numBytes: options.blockSize });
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
    .writeString(2, options.clientName)
    .toBuffer();
  const checksum = new ProtobufWriter()
    .writeEnum(1, options.checksum.getChecksumType())
    .writeUInt32(2, options.checksum.getBytesPerChecksum())
    .toBuffer();
  const request = new ProtobufWriter()
    .writeMessage(1, clientOperationHeader);
  for (const node of block.locations.slice(1)) request.writeMessage(2, encodeDatanodeInfo(node));
  if (options.sourceDataNode !== undefined) request.writeMessage(3, encodeDatanodeInfo(options.sourceDataNode));
  request
    .writeEnum(4, appendGenerationStamp === undefined ? pipelineSetupCreate : pipelineSetupAppend)
    .writeUInt32(5, options.sourceDataNode === undefined ? block.locations.length : 0)
    .writeUInt64(6, appendGenerationStamp === undefined ? 0n : block.numBytes)
    .writeUInt64(7, appendGenerationStamp === undefined ? 0n : block.numBytes)
    .writeUInt64(8, options.sourceDataNode === undefined ? appendGenerationStamp ?? block.generationStamp : 0n)
    .writeMessage(9, checksum)
    .writeMessage(10, new ProtobufWriter().toBuffer());
  request.writeEnum(11, block.storageTypes[0] ?? HdfsStorageType.DISK);
  for (let index = 1; index < block.locations.length; index += 1) {
    request.writeEnum(12, block.storageTypes[index] ?? HdfsStorageType.DISK);
  }
  const storageId = block.storageIds[0];
  if (storageId !== undefined) request.writeString(16, storageId);
  for (let index = 1; index < block.locations.length; index += 1) {
    const targetStorageId = block.storageIds[index];
    if (targetStorageId !== undefined) request.writeString(17, targetStorageId);
  }

  const operationHeader = Buffer.allocUnsafe(3);
  operationHeader.writeUInt16BE(dataTransferVersion, 0);
  operationHeader[2] = writeBlockOpcode;
  return Buffer.concat([operationHeader, request.toDelimitedBuffer()]);
}

function encodePacket(
  offsetInBlock: bigint,
  seqno: bigint,
  lastPacketInBlock: boolean,
  data: Uint8Array,
  checksums: Uint8Array,
  syncBlock: boolean,
): Buffer {
  const packetLength = 4 + data.byteLength + checksums.byteLength;
  if (packetLength > 0x7fffffff) throw new RangeError(`HDFS packet is too large: ${packetLength}`);
  const writer = new ProtobufWriter()
    .writeSFixed64(1, offsetInBlock)
    .writeSFixed64(2, seqno)
    .writeBool(3, lastPacketInBlock)
    .writeSFixed32(4, data.byteLength);
  if (syncBlock) writer.writeBool(5, true);
  const header = writer.toBuffer();
  if (header.byteLength > 0x7fff) throw new RangeError(`HDFS packet header is too large: ${header.byteLength}`);
  const lengths = Buffer.allocUnsafe(6);
  lengths.writeInt32BE(packetLength, 0);
  lengths.writeInt16BE(header.byteLength, 4);
  return Buffer.concat([lengths, header, Buffer.from(checksums), Buffer.from(data)]);
}

function decodeBlockOpResponse(data: Uint8Array, operation: string): void {
  const reader = new ProtobufReader(data);
  let status: number | undefined;
  let firstBadLink: string | undefined;
  let message: string | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: status = reader.readEnum(field); break;
      case 2: firstBadLink = reader.readString(field); break;
      case 5: message = reader.readString(field); break;
      default: reader.skipField(field);
    }
  }
  if (status === undefined) throw new IOException(`BlockOpResponseProto for ${operation} is missing required field status`);
  if (status !== 0) {
    const detail = [firstBadLink, message].filter((value) => value !== undefined && value.length > 0).join(': ');
    throw new IOException(`DataNode rejected ${operation} with status ${status}${detail.length === 0 ? '' : `: ${detail}`}`);
  }
}

function decodePipelineAck(data: Uint8Array): { seqno: bigint; replies: number[] } {
  const reader = new ProtobufReader(data);
  let seqno: bigint | undefined;
  const replies: number[] = [];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) seqno = reader.readSInt64(field);
    else if (field.fieldNumber === 2) replies.push(reader.readEnum(field));
    else reader.skipField(field);
  }
  if (seqno === undefined) throw new IOException('PipelineAckProto is missing required field seqno');
  return { seqno, replies };
}

function validateDataNodePort(port: number): void {
  if (!Number.isInteger(port) || port < 1 || port > 0xffff) {
    throw new RangeError(`Invalid DataNode transfer port: ${port}`);
  }
}
