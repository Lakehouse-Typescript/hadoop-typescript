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
const pipelineStages = { append: 0, appendRecovery: 1, streamingRecovery: 3, closeRecovery: 5, create: 6 } as const;
const maximumPacketHeaderLength = 33;
const maximumResponseLength = 1024 * 1024;
const heartbeatSequenceNumber = -1n;
const defaultHeartbeatIntervalMs = 30_000;
const pipelineTimeoutExtensionMs = 5_000;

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

/** Reports a failed write pipeline and the position of the DataNode to leave out of the next one. */
export class HdfsPipelineException extends IOException {
  readonly badNodeIndex: number;

  constructor(message: string, badNodeIndex = 0, options?: ErrorOptions) {
    super(message, options);
    this.badNodeIndex = badNodeIndex;
  }
}

/** Describes how to continue a block that already has numBytes acknowledged bytes under an older generation stamp. */
export interface HdfsBlockReopening {
  readonly stage: 'append' | 'appendRecovery' | 'streamingRecovery';
  readonly generationStamp: bigint;
  readonly bytesSent?: bigint;
  /** Data that the previous pipeline did not acknowledge. The next flush sends it again. */
  readonly unacknowledged?: Uint8Array;
}

interface PipelineRequest {
  readonly stage: keyof typeof pipelineStages;
  readonly generationStamp: bigint;
  readonly bytesSent?: bigint;
}

interface PendingAcknowledgement {
  readonly sequenceNumber: bigint;
  readonly lastPacket: boolean;
  readonly resolve: () => void;
  readonly reject: (error: Error) => void;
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
  readonly #acknowledgements: PendingAcknowledgement[] = [];
  #pending: Buffer;
  #inFlight: Buffer = Buffer.alloc(0);
  #bytesWritten: bigint;
  #nextSequenceNumber = 0n;
  #heartbeatTimer: NodeJS.Timeout | undefined;
  #acknowledgementTimer: NodeJS.Timeout | undefined;
  #failure: HdfsPipelineException | undefined;
  #closing = false;
  #finished = false;

  private constructor(
    socket: Duplex,
    input: DataNodeSocketReader,
    block: HdfsLocatedBlock,
    options: HdfsDataNodeBlockWriterOptions,
    maximumDataLength: number,
    initialBytes: bigint,
    unacknowledged: Uint8Array,
  ) {
    this.#socket = socket;
    this.#input = input;
    this.#block = block;
    this.#options = options;
    this.#maximumDataLength = maximumDataLength;
    this.#bytesWritten = initialBytes;
    this.#pending = Buffer.from(unacknowledged);
    if (options.sourceDataNode === undefined) {
      void this.readAcknowledgements();
      this.scheduleHeartbeat();
    } else this.#transferResponse = readDataNodeTransferResponse(input, maximumResponseLength);
  }

  static async connect(
    block: HdfsLocatedBlock,
    options: HdfsDataNodeBlockWriterOptions,
    reopening?: HdfsBlockReopening,
  ): Promise<HdfsDataNodeBlockWriter> {
    if (options.sourceDataNode !== undefined && (block.locations.length > 1 || reopening !== undefined)) {
      throw new IOException('HDFS DataNode transfers require one target and cannot append');
    }
    if (reopening !== undefined && (reopening.generationStamp <= block.generationStamp || block.numBytes > options.blockSize
      || (reopening.stage !== 'streamingRecovery' && block.numBytes === options.blockSize))) {
      throw new IOException(`Invalid HDFS append block ${block.blockId}`);
    }
    const { socket, input } = await openPipeline(block, options, reopening ?? {
      stage: 'create', generationStamp: options.sourceDataNode === undefined ? block.generationStamp : 0n,
    });
    const chunksPerPacket = Math.floor(
      (options.packetSize - maximumPacketHeaderLength)
      / (options.checksum.getBytesPerChecksum() + options.checksum.getChecksumSize()),
    );
    return new HdfsDataNodeBlockWriter(
      socket, input, reopening === undefined ? block : { ...block, generationStamp: reopening.generationStamp }, options,
      chunksPerPacket * options.checksum.getBytesPerChecksum(), reopening === undefined ? 0n : block.numBytes,
      reopening?.unacknowledged ?? Buffer.alloc(0),
    );
  }

  /** Finalizes a block whose data was all acknowledged before its pipeline failed. */
  static async recoverClose(
    block: HdfsLocatedBlock, options: HdfsDataNodeBlockWriterOptions, generationStamp: bigint,
  ): Promise<void> {
    const { socket } = await openPipeline(block, options, { stage: 'closeRecovery', generationStamp });
    socket.end();
  }

  /** Returns the length of the block including data that is still buffered or in flight. */
  getBytesWritten(): bigint {
    return this.getBytesSent() + BigInt(this.#pending.byteLength);
  }

  getBytesSent(): bigint {
    return this.#bytesWritten + BigInt(this.#inFlight.byteLength);
  }

  getAcknowledgedLength(): bigint {
    return this.#bytesWritten;
  }

  getUnacknowledgedData(): Buffer {
    return Buffer.concat([this.#inFlight, this.#pending]);
  }

  /** Tells whether every byte was acknowledged and only the end of the block is still unconfirmed. */
  isClosing(): boolean {
    return this.#closing;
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
    await this.sendPending(false);
  }

  async sync(): Promise<void> {
    this.ensureOpen();
    if (this.#pending.byteLength > 0) await this.sendPending(true);
    else await this.sendPacket(Buffer.alloc(0), false, true);
  }

  async finish(syncBlock = false): Promise<HdfsLocatedBlock> {
    this.ensureOpen();
    try {
      await this.flush();
      this.#closing = true;
      await this.sendPacket(Buffer.alloc(0), true, syncBlock);
      if (this.#transferResponse !== undefined) {
        const response = await finishDataNodeTransfer(this.#socket, this.#transferResponse);
        if (response !== undefined) decodeBlockOpResponse(response, 'WRITE_BLOCK', this.#block);
      }
      this.#finished = true;
      this.clearTimers();
      this.#socket.end();
      return { ...this.#block, numBytes: this.#bytesWritten };
    } catch (error) {
      this.close();
      throw error;
    }
  }

  close(): void {
    if (this.#finished) return;
    this.#finished = true;
    this.clearTimers();
    this.#socket.destroy();
  }

  private async sendPending(syncBlock: boolean): Promise<void> {
    while (this.#pending.byteLength > 0) {
      const capacity = this.getNextPacketCapacity();
      this.#inFlight = this.#pending.subarray(0, capacity);
      this.#pending = this.#pending.subarray(capacity);
      await this.sendPacket(this.#inFlight, false, syncBlock);
      this.#bytesWritten += BigInt(this.#inFlight.byteLength);
      this.#inFlight = Buffer.alloc(0);
    }
  }

  private async sendPacket(data: Buffer, lastPacket: boolean, syncBlock: boolean): Promise<void> {
    if (this.#failure !== undefined) throw this.#failure;
    const checksums = lastPacket ? Buffer.alloc(0) : this.#options.checksum.computeChunkedSums(data);
    const sequenceNumber = this.#nextSequenceNumber;
    const packet = encodePacket(this.#bytesWritten, sequenceNumber, lastPacket, data, checksums, syncBlock);
    this.#nextSequenceNumber += 1n;
    if (this.#options.sourceDataNode !== undefined) {
      await writeDataNodeSocket(this.#socket, packet);
      return;
    }
    const acknowledged = this.expectAcknowledgement(sequenceNumber, lastPacket);
    this.scheduleHeartbeat();
    // The acknowledgement reader knows best which DataNode broke the connection, so a failed write waits for its verdict.
    await Promise.all([acknowledged, writeDataNodeSocket(this.#socket, packet).catch(() => undefined)]);
  }

  private expectAcknowledgement(sequenceNumber: bigint, lastPacket: boolean): Promise<void> {
    if (this.#acknowledgements.length === 0) this.startAcknowledgementTimer();
    return new Promise((resolve, reject) => {
      this.#acknowledgements.push({ sequenceNumber, lastPacket, resolve, reject });
    });
  }

  private async readAcknowledgements(): Promise<void> {
    try {
      while (true) {
        const ack = decodePipelineAck(await this.#input.readDelimitedMessage(maximumResponseLength));
        for (let index = ack.replies.length - 1; index >= 0; index -= 1) {
          if (ack.replies[index] === 0) continue;
          throw new HdfsPipelineException(
            `DataNode pipeline member ${index} rejected packet ${ack.seqno} with status ${ack.replies[index]}`, index,
          );
        }
        const expected = this.#acknowledgements[0];
        if (ack.seqno !== expected?.sequenceNumber) {
          throw new IOException(`Unexpected HDFS pipeline ack sequence ${ack.seqno}; expected ${expected?.sequenceNumber}`);
        }
        if (ack.replies.length !== this.#block.locations.length) {
          throw new IOException(`HDFS pipeline ack returned ${ack.replies.length} statuses for ${this.#block.locations.length} DataNodes`);
        }
        this.#acknowledgements.shift();
        clearTimeout(this.#acknowledgementTimer);
        if (this.#acknowledgements.length > 0) this.startAcknowledgementTimer();
        expected.resolve();
        if (expected.lastPacket) return;
      }
    } catch (error) {
      this.fail(asPipelineException(error));
    }
  }

  private fail(error: HdfsPipelineException): void {
    this.#failure ??= error;
    this.clearTimers();
    this.#socket.destroy();
    for (const { reject } of this.#acknowledgements.splice(0)) reject(this.#failure);
  }

  private startAcknowledgementTimer(): void {
    const timeoutMs = getPipelineTimeoutMs(this.#options, this.#block.locations.length);
    if (timeoutMs === 0) return;
    this.#acknowledgementTimer = setTimeout(() => {
      this.fail(new HdfsPipelineException(`HDFS pipeline did not acknowledge a packet within ${timeoutMs} ms`));
    }, timeoutMs);
  }

  /** Keeps an idle pipeline from reaching the DataNodes' socket timeout. */
  private scheduleHeartbeat(): void {
    clearTimeout(this.#heartbeatTimer);
    if (this.#closing) return;
    const timeoutMs = this.#options.socketTimeoutMs ?? 60_000;
    this.#heartbeatTimer = setTimeout(() => {
      this.expectAcknowledgement(heartbeatSequenceNumber, false).catch(() => undefined);
      writeDataNodeSocket(this.#socket, encodePacket(0n, heartbeatSequenceNumber, false, Buffer.alloc(0), Buffer.alloc(0), false))
        .catch(() => undefined);
      this.scheduleHeartbeat();
    }, timeoutMs === 0 ? defaultHeartbeatIntervalMs : Math.ceil(timeoutMs / 2));
    this.#heartbeatTimer.unref();
  }

  private clearTimers(): void {
    clearTimeout(this.#heartbeatTimer);
    clearTimeout(this.#acknowledgementTimer);
  }

  private getNextPacketCapacity(): number {
    const bytesPerChecksum = this.#options.checksum.getBytesPerChecksum();
    const offsetWithinChecksumChunk = Number(this.#bytesWritten % BigInt(bytesPerChecksum));
    if (offsetWithinChecksumChunk === 0) return this.#maximumDataLength;
    return Math.min(this.#maximumDataLength, bytesPerChecksum - offsetWithinChecksumChunk);
  }

  private ensureOpen(): void {
    if (this.#finished) throw new IOException('HDFS block writer is closed');
    if (this.#failure !== undefined) throw this.#failure;
  }
}

async function openPipeline(
  block: HdfsLocatedBlock, options: HdfsDataNodeBlockWriterOptions, request: PipelineRequest,
): Promise<{ readonly socket: Duplex; readonly input: DataNodeSocketReader }> {
  if (block.locations.length === 0) throw new IOException(`Block ${block.blockId} has no DataNode locations`);
  if (block.corrupt) throw new IOException(`NameNode marked block ${block.blockId} as corrupt`);
  validateHdfsDataNodeBlockWriterOptions(options);
  const firstNode = block.locations[0]!;
  const host = options.useDataNodeHostname === true ? firstNode.hostName : firstNode.ipAddress;
  if (host.length === 0) throw new IOException(`Block ${block.blockId} has an empty DataNode host`);
  validateDataNodePort(firstNode.xferPort);

  let socket: Duplex | undefined;
  try {
    const connection = await openHdfsDataTransfer({
      host, port: firstNode.xferPort, connectTimeoutMs: options.connectTimeoutMs ?? 20_000,
      socketTimeoutMs: getPipelineTimeoutMs(options, block.locations.length),
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    }, block.blockToken, options.dataTransferProtection);
    socket = connection.socket;
    await writeDataNodeSocket(socket, encodeWriteBlockRequest(block, options, request));
    if (options.sourceDataNode === undefined) {
      decodeBlockOpResponse(await connection.input.readDelimitedMessage(maximumResponseLength), 'WRITE_BLOCK', block);
    }
    return connection;
  } catch (error) {
    socket?.destroy();
    if (options.signal?.aborted) throw error;
    throw asPipelineException(error);
  }
}

/** Gives DataNodes time to report a stalled pipeline member before the client blames the first one. */
function getPipelineTimeoutMs(options: HdfsDataNodeBlockWriterOptions, dataNodeCount: number): number {
  const timeoutMs = options.socketTimeoutMs ?? 60_000;
  return timeoutMs + dataNodeCount * Math.min(timeoutMs, pipelineTimeoutExtensionMs);
}

function asPipelineException(error: unknown): HdfsPipelineException {
  if (error instanceof HdfsPipelineException) return error;
  return new HdfsPipelineException(error instanceof Error ? error.message : String(error), 0, { cause: error });
}

function encodeWriteBlockRequest(
  block: HdfsLocatedBlock,
  options: HdfsDataNodeBlockWriterOptions,
  { stage, generationStamp, bytesSent }: PipelineRequest,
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
    .writeEnum(4, pipelineStages[stage])
    .writeUInt32(5, options.sourceDataNode === undefined ? block.locations.length : 0)
    .writeUInt64(6, stage === 'create' ? 0n : block.numBytes)
    .writeUInt64(7, stage === 'create' ? 0n : bytesSent ?? block.numBytes)
    .writeUInt64(8, generationStamp)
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

function decodeBlockOpResponse(data: Uint8Array, operation: string, block: HdfsLocatedBlock): void {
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
    const badNodeIndex = block.locations.findIndex((node) => firstBadLink === `${node.ipAddress}:${node.xferPort}`);
    throw new HdfsPipelineException(
      `DataNode rejected ${operation} with status ${status}${detail.length === 0 ? '' : `: ${detail}`}`, Math.max(badNodeIndex, 0),
    );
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
