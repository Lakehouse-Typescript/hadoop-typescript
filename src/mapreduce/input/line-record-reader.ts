import { Readable, Transform } from 'node:stream';
import type { Configuration } from '../../common/config/configuration.js';
import { HadoopIOException } from '../../common/fs/errors.js';
import type { FileSystem } from '../../common/fs/file-system.js';
import type { FSDataInputStream } from '../../common/fs/streams.js';
import { CompressionCodecFactory } from '../../common/io/compression-codec-factory.js';
import type { CompressionCodec } from '../../common/io/compression-codec.js';
import { Text } from '../../common/io/bytes-writable.js';
import { LongWritable } from '../../common/io/primitive-writables.js';
import { FileSplit } from './file-split.js';

export const LINE_RECORD_READER_MAX_LINE_LENGTH = 'mapreduce.input.linerecordreader.line.maxlength';
export const TEXT_INPUT_FORMAT_RECORD_DELIMITER = 'textinputformat.record.delimiter';

const defaultMaximumLineLength = 0x7fff_ffff;
const inputBufferSize = 64 * 1024;
const lineBufferChunkSize = 8 * 1024;
const utf8ByteOrderMark = Buffer.from([0xef, 0xbb, 0xbf]);

export interface LineRecordReaderOptions {
  readonly configuration?: Configuration;
  readonly recordDelimiter?: Uint8Array;
}

interface ReadLineResult {
  readonly bytes: Buffer;
  readonly bytesConsumed: bigint;
  readonly delimiterLength?: number;
}

/** Reads Hadoop TextInputFormat records from a single file split. */
export class LineRecordReader {
  readonly #configuration: Configuration | undefined;
  readonly #delimiterOption: Buffer | undefined;
  #stream: FSDataInputStream | undefined;
  #rawReadable: Readable | undefined;
  #decodedReadable: Transform | undefined;
  #source: ByteSource | undefined;
  #splitStart = 0n;
  #splitEnd = 0n;
  #maxLineLength = defaultMaximumLineLength;
  #recordDelimiter: Buffer | undefined;
  #delimiterPrefix: number[] | undefined;
  #compressed = false;
  #needsAdditionalRecord = false;
  #initialized = false;
  #closed = false;
  #finished = false;
  #key: LongWritable | null = null;
  #value: Text | null = null;

  constructor(options: LineRecordReaderOptions = {}) {
    this.#configuration = options.configuration;
    this.#delimiterOption = options.recordDelimiter === undefined
      ? undefined
      : Buffer.from(options.recordDelimiter);
    if (this.#delimiterOption?.byteLength === 0) {
      throw new RangeError('A record delimiter must contain at least one byte');
    }
  }

  async initialize(fileSystem: FileSystem, split: FileSplit): Promise<void> {
    if (this.#initialized || this.#stream !== undefined) {
      throw new HadoopIOException('LineRecordReader has already been initialized');
    }
    if (this.#closed) throw new HadoopIOException('LineRecordReader is closed');

    const configuration = this.#configuration ?? fileSystem.getConf();
    this.#maxLineLength = configuration.getInt(LINE_RECORD_READER_MAX_LINE_LENGTH, defaultMaximumLineLength);
    const configuredDelimiter = configuration.get(TEXT_INPUT_FORMAT_RECORD_DELIMITER);
    const delimiter = this.#delimiterOption
      ?? (configuredDelimiter === undefined ? undefined : Buffer.from(configuredDelimiter, 'utf8'));
    if (delimiter?.byteLength === 0) {
      throw new RangeError('A record delimiter must contain at least one byte');
    }
    this.#recordDelimiter = delimiter;
    this.#delimiterPrefix = delimiter === undefined ? undefined : buildPrefixTable(delimiter);
    this.#splitStart = split.getStart();
    this.#splitEnd = this.#splitStart + split.getLength();

    const path = split.getPath();
    const fileLength = (await fileSystem.getFileStatus(path)).getLen();
    const codec = new CompressionCodecFactory(configuration).getCodec(path);
    this.#compressed = codec !== undefined;
    this.#stream = await fileSystem.open(path);

    try {
      if (codec !== undefined) {
        this.initializeCompressedInput(codec, split, fileLength);
      } else if (this.#splitStart !== 0n && delimiter !== undefined) {
        await this.initializeDelimitedInput(delimiter, fileLength);
      } else {
        this.#stream.seek(this.#splitStart);
        this.#source = new ByteSource(readInputChunks(this.#stream)[Symbol.asyncIterator](), this.#splitStart);
      }

      if (!this.#compressed && this.#splitStart !== 0n && delimiter === undefined) {
        // The preceding split owns a record that reaches this split boundary.
        await this.readLine(0);
      }
      this.#initialized = true;
    } catch (error) {
      await this.close();
      throw error;
    }
  }

  async nextKeyValue(): Promise<boolean> {
    this.ensureInitialized();
    if (this.#finished) return false;

    const source = this.#source!;
    const initialKey = source.getPosition();
    this.#key = new LongWritable(initialKey);
    this.#value ??= new Text();

    let line: ReadLineResult = { bytes: Buffer.alloc(0), bytesConsumed: 0n };
    let valueBytes: Buffer = Buffer.alloc(0);
    let newSize = 0n;

    while (this.canReadRecord()) {
      const lineStart = source.getPosition();
      const extraRecord = !this.#compressed
        && lineStart >= this.#splitEnd
        && this.#needsAdditionalRecord;
      const captureLimit = getCaptureLimit(this.#maxLineLength, lineStart === 0n);
      line = await this.readLine(captureLimit);
      valueBytes = line.bytes;
      newSize = line.bytesConsumed;

      if (lineStart === 0n && valueBytes.byteLength >= 3
        && valueBytes.subarray(0, 3).equals(utf8ByteOrderMark)) {
        valueBytes = valueBytes.subarray(3);
        newSize = newSize >= 3n ? newSize - 3n : 0n;
      }

      if (extraRecord) this.#needsAdditionalRecord = false;
      if (newSize === 0n || newSize < BigInt(this.#maxLineLength)) break;
      // An over-long record is skipped even when it is the last one in this split.
      const position = source.getPosition();
      if (this.#recordDelimiter !== undefined && (position === this.#splitEnd
        || position - BigInt(line.delimiterLength ?? 0) < this.#splitEnd)) newSize = 0n;
    }

    if (newSize === 0n) {
      this.#key = null;
      this.#value = null;
      this.#finished = true;
      return false;
    }

    this.#value.set(valueBytes);
    return true;
  }

  getCurrentKey(): LongWritable | null {
    return this.#key;
  }

  getCurrentValue(): Text | null {
    return this.#value;
  }

  getProgress(): number {
    if (!this.#initialized || this.#splitStart === this.#splitEnd) return 0;
    const position = this.#compressed
      ? this.#stream?.getPosBigInt() ?? this.#splitStart
      : this.#source?.getPosition() ?? this.#splitStart;
    const progress = Number(position - this.#splitStart) / Number(this.#splitEnd - this.#splitStart);
    return Math.max(0, Math.min(1, progress));
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#decodedReadable?.destroy();
    this.#rawReadable?.destroy();
    try {
      await this.#source?.close();
    } finally {
      await this.#stream?.close();
    }
  }

  private initializeCompressedInput(codec: CompressionCodec, split: FileSplit, fileLength: bigint): void {
    const splitEnd = split.getStart() + split.getLength();
    if (codec.splittable === true && (split.getStart() !== 0n || splitEnd < fileLength)) {
      throw new HadoopIOException(
        `Compression codec ${codec.className} advertises split support but does not provide a split decoder`,
      );
    }
    if (split.getStart() !== 0n || splitEnd < fileLength) {
      throw new HadoopIOException(`Compressed input ${split.getPath()} requires a full-file split`);
    }

    this.#stream!.seek(0n);
    this.#rawReadable = Readable.from(readInputChunks(this.#stream!));
    this.#decodedReadable = codec.createInputStream(this.#rawReadable);
    this.#source = new ByteSource(this.#decodedReadable[Symbol.asyncIterator](), 0n);
  }

  private async initializeDelimitedInput(delimiter: Buffer, fileLength: bigint): Promise<void> {
    const stream = this.#stream!;
    const lookBehind = BigInt(delimiter.length) * 2n;
    const start = this.#delimiterPrefix![delimiter.length - 1]! > 0
      ? await findDelimiterAlignmentStart(stream, this.#splitStart, fileLength, delimiter)
      : this.#splitStart > lookBehind ? this.#splitStart - lookBehind : 0n;
    stream.seek(start);
    this.#source = new ByteSource(readInputChunks(stream)[Symbol.asyncIterator](), start);
    const source = this.#source;
    do {
      const line = await this.readDelimitedLine(0, delimiter, this.#delimiterPrefix!);
      if (line.bytesConsumed === 0n) break;
    } while (source.getPosition() < this.#splitStart);
  }

  private canReadRecord(): boolean {
    if (this.#compressed) return true;
    const position = this.#source!.getPosition();
    if (this.#recordDelimiter !== undefined) return position < this.#splitEnd;
    return position <= this.#splitEnd || this.#needsAdditionalRecord;
  }

  private async readLine(maximumCapturedBytes: number): Promise<ReadLineResult> {
    return this.#recordDelimiter === undefined
      ? this.readDefaultLine(maximumCapturedBytes)
      : this.readDelimitedLine(maximumCapturedBytes, this.#recordDelimiter, this.#delimiterPrefix!);
  }

  private async readDefaultLine(maximumCapturedBytes: number): Promise<ReadLineResult> {
    const source = this.#source!;
    const value = new LineBuffer(maximumCapturedBytes);
    let bytesConsumed = 0n;

    while (true) {
      const byte = await source.readByte();
      if (byte < 0) return { bytes: value.toBuffer(), bytesConsumed };
      bytesConsumed += 1n;

      if (byte === 0x0a) return { bytes: value.toBuffer(), bytesConsumed };
      if (byte === 0x0d) {
        const atSplitBoundary = !this.#compressed && source.getPosition() === this.#splitEnd;
        const nextByte = await source.readByte();
        if (nextByte === 0x0a) {
          bytesConsumed += 1n;
        } else if (nextByte >= 0) {
          if (atSplitBoundary) this.#needsAdditionalRecord = true;
          source.unreadByte(nextByte);
        }
        return { bytes: value.toBuffer(), bytesConsumed };
      }

      value.append(byte);
    }
  }

  private async readDelimitedLine(
    maximumCapturedBytes: number,
    delimiter: Buffer,
    prefixTable: readonly number[],
  ): Promise<ReadLineResult> {
    const source = this.#source!;
    const value = new LineBuffer(maximumCapturedBytes);
    let matchedBytes = 0;
    let bytesConsumed = 0n;

    while (true) {
      const byte = await source.readByte();
      if (byte < 0) {
        for (let index = 0; index < matchedBytes; index += 1) value.append(delimiter[index]!);
        return { bytes: value.toBuffer(), bytesConsumed };
      }
      bytesConsumed += 1n;

      while (matchedBytes > 0 && byte !== delimiter[matchedBytes]) {
        const fallbackLength = prefixTable[matchedBytes - 1]!;
        const releasedLength = matchedBytes - fallbackLength;
        for (let index = 0; index < releasedLength; index += 1) value.append(delimiter[index]!);
        matchedBytes = fallbackLength;
      }

      if (byte === delimiter[matchedBytes]) {
        matchedBytes += 1;
        if (matchedBytes === delimiter.byteLength) {
          return { bytes: value.toBuffer(), bytesConsumed, delimiterLength: matchedBytes };
        }
      } else {
        value.append(byte);
      }
    }
  }

  private ensureInitialized(): void {
    if (!this.#initialized || this.#closed || this.#source === undefined) {
      throw new HadoopIOException('LineRecordReader is not initialized or has been closed');
    }
  }
}

class ByteSource {
  readonly #iterator: AsyncIterator<Uint8Array>;
  #position: bigint;
  #buffer: Uint8Array = new Uint8Array();
  #bufferIndex = 0;
  #pendingByte: number | undefined;
  #finished = false;

  constructor(iterator: AsyncIterator<Uint8Array>, start: bigint) {
    this.#iterator = iterator;
    this.#position = start;
  }

  getPosition(): bigint {
    return this.#position;
  }

  async readByte(): Promise<number> {
    if (this.#pendingByte !== undefined) {
      const byte = this.#pendingByte;
      this.#pendingByte = undefined;
      this.#position += 1n;
      return byte;
    }
    if (this.#finished) return -1;

    while (this.#bufferIndex >= this.#buffer.byteLength) {
      const next = await this.#iterator.next();
      if (next.done) {
        this.#finished = true;
        return -1;
      }
      this.#buffer = next.value;
      this.#bufferIndex = 0;
      if (this.#buffer.byteLength === 0) continue;
    }

    const byte = this.#buffer[this.#bufferIndex]!;
    this.#bufferIndex += 1;
    this.#position += 1n;
    return byte;
  }

  unreadByte(byte: number): void {
    if (this.#pendingByte !== undefined || byte < 0 || this.#position === 0n) {
      throw new HadoopIOException('Unable to return a byte to the input stream');
    }
    this.#pendingByte = byte;
    this.#position -= 1n;
  }

  async close(): Promise<void> {
    await this.#iterator.return?.();
  }
}

class LineBuffer {
  readonly #limit: number;
  readonly #chunks: Buffer[] = [];
  #buffer: Buffer | undefined;
  #bufferLength = 0;
  #length = 0;

  constructor(limit: number) {
    this.#limit = Math.max(0, limit);
  }

  append(byte: number): void {
    if (this.#length >= this.#limit) return;
    if (this.#buffer === undefined || this.#bufferLength === this.#buffer.byteLength) {
      if (this.#buffer !== undefined) this.#chunks.push(this.#buffer);
      const remaining = this.#limit - this.#length;
      this.#buffer = Buffer.allocUnsafe(Math.min(lineBufferChunkSize, remaining));
      this.#bufferLength = 0;
    }
    this.#buffer[this.#bufferLength] = byte;
    this.#bufferLength += 1;
    this.#length += 1;
  }

  toBuffer(): Buffer {
    if (this.#chunks.length === 0) {
      return this.#buffer === undefined
        ? Buffer.alloc(0)
        : this.#buffer.subarray(0, this.#bufferLength);
    }
    const chunks = this.#buffer === undefined
      ? this.#chunks
      : [...this.#chunks, this.#buffer.subarray(0, this.#bufferLength)];
    return Buffer.concat(chunks, this.#length);
  }
}

async function* readInputChunks(input: FSDataInputStream): AsyncGenerator<Buffer> {
  while (true) {
    const buffer = Buffer.allocUnsafe(inputBufferSize);
    const bytesRead = await input.read(buffer, 0, buffer.byteLength);
    if (bytesRead < 0) return;
    yield Buffer.from(buffer.subarray(0, bytesRead));
  }
}

async function findDelimiterAlignmentStart(
  input: FSDataInputStream, splitStart: bigint, fileLength: bigint, delimiter: Buffer,
): Promise<bigint> {
  // A byte outside the delimiter provides a safe starting point even when the delimiter overlaps itself.
  const delimiterBytes = new Set(delimiter);
  let end = splitStart < fileLength ? splitStart : fileLength;
  let chunkSize = 64;
  while (end > 0n) {
    const length = Number(end < BigInt(chunkSize) ? end : BigInt(chunkSize));
    const start = end - BigInt(length);
    const bytes = Buffer.allocUnsafe(length);
    input.seek(start);
    await input.readFully(bytes);
    for (let index = length - 1; index >= 0; index -= 1) {
      if (!delimiterBytes.has(bytes[index]!)) return start + BigInt(index + 1);
    }
    end = start;
    chunkSize = Math.min(inputBufferSize, chunkSize * 2);
  }
  return 0n;
}

function buildPrefixTable(delimiter: Buffer): number[] {
  const prefixTable = new Array<number>(delimiter.byteLength).fill(0);
  let prefixLength = 0;
  for (let index = 1; index < delimiter.byteLength; index += 1) {
    while (prefixLength > 0 && delimiter[index] !== delimiter[prefixLength]) {
      prefixLength = prefixTable[prefixLength - 1]!;
    }
    if (delimiter[index] === delimiter[prefixLength]) prefixLength += 1;
    prefixTable[index] = prefixLength;
  }
  return prefixTable;
}

function getCaptureLimit(maximumLineLength: number, hasByteOrderMarkAllowance: boolean): number {
  const extra = hasByteOrderMarkAllowance ? 3 : 0;
  return Math.max(0, Math.min(defaultMaximumLineLength, maximumLineLength + extra));
}
