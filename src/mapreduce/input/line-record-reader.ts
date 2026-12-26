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
const emptyBuffer = Buffer.alloc(0);
const utf8ByteOrderMark = Buffer.from([0xef, 0xbb, 0xbf]);

export interface LineRecordReaderOptions {
  readonly configuration?: Configuration;
  readonly recordDelimiter?: Uint8Array;
}

interface ReadLineResult {
  readonly bytes: Buffer;
  readonly bytesConsumed: bigint;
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
    while (this.canReadRecord()) {
      const firstLine = source.getPosition() === 0n;
      const captureLimit = getCaptureLimit(this.#maxLineLength, firstLine);
      let { bytes, bytesConsumed } = await this.readLine(captureLimit);
      if (firstLine && bytes.subarray(0, 3).equals(utf8ByteOrderMark)) {
        bytes = bytes.subarray(3);
        bytesConsumed -= 3n;
      }

      if (bytesConsumed === 0n) break;
      if (bytesConsumed >= BigInt(this.#maxLineLength)) continue;

      this.#key = new LongWritable(initialKey);
      this.#value ??= new Text();
      this.#value.set(bytes);
      return true;
    }

    this.#key = null;
    this.#value = null;
    this.#finished = true;
    return false;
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
      const line = await this.readLine(0);
      if (line.bytesConsumed === 0n) break;
    } while (source.getPosition() < this.#splitStart);
  }

  private canReadRecord(): boolean {
    if (this.#compressed) return true;
    const position = this.#source!.getPosition();
    if (this.#recordDelimiter !== undefined) return position < this.#splitEnd;
    // The next split skips its first line, even when it starts at a line boundary.
    return position <= this.#splitEnd;
  }

  private async readLine(maximumCapturedBytes: number): Promise<ReadLineResult> {
    const source = this.#source!;
    const start = source.getPosition();
    const delimiter = this.#recordDelimiter;
    const chunks: Buffer[] = [];
    let captured = 0;
    let matched = 0;
    let delimiterLength = 0;

    while (true) {
      const chunk = source.current() ?? await source.refill();
      if (chunk === undefined) break;
      let end = 0;
      if (delimiter === undefined) {
        while (end < chunk.length && chunk[end] !== 0x0a && chunk[end] !== 0x0d) end++;
        if (end < chunk.length) {
          end++;
          delimiterLength = 1;
        }
      } else {
        // Carry a partial match across buffers, including self-overlapping delimiters.
        while (end < chunk.length) {
          const byte = chunk[end++]!;
          while (matched > 0 && byte !== delimiter[matched]) {
            matched = this.#delimiterPrefix![matched - 1]!;
          }
          if (byte === delimiter[matched]) matched++;
          if (matched === delimiter.length) {
            delimiterLength = matched;
            break;
          }
        }
      }

      source.advance(end);
      if (captured < maximumCapturedBytes) {
        const length = Math.min(end, maximumCapturedBytes - captured);
        chunks.push(chunk.subarray(0, length));
        captured += length;
      }
      if (delimiterLength === 0) continue;

      if (delimiter === undefined && chunk[end - 1] === 0x0d) {
        const next = source.current() ?? await source.refill();
        if (next?.[0] === 0x0a) {
          source.advance(1);
          delimiterLength++;
        }
      }
      break;
    }

    // Only a complete delimiter is excluded. A partial match at EOF is data.
    const bytesConsumed = source.getPosition() - start;
    const length = Math.min(captured, Number(bytesConsumed - BigInt(delimiterLength)));
    const bytes = length === 0 ? emptyBuffer
      : chunks.length === 1 ? chunks[0]!.subarray(0, length)
      : Buffer.concat(chunks, length);
    return { bytes, bytesConsumed };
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
  #buffer: Buffer = emptyBuffer;
  #finished = false;

  constructor(iterator: AsyncIterator<Uint8Array>, start: bigint) {
    this.#iterator = iterator;
    this.#position = start;
  }

  getPosition(): bigint {
    return this.#position;
  }

  current(): Buffer | undefined {
    return this.#buffer.length === 0 ? undefined : this.#buffer;
  }

  async refill(): Promise<Buffer | undefined> {
    while (!this.#finished) {
      const next = await this.#iterator.next();
      if (next.done) {
        this.#finished = true;
        break;
      }
      if (next.value.byteLength === 0) continue;
      this.#buffer = Buffer.isBuffer(next.value) ? next.value : Buffer.from(next.value);
      return this.#buffer;
    }
    return undefined;
  }

  advance(length: number): void {
    this.#buffer = this.#buffer.subarray(length);
    this.#position += BigInt(length);
  }

  async close(): Promise<void> {
    await this.#iterator.return?.();
  }
}

async function* readInputChunks(input: FSDataInputStream): AsyncGenerator<Buffer> {
  while (true) {
    const buffer = Buffer.allocUnsafe(inputBufferSize);
    const bytesRead = await input.read(buffer, 0, buffer.byteLength);
    if (bytesRead < 0) return;
    // A record spanning many short reads must not retain a full buffer per read.
    yield bytesRead === buffer.length ? buffer : Buffer.from(buffer.subarray(0, bytesRead));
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
