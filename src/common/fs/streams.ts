import type { FileHandle } from 'node:fs/promises';
import { EOFException } from '../io/errors.js';
import { HadoopIOException, IllegalArgumentException, UnsupportedOperationException } from './errors.js';
import type { FileSystemStatistics } from './file-system-statistics.js';
import { HdfsSyncFlag, hdfsSyncFlags } from '../../hdfs/protocol/sync-flag.js';

/** A byte range in an open file. */
export interface FileRange {
  readonly offset: number | bigint;
  readonly length: number;
}

export interface RangeSource {
  readonly size: number;
  readRange(offset: number, length: number, signal?: AbortSignal): Promise<Uint8Array>;
}

/** File readers such as Parquet use read(offset, length) for the same operation. */
export interface RangeFile extends RangeSource {
  read(offset: number, length: number, signal?: AbortSignal): Promise<Uint8Array>;
}

export interface RangeSourceOptions {
  /** Retain up to this many bytes of immutable ranges per source. Defaults to zero. */
  readonly cacheBytes?: number;
}

// Parquet metadata, layout and data readers often request the same header
// and subsets of the same footer. Keep only ranges we actually fetched.
class RangeCache {
  readonly #entries: { offset: number; data: Buffer }[] = [];
  #bytes = 0;

  constructor(private readonly limit: number) {}

  get(offset: number, length: number): Buffer | undefined {
    for (let i = this.#entries.length - 1; i >= 0; i--) {
      const entry = this.#entries[i]!;
      const start = offset - entry.offset;
      if (start < 0 || start + length > entry.data.length) continue;
      if (i !== this.#entries.length - 1) {
        this.#entries.splice(i, 1);
        this.#entries.push(entry);
      }
      return Buffer.from(entry.data.subarray(start, start + length));
    }
    return undefined;
  }

  put(offset: number, data: Buffer): void {
    if (data.length === 0 || data.length > this.limit) return;
    // Drop redundant ranges before evicting unrelated data. A concurrent read
    // may also have cached the entire request while it was in flight.
    const end = offset + data.length;
    for (let i = this.#entries.length - 1; i >= 0; i--) {
      const entry = this.#entries[i]!;
      const entryEnd = entry.offset + entry.data.length;
      if (entry.offset <= offset && entryEnd >= end) {
        return;
      }
      if (offset <= entry.offset && end >= entryEnd) {
        this.#entries.splice(i, 1);
        this.#bytes -= entry.data.length;
      }
    }
    // Bound metadata and lookup work as well, even for one-byte reads.
    while (this.#entries.length >= 64 || this.#bytes + data.length > this.limit) {
      this.#bytes -= this.#entries.shift()!.data.length;
    }
    // Isolate cached bytes from writes or transfers of caller-owned buffers.
    const copy = Buffer.allocUnsafeSlow(data.length);
    copy.set(data);
    this.#entries.push({ offset, data: copy });
    this.#bytes += data.length;
  }
}

export interface VectoredReadOptions {
  /** Merge ranges separated by fewer than this many bytes. Defaults to 16 KiB. */
  readonly minSeekSize?: number;
  /** Maximum merged size in bytes. Defaults to 1 MiB. Use zero for individual reads. */
  readonly maxReadSize?: number;
  /** Maximum simultaneous reads in this batch. Defaults to four. */
  readonly concurrency?: number;
  /** Stop scheduling ranges and retries, then drain active reads. */
  readonly signal?: AbortSignal;
}

export interface FSDataInputBackend {
  readAt(buffer: Uint8Array, position: bigint, offset: number, length: number): Promise<number>;
  seekToNewSource?(position: bigint): Promise<boolean>;
  close(): Promise<void>;
}

export interface FSDataOutputBackend {
  getPos(): number | bigint;
  write(data: Uint8Array | string, offset?: number, length?: number): Promise<void>;
  flush(): Promise<void>;
  hflush(): Promise<void>;
  hsync(flags?: Iterable<HdfsSyncFlag>): Promise<void>;
  hasCapability?(capability: string): boolean;
  close(): Promise<void>;
  abort?(): Promise<void>;
}

export class FSDataInputStream {
  readonly #handle: FileHandle | undefined;
  readonly #backend: FSDataInputBackend | undefined;
  readonly #length: bigint;
  #position = 0n;
  #closed = false;

  constructor(
    source: FileHandle | FSDataInputBackend,
    length: bigint,
    private readonly statistics?: FileSystemStatistics,
  ) {
    if (length < 0n) throw new RangeError(`Invalid input stream length: ${length}`);
    statistics?.registerTaskActivity();
    if (isInputBackend(source)) this.#backend = source;
    else this.#handle = source;
    this.#length = length;
  }

  getPos(): number {
    return toSafeNumber(this.#position, 'Input stream position');
  }

  getPosBigInt(): bigint {
    return this.#position;
  }

  getLength(): bigint {
    return this.#length;
  }

  hasCapability(capability: string): boolean {
    return capability.toLowerCase() === 'in:readvectored';
  }

  seek(position: number | bigint): void {
    this.#position = toPosition(position);
  }

  async seekToNewSource(position: number | bigint): Promise<boolean> {
    this.ensureOpen();
    if (this.#backend?.seekToNewSource !== undefined) {
      const target = toPosition(position);
      const changed = await this.#backend.seekToNewSource(target);
      this.#position = target;
      return changed;
    }
    return false;
  }

  async available(): Promise<number> {
    this.ensureOpen();
    const remaining = this.#length - this.#position;
    return remaining <= 0n ? 0 : Number(remaining > BigInt(Number.MAX_SAFE_INTEGER)
      ? BigInt(Number.MAX_SAFE_INTEGER)
      : remaining);
  }

  async read(): Promise<number>;
  async read(buffer: Uint8Array, offset?: number, length?: number): Promise<number>;
  async read(buffer?: Uint8Array, offset = 0, length?: number): Promise<number> {
    this.ensureOpen();
    if (buffer === undefined) {
      const byte = Buffer.allocUnsafe(1);
      const result = await this.readBuffer(byte, 0, 1, this.#position);
      if (result < 0) return -1;
      this.#position += BigInt(result);
      return byte[0] ?? -1;
    }
    const requestedLength = length ?? buffer.byteLength - offset;
    validateBufferRange(buffer, offset, requestedLength);
    if (requestedLength === 0) return 0;
    const result = await this.readBuffer(buffer, offset, requestedLength, this.#position);
    if (result > 0) this.#position += BigInt(result);
    return result;
  }

  async readAt(
    buffer: Uint8Array,
    position: number | bigint,
    offset = 0,
    length = buffer.byteLength - offset,
  ): Promise<number> {
    this.ensureOpen();
    validateBufferRange(buffer, offset, length);
    const start = toPosition(position);
    if (length === 0) return 0;
    return this.readBuffer(buffer, offset, length, start);
  }

  async readFully(buffer: Uint8Array, offset = 0, length = buffer.byteLength - offset): Promise<void> {
    return this.fill(buffer, offset, length);
  }

  /** Fill a buffer from an absolute file position, preserving the sequential cursor. */
  async readFullyAt(
    buffer: Uint8Array,
    position: number | bigint,
    offset = 0,
    length = buffer.byteLength - offset,
  ): Promise<void> {
    return this.fill(buffer, offset, length, toPosition(position));
  }

  /** Borrow this stream for positioned reads. The caller keeps ownership. */
  asRangeSource({ cacheBytes = 0 }: RangeSourceOptions = {}): RangeSource {
    this.ensureOpen();
    if (!Number.isSafeInteger(cacheBytes) || cacheBytes < 0) {
      throw new IllegalArgumentException(`Invalid range cache size: ${cacheBytes}`);
    }
    if (this.#length > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new IllegalArgumentException('Use readFullyAt with bigint offsets for this file length');
    }
    const size = Number(this.#length);
    const cache = cacheBytes > 0 ? new RangeCache(cacheBytes) : undefined;
    return {
      size,
      readRange: async (offset, length, signal) => {
        signal?.throwIfAborted();
        this.ensureOpen();
        if (!Number.isSafeInteger(offset) || offset < 0 ||
            !Number.isSafeInteger(length) || length < 0 || length > size - offset) {
          throw new IllegalArgumentException('Invalid byte range');
        }
        const cached = cache?.get(offset, length);
        if (cached) return cached;
        const bytes = Buffer.allocUnsafe(length);
        try {
          await this.fill(bytes, 0, length, BigInt(offset), signal);
        } finally {
          signal?.throwIfAborted();
        }
        cache?.put(offset, bytes);
        return bytes;
      },
    };
  }

  /** Borrow one length-based reader and cache across both method names. */
  asRangeFile(options?: RangeSourceOptions): RangeFile {
    const source = this.asRangeSource(options);
    return { ...source, read: source.readRange };
  }

  /** Read disjoint file ranges in one batch and return independent buffers in request order. */
  async readVectored(ranges: readonly FileRange[], options: VectoredReadOptions = {}): Promise<Buffer[]> {
    this.ensureOpen();
    const { concurrency = 4, minSeekSize = 16 * 1024, maxReadSize = 1024 * 1024, signal } = options;
    signal?.throwIfAborted();
    if (!Number.isSafeInteger(concurrency) || concurrency < 1) {
      throw new IllegalArgumentException(`Invalid vectored read concurrency: ${concurrency}`);
    }
    const groups = groupRanges(ranges, this.#length, minSeekSize, maxReadSize);
    const results = new Array<Buffer>(ranges.length).fill(Buffer.alloc(0));
    const failures: unknown[] = [];
    const stopped = () => failures.length > 0 || signal?.aborted === true;
    let next = 0;
    const worker = async (): Promise<void> => {
      while (next < groups.length && !stopped()) {
        const group = groups[next++]!;
        try {
          const data = Buffer.allocUnsafe(Number(group.end - group.start));
          // Observe each read here so a failure stops sibling retries in the same turn.
          let done = 0;
          while (done < data.length) {
            const count = await this.readAt(data, group.start + BigInt(done), done);
            if (stopped()) {
              return;
            }
            done = advanceRead(done, count, data.length);
          }
          for (const range of group.ranges) {
            const start = Number(range.offset - group.start);
            results[range.index] = group.ranges.length === 1
              ? data : Buffer.from(data.subarray(start, start + range.length));
          }
        } catch (error) {
          failures.push(error);
        }
      }
    };
    // Drain in-flight reads before callers can close the stream on a failed batch.
    await Promise.all(Array.from({ length: Math.min(concurrency, groups.length) }, worker));
    signal?.throwIfAborted();
    if (failures.length > 0) {
      throw failures[0];
    }
    return results;
  }

  private async fill(
    buffer: Uint8Array, offset: number, length: number, position?: bigint, signal?: AbortSignal,
  ): Promise<void> {
    this.ensureOpen();
    validateBufferRange(buffer, offset, length);
    let done = 0;
    while (done < length) {
      const count = position === undefined
        ? await this.read(buffer, offset + done, length - done)
        : await this.readAt(buffer, position + BigInt(done), offset + done, length - done);
      signal?.throwIfAborted();
      done = advanceRead(done, count, length);
    }
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#backend !== undefined) await this.#backend.close();
    else await this.#handle!.close();
  }

  private async readBuffer(
    buffer: Uint8Array,
    offset: number,
    length: number,
    position: bigint,
  ): Promise<number> {
    if (this.#backend !== undefined) {
      const result = await this.#backend.readAt(buffer, position, offset, length);
      if (!Number.isSafeInteger(result) || result < -1 || result > length) {
        throw new HadoopIOException(`Invalid read result: ${result} for ${length} requested bytes`);
      }
      if (result > 0) this.statistics?.incrementBytesRead(result);
      return result === 0 ? -1 : result;
    }
    const result = await this.#handle!.read(buffer, offset, length, toFileHandlePosition(position));
    if (result.bytesRead > 0) this.statistics?.incrementBytesRead(result.bytesRead);
    return result.bytesRead === 0 ? -1 : result.bytesRead;
  }

  private ensureOpen(): void {
    if (this.#closed) throw new HadoopIOException('Input stream is closed');
  }
}

export class FSDataOutputStream {
  readonly #handle: FileHandle | undefined;
  readonly #backend: FSDataOutputBackend | undefined;
  readonly #append: boolean;
  #position: bigint;
  #closed = false;

  constructor(
    source: FileHandle | FSDataOutputBackend,
    options: { append?: boolean; position?: number | bigint } = {},
    private readonly statistics?: FileSystemStatistics,
  ) {
    statistics?.registerTaskActivity();
    if (isOutputBackend(source)) {
      this.#backend = source;
      this.#append = false;
      this.#position = toPosition(source.getPos());
    } else {
      this.#handle = source;
      this.#append = options.append ?? false;
      this.#position = toPosition(options.position ?? 0);
    }
  }

  getPos(): number {
    return toSafeNumber(this.getPosBigInt(), 'Output stream position');
  }

  getPosBigInt(): bigint {
    if (this.#backend === undefined) return this.#position;
    return toPosition(this.#backend.getPos());
  }

  async write(data: Uint8Array | string, offset?: number, length?: number): Promise<void> {
    this.ensureOpen();
    const bytes = typeof data === 'string' ? Buffer.from(data, 'utf8') : data;
    const start = offset ?? 0;
    const count = length ?? bytes.byteLength - start;
    validateBufferRange(bytes, start, count);
    if (count === 0) return;
    if (this.#backend !== undefined) {
      await this.#backend.write(bytes, start, count);
      this.#position = this.getPosBigInt();
      this.statistics?.incrementBytesWritten(count);
      return;
    }
    let written = 0;
    while (written < count) {
      const result = await this.#handle!.write(
        bytes,
        start + written,
        count - written,
        this.#append ? null : toFileHandlePosition(this.#position),
      );
      if (result.bytesWritten === 0) throw new HadoopIOException('Output stream made no write progress');
      written += result.bytesWritten;
      this.#position += BigInt(result.bytesWritten);
      this.statistics?.incrementBytesWritten(result.bytesWritten);
    }
  }

  async flush(): Promise<void> {
    this.ensureOpen();
    await this.#backend?.flush();
  }

  async hflush(): Promise<void> {
    this.ensureOpen();
    if (this.#backend !== undefined) await this.#backend.hflush();
    else await this.flush();
  }

  async hsync(flags: Iterable<HdfsSyncFlag> = []): Promise<void> {
    this.ensureOpen();
    const syncFlags = hdfsSyncFlags(flags);
    if (this.#backend !== undefined) await this.#backend.hsync(syncFlags);
    else {
      if (syncFlags.has(HdfsSyncFlag.END_BLOCK)) {
        throw new UnsupportedOperationException('Local output streams do not support ending an HDFS block');
      }
      await this.#handle!.sync();
    }
  }

  hasCapability(capability: string): boolean {
    if (this.#backend !== undefined) return this.#backend.hasCapability?.(capability) ?? false;
    return capability.toLowerCase() === 'hflush' || capability.toLowerCase() === 'hsync';
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#backend !== undefined) await this.#backend.close();
    else await this.#handle!.close();
  }

  /** Stops a write after its source has failed. */
  async abort(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#backend?.abort !== undefined) await this.#backend.abort();
    else if (this.#backend !== undefined) await this.#backend.close();
    else await this.#handle!.close();
  }

  private ensureOpen(): void {
    if (this.#closed) throw new HadoopIOException('Output stream is closed');
  }
}

interface IndexedRange {
  readonly index: number;
  readonly offset: bigint;
  readonly length: number;
}

interface ReadGroup {
  readonly start: bigint;
  end: bigint;
  readonly ranges: IndexedRange[];
}

function groupRanges(ranges: readonly FileRange[], fileLength: bigint, minSeek: number, maxSize: number): ReadGroup[] {
  if (!Number.isSafeInteger(minSeek) || minSeek < 0 || !Number.isSafeInteger(maxSize) || maxSize < 0 || maxSize > 0x7fff_ffff) {
    throw new IllegalArgumentException(`Invalid vectored read limits: minSeekSize=${minSeek}, maxReadSize=${maxSize}`);
  }
  const sorted = Array.from(ranges, (range, index) => {
    if (range == null || !Number.isSafeInteger(range.length) || range.length < 0 || range.length > 0x7fff_ffff) {
      throw new IllegalArgumentException(`Invalid file range at index ${index}`);
    }
    const offset = toPosition(range.offset);
    if (offset + BigInt(range.length) > fileLength) {
      throw new EOFException(`Range at index ${index} extends beyond file length ${fileLength}`);
    }
    return { index, offset, length: range.length };
  }).sort((a, b) => a.offset < b.offset ? -1 : a.offset > b.offset ? 1 : 0);

  const groups: ReadGroup[] = [];
  for (const range of sorted) {
    if (range.length === 0) continue;
    const group = groups.at(-1);
    const end = range.offset + BigInt(range.length);
    if (group !== undefined && range.offset < group.end) {
      throw new IllegalArgumentException(`Overlapping file ranges at offset ${range.offset}`);
    }
    if (group !== undefined && range.offset - group.end < BigInt(minSeek) && end - group.start <= BigInt(maxSize)) {
      group.end = end;
      group.ranges.push(range);
    } else {
      groups.push({ start: range.offset, end, ranges: [range] });
    }
  }
  return groups;
}

function advanceRead(done: number, count: number, length: number): number {
  if (count < 0) {
    throw new EOFException(`Reached end of file after ${done} of ${length} bytes`);
  }
  return done + count;
}

function isInputBackend(source: FileHandle | FSDataInputBackend): source is FSDataInputBackend {
  return 'readAt' in source && typeof source.readAt === 'function';
}

function isOutputBackend(source: FileHandle | FSDataOutputBackend): source is FSDataOutputBackend {
  return 'hflush' in source && typeof source.hflush === 'function';
}

function toPosition(position: number | bigint): bigint {
  if (typeof position === 'bigint') {
    if (position < 0n) throw new EOFException(`Position must not be negative: ${position}`);
    return position;
  }
  if (!Number.isSafeInteger(position) || position < 0) {
    throw new EOFException(`Position must be a non-negative safe integer: ${position}`);
  }
  return BigInt(position);
}

function toSafeNumber(position: bigint, name: string): number {
  if (position > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new EOFException(`${name} exceeds the safe integer range; use getPosBigInt(): ${position}`);
  }
  return Number(position);
}

function toFileHandlePosition(position: bigint): number {
  if (position > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new EOFException(`Local file position exceeds the supported range: ${position}`);
  }
  return Number(position);
}

function validateBufferRange(buffer: Uint8Array, offset: number, length: number): void {
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length)
    || offset < 0 || length < 0 || offset + length > buffer.byteLength) {
    throw new RangeError(`Invalid buffer range: offset=${offset}, length=${length}, size=${buffer.byteLength}`);
  }
}
