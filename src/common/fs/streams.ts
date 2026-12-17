import type { FileHandle } from 'node:fs/promises';
import { EOFException } from '../io/errors.js';
import { HadoopIOException } from './errors.js';
import type { FileSystemStatistics } from './file-system-statistics.js';
import { HdfsSyncFlag, hdfsSyncFlags } from '../../hdfs/protocol/sync-flag.js';
import { UnsupportedOperationException } from './errors.js';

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
    if (length === 0) return 0;
    return this.readBuffer(buffer, offset, length, toPosition(position));
  }

  async readFully(buffer: Uint8Array, offset = 0, length = buffer.byteLength - offset): Promise<void> {
    this.ensureOpen();
    validateBufferRange(buffer, offset, length);
    let remaining = length;
    while (remaining > 0) {
      const count = await this.read(buffer, offset + length - remaining, remaining);
      if (count < 0) throw new EOFException(`Reached end of file after ${length - remaining} of ${length} bytes`);
      remaining -= count;
    }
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
