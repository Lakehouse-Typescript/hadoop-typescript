import { Transform } from 'node:stream';
import type { Readable, TransformCallback, Writable } from 'node:stream';
import {
  constants,
  createDeflate,
  createGzip,
  createInflate,
  createUnzip,
  createZstdCompress,
  createZstdDecompress,
  deflateSync,
  gzipSync,
  inflateSync,
  unzipSync,
  zstdCompressSync,
  zstdDecompressSync,
} from 'node:zlib';
import type { ZlibOptions, ZstdOptions } from 'node:zlib';
import {
  compressSync as compressBzip2Sync,
  createCompressStreamSync as createBzip2CompressStreamSync,
  createDecompressStreamSync as createBzip2DecompressStreamSync,
  preload as preloadBzip2,
} from 'compress-utils/bz2';
import {
  compressSync as compressLz4RawSync,
  decompressSync as decompressLz4RawSync,
  preload as preloadLz4Raw,
} from 'compress-utils/lz4_raw';
import {
  compressSync as compressSnappySync,
  createCompressStreamSync as createSnappyCompressStreamSync,
  createDecompressStreamSync as createSnappyDecompressStreamSync,
  decompressSync as decompressSnappySync,
  preload as preloadSnappy,
} from 'compress-utils/snappy';
import { Configuration } from '../config/configuration.js';
import { ConfigurationError } from '../config/errors.js';
import { IOException } from './errors.js';

await Promise.all([preloadBzip2(), preloadLz4Raw(), preloadSnappy()]);

export interface CompressionCodec {
  readonly className: string;
  readonly aliases?: readonly string[];
  readonly splittable?: boolean;

  setConf?(configuration: Configuration): void;
  getDefaultExtension(): string;
  createCompressor(): Transform;
  createDecompressor(): Transform;
  createOutputStream(output: Writable): Transform;
  createInputStream(input: Readable): Transform;
  compressBuffer?(data: Uint8Array): Buffer;
  decompressBuffer?(data: Uint8Array): Buffer;
}

export abstract class AbstractCompressionCodec implements CompressionCodec {
  #configuration: Configuration | undefined;
  readonly splittable: boolean = false;

  constructor(configuration?: Configuration) {
    this.#configuration = configuration;
  }

  abstract readonly className: string;
  readonly aliases?: readonly string[];

  getConf(): Configuration | undefined {
    return this.#configuration;
  }

  setConf(configuration: Configuration): void {
    this.#configuration = configuration;
  }

  abstract getDefaultExtension(): string;
  abstract createCompressor(): Transform;
  abstract createDecompressor(): Transform;

  createOutputStream(output: Writable): Transform {
    const compressor = this.createCompressor();
    compressor.pipe(output);
    return compressor;
  }

  createInputStream(input: Readable): Transform {
    const decompressor = this.createDecompressor();
    input.pipe(decompressor);
    return decompressor;
  }

  protected getZlibOptions(): ZlibOptions {
    const levelName = this.#configuration?.getTrimmed('zlib.compress.level', 'DEFAULT_COMPRESSION')
      ?? 'DEFAULT_COMPRESSION';
    const strategyName = this.#configuration?.getTrimmed('zlib.compress.strategy', 'DEFAULT_STRATEGY')
      ?? 'DEFAULT_STRATEGY';
    const level = compressionLevels[levelName];
    if (level === undefined) throw new ConfigurationError(`Invalid zlib compression level: ${levelName}`);
    const strategy = compressionStrategies[strategyName];
    if (strategy === undefined) throw new ConfigurationError(`Invalid zlib compression strategy: ${strategyName}`);
    return { level, strategy };
  }
}

const compressionLevels: Readonly<Record<string, number>> = {
  NO_COMPRESSION: 0,
  BEST_SPEED: 1,
  TWO: 2,
  THREE: 3,
  FOUR: 4,
  FIVE: 5,
  SIX: 6,
  SEVEN: 7,
  EIGHT: 8,
  BEST_COMPRESSION: 9,
  DEFAULT_COMPRESSION: constants.Z_DEFAULT_COMPRESSION,
};

const compressionStrategies: Readonly<Record<string, number>> = {
  DEFAULT_STRATEGY: constants.Z_DEFAULT_STRATEGY,
  FILTERED: constants.Z_FILTERED,
  HUFFMAN_ONLY: constants.Z_HUFFMAN_ONLY,
  RLE: constants.Z_RLE,
  FIXED: constants.Z_FIXED,
};

/** Hadoop's zlib-wrapped deflate codec. */
export class DefaultCodec extends AbstractCompressionCodec {
  static readonly JAVA_CLASS_NAME: string = 'org.apache.hadoop.io.compress.DefaultCodec';

  override readonly className: string = DefaultCodec.JAVA_CLASS_NAME;

  getDefaultExtension(): string {
    return '.deflate';
  }

  createCompressor(): Transform {
    return createDeflate(this.getZlibOptions());
  }

  compressBuffer(data: Uint8Array): Buffer {
    return deflateSync(data, this.getZlibOptions());
  }

  createDecompressor(): Transform {
    return createInflate();
  }

  decompressBuffer(data: Uint8Array): Buffer {
    return inflateSync(data);
  }
}

/** Hadoop's `deflate` discovery alias for DefaultCodec. */
export class DeflateCodec extends DefaultCodec {
  static override readonly JAVA_CLASS_NAME: string = 'org.apache.hadoop.io.compress.DeflateCodec';

  override readonly className: string = DeflateCodec.JAVA_CLASS_NAME;
}

/** Hadoop's gzip codec, with gzip/zlib header detection when decompressing. */
export class GzipCodec extends DefaultCodec {
  static override readonly JAVA_CLASS_NAME: string = 'org.apache.hadoop.io.compress.GzipCodec';

  override readonly className: string = GzipCodec.JAVA_CLASS_NAME;

  override getDefaultExtension(): string {
    return '.gz';
  }

  override createCompressor(): Transform {
    return createGzip(this.getZlibOptions());
  }

  override compressBuffer(data: Uint8Array): Buffer {
    return gzipSync(data, this.getZlibOptions());
  }

  override createDecompressor(): Transform {
    return createUnzip();
  }

  override decompressBuffer(data: Uint8Array): Buffer {
    return unzipSync(data);
  }
}

/** Hadoop ZStandard codec backed by Node's zstd implementation. */
export class ZStandardCodec extends AbstractCompressionCodec {
  static readonly JAVA_CLASS_NAME: string = 'org.apache.hadoop.io.compress.ZStandardCodec';

  override readonly className: string = ZStandardCodec.JAVA_CLASS_NAME;

  getDefaultExtension(): string {
    return '.zst';
  }

  createCompressor(): Transform {
    return createZstdCompress(this.getZstdOptions());
  }

  createDecompressor(): Transform {
    return createZstdDecompress();
  }

  compressBuffer(data: Uint8Array): Buffer {
    return zstdCompressSync(data, this.getZstdOptions());
  }

  decompressBuffer(data: Uint8Array): Buffer {
    return zstdDecompressSync(data);
  }

  private getZstdOptions(): ZstdOptions {
    const configuration = this.getConf();
    const level = configuration?.getInt('io.compression.codec.zstd.level', 3) ?? 3;
    const chunkSize = configuration?.getInt('io.compression.codec.zstd.buffersize', 0) ?? 0;
    if (chunkSize < 0) throw new ConfigurationError(`Invalid ZStandard buffer size: ${chunkSize}`);
    return {
      params: { [constants.ZSTD_c_compressionLevel]: level },
      ...(chunkSize === 0 ? {} : { chunkSize }),
    };
  }
}

/** Hadoop's BZip2 stream codec, backed by the standard bzip2 stream format. */
export class BZip2Codec extends AbstractCompressionCodec {
  static readonly JAVA_CLASS_NAME: string = 'org.apache.hadoop.io.compress.BZip2Codec';

  override readonly className: string = BZip2Codec.JAVA_CLASS_NAME;

  getDefaultExtension(): string {
    return '.bz2';
  }

  createCompressor(): Transform {
    const stream = createBzip2CompressStreamSync({ level: 9 });
    return new SynchronousCodecTransform(
      (chunk) => stream.write(chunk),
      () => stream.finish(),
      () => stream.destroy(),
    );
  }

  createDecompressor(): Transform {
    const stream = createBzip2DecompressStreamSync();
    return new SynchronousCodecTransform(
      (chunk) => stream.write(chunk),
      () => stream.finish(),
      () => stream.destroy(),
    );
  }

  compressBuffer(data: Uint8Array): Buffer {
    return Buffer.from(compressBzip2Sync(data, { level: 9 }));
  }

  decompressBuffer(data: Uint8Array): Buffer {
    const stream = createBzip2DecompressStreamSync();
    try {
      const output = [Buffer.from(stream.write(data)), Buffer.from(stream.finish())];
      return Buffer.concat(output);
    } finally {
      stream.destroy();
    }
  }
}

/** Shared Hadoop BlockCompressorStream framing for raw block codecs. */
abstract class AbstractHadoopBlockCompressionCodec extends AbstractCompressionCodec {
  protected abstract readonly bufferSizeKey: string;
  protected abstract compressionOverhead(bufferSize: number): number;
  protected abstract compressRawBlock(data: Uint8Array): Buffer;
  protected abstract decompressRawBlock(data: Uint8Array, expectedSize: number): Buffer;

  createCompressor(): Transform {
    return new HadoopBlockCompressorTransform(
      this.getMaximumInputSize(),
      (data) => this.compressRawBlock(data),
    );
  }

  createDecompressor(): Transform {
    return new HadoopBlockDecompressorTransform(
      (data, expectedSize) => this.decompressRawBlock(data, expectedSize),
    );
  }

  compressBuffer(data: Uint8Array): Buffer {
    return encodeHadoopBlockStream(data, this.getMaximumInputSize(), (block) => this.compressRawBlock(block));
  }

  decompressBuffer(data: Uint8Array): Buffer {
    return decodeHadoopBlockStream(data, (block, expectedSize) => this.decompressRawBlock(block, expectedSize));
  }

  private getMaximumInputSize(): number {
    const bufferSize = this.getConf()?.getInt(this.bufferSizeKey, 256 * 1024) ?? 256 * 1024;
    const overhead = this.compressionOverhead(bufferSize);
    const maximumInputSize = bufferSize - overhead;
    if (maximumInputSize < 1) {
      throw new ConfigurationError(
        `Compression buffer size ${bufferSize} is too small for ${this.className}`,
      );
    }
    return maximumInputSize;
  }
}

/** Hadoop's LZ4 codec, using raw LZ4 blocks inside Hadoop block framing. */
export class Lz4Codec extends AbstractHadoopBlockCompressionCodec {
  static readonly JAVA_CLASS_NAME: string = 'org.apache.hadoop.io.compress.Lz4Codec';

  override readonly className: string = Lz4Codec.JAVA_CLASS_NAME;
  protected override readonly bufferSizeKey: string = 'io.compression.codec.lz4.buffersize';

  getDefaultExtension(): string {
    return '.lz4';
  }

  protected override compressionOverhead(bufferSize: number): number {
    return Math.floor(bufferSize / 255) + 16;
  }

  protected override compressRawBlock(data: Uint8Array): Buffer {
    const highCompression = this.getConf()?.getBoolean('io.compression.codec.lz4.use.lz4hc', false) ?? false;
    return Buffer.from(compressLz4RawSync(data, { level: highCompression ? 10 : 1 }));
  }

  protected override decompressRawBlock(data: Uint8Array, expectedSize: number): Buffer {
    const blockSize = getLz4BlockOutputSize(data, expectedSize);
    return Buffer.from(decompressLz4RawSync(data, { expectedSize: blockSize }));
  }
}

/** Hadoop's Snappy codec, using raw Snappy blocks inside Hadoop block framing. */
export class SnappyCodec extends AbstractHadoopBlockCompressionCodec {
  static readonly JAVA_CLASS_NAME: string = 'org.apache.hadoop.io.compress.SnappyCodec';

  override readonly className: string = SnappyCodec.JAVA_CLASS_NAME;
  protected override readonly bufferSizeKey: string = 'io.compression.codec.snappy.buffersize';

  getDefaultExtension(): string {
    return '.snappy';
  }

  protected override compressionOverhead(bufferSize: number): number {
    return Math.floor(bufferSize / 6) + 32;
  }

  protected override compressRawBlock(data: Uint8Array): Buffer {
    return Buffer.from(compressSnappySync(data));
  }

  protected override decompressRawBlock(data: Uint8Array, expectedSize: number): Buffer {
    const blockSize = getSnappyBlockOutputSize(data, expectedSize);
    return Buffer.from(decompressSnappySync(data, { expectedSize: blockSize }));
  }
}

class SynchronousCodecTransform extends Transform {
  readonly #write: (chunk: Uint8Array) => Uint8Array;
  readonly #finish: () => Uint8Array;
  readonly #destroy: () => void;
  #destroyed = false;

  constructor(
    write: (chunk: Uint8Array) => Uint8Array,
    finish: () => Uint8Array,
    destroy: () => void,
  ) {
    super();
    this.#write = write;
    this.#finish = finish;
    this.#destroy = destroy;
  }

  override _transform(chunk: Buffer, _encoding: BufferEncoding, callback: TransformCallback): void {
    try {
      const output = this.#write(chunk);
      callback(null, output.byteLength === 0 ? undefined : Buffer.from(output));
    } catch (error) {
      callback(asError(error));
    }
  }

  override _flush(callback: TransformCallback): void {
    try {
      const output = this.#finish();
      this.destroyCodec();
      callback(null, output.byteLength === 0 ? undefined : Buffer.from(output));
    } catch (error) {
      this.destroyCodec();
      callback(asError(error));
    }
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    this.destroyCodec();
    callback(error);
  }

  private destroyCodec(): void {
    if (this.#destroyed) return;
    this.#destroyed = true;
    this.#destroy();
  }
}

class HadoopBlockCompressorTransform extends Transform {
  readonly #maximumInputSize: number;
  readonly #compressBlock: (data: Uint8Array) => Buffer;
  #pending: Buffer[] = [];
  #pendingLength = 0;
  #wroteBlock = false;

  constructor(maximumInputSize: number, compressBlock: (data: Uint8Array) => Buffer) {
    super();
    this.#maximumInputSize = maximumInputSize;
    this.#compressBlock = compressBlock;
  }

  override _transform(chunk: Buffer, _encoding: BufferEncoding, callback: TransformCallback): void {
    try {
      let offset = 0;
      if (this.#pendingLength > 0) {
        const length = Math.min(this.#maximumInputSize - this.#pendingLength, chunk.byteLength);
        this.#pending.push(chunk.subarray(0, length));
        this.#pendingLength += length;
        offset = length;
        if (this.#pendingLength === this.#maximumInputSize) this.flushPendingBlock();
      }

      while (chunk.byteLength - offset >= this.#maximumInputSize) {
        this.push(encodeHadoopBlock(chunk.subarray(offset, offset + this.#maximumInputSize), this.#compressBlock));
        this.#wroteBlock = true;
        offset += this.#maximumInputSize;
      }

      if (offset < chunk.byteLength) {
        const remainder = chunk.subarray(offset);
        this.#pending = [remainder];
        this.#pendingLength = remainder.byteLength;
      }
      callback();
    } catch (error) {
      callback(asError(error));
    }
  }

  override _flush(callback: TransformCallback): void {
    try {
      if (this.#pendingLength > 0) {
        this.flushPendingBlock();
      } else if (!this.#wroteBlock) {
        const emptyStream = Buffer.alloc(4);
        emptyStream.writeUInt32BE(0);
        this.push(emptyStream);
      }
      callback();
    } catch (error) {
      callback(asError(error));
    }
  }

  private flushPendingBlock(): void {
    const data = Buffer.concat(this.#pending, this.#pendingLength);
    this.push(encodeHadoopBlock(data, this.#compressBlock));
    this.#pending = [];
    this.#pendingLength = 0;
    this.#wroteBlock = true;
  }
}

class HadoopBlockDecompressorTransform extends Transform {
  readonly #decompressBlock: (data: Uint8Array, expectedSize: number) => Buffer;
  #pending = Buffer.alloc(0);
  #expectedBlockSize: number | undefined;
  #decodedBlockSize = 0;
  #ended = false;

  constructor(decompressBlock: (data: Uint8Array, expectedSize: number) => Buffer) {
    super();
    this.#decompressBlock = decompressBlock;
  }

  override _transform(chunk: Buffer, _encoding: BufferEncoding, callback: TransformCallback): void {
    try {
      if (this.#ended && chunk.byteLength > 0) {
        throw new IOException('Compressed data follows the end of a Hadoop block stream');
      }
      const input = this.#pending.byteLength === 0
        ? chunk
        : Buffer.concat([this.#pending, chunk]);
      let offset = 0;

      while (offset < input.byteLength) {
        if (this.#ended) throw new IOException('Compressed data follows the end of a Hadoop block stream');

        if (this.#expectedBlockSize === undefined) {
          if (input.byteLength - offset < 4) break;
          const blockSize = input.readUInt32BE(offset);
          offset += 4;
          if (blockSize === 0) {
            this.#ended = true;
            if (offset < input.byteLength) {
              throw new IOException('Compressed data follows the end of a Hadoop block stream');
            }
            break;
          }
          if (blockSize > 0x7fff_ffff) throw new IOException('Hadoop compressed block has an invalid original size');
          this.#expectedBlockSize = blockSize;
          this.#decodedBlockSize = 0;
        }

        if (input.byteLength - offset < 4) break;
        const compressedSize = input.readUInt32BE(offset);
        if (compressedSize === 0 || compressedSize > 0x7fff_ffff) {
          throw new IOException('Hadoop compressed block has an invalid compressed size');
        }
        if (input.byteLength - offset - 4 < compressedSize) break;
        offset += 4;

        const compressed = input.subarray(offset, offset + compressedSize);
        offset += compressedSize;
        const expectedSize = this.#expectedBlockSize - this.#decodedBlockSize;
        const decoded = this.#decompressBlock(compressed, expectedSize);
        if (decoded.byteLength === 0 || decoded.byteLength > expectedSize) {
          throw new IOException('Hadoop compressed block decoded to an invalid size');
        }
        this.push(decoded);
        this.#decodedBlockSize += decoded.byteLength;
        if (this.#decodedBlockSize === this.#expectedBlockSize) {
          this.#expectedBlockSize = undefined;
          this.#decodedBlockSize = 0;
        }
      }

      this.#pending = Buffer.from(input.subarray(offset));
      callback();
    } catch (error) {
      callback(asError(error));
    }
  }

  override _flush(callback: TransformCallback): void {
    if (this.#pending.byteLength > 0 || this.#expectedBlockSize !== undefined) {
      callback(new IOException('Hadoop compressed block stream ended before its final block was complete'));
      return;
    }
    callback();
  }
}

function encodeHadoopBlockStream(
  data: Uint8Array,
  maximumInputSize: number,
  compressBlock: (data: Uint8Array) => Buffer,
): Buffer {
  if (data.byteLength === 0) {
    const emptyStream = Buffer.alloc(4);
    emptyStream.writeUInt32BE(0);
    return emptyStream;
  }

  const blocks: Buffer[] = [];
  for (let offset = 0; offset < data.byteLength; offset += maximumInputSize) {
    blocks.push(encodeHadoopBlock(data.subarray(offset, Math.min(offset + maximumInputSize, data.byteLength)), compressBlock));
  }
  return Buffer.concat(blocks);
}

function encodeHadoopBlock(data: Uint8Array, compressBlock: (data: Uint8Array) => Buffer): Buffer {
  if (data.byteLength === 0 || data.byteLength > 0x7fff_ffff) {
    throw new IOException('Hadoop compressed block has an invalid original size');
  }
  const compressed = compressBlock(data);
  if (compressed.byteLength === 0 || compressed.byteLength > 0x7fff_ffff) {
    throw new IOException('Hadoop compressed block has an invalid compressed size');
  }
  const header = Buffer.allocUnsafe(8);
  header.writeUInt32BE(data.byteLength, 0);
  header.writeUInt32BE(compressed.byteLength, 4);
  return Buffer.concat([header, compressed]);
}

function decodeHadoopBlockStream(
  data: Uint8Array,
  decompressBlock: (data: Uint8Array, expectedSize: number) => Buffer,
): Buffer {
  const input = Buffer.from(data);
  const output: Buffer[] = [];
  let outputLength = 0;
  let offset = 0;
  let ended = false;

  while (offset < input.byteLength) {
    if (ended) throw new IOException('Compressed data follows the end of a Hadoop block stream');
    if (input.byteLength - offset < 4) throw new IOException('Hadoop compressed block stream has a truncated block size');
    const blockSize = input.readUInt32BE(offset);
    offset += 4;
    if (blockSize === 0) {
      ended = true;
      if (offset !== input.byteLength) throw new IOException('Compressed data follows the end of a Hadoop block stream');
      break;
    }
    if (blockSize > 0x7fff_ffff) throw new IOException('Hadoop compressed block has an invalid original size');

    let decodedBlockSize = 0;
    while (decodedBlockSize < blockSize) {
      if (input.byteLength - offset < 4) {
        throw new IOException('Hadoop compressed block stream has a truncated compressed size');
      }
      const compressedSize = input.readUInt32BE(offset);
      offset += 4;
      if (compressedSize === 0 || compressedSize > 0x7fff_ffff) {
        throw new IOException('Hadoop compressed block has an invalid compressed size');
      }
      if (input.byteLength - offset < compressedSize) {
        throw new IOException('Hadoop compressed block stream has truncated block data');
      }
      const compressed = input.subarray(offset, offset + compressedSize);
      offset += compressedSize;
      const expectedSize = blockSize - decodedBlockSize;
      const decoded = decompressBlock(compressed, expectedSize);
      if (decoded.byteLength === 0 || decoded.byteLength > expectedSize) {
        throw new IOException('Hadoop compressed block decoded to an invalid size');
      }
      output.push(decoded);
      outputLength += decoded.byteLength;
      decodedBlockSize += decoded.byteLength;
    }
  }

  return Buffer.concat(output, outputLength);
}

function getSnappyBlockOutputSize(data: Uint8Array, maximumSize: number): number {
  let size = 0;
  let shift = 0;
  let offset = 0;
  while (offset < data.byteLength && offset < 5) {
    const byte = data[offset++] ?? 0;
    if (shift === 28 && (byte & 0xf0) !== 0) {
      throw new IOException('Snappy block declares an invalid uncompressed size');
    }
    size += (byte & 0x7f) * (2 ** shift);
    if ((byte & 0x80) === 0) {
      if (size === 0 || size > maximumSize) {
        throw new IOException('Snappy block declares an invalid uncompressed size');
      }
      return size;
    }
    shift += 7;
  }
  throw new IOException('Snappy block has an invalid uncompressed size prefix');
}

function getLz4BlockOutputSize(data: Uint8Array, maximumSize: number): number {
  let inputOffset = 0;
  let outputSize = 0;

  while (inputOffset < data.byteLength) {
    const token = data[inputOffset++] ?? 0;
    const literals = readLz4Length(data, inputOffset, token >>> 4);
    inputOffset = literals.nextOffset;
    if (literals.length > data.byteLength - inputOffset) {
      throw new IOException('LZ4 block contains a truncated literal sequence');
    }
    outputSize += literals.length;
    if (outputSize > maximumSize) throw new IOException('LZ4 block exceeds its declared uncompressed size');
    inputOffset += literals.length;
    if (inputOffset === data.byteLength) {
      if (outputSize === 0) throw new IOException('LZ4 block has no uncompressed data');
      return outputSize;
    }
    if (inputOffset + 2 > data.byteLength) throw new IOException('LZ4 block contains a truncated match offset');

    const matchOffset = (data[inputOffset] ?? 0) | ((data[inputOffset + 1] ?? 0) << 8);
    inputOffset += 2;
    if (matchOffset === 0 || matchOffset > outputSize) {
      throw new IOException('LZ4 block contains an invalid match offset');
    }
    const matchLength = readLz4Length(data, inputOffset, token & 0x0f);
    inputOffset = matchLength.nextOffset;
    outputSize += matchLength.length + 4;
    if (outputSize > maximumSize) throw new IOException('LZ4 block exceeds its declared uncompressed size');
  }

  if (outputSize === 0) throw new IOException('LZ4 block has no uncompressed data');
  return outputSize;
}

function readLz4Length(
  data: Uint8Array,
  offset: number,
  nibble: number,
): { length: number; nextOffset: number } {
  let length = nibble;
  if (nibble !== 15) return { length, nextOffset: offset };

  while (true) {
    const extension = data[offset];
    if (extension === undefined) throw new IOException('LZ4 block contains a truncated sequence length');
    offset += 1;
    length += extension;
    if (length > 0x7fff_ffff) throw new IOException('LZ4 block sequence length exceeds the supported range');
    if (extension !== 0xff) return { length, nextOffset: offset };
  }
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}
