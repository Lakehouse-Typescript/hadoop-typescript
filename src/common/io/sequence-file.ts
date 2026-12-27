import { randomBytes } from 'node:crypto';
import { Configuration } from '../config/configuration.js';
import { IOException } from './errors.js';
import { DataInputBuffer } from './data-input-buffer.js';
import { DataOutputBuffer } from './data-output-buffer.js';
import type { DataInput, DataOutput } from './data.js';
import { CompressionCodecFactory } from './compression-codec-factory.js';
import type { CompressionCodec } from './compression-codec.js';
import { DefaultCodec } from './compression-codec.js';
import { Text } from './bytes-writable.js';
import { WritableUtils } from './writable-utils.js';
import type { Writable } from './writable.js';
import { WritableFactories } from './writable-factories.js';
import type { WritableClass, WritableFactoryRegistry } from './writable-factories.js';
import { DEFAULT_WRITABLE_CLASS_REGISTRY } from './writable-collections.js';
import { WritableClassRegistry } from './writable-class-registry.js';

const sequenceFileMagic = Buffer.from([0x53, 0x45, 0x51]);
const sequenceFileVersion = 6;
const syncMarkerLength = 16;
const syncEscape = -1;
const defaultSyncInterval = 5 * 1024 * (4 + syncMarkerLength);
const compressionTypeKey = 'io.seqfile.compression.type';
const compressionCodecKey = 'io.seqfile.compression.codec';
const compressionBlockSizeKey = 'io.seqfile.compress.blocksize';
const defaultCompressionBlockSize = 1_000_000;
const maxTextLength = 256 * 1024 * 1024;

export enum SequenceFileCompressionType {
  NONE = 'NONE',
  RECORD = 'RECORD',
  BLOCK = 'BLOCK',
}

/** Sorted Text key/value metadata stored in a SequenceFile header. */
export class SequenceFileMetadata implements Writable {
  #entries: Array<[Text, Text]> = [];

  constructor(entries: Iterable<readonly [Text | string, Text | string]> = []) {
    for (const [key, value] of entries) this.set(key, value);
  }

  get(key: Text | string): Text | undefined {
    const textKey = key instanceof Text ? key : new Text(key);
    return this.#entries.find(([candidate]) => candidate.compareTo(textKey) === 0)?.[1];
  }

  set(key: Text | string, value: Text | string): this {
    const textKey = key instanceof Text ? new Text(key.getBytes()) : new Text(key);
    const textValue = value instanceof Text ? new Text(value.getBytes()) : new Text(value);
    const index = this.#entries.findIndex(([candidate]) => candidate.compareTo(textKey) === 0);
    if (index < 0) this.#entries.push([textKey, textValue]);
    else this.#entries[index] = [textKey, textValue];
    this.#entries.sort(([left], [right]) => left.compareTo(right));
    return this;
  }

  getMetadata(): Array<[Text, Text]> {
    return this.#entries.map(([key, value]) => [
      new Text(key.getBytes()),
      new Text(value.getBytes()),
    ]);
  }

  equals(other: unknown): boolean {
    return other instanceof SequenceFileMetadata
      && this.#entries.length === other.#entries.length
      && this.#entries.every(([key, value], index) => {
        const candidate = other.#entries[index];
        return candidate !== undefined
          && key.equals(candidate[0])
          && value.equals(candidate[1]);
      });
  }

  write(output: DataOutput): void {
    output.writeInt(this.#entries.length);
    for (const [key, value] of this.#entries) {
      key.write(output);
      value.write(output);
    }
  }

  readFields(input: DataInput): void {
    const size = input.readInt();
    if (size < 0) throw new IOException('Invalid size ' + size + ' for SequenceFile metadata');
    const available = getAvailableBytes(input);
    if (available === undefined && size > 1_000_000) {
      throw new IOException('SequenceFile metadata contains too many entries: ' + size);
    }
    if (available !== undefined && size > Math.floor(available / 2)) {
      throw new IOException('SequenceFile metadata entry count exceeds the remaining input: ' + size);
    }
    this.#entries = [];
    for (let index = 0; index < size; index += 1) {
      this.set(readText(input), readText(input));
    }
  }
}

export interface SequenceFileWriterOptions<
  K extends Writable = Writable,
  V extends Writable = Writable,
> {
  readonly keyClass: WritableClass<K>;
  readonly valueClass: WritableClass<V>;
  readonly keyClassName?: string;
  readonly valueClassName?: string;
  readonly configuration?: Configuration;
  readonly classRegistry?: WritableClassRegistry;
  readonly compressionType?: SequenceFileCompressionType;
  readonly codec?: CompressionCodec;
  readonly compressionCodecs?: readonly CompressionCodec[];
  readonly metadata?: SequenceFileMetadata;
  readonly syncInterval?: number;
  readonly compressionBlockSize?: number;
  readonly syncMarker?: Uint8Array;
}

/** Writes Hadoop-compatible SequenceFile v6 data into a byte buffer. */
export class SequenceFileWriter<K extends Writable = Writable, V extends Writable = Writable> {
  readonly #output = new DataOutputBuffer();
  readonly #keyClass: WritableClass<K>;
  readonly #valueClass: WritableClass<V>;
  readonly #keyClassName: string;
  readonly #valueClassName: string;
  readonly #compressionType: SequenceFileCompressionType;
  readonly #codec: CompressionCodec | undefined;
  readonly #metadata: SequenceFileMetadata;
  readonly #syncMarker: Buffer;
  readonly #syncInterval: number;
  readonly #compressionBlockSize: number;
  readonly #keyLengths = new DataOutputBuffer();
  readonly #keys = new DataOutputBuffer();
  readonly #valueLengths = new DataOutputBuffer();
  readonly #values = new DataOutputBuffer();
  #lastSyncPosition = 0;
  #bufferedRecords = 0;
  #closed = false;

  constructor(options: SequenceFileWriterOptions<K, V>) {
    const configuration = options.configuration ?? new Configuration();
    const classRegistry = options.classRegistry ?? DEFAULT_WRITABLE_CLASS_REGISTRY;
    this.#keyClass = options.keyClass;
    this.#valueClass = options.valueClass;
    this.#keyClassName = resolveClassName(options.keyClassName, options.keyClass, classRegistry);
    this.#valueClassName = resolveClassName(options.valueClassName, options.valueClass, classRegistry);
    this.#compressionType = options.compressionType
      ?? parseCompressionType(configuration.get(compressionTypeKey, SequenceFileCompressionType.RECORD));
    this.#codec = this.#compressionType === SequenceFileCompressionType.NONE
      ? undefined
      : resolveCodec(configuration, options.codec, options.compressionCodecs);
    this.#metadata = options.metadata ?? new SequenceFileMetadata();
    this.#syncInterval = positiveInt(options.syncInterval ?? defaultSyncInterval, 'SequenceFile sync interval');
    this.#compressionBlockSize = positiveInt(
      options.compressionBlockSize ?? configuration.getInt(compressionBlockSizeKey, defaultCompressionBlockSize),
      'SequenceFile compression block size',
    );
    const syncMarker = options.syncMarker ?? randomBytes(syncMarkerLength);
    if (syncMarker.byteLength !== syncMarkerLength) {
      throw new RangeError('SequenceFile sync markers must contain exactly ' + syncMarkerLength + ' bytes');
    }
    this.#syncMarker = Buffer.from(syncMarker);
    this.writeHeader();
  }

  getKeyClassName(): string {
    return this.#keyClassName;
  }

  getValueClassName(): string {
    return this.#valueClassName;
  }

  getCompressionType(): SequenceFileCompressionType {
    return this.#compressionType;
  }

  getMetadata(): SequenceFileMetadata {
    return this.#metadata;
  }

  getLength(): number {
    return this.#output.getLength();
  }

  append(key: K, value: V): void {
    this.ensureOpen();
    if ((key as object).constructor !== this.#keyClass) {
      throw new IOException('Wrong SequenceFile key class: ' + key.constructor.name);
    }
    if ((value as object).constructor !== this.#valueClass) {
      throw new IOException('Wrong SequenceFile value class: ' + value.constructor.name);
    }

    const keyBytes = serializeWritable(key);
    const valueBytes = serializeWritable(value);
    if (this.#compressionType === SequenceFileCompressionType.BLOCK) {
      WritableUtils.writeVInt(this.#keyLengths, keyBytes.byteLength);
      this.#keys.write(keyBytes);
      WritableUtils.writeVInt(this.#valueLengths, valueBytes.byteLength);
      this.#values.write(valueBytes);
      this.#bufferedRecords += 1;
      if (this.#keys.getLength() + this.#values.getLength() >= this.#compressionBlockSize) {
        this.writeBlock();
      }
      return;
    }

    const storedValue = this.#compressionType === SequenceFileCompressionType.RECORD
      ? compressBytes(this.#codec!, valueBytes)
      : valueBytes;
    this.checkAndWriteSync();
    this.#output.writeInt(checkedRecordLength(keyBytes.byteLength, storedValue.byteLength));
    this.#output.writeInt(keyBytes.byteLength);
    this.#output.write(keyBytes);
    this.#output.write(storedValue);
  }

  sync(): void {
    this.ensureOpen();
    if (this.#compressionType === SequenceFileCompressionType.BLOCK) {
      this.writeBlock();
      return;
    }
    this.writeSyncMarkerIfNeeded();
  }

  close(): void {
    if (this.#closed) return;
    if (this.#compressionType === SequenceFileCompressionType.BLOCK) this.writeBlock();
    this.#closed = true;
  }

  toBuffer(): Buffer {
    if (!this.#closed) throw new IOException('Close the SequenceFile writer before reading its bytes');
    return this.#output.toBuffer();
  }

  private writeHeader(): void {
    this.#output.write(sequenceFileMagic);
    this.#output.writeByte(sequenceFileVersion);
    Text.writeString(this.#output, this.#keyClassName);
    Text.writeString(this.#output, this.#valueClassName);
    const compressed = this.#compressionType !== SequenceFileCompressionType.NONE;
    this.#output.writeBoolean(compressed);
    this.#output.writeBoolean(this.#compressionType === SequenceFileCompressionType.BLOCK);
    if (compressed) Text.writeString(this.#output, this.#codec!.className);
    this.#metadata.write(this.#output);
    this.#output.write(this.#syncMarker);
  }

  private checkAndWriteSync(): void {
    if (this.#output.getLength() >= this.#lastSyncPosition + this.#syncInterval) {
      this.writeSyncMarkerIfNeeded();
    }
  }

  private writeSyncMarkerIfNeeded(): void {
    if (this.#lastSyncPosition === this.#output.getLength()) return;
    this.#output.writeInt(syncEscape);
    this.#output.write(this.#syncMarker);
    this.#lastSyncPosition = this.#output.getLength();
  }

  private writeBlock(): void {
    if (this.#bufferedRecords === 0) return;
    this.writeSyncMarkerIfNeeded();
    WritableUtils.writeVInt(this.#output, this.#bufferedRecords);
    this.writeCompressedBuffer(this.#keyLengths);
    this.writeCompressedBuffer(this.#keys);
    this.writeCompressedBuffer(this.#valueLengths);
    this.writeCompressedBuffer(this.#values);
    this.#keyLengths.reset();
    this.#keys.reset();
    this.#valueLengths.reset();
    this.#values.reset();
    this.#bufferedRecords = 0;
  }

  private writeCompressedBuffer(buffer: DataOutputBuffer): void {
    const compressed = compressBytes(this.#codec!, buffer.toBuffer());
    WritableUtils.writeVInt(this.#output, compressed.byteLength);
    this.#output.write(compressed);
  }

  private ensureOpen(): void {
    if (this.#closed) throw new IOException('SequenceFile writer is closed');
  }
}

export interface SequenceFileReaderOptions {
  readonly configuration?: Configuration;
  readonly classRegistry?: WritableClassRegistry;
  readonly writableFactories?: WritableFactoryRegistry;
  readonly compressionCodecs?: readonly CompressionCodec[];
}

export interface SequenceFileEntry<K extends Writable = Writable, V extends Writable = Writable> {
  readonly key: K;
  readonly value: V;
}

/** Reads Hadoop SequenceFile versions 1 through 6 from a byte buffer. */
export class SequenceFileReader<K extends Writable = Writable, V extends Writable = Writable> {
  readonly #input: DataInputBuffer;
  readonly #configuration: Configuration;
  readonly #classRegistry: WritableClassRegistry;
  readonly #writableFactories: WritableFactoryRegistry | undefined;
  readonly #keyClassName: string;
  readonly #valueClassName: string;
  readonly #keyClass: WritableClass<K>;
  readonly #valueClass: WritableClass<V>;
  readonly #compressionType: SequenceFileCompressionType;
  readonly #codec: CompressionCodec | undefined;
  readonly #metadata: SequenceFileMetadata;
  readonly #syncMarker: Buffer | undefined;
  #syncSeen = false;
  #blockEntries: Array<{ key: Buffer; value: Buffer }> = [];
  #blockIndex = 0;
  #closed = false;

  constructor(data: Uint8Array, options: SequenceFileReaderOptions = {}) {
    this.#input = new DataInputBuffer(data);
    this.#configuration = options.configuration ?? new Configuration();
    this.#classRegistry = options.classRegistry ?? DEFAULT_WRITABLE_CLASS_REGISTRY;
    this.#writableFactories = options.writableFactories;

    const magic = Buffer.alloc(sequenceFileMagic.byteLength);
    this.#input.readFully(magic);
    if (!magic.equals(sequenceFileMagic)) throw new IOException('Input is not a Hadoop SequenceFile');
    const version = this.#input.readUnsignedByte();
    if (version < 1 || version > sequenceFileVersion) {
      throw new IOException('Unsupported SequenceFile version: ' + version);
    }

    if (version >= 4) {
      this.#keyClassName = WritableUtils.readStringSafely(this.#input, this.#input.available());
      this.#valueClassName = WritableUtils.readStringSafely(this.#input, this.#input.available());
    } else {
      this.#keyClassName = readLegacyUtf8String(this.#input);
      this.#valueClassName = readLegacyUtf8String(this.#input);
    }

    const compressed = version > 2 ? this.#input.readBoolean() : false;
    const blockCompressed = version >= 4 ? this.#input.readBoolean() : false;
    if (blockCompressed && !compressed) throw new IOException('SequenceFile block compression requires compression');
    this.#compressionType = !compressed
      ? SequenceFileCompressionType.NONE
      : blockCompressed
        ? SequenceFileCompressionType.BLOCK
        : SequenceFileCompressionType.RECORD;

    if (compressed) {
      const codecName = version >= 5
        ? WritableUtils.readStringSafely(this.#input, this.#input.available())
        : DefaultCodec.JAVA_CLASS_NAME;
      this.#codec = resolveCodecByName(this.#configuration, codecName, options.compressionCodecs);
    } else {
      this.#codec = undefined;
    }

    this.#metadata = new SequenceFileMetadata();
    if (version >= 6) this.#metadata.readFields(this.#input);
    if (version > 1) {
      const marker = Buffer.alloc(syncMarkerLength);
      this.#input.readFully(marker);
      this.#syncMarker = marker;
    }

    const keyClass = this.#classRegistry.getClass(this.#keyClassName);
    const valueClass = this.#classRegistry.getClass(this.#valueClassName);
    if (keyClass === undefined) throw new IOException('No Writable class is registered for SequenceFile key ' + this.#keyClassName);
    if (valueClass === undefined) throw new IOException('No Writable class is registered for SequenceFile value ' + this.#valueClassName);
    this.#keyClass = keyClass as WritableClass<K>;
    this.#valueClass = valueClass as WritableClass<V>;
  }

  getKeyClassName(): string {
    return this.#keyClassName;
  }

  getValueClassName(): string {
    return this.#valueClassName;
  }

  getCompressionType(): SequenceFileCompressionType {
    return this.#compressionType;
  }

  getCompressionCodec(): CompressionCodec | undefined {
    return this.#codec;
  }

  getMetadata(): SequenceFileMetadata {
    return this.#metadata;
  }

  getPosition(): number {
    return this.#input.getPosition();
  }

  syncSeen(): boolean {
    return this.#syncSeen;
  }

  /** @internal Decode a record-aligned section of this file using the same header and codec. */
  resetRecords(data: Uint8Array): void {
    this.ensureOpen();
    this.#input.reset(data, data.byteLength);
    this.#syncSeen = false;
    this.#blockEntries = [];
    this.#blockIndex = 0;
  }

  next(): SequenceFileEntry<K, V> | null {
    this.ensureOpen();
    const raw = this.#compressionType === SequenceFileCompressionType.BLOCK
      ? this.readNextBlockEntry()
      : this.readNextRecord();
    if (raw === null) return null;

    const key = WritableFactories.newInstance(this.#keyClass, this.#configuration, this.#writableFactories);
    const value = WritableFactories.newInstance(this.#valueClass, this.#configuration, this.#writableFactories);
    readWritable(key, raw.key, 'key');
    readWritable(value, raw.value, 'value');
    return { key, value };
  }

  close(): void {
    this.#closed = true;
    this.#blockEntries = [];
  }

  private readNextRecord(): { key: Buffer; value: Buffer } | null {
    const recordLength = this.readRecordLength();
    if (recordLength === null) return null;
    if (this.#input.available() < 4) throw new IOException('Truncated SequenceFile record header');
    const keyLength = this.#input.readInt();
    if (keyLength < 0 || keyLength > recordLength) {
      throw new IOException('Invalid SequenceFile key length ' + keyLength + ' for record length ' + recordLength);
    }
    if (recordLength > this.#input.available()) {
      throw new IOException('SequenceFile record length ' + recordLength + ' exceeds the remaining input');
    }
    const record = Buffer.alloc(recordLength);
    this.#input.readFully(record);
    const key = record.subarray(0, keyLength);
    const storedValue = record.subarray(keyLength);
    const value = this.#compressionType === SequenceFileCompressionType.RECORD
      ? decompressBytes(this.#codec!, storedValue)
      : Buffer.from(storedValue);
    return { key: Buffer.from(key), value };
  }

  private readNextBlockEntry(): { key: Buffer; value: Buffer } | null {
    this.#syncSeen = false;
    if (this.#blockIndex >= this.#blockEntries.length) {
      if (!this.readBlock()) return null;
    }
    const entry = this.#blockEntries[this.#blockIndex];
    this.#blockIndex += 1;
    return entry ?? null;
  }

  private readBlock(): boolean {
    if (this.#input.available() === 0) return false;
    if (this.#syncMarker === undefined) throw new IOException('Block-compressed SequenceFile has no sync marker');
    const escape = this.#input.readInt();
    if (escape !== syncEscape) throw new IOException('Corrupt SequenceFile block: expected a sync marker');
    this.readAndValidateSyncMarker();
    this.#syncSeen = true;
    const recordCount = WritableUtils.readVInt(this.#input);
    if (recordCount <= 0) throw new IOException('Invalid SequenceFile block record count: ' + recordCount);

    const keyLengths = readCompressedBuffer(this.#input, this.#codec!);
    const keys = readCompressedBuffer(this.#input, this.#codec!);
    const valueLengths = readCompressedBuffer(this.#input, this.#codec!);
    const values = readCompressedBuffer(this.#input, this.#codec!);
    const decodedKeyLengths = readLengthArray(keyLengths, recordCount, 'key');
    const decodedValueLengths = readLengthArray(valueLengths, recordCount, 'value');
    if (sumLengths(decodedKeyLengths) !== keys.byteLength) {
      throw new IOException('SequenceFile key lengths do not match the key block size');
    }
    if (sumLengths(decodedValueLengths) !== values.byteLength) {
      throw new IOException('SequenceFile value lengths do not match the value block size');
    }

    const entries: Array<{ key: Buffer; value: Buffer }> = [];
    let keyOffset = 0;
    let valueOffset = 0;
    for (let index = 0; index < recordCount; index += 1) {
      const keyLength = decodedKeyLengths[index]!;
      const valueLength = decodedValueLengths[index]!;
      entries.push({
        key: Buffer.from(keys.subarray(keyOffset, keyOffset + keyLength)),
        value: Buffer.from(values.subarray(valueOffset, valueOffset + valueLength)),
      });
      keyOffset += keyLength;
      valueOffset += valueLength;
    }
    this.#blockEntries = entries;
    this.#blockIndex = 0;
    return true;
  }

  private readRecordLength(): number | null {
    if (this.#input.available() === 0) return null;
    let length = this.#input.readInt();
    this.#syncSeen = false;
    if (length === syncEscape && this.#syncMarker !== undefined) {
      this.readAndValidateSyncMarker();
      this.#syncSeen = true;
      if (this.#input.available() === 0) return null;
      length = this.#input.readInt();
    }
    if (length < 0) throw new IOException('Invalid SequenceFile record length: ' + length);
    return length;
  }

  private readAndValidateSyncMarker(): void {
    const expectedMarker = this.#syncMarker;
    if (expectedMarker === undefined) throw new IOException('SequenceFile version does not contain a sync marker');
    const marker = Buffer.alloc(syncMarkerLength);
    this.#input.readFully(marker);
    if (!marker.equals(expectedMarker)) throw new IOException('Corrupt SequenceFile: sync marker does not match');
  }

  private ensureOpen(): void {
    if (this.#closed) throw new IOException('SequenceFile reader is closed');
  }
}

export const SequenceFile = {
  CompressionType: SequenceFileCompressionType,
  Metadata: SequenceFileMetadata,
  Reader: SequenceFileReader,
  Writer: SequenceFileWriter,
};

function resolveClassName<T extends Writable>(
  explicitName: string | undefined,
  valueClass: WritableClass<T>,
  registry: WritableClassRegistry,
): string {
  const className = explicitName ?? registry.getClassName(valueClass);
  if (className === undefined || className.trim().length === 0) {
    throw new IOException('Register a Hadoop class name for Writable ' + valueClass.name + ' or supply it explicitly');
  }
  return className;
}

function parseCompressionType(value: string): SequenceFileCompressionType {
  const normalized = value.trim().toUpperCase();
  if (normalized === SequenceFileCompressionType.NONE
    || normalized === SequenceFileCompressionType.RECORD
    || normalized === SequenceFileCompressionType.BLOCK) {
    return normalized;
  }
  throw new IOException('Unknown SequenceFile compression type: ' + value);
}

function resolveCodec(
  configuration: Configuration,
  codec: CompressionCodec | undefined,
  providers: readonly CompressionCodec[] = [],
): CompressionCodec {
  if (codec !== undefined) {
    codec.setConf?.(configuration);
    return codec;
  }
  const name = configuration.get(compressionCodecKey, DefaultCodec.JAVA_CLASS_NAME);
  return resolveCodecByName(configuration, name, providers);
}

function resolveCodecByName(
  configuration: Configuration,
  name: string,
  providers: readonly CompressionCodec[] = [],
): CompressionCodec {
  const factory = new CompressionCodecFactory(configuration, providers);
  const codec = factory.getCodecByClassName(name) ?? factory.getCodecByName(name);
  if (codec === undefined) throw new IOException('SequenceFile compression codec is not registered: ' + name);
  codec.setConf?.(configuration);
  return codec;
}

function compressBytes(codec: CompressionCodec, bytes: Uint8Array): Buffer {
  if (codec.compressBuffer === undefined) {
    throw new IOException('Compression codec does not support buffered SequenceFile compression: ' + codec.className);
  }
  return codec.compressBuffer(bytes);
}

function decompressBytes(codec: CompressionCodec, bytes: Uint8Array): Buffer {
  if (codec.decompressBuffer === undefined) {
    throw new IOException('Compression codec does not support buffered SequenceFile decompression: ' + codec.className);
  }
  return codec.decompressBuffer(bytes);
}

function serializeWritable(value: Writable): Buffer {
  const output = new DataOutputBuffer();
  value.write(output);
  return output.toBuffer();
}

function readWritable(value: Writable, bytes: Uint8Array, description: string): void {
  const input = new DataInputBuffer(bytes);
  value.readFields(input);
  if (input.available() !== 0) {
    throw new IOException('SequenceFile ' + description + ' Writable left ' + input.available() + ' unread bytes');
  }
}

function readCompressedBuffer(input: DataInputBuffer, codec: CompressionCodec): Buffer {
  const compressedLength = WritableUtils.readVInt(input);
  if (compressedLength < 0 || compressedLength > input.available()) {
    throw new IOException('Invalid compressed SequenceFile block length: ' + compressedLength);
  }
  const compressed = Buffer.alloc(compressedLength);
  input.readFully(compressed);
  return decompressBytes(codec, compressed);
}

function readLengthArray(bytes: Uint8Array, count: number, description: string): number[] {
  const input = new DataInputBuffer(bytes);
  const lengths: number[] = [];
  for (let index = 0; index < count; index += 1) {
    const length = WritableUtils.readVInt(input);
    if (length < 0) throw new IOException('Invalid SequenceFile ' + description + ' length: ' + length);
    lengths.push(length);
  }
  if (input.available() !== 0) throw new IOException('SequenceFile ' + description + ' length block has trailing bytes');
  return lengths;
}

function sumLengths(lengths: readonly number[]): number {
  let total = 0;
  for (const length of lengths) {
    total += length;
    if (!Number.isSafeInteger(total)) throw new IOException('SequenceFile block length exceeds the safe integer range');
  }
  return total;
}

function readText(input: DataInput): Text {
  const length = WritableUtils.readVInt(input);
  if (length < 0) throw new IOException('Invalid SequenceFile metadata Text length: ' + length);
  const available = getAvailableBytes(input);
  if (available !== undefined && length > available) {
    throw new IOException('SequenceFile metadata Text length ' + length + ' exceeds the remaining input');
  }
  if (available === undefined && length > maxTextLength) {
    throw new IOException('SequenceFile metadata Text length exceeds the supported range: ' + length);
  }
  const bytes = Buffer.alloc(length);
  input.readFully(bytes);
  return new Text(bytes);
}

function getAvailableBytes(input: DataInput): number | undefined {
  return (input as DataInput & { available?: () => number }).available?.();
}

function readLegacyUtf8String(input: DataInputBuffer): string {
  const length = input.readUnsignedShort();
  if (length > input.available()) {
    throw new IOException('Legacy SequenceFile class name exceeds the remaining input');
  }
  const bytes = Buffer.alloc(length);
  input.readFully(bytes);
  const codeUnits: number[] = [];
  let offset = 0;
  while (offset < bytes.byteLength) {
    const first = bytes[offset]!;
    offset += 1;
    if ((first & 0x80) === 0) {
      codeUnits.push(first);
      continue;
    }
    if ((first & 0xe0) === 0xc0) {
      if (offset >= bytes.byteLength) throw new IOException('Truncated legacy SequenceFile UTF8 class name');
      const second = bytes[offset++]!;
      if ((second & 0xc0) !== 0x80) throw new IOException('Invalid legacy SequenceFile UTF8 continuation byte');
      codeUnits.push(((first & 0x1f) << 6) | (second & 0x3f));
      continue;
    }
    if ((first & 0xf0) === 0xe0) {
      if (offset + 1 >= bytes.byteLength) throw new IOException('Truncated legacy SequenceFile UTF8 class name');
      const second = bytes[offset++]!;
      const third = bytes[offset++]!;
      if ((second & 0xc0) !== 0x80 || (third & 0xc0) !== 0x80) {
        throw new IOException('Invalid legacy SequenceFile UTF8 continuation byte');
      }
      codeUnits.push(((first & 0x0f) << 12) | ((second & 0x3f) << 6) | (third & 0x3f));
      continue;
    }
    if ((first & 0xf8) === 0xf0) {
      if (offset + 2 >= bytes.byteLength) throw new IOException('Truncated legacy SequenceFile UTF8 class name');
      const second = bytes[offset++]!;
      const third = bytes[offset++]!;
      const fourth = bytes[offset++]!;
      if ((second & 0xc0) !== 0x80 || (third & 0xc0) !== 0x80 || (fourth & 0xc0) !== 0x80) {
        throw new IOException('Invalid legacy SequenceFile UTF8 continuation byte');
      }
      const codePoint = ((first & 0x07) << 18)
        | ((second & 0x3f) << 12)
        | ((third & 0x3f) << 6)
        | (fourth & 0x3f);
      if (codePoint > 0x10ffff) throw new IOException('Invalid code point in legacy SequenceFile UTF8 class name');
      const adjusted = codePoint - 0x10000;
      codeUnits.push(0xd800 + (adjusted >> 10), 0xdc00 + (adjusted & 0x3ff));
      continue;
    }
    throw new IOException('Invalid leading byte in legacy SequenceFile UTF8 class name');
  }
  let result = '';
  for (let index = 0; index < codeUnits.length; index += 8192) {
    result += String.fromCharCode(...codeUnits.slice(index, index + 8192));
  }
  return result;
}

function positiveInt(value: number, description: string): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 0x7fffffff) {
    throw new RangeError(description + ' must be a positive signed 32-bit integer: ' + value);
  }
  return value;
}

function checkedRecordLength(keyLength: number, valueLength: number): number {
  const length = keyLength + valueLength;
  if (!Number.isSafeInteger(length) || length < 0 || length > 0x7fffffff) {
    throw new IOException('SequenceFile record is outside the signed 32-bit range: ' + length);
  }
  return length;
}
