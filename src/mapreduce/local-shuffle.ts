import {
  closeSync,
  createReadStream,
  createWriteStream,
  mkdirSync,
  openSync,
  readSync,
  rmSync,
  statSync,
  writeSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join, resolve } from 'node:path';
import { Transform } from 'node:stream';
import type { TransformCallback } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';
import { deserialize, serialize } from 'node:v8';
import { Configuration } from '../common/config/configuration.js';
import { FileSystemStatistics } from '../common/fs/file-system-statistics.js';
import { HadoopIOException, IllegalArgumentException } from '../common/fs/errors.js';
import { DataInputBuffer } from '../common/io/data-input-buffer.js';
import { DataOutputBuffer } from '../common/io/data-output-buffer.js';
import { CRC32 } from '../common/io/checksum.js';
import { WritableFactories } from '../common/io/writable-factories.js';
import type { Writable } from '../common/io/writable.js';
import type { WritableClass } from '../common/io/writable-factories.js';
import type { RawComparator } from '../common/io/writable-comparator.js';
import { WritableUtils } from '../common/io/writable-utils.js';
import type { CompressionCodec } from '../common/io/compression-codec.js';
import type { Partitioner } from './classes.js';

export interface LocalShuffleRecord {
  readonly key: Writable;
  readonly value: Writable;
  readonly serializedKey: Buffer;
  readonly serializedValue: Buffer;
}

interface ShuffleFile {
  readonly path: string;
  readonly statistics: FileSystemStatistics;
  liveSegments: number;
}

export interface LocalShuffleSegment {
  readonly file: ShuffleFile;
  readonly partition: number;
  readonly offset: number;
  readonly length: number;
  readonly mapTaskNumber?: number;
}

interface SerializedRecord {
  readonly serializedKey: Buffer;
  readonly serializedValue: Buffer;
}

interface LocalOutputRecord {
  readonly key: unknown;
  readonly value: unknown;
}

export interface LocalRecordSource {
  next(): LocalShuffleRecord | undefined;
  getProgress(): number;
  close(): void;
}

export interface LocalShuffleClasses {
  readonly configuration: Configuration;
  readonly keyClass: WritableClass;
  readonly valueClass: WritableClass;
}

export class LocalShuffleWorkspace {
  readonly root!: string;
  readonly #files: ShuffleFile[] = [];
  readonly #statistics = new FileSystemStatistics('file');
  #fileNumber = 0;
  #cleaned = false;

  constructor(configuration: Configuration) {
    const configuredPaths = configuration.getTrimmedStrings('mapreduce.cluster.local.dir');
    const directories = configuredPaths.length === 0 ? [tmpdir()] : configuredPaths;
    let lastFailure: unknown;
    for (const directory of directories) {
      try {
        const base = directory.startsWith('file:') ? fileURLToPath(directory) : resolve(directory);
        mkdirSync(base, { recursive: true });
        this.root = createTemporaryDirectory(base);
        return;
      } catch (error) {
        lastFailure = error;
      }
    }
    throw new HadoopIOException('Could not create a MapReduce work directory in mapreduce.cluster.local.dir', {
      cause: lastFailure,
    });
  }

  createFile(prefix: string): ShuffleFile {
    if (this.#cleaned) throw new HadoopIOException('The MapReduce work directory has already been removed');
    const file = {
      path: join(this.root, `${prefix}-${String(this.#fileNumber++).padStart(8, '0')}.out`),
      statistics: this.#statistics,
      liveSegments: 0,
    };
    this.#files.push(file);
    return file;
  }

  checkpoint(): number {
    return this.#files.length;
  }

  cleanupSince(checkpoint: number): void {
    if (!Number.isInteger(checkpoint) || checkpoint < 0 || checkpoint > this.#files.length) {
      throw new IllegalArgumentException(`Invalid MapReduce work directory checkpoint: ${checkpoint}`);
    }
    const files = this.#files.splice(checkpoint);
    for (const file of files) rmSync(file.path, { force: true });
  }

  cleanup(): void {
    if (this.#cleaned) return;
    this.#cleaned = true;
    rmSync(this.root, { recursive: true, force: true });
  }
}

export interface SpillFileCounter {
  count: number;
  readonly limit: number;
}

export class LocalMapOutputSpiller {
  readonly #bufferLimit: number;
  readonly #records: BufferedRecord[] = [];
  readonly #spills: LocalShuffleSegment[] = [];
  #bufferedBytes = 0;
  #sequence = 0;
  #finished = false;

  constructor(
    private readonly workspace: LocalShuffleWorkspace,
    private readonly classes: LocalShuffleClasses,
    private readonly partitioner: Partitioner,
    private readonly numberOfPartitions: number,
    private readonly comparator: RawComparator<unknown>,
    private readonly counter: SpillFileCounter = createSpillFileCounter(classes.configuration),
    private readonly onSpillRecords?: (recordCount: number) => void,
  ) {
    const sortMegabytes = classes.configuration.getInt('mapreduce.task.io.sort.mb', 100);
    const spillPercent = classes.configuration.getFloat('mapreduce.map.sort.spill.percent', 0.8);
    if (sortMegabytes < 1) {
      throw new IllegalArgumentException(`mapreduce.task.io.sort.mb must be positive: ${sortMegabytes}`);
    }
    if (spillPercent <= 0 || spillPercent > 1) {
      throw new IllegalArgumentException(`mapreduce.map.sort.spill.percent must be in (0, 1]: ${spillPercent}`);
    }
    this.#bufferLimit = Math.max(1, Math.floor(sortMegabytes * 1024 * 1024 * spillPercent));
    if (!Number.isInteger(numberOfPartitions) || numberOfPartitions < 1) {
      throw new IllegalArgumentException(`Number of shuffle partitions must be positive: ${numberOfPartitions}`);
    }
  }

  write(key: unknown, value: unknown, partition?: number): number {
    if (this.#finished) throw new HadoopIOException('Map output was written after the spill writer was finished');
    const serializedKey = serializeWritable(key, this.classes.keyClass, 'map output key');
    const serializedValue = serializeWritable(value, this.classes.valueClass, 'map output value');
    const decodedKey = deserializeWritable(serializedKey, this.classes.keyClass, this.classes.configuration);
    const assignedPartition = partition ?? this.partitioner.getPartition(decodedKey, this.numberOfPartitions);
    if (!Number.isInteger(assignedPartition) || assignedPartition < 0 || assignedPartition >= this.numberOfPartitions) {
      throw new HadoopIOException(`Partitioner returned ${assignedPartition} for ${this.numberOfPartitions} reduce tasks`);
    }
    this.#records.push({
      serializedKey,
      serializedValue,
      partition: assignedPartition,
      sequence: this.#sequence++,
    });
    this.#bufferedBytes += serializedKey.byteLength + serializedValue.byteLength + 16;
    if (this.#bufferedBytes >= this.#bufferLimit) this.#spill();
    return serializedKey.byteLength + serializedValue.byteLength;
  }

  finish(): LocalShuffleSegment[] {
    if (this.#finished) return [...this.#spills];
    this.#spill();
    this.#finished = true;
    return [...this.#spills];
  }

  #spill(): void {
    if (this.#records.length === 0) return;
    if (this.counter.limit >= 0 && this.counter.count >= this.counter.limit) {
      throw new HadoopIOException(
        `Map task exceeded mapreduce.task.spill.files.count.limit (${this.counter.limit})`,
      );
    }
    const partitions = new Map<number, BufferedRecord[]>();
    for (const record of this.#records) {
      const records = partitions.get(record.partition) ?? [];
      records.push(record);
      partitions.set(record.partition, records);
    }
    const file = this.workspace.createFile('spill');
    const descriptor = openSync(file.path, 'wx');
    let position = 0;
    try {
      for (const [partition, records] of partitions) {
        records.sort((left, right) => {
          const compared = compareSerializedKeys(left.serializedKey, right.serializedKey, this.comparator);
          return compared === 0 ? left.sequence - right.sequence : compared;
        });
        const writer = new IFileSegmentWriter(descriptor, position, file.statistics);
        for (const record of records) writer.write(record.serializedKey, record.serializedValue);
        const segment = writer.finish(file, partition);
        position = segment.offset + segment.length;
        file.liveSegments += 1;
        this.#spills.push(segment);
        this.onSpillRecords?.(records.length);
      }
      this.counter.count += 1;
    } finally {
      closeSync(descriptor);
    }
    this.#records.length = 0;
    this.#bufferedBytes = 0;
  }
}

const nullOutputTag = 0;
const primitiveOutputTag = 1;
const firstWritableOutputTag = 2;

/**
 * Holds task output until an output format writes it. Hadoop hands keys and values to the format
 * without checking their classes, so each one is stored with its own type.
 */
export class LocalRecordSpool {
  readonly #file: ShuffleFile;
  readonly #descriptor: number;
  readonly #writer: IFileSegmentWriter;
  readonly #writableClasses: WritableClass[] = [];
  #finished = false;

  constructor(
    workspace: LocalShuffleWorkspace,
    private readonly configuration: Configuration,
    prefix: string,
  ) {
    this.#file = workspace.createFile(prefix);
    this.#descriptor = openSync(this.#file.path, 'wx');
    this.#writer = new IFileSegmentWriter(this.#descriptor, 0, this.#file.statistics);
  }

  write(key: unknown, value: unknown): void {
    if (this.#finished) throw new HadoopIOException('Task output was written after its spool was finished');
    this.#writer.write(this.#encode(key, 'key'), this.#encode(value, 'value'));
  }

  finish(): LocalShuffleSegment {
    if (this.#finished) throw new HadoopIOException('Task output spool was finished more than once');
    this.#finished = true;
    try {
      const segment = this.#writer.finish(this.#file, 0);
      this.#file.liveSegments = 1;
      return segment;
    } finally {
      closeSync(this.#descriptor);
    }
  }

  /** Reads the finished segment back as the objects that were written. */
  *read(segment: LocalShuffleSegment): Generator<LocalOutputRecord, void, undefined> {
    const reader = new IFileSegmentReader(segment);
    try {
      let record: SerializedRecord | undefined;
      while ((record = reader.next()) !== undefined) {
        yield { key: this.#decode(record.serializedKey), value: this.#decode(record.serializedValue) };
      }
    } finally {
      reader.close();
    }
  }

  close(): void {
    if (this.#finished) return;
    this.#finished = true;
    closeSync(this.#descriptor);
  }

  #encode(value: unknown, description: string): Buffer {
    const output = new DataOutputBuffer();
    if (value === null || value === undefined) {
      WritableUtils.writeVInt(output, nullOutputTag);
    } else if (isWritable(value)) {
      const valueClass = value.constructor as WritableClass;
      let index = this.#writableClasses.indexOf(valueClass);
      if (index < 0) index = this.#writableClasses.push(valueClass) - 1;
      WritableUtils.writeVInt(output, firstWritableOutputTag + index);
      value.write(output);
    } else if (['string', 'number', 'bigint', 'boolean'].includes(typeof value)) {
      WritableUtils.writeVInt(output, primitiveOutputTag);
      output.write(serialize(value));
    } else {
      throw new HadoopIOException(`Task output ${description} must be a Writable, a primitive value or null`);
    }
    return output.toBuffer();
  }

  #decode(bytes: Buffer): unknown {
    const tag = WritableUtils.readVInt(new DataInputBuffer(bytes));
    if (tag === nullOutputTag) return null;
    const payload = bytes.subarray(WritableUtils.getVIntSize(tag));
    if (tag === primitiveOutputTag) return deserialize(payload);
    return deserializeWritable(payload, this.#writableClasses[tag - firstWritableOutputTag]!, this.configuration);
  }
}

export function openMergedRecords(
  segments: readonly LocalShuffleSegment[],
  classes: LocalShuffleClasses,
  comparator: RawComparator<unknown>,
): LocalRecordSource {
  return new LocalRecordCursor(segments, classes, comparator);
}

export function openRecordSegment(
  segment: LocalShuffleSegment,
  classes: LocalShuffleClasses,
): LocalRecordSource {
  return new SingleSegmentCursor(segment, classes);
}

export function compactSortedRuns(
  initialSegments: readonly LocalShuffleSegment[],
  fanIn: number,
  workspace: LocalShuffleWorkspace,
  classes: LocalShuffleClasses,
  comparator: RawComparator<unknown>,
  options: {
    readonly preserveInputs?: boolean;
    readonly mergeToSingle?: boolean;
    readonly onMergedRecords?: (recordCount: number) => void;
  } = {},
): LocalShuffleSegment[] {
  if (!Number.isInteger(fanIn) || fanIn < 2) {
    throw new IllegalArgumentException(`mapreduce.task.io.sort.factor must be at least 2: ${fanIn}`);
  }
  let runs = [...initialSegments];
  const originalSegments = new Set(initialSegments);
  const preserveInputs = options.preserveInputs ?? false;
  const targetRunCount = options.mergeToSingle ? 1 : fanIn;
  while (runs.length > targetRunCount) {
    const next: LocalShuffleSegment[] = [];
    for (let offset = 0; offset < runs.length; offset += fanIn) {
      const group = runs.slice(offset, offset + fanIn);
      if (group.length === 1) {
        next.push(group[0]!);
        continue;
      }
      const file = workspace.createFile('merge');
      const descriptor = openSync(file.path, 'wx');
      const writer = new IFileSegmentWriter(descriptor, 0, file.statistics);
      const source = openMergedRecords(group, classes, comparator);
      let segment: LocalShuffleSegment | undefined;
      let mergedRecords = 0;
      try {
        let record: LocalShuffleRecord | undefined;
        while ((record = source.next()) !== undefined) {
          writer.write(record.serializedKey, record.serializedValue);
          mergedRecords += 1;
        }
        segment = writer.finish(file, group[0]!.partition);
        file.liveSegments = 1;
        options.onMergedRecords?.(mergedRecords);
      } catch (error) {
        closeSync(descriptor);
        source.close();
        throw error;
      }
      closeSync(descriptor);
      source.close();
      next.push(segment);
      if (preserveInputs) {
        for (const input of group) {
          if (!originalSegments.has(input)) disposeSegments([input]);
        }
      } else {
        disposeSegments(group);
      }
    }
    runs = next;
  }
  if (preserveInputs) {
    for (const segment of runs) {
      if (originalSegments.has(segment)) segment.file.liveSegments += 1;
    }
  }
  return runs;
}

export function disposeSegments(segments: readonly LocalShuffleSegment[]): void {
  for (const segment of segments) {
    segment.file.liveSegments -= 1;
    if (segment.file.liveSegments <= 0) rmSync(segment.file.path, { force: true });
  }
}

export async function compressShuffleSegments(
  segments: readonly LocalShuffleSegment[],
  workspace: LocalShuffleWorkspace,
  codec: CompressionCodec,
): Promise<LocalShuffleSegment[]> {
  const compressedSegments: LocalShuffleSegment[] = [];
  for (const segment of segments) {
    const file = workspace.createFile('map-output-compressed');
    const rawChecksum = new ChecksumTransform(segment.file.statistics, 'read');
    const compressedChecksum = new ChecksumTransform(file.statistics, 'write');
    try {
      await pipeline(
        createSegmentReadStream(segment),
        rawChecksum,
        codec.createCompressor(),
        compressedChecksum,
        createWriteStream(file.path, { flags: 'wx' }),
      );
      verifySegmentChecksum(segment, rawChecksum.checksum.digest());
      appendChecksum(file.path, compressedChecksum.checksum.digest(), file.statistics);
      file.liveSegments = 1;
      compressedSegments.push({
        file,
        partition: segment.partition,
        offset: 0,
        length: statSync(file.path).size,
        ...(segment.mapTaskNumber === undefined ? {} : { mapTaskNumber: segment.mapTaskNumber }),
      });
      disposeSegments([segment]);
    } catch (error) {
      rmSync(file.path, { force: true });
      throw error;
    }
  }
  return compressedSegments;
}

export async function decompressShuffleSegments(
  segments: readonly LocalShuffleSegment[],
  workspace: LocalShuffleWorkspace,
  codec: CompressionCodec,
  options: { readonly preserveInputs?: boolean } = {},
): Promise<LocalShuffleSegment[]> {
  const uncompressedSegments: LocalShuffleSegment[] = [];
  for (const segment of segments) {
    const file = workspace.createFile('map-output-uncompressed');
    const compressedChecksum = new ChecksumTransform(segment.file.statistics, 'read');
    const rawChecksum = new ChecksumTransform(file.statistics, 'write');
    try {
      await pipeline(
        createSegmentReadStream(segment),
        compressedChecksum,
        codec.createDecompressor(),
        rawChecksum,
        createWriteStream(file.path, { flags: 'wx' }),
      );
      verifySegmentChecksum(segment, compressedChecksum.checksum.digest());
      appendChecksum(file.path, rawChecksum.checksum.digest(), file.statistics);
      file.liveSegments = 1;
      uncompressedSegments.push({
        file,
        partition: segment.partition,
        offset: 0,
        length: statSync(file.path).size,
        ...(segment.mapTaskNumber === undefined ? {} : { mapTaskNumber: segment.mapTaskNumber }),
      });
      if (!options.preserveInputs) disposeSegments([segment]);
    } catch (error) {
      rmSync(file.path, { force: true });
      throw error;
    }
  }
  return uncompressedSegments;
}

class LocalRecordCursor implements LocalRecordSource {
  readonly #streams: {
    readonly index: number;
    readonly reader: IFileSegmentReader;
    readonly length: number;
    current: SerializedRecord | undefined;
  }[];
  #closed = false;

  constructor(
    segments: readonly LocalShuffleSegment[],
    private readonly classes: LocalShuffleClasses,
    private readonly comparator: RawComparator<unknown>,
  ) {
    this.#streams = segments.map((segment, index) => ({
      index,
      reader: new IFileSegmentReader(segment),
      length: segment.length,
      current: undefined,
    }));
  }

  next(): LocalShuffleRecord | undefined {
    if (this.#closed) return undefined;
    try {
      let first: {
        readonly index: number;
        readonly reader: IFileSegmentReader;
        current: SerializedRecord | undefined;
      } | undefined;
      for (const stream of this.#streams) {
        stream.current ??= stream.reader.next();
        if (stream.current === undefined) continue;
        if (first === undefined) {
          first = stream;
          continue;
        }
        const compared = compareSerializedKeys(stream.current.serializedKey, first.current!.serializedKey, this.comparator);
        if (compared < 0 || (compared === 0 && stream.index < first.index)) first = stream;
      }
      if (first === undefined) return undefined;
      const result = first.current!;
      first.current = undefined;
      return decodeRecord(result, this.classes);
    } catch (error) {
      this.close();
      throw error;
    }
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    for (const stream of this.#streams) stream.reader.close();
  }

  getProgress(): number {
    let length = 0;
    let consumed = 0;
    for (const stream of this.#streams) {
      length += stream.length;
      consumed += stream.length * stream.reader.getProgress();
    }
    return length === 0 ? 1 : Math.min(1, consumed / length);
  }
}

class IFileSegmentWriter {
  readonly #checksum = new CRC32();
  #position: number;

  constructor(
    private readonly descriptor: number,
    private readonly start: number,
    private readonly statistics: FileSystemStatistics,
  ) {
    this.#position = start;
  }

  write(key: Uint8Array, value: Uint8Array): void {
    this.#writeVInt(key.byteLength);
    this.#writeVInt(value.byteLength);
    this.#writeChecksummed(key);
    this.#writeChecksummed(value);
  }

  finish(file: ShuffleFile, partition: number): LocalShuffleSegment {
    this.#writeVInt(-1);
    this.#writeVInt(-1);
    const checksum = Buffer.allocUnsafe(4);
    checksum.writeUInt32BE(this.#checksum.digest());
    this.#writeRaw(checksum);
    return {
      file,
      partition,
      offset: this.start,
      length: this.#position - this.start,
    };
  }

  #writeVInt(value: number): void {
    const output = new DataOutputBuffer(5);
    WritableUtils.writeVInt(output, value);
    this.#writeChecksummed(output.toBuffer());
  }

  #writeChecksummed(bytes: Uint8Array): void {
    this.#writeRaw(bytes);
    this.#checksum.update(bytes);
  }

  #writeRaw(bytes: Uint8Array): void {
    let offset = 0;
    while (offset < bytes.byteLength) {
      const written = writeSync(this.descriptor, bytes, offset, bytes.byteLength - offset, this.#position);
      if (written <= 0) throw new HadoopIOException('Could not write a MapReduce intermediate file');
      offset += written;
      this.#position += written;
      this.statistics.incrementBytesWritten(written);
    }
  }
}

class IFileSegmentReader {
  readonly #descriptor: number;
  readonly #end: number;
  readonly #checksum = new CRC32();
  #position: number;
  #verified = false;
  #closed = false;

  constructor(private readonly segment: LocalShuffleSegment) {
    this.#descriptor = openSync(segment.file.path, 'r');
    this.#position = segment.offset;
    this.#end = segment.offset + segment.length;
  }

  next(): SerializedRecord | undefined {
    if (this.#verified) return undefined;
    const keyLength = this.#readVInt();
    if (keyLength === -1) {
      const valueLength = this.#readVInt();
      if (valueLength !== -1) throw new HadoopIOException('Invalid IFile end marker');
      this.#verifyChecksum();
      return undefined;
    }
    if (keyLength < 0) throw new HadoopIOException(`Invalid IFile key length: ${keyLength}`);
    const valueLength = this.#readVInt();
    if (valueLength < 0) throw new HadoopIOException(`Invalid IFile value length: ${valueLength}`);
    const serializedKey = this.#readChecksummed(keyLength);
    const serializedValue = this.#readChecksummed(valueLength);
    return { serializedKey, serializedValue };
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    closeSync(this.#descriptor);
  }

  getProgress(): number {
    if (this.#verified) return 1;
    return this.segment.length === 0 ? 1 : Math.min(1, (this.#position - this.segment.offset) / this.segment.length);
  }

  #readVInt(): number {
    const first = this.#readChecksummed(1);
    const size = WritableUtils.decodeVIntSize(first[0]!);
    const encoded = size === 1 ? first : Buffer.concat([first, this.#readChecksummed(size - 1)]);
    return WritableUtils.readVInt(new DataInputBuffer(encoded));
  }

  #readChecksummed(length: number): Buffer {
    if (length > this.#end - this.#position) {
      throw new HadoopIOException('MapReduce intermediate file ended before its declared length');
    }
    const bytes = this.#readRaw(length);
    this.#checksum.update(bytes);
    return bytes;
  }

  #readRaw(length: number): Buffer {
    const bytes = Buffer.allocUnsafe(length);
    let offset = 0;
    while (offset < length) {
      const count = readSync(this.#descriptor, bytes, offset, length - offset, this.#position);
      if (count <= 0) throw new HadoopIOException('Unexpected end of MapReduce intermediate file');
      offset += count;
      this.#position += count;
      this.segment.file.statistics.incrementBytesRead(count);
    }
    return bytes;
  }

  #verifyChecksum(): void {
    if (this.#position + 4 !== this.#end) {
      throw new HadoopIOException('Invalid IFile segment length after end marker');
    }
    const expected = this.#readRaw(4).readUInt32BE();
    const actual = this.#checksum.digest();
    if (expected !== actual) {
      throw new HadoopIOException(`IFile checksum mismatch: expected ${expected}, received ${actual}`);
    }
    this.#verified = true;
  }
}

interface BufferedRecord {
  readonly serializedKey: Buffer;
  readonly serializedValue: Buffer;
  readonly partition: number;
  readonly sequence: number;
}

function compareSerializedKeys(
  left: Uint8Array,
  right: Uint8Array,
  comparator: RawComparator<unknown>,
): number {
  const compared = comparator.compare(left, 0, left.byteLength, right, 0, right.byteLength);
  if (!Number.isFinite(compared)) throw new HadoopIOException('Map output key comparator returned a non-finite value');
  return compared;
}

function isWritable(value: unknown): value is Writable {
  return typeof value === 'object' && value !== null
    && typeof (value as Partial<Writable>).write === 'function'
    && typeof (value as Partial<Writable>).readFields === 'function';
}

function serializeWritable(value: unknown, valueClass: WritableClass, description: string): Buffer {
  if (!isWritable(value)) throw new HadoopIOException(`${description} must implement Writable`);
  if (!(value instanceof valueClass)) {
    throw new HadoopIOException(`${description} must be an instance of ${valueClass.name}`);
  }
  const output = new DataOutputBuffer();
  value.write(output);
  return output.toBuffer();
}

function deserializeWritable(bytes: Uint8Array, valueClass: WritableClass, configuration: Configuration): Writable {
  const writable = WritableFactories.newInstance(valueClass, configuration);
  const input = new DataInputBuffer(bytes);
  writable.readFields(input);
  if (input.available() !== 0) {
    throw new HadoopIOException(`${valueClass.name} left ${input.available()} unread bytes in a record`);
  }
  return writable;
}

function decodeRecord(record: SerializedRecord, classes: LocalShuffleClasses): LocalShuffleRecord {
  return {
    ...record,
    // Reducers read most keys into an existing object and never ask for a new one.
    get key() { return deserializeWritable(record.serializedKey, classes.keyClass, classes.configuration); },
    value: deserializeWritable(record.serializedValue, classes.valueClass, classes.configuration),
  };
}

export function createSpillFileCounter(configuration: Configuration): SpillFileCounter {
  const limit = configuration.getInt('mapreduce.task.spill.files.count.limit', -1);
  if (limit < -1) throw new IllegalArgumentException(`mapreduce.task.spill.files.count.limit must be -1 or nonnegative: ${limit}`);
  return { count: 0, limit };
}

class SingleSegmentCursor implements LocalRecordSource {
  readonly #reader: IFileSegmentReader;
  #closed = false;

  constructor(segment: LocalShuffleSegment, private readonly classes: LocalShuffleClasses) {
    this.#reader = new IFileSegmentReader(segment);
  }

  next(): LocalShuffleRecord | undefined {
    if (this.#closed) return undefined;
    try {
      const record = this.#reader.next();
      return record === undefined ? undefined : decodeRecord(record, this.classes);
    } catch (error) {
      this.close();
      throw error;
    }
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#reader.close();
  }

  getProgress(): number {
    return this.#reader.getProgress();
  }
}

function createTemporaryDirectory(base: string): string {
  for (let attempt = 0; attempt < 10; attempt += 1) {
    const path = join(base, `hadoop-local-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`);
    try {
      mkdirSync(path, { recursive: false, mode: 0o700 });
      return path;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error;
    }
  }
  throw new HadoopIOException(`Could not create a unique MapReduce work directory in ${basename(base)}`);
}

function createSegmentReadStream(segment: LocalShuffleSegment): ReturnType<typeof createReadStream> {
  if (segment.length <= 4) throw new HadoopIOException('Compressed IFile segment is missing its checksum trailer');
  return createReadStream(segment.file.path, {
    start: segment.offset,
    end: segment.offset + segment.length - 5,
  });
}

function verifySegmentChecksum(segment: LocalShuffleSegment, actual: number): void {
  if (readSegmentChecksum(segment) !== actual) {
    throw new HadoopIOException(`IFile checksum mismatch while transforming ${segment.file.path}`);
  }
}

function readSegmentChecksum(segment: LocalShuffleSegment): number {
  if (segment.length < 4) throw new HadoopIOException('IFile segment is missing its checksum trailer');
  const descriptor = openSync(segment.file.path, 'r');
  try {
    const bytes = Buffer.allocUnsafe(4);
    let offset = 0;
    const position = segment.offset + segment.length - 4;
    while (offset < bytes.byteLength) {
      const count = readSync(descriptor, bytes, offset, bytes.byteLength - offset, position + offset);
      if (count <= 0) throw new HadoopIOException('Could not read the IFile checksum trailer');
      offset += count;
      segment.file.statistics.incrementBytesRead(count);
    }
    return bytes.readUInt32BE();
  } finally {
    closeSync(descriptor);
  }
}

function appendChecksum(path: string, checksumValue: number, statistics: FileSystemStatistics): void {
  const descriptor = openSync(path, 'a');
  const bytes = Buffer.allocUnsafe(4);
  bytes.writeUInt32BE(checksumValue);
  try {
    let offset = 0;
    while (offset < bytes.byteLength) {
      const count = writeSync(descriptor, bytes, offset, bytes.byteLength - offset, null);
      if (count <= 0) throw new HadoopIOException('Could not append the IFile checksum trailer');
      offset += count;
      statistics.incrementBytesWritten(count);
    }
  } finally {
    closeSync(descriptor);
  }
}

class ChecksumTransform extends Transform {
  readonly checksum = new CRC32();

  constructor(
    private readonly statistics?: FileSystemStatistics,
    private readonly direction?: 'read' | 'write',
  ) {
    super();
  }

  override _transform(chunk: Buffer | string, encoding: BufferEncoding, callback: TransformCallback): void {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, encoding);
    this.checksum.update(bytes);
    if (this.direction === 'read') this.statistics?.incrementBytesRead(bytes.byteLength);
    if (this.direction === 'write') this.statistics?.incrementBytesWritten(bytes.byteLength);
    callback(null, bytes);
  }
}
