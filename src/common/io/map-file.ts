import type { FileSystem } from '../fs/file-system.js';
import { Path } from '../fs/path.js';
import type { FSDataInputStream, VectoredReadOptions } from '../fs/streams.js';
import { IOException } from './errors.js';
import { LongWritable } from './primitive-writables.js';
import { SequenceFileCompressionType, SequenceFileReader, type SequenceFileReaderOptions } from './sequence-file.js';
import type { Writable, WritableComparable } from './writable.js';
import { DEFAULT_WRITABLE_CLASS_REGISTRY } from './writable-collections.js';
import { WritableComparator } from './writable-comparator.js';
import { WritableFactories, type WritableClass } from './writable-factories.js';
import { WritableUtils } from './writable-utils.js';

interface KeyComparator<K> {
  compare(left: K, right: K): number;
}

export interface MapFileReaderOptions<K extends WritableComparable<K>, V extends Writable> extends SequenceFileReaderOptions {
  readonly keyClass: WritableClass<K>;
  readonly valueClass: WritableClass<V>;
  readonly comparator?: KeyComparator<K>;
}

interface IndexEntry<K> {
  readonly key: K;
  readonly offset: bigint;
}

// Bound the data retained between lookups, while allowing a single larger index interval.
const batchBytes = 8 * 1024 * 1024;

/** Indexed lookups in a Hadoop MapFile directory. The filesystem belongs to the caller. */
export class MapFileReader<K extends WritableComparable<K>, V extends Writable> {
  #closed = false;

  private constructor(
    private readonly data: FSDataInputStream,
    private readonly header: Buffer,
    private readonly index: readonly IndexEntry<K>[],
    private readonly options: MapFileReaderOptions<K, V>,
    private readonly comparator: KeyComparator<K>,
  ) {}

  static async open<K extends WritableComparable<K>, V extends Writable>(
    fs: FileSystem, directory: Path, options: MapFileReaderOptions<K, V>,
  ): Promise<MapFileReader<K, V>> {
    const configuration = options.configuration ?? fs.getConf();
    const settings = { ...options, configuration };
    const comparator = options.comparator ?? WritableComparator.get(options.keyClass, configuration);
    const registry = options.classRegistry ?? DEFAULT_WRITABLE_CLASS_REGISTRY;
    const index: IndexEntry<K>[] = [];
    const source = await fs.open(new Path(directory, 'index'));
    try {
      const bytes = await readPrefix(source, source.getLength());
      const reader = new SequenceFileReader<K, LongWritable>(bytes, settings);
      try {
        if (registry.getClass(reader.getKeyClassName()) !== options.keyClass
          || registry.getClass(reader.getValueClassName()) !== LongWritable) {
          throw new IOException('MapFile index must use the data key class and LongWritable offsets');
        }
        let previousKey: K | undefined;
        for (let entry = reader.next(); entry !== null; entry = reader.next()) {
          const { key, value } = entry;
          if (previousKey !== undefined && comparator.compare(previousKey, key) > 0) {
            throw new IOException('MapFile index keys are out of order');
          }
          previousKey = key;
          const offset = value.get();
          const previous = index.at(-1);
          if (offset <= 0n || (previous !== undefined && offset < previous.offset)) {
            throw new IOException(`Invalid MapFile index offset: ${offset}`);
          }
          // Older block-compressed writers indexed multiple keys at the same block.
          if (previous?.offset !== offset) index.push({ key, offset });
        }
      } finally { reader.close(); }
    } finally { await source.close(); }

    const data = await fs.open(new Path(directory, 'data'));
    try {
      const last = index.at(-1);
      if (last !== undefined && last.offset >= data.getLength()) {
        throw new IOException(`MapFile index offset ${last.offset} is outside the data file`);
      }
      const header = await readPrefix(data, index[0]?.offset ?? data.getLength());
      const reader = new SequenceFileReader<K, V>(header, settings);
      try {
        if (registry.getClass(reader.getKeyClassName()) !== options.keyClass
          || registry.getClass(reader.getValueClassName()) !== options.valueClass) {
          throw new IOException('MapFile data classes do not match the requested key and value classes');
        }
        if (reader.getPosition() !== header.length) throw new IOException('MapFile index omits the first data record');
      } finally { reader.close(); }
      return new MapFileReader(data, header, index, settings, comparator);
    } catch (error) {
      await data.close();
      throw error;
    }
  }

  /** Returns null for a missing key. */
  async get(key: K): Promise<V | null> {
    return (await this.getMany([key]))[0] ?? null;
  }

  /** Read each selected index interval once, preserving input order and repeated keys. */
  async getMany(keys: readonly K[], options: VectoredReadOptions = {}): Promise<(V | null)[]> {
    if (this.#closed) throw new IOException('MapFile reader is closed');
    options.signal?.throwIfAborted();
    const result = new Array<V | null>(keys.length).fill(null);
    let requests = new Map<number, number[]>();
    for (let i = 0; i < keys.length; i++) {
      const key = keys[i]!;
      if (key?.constructor !== this.options.keyClass) throw new IOException('Wrong MapFile key class');
      const slot = this.findInterval(key);
      if (slot < 0) continue;
      const group = requests.get(slot);
      if (group === undefined) requests.set(slot, [i]);
      else group.push(i);
    }

    if (requests.size === 0) return result;
    const reader = new SequenceFileReader<K, V>(this.header, this.options);
    try {
      while (requests.size > 0) {
        const extra = new Map<number, number[]>();
        const slots = [...requests.keys()].sort((a, b) => a - b);
        for await (const { slot, segment } of this.readIntervals(slots, options)) {
          options.signal?.throwIfAborted();
          reader.resetRecords(segment);
          const pending = this.lookup(reader, slot, requests.get(slot)!, keys, result);
          if (pending.length === 0 || slot + 1 === this.index.length) continue;
          // A block can start before its indexed key. Reuse the next scheduled read when possible.
          const following = requests.get(slot + 1);
          if (following === undefined) extra.set(slot + 1, pending);
          else requests.set(slot + 1, pending.concat(following));
        }
        requests = extra;
      }
    } finally { reader.close(); }
    return result;
  }

  private async *readIntervals(slots: number[], options: VectoredReadOptions) {
    for (let first = 0; first < slots.length;) {
      let bytes = 0;
      const ranges = [];
      for (let i = first; i < slots.length; i++) {
        const slot = slots[i]!;
        const offset = this.index[slot]!.offset;
        const end = this.index[slot + 1]?.offset ?? this.data.getLength();
        const length = Number(end - offset);
        if (i > first && bytes + length > batchBytes) break;
        ranges.push({ offset, length });
        bytes += length;
      }
      const segments = await this.data.readVectored(ranges, options);
      for (const segment of segments) yield { slot: slots[first++]!, segment };
    }
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    await this.data.close();
  }

  private findInterval(key: K): number {
    let low = 0, high = this.index.length;
    while (low < high) {
      const middle = Math.floor((low + high) / 2);
      const order = this.comparator.compare(this.index[middle]!.key, key);
      if (order === 0) return middle;
      if (order < 0) low = middle + 1;
      else high = middle;
    }
    return low - 1;
  }

  private lookup(
    reader: SequenceFileReader<K, V>, slot: number, indices: number[], keys: readonly K[], result: (V | null)[],
  ): number[] {
    indices.sort((a, b) => this.comparator.compare(keys[a]!, keys[b]!));
    const blockCompressed = reader.getCompressionType() === SequenceFileCompressionType.BLOCK;
    const indexed = this.index[slot]!;
    let foundIndexKey = false;
    let next = 0;
    for (let entry = reader.next(); entry !== null; entry = reader.next()) {
      if (!foundIndexKey) {
        const order = this.comparator.compare(entry.key, indexed.key);
        if (order === 0) foundIndexKey = true;
        else if (order > 0 || !blockCompressed || slot === 0) break;
      }
      let used = false;
      while (next < indices.length) {
        const i = indices[next]!;
        const order = this.comparator.compare(keys[i]!, entry.key);
        if (order > 0) break;
        next++;
        if (order < 0) continue;
        // Writable values are mutable, so duplicate requests receive their own instances.
        result[i] = used ? WritableUtils.fromByteArray(WritableUtils.toByteArray(entry.value),
          WritableFactories.newInstance(this.options.valueClass, this.options.configuration, this.options.writableFactories))
          : entry.value;
        used = true;
      }
      if (foundIndexKey && next === indices.length) return [];
    }
    if (!foundIndexKey) throw new IOException(`MapFile index key does not match data at offset ${indexed.offset}`);
    return blockCompressed ? indices.slice(next) : [];
  }
}

async function readPrefix(input: FSDataInputStream, length: bigint): Promise<Buffer> {
  if (length > 0x7fff_ffffn) throw new IOException(`MapFile index or header exceeds the buffer limit: ${length}`);
  const bytes = Buffer.allocUnsafe(Number(length));
  await input.readFullyAt(bytes, 0n);
  return bytes;
}
