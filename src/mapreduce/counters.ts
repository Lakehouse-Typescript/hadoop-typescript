import { HadoopIOException, IllegalArgumentException } from '../common/fs/errors.js';
import { Text } from '../common/io/bytes-writable.js';
import type { DataInput, DataOutput } from '../common/io/data.js';
import type { Writable } from '../common/io/writable.js';
import { WritableUtils } from '../common/io/writable-utils.js';
import type { Configuration } from '../common/config/configuration.js';

export const TASK_COUNTER_GROUP = 'org.apache.hadoop.mapreduce.TaskCounter';
export const JOB_COUNTER_GROUP = 'org.apache.hadoop.mapreduce.JobCounter';
export const FILE_SYSTEM_COUNTER_GROUP = 'org.apache.hadoop.mapreduce.FileSystemCounter';

export enum TaskCounter {
  MAP_INPUT_RECORDS = 'MAP_INPUT_RECORDS',
  MAP_OUTPUT_RECORDS = 'MAP_OUTPUT_RECORDS',
  MAP_SKIPPED_RECORDS = 'MAP_SKIPPED_RECORDS',
  MAP_OUTPUT_BYTES = 'MAP_OUTPUT_BYTES',
  MAP_OUTPUT_MATERIALIZED_BYTES = 'MAP_OUTPUT_MATERIALIZED_BYTES',
  SPLIT_RAW_BYTES = 'SPLIT_RAW_BYTES',
  COMBINE_INPUT_RECORDS = 'COMBINE_INPUT_RECORDS',
  COMBINE_OUTPUT_RECORDS = 'COMBINE_OUTPUT_RECORDS',
  REDUCE_INPUT_GROUPS = 'REDUCE_INPUT_GROUPS',
  REDUCE_SHUFFLE_BYTES = 'REDUCE_SHUFFLE_BYTES',
  REDUCE_INPUT_RECORDS = 'REDUCE_INPUT_RECORDS',
  REDUCE_OUTPUT_RECORDS = 'REDUCE_OUTPUT_RECORDS',
  REDUCE_SKIPPED_GROUPS = 'REDUCE_SKIPPED_GROUPS',
  REDUCE_SKIPPED_RECORDS = 'REDUCE_SKIPPED_RECORDS',
  SPILLED_RECORDS = 'SPILLED_RECORDS',
  SHUFFLED_MAPS = 'SHUFFLED_MAPS',
  FAILED_SHUFFLE = 'FAILED_SHUFFLE',
  MERGED_MAP_OUTPUTS = 'MERGED_MAP_OUTPUTS',
  GC_TIME_MILLIS = 'GC_TIME_MILLIS',
  CPU_MILLISECONDS = 'CPU_MILLISECONDS',
  PHYSICAL_MEMORY_BYTES = 'PHYSICAL_MEMORY_BYTES',
  VIRTUAL_MEMORY_BYTES = 'VIRTUAL_MEMORY_BYTES',
  COMMITTED_HEAP_BYTES = 'COMMITTED_HEAP_BYTES',
  MAP_PHYSICAL_MEMORY_BYTES_MAX = 'MAP_PHYSICAL_MEMORY_BYTES_MAX',
  MAP_VIRTUAL_MEMORY_BYTES_MAX = 'MAP_VIRTUAL_MEMORY_BYTES_MAX',
  REDUCE_PHYSICAL_MEMORY_BYTES_MAX = 'REDUCE_PHYSICAL_MEMORY_BYTES_MAX',
  REDUCE_VIRTUAL_MEMORY_BYTES_MAX = 'REDUCE_VIRTUAL_MEMORY_BYTES_MAX',
}

export enum JobCounter {
  NUM_FAILED_MAPS = 'NUM_FAILED_MAPS',
  NUM_FAILED_REDUCES = 'NUM_FAILED_REDUCES',
  NUM_KILLED_MAPS = 'NUM_KILLED_MAPS',
  NUM_KILLED_REDUCES = 'NUM_KILLED_REDUCES',
  TOTAL_LAUNCHED_MAPS = 'TOTAL_LAUNCHED_MAPS',
  TOTAL_LAUNCHED_REDUCES = 'TOTAL_LAUNCHED_REDUCES',
  OTHER_LOCAL_MAPS = 'OTHER_LOCAL_MAPS',
  DATA_LOCAL_MAPS = 'DATA_LOCAL_MAPS',
  RACK_LOCAL_MAPS = 'RACK_LOCAL_MAPS',
  SLOTS_MILLIS_MAPS = 'SLOTS_MILLIS_MAPS',
  SLOTS_MILLIS_REDUCES = 'SLOTS_MILLIS_REDUCES',
  FALLOW_SLOTS_MILLIS_MAPS = 'FALLOW_SLOTS_MILLIS_MAPS',
  FALLOW_SLOTS_MILLIS_REDUCES = 'FALLOW_SLOTS_MILLIS_REDUCES',
  TOTAL_LAUNCHED_UBERTASKS = 'TOTAL_LAUNCHED_UBERTASKS',
  NUM_UBER_SUBMAPS = 'NUM_UBER_SUBMAPS',
  NUM_UBER_SUBREDUCES = 'NUM_UBER_SUBREDUCES',
  NUM_FAILED_UBERTASKS = 'NUM_FAILED_UBERTASKS',
  TASKS_REQ_PREEMPT = 'TASKS_REQ_PREEMPT',
  CHECKPOINTS = 'CHECKPOINTS',
  CHECKPOINT_BYTES = 'CHECKPOINT_BYTES',
  CHECKPOINT_TIME = 'CHECKPOINT_TIME',
  MILLIS_MAPS = 'MILLIS_MAPS',
  MILLIS_REDUCES = 'MILLIS_REDUCES',
  VCORES_MILLIS_MAPS = 'VCORES_MILLIS_MAPS',
  VCORES_MILLIS_REDUCES = 'VCORES_MILLIS_REDUCES',
  MB_MILLIS_MAPS = 'MB_MILLIS_MAPS',
  MB_MILLIS_REDUCES = 'MB_MILLIS_REDUCES',
}

export enum FileSystemCounter {
  BYTES_READ = 'BYTES_READ',
  BYTES_WRITTEN = 'BYTES_WRITTEN',
  READ_OPS = 'READ_OPS',
  LARGE_READ_OPS = 'LARGE_READ_OPS',
  WRITE_OPS = 'WRITE_OPS',
  BYTES_READ_EC = 'BYTES_READ_EC',
}

const taskCounterNames = Object.values(TaskCounter);
const jobCounterNames = Object.values(JobCounter);
const fileSystemCounterNames: readonly string[] = Object.values(FileSystemCounter);
const maximumLong = (1n << 63n) - 1n;
const minimumLong = -(1n << 63n);

/** Carries the enum group and member name erased by JavaScript at runtime. */
export class CounterKey {
  constructor(
    readonly groupName: string,
    readonly counterName: string,
    readonly displayName = counterName,
  ) {}
}

/** A named MapReduce counter with a signed 64-bit value. */
export class Counter implements Writable {
  #name: string;
  #displayName: string;
  #value = 0n;

  constructor(
    name = '',
    displayName = name,
    value: number | bigint = 0n,
    private readonly aggregateAsMaximum = false,
  ) {
    this.#name = name;
    this.#displayName = displayName;
    this.setValue(value);
  }

  getName(): string {
    return this.#name;
  }

  getDisplayName(): string {
    return this.#displayName;
  }

  setDisplayName(displayName: string): void {
    this.#displayName = displayName;
  }

  getValue(): bigint {
    return this.#value;
  }

  setValue(value: number | bigint): void {
    this.#value = BigInt.asIntN(64, toLong(value));
  }

  increment(value: number | bigint = 1n): void {
    const increment = toLong(value);
    this.#value = this.aggregateAsMaximum
      ? (increment > this.#value ? increment : this.#value)
      : BigInt.asIntN(64, this.#value + increment);
  }

  getUnderlyingCounter(): Counter {
    return this;
  }

  write(output: DataOutput): void {
    Text.writeString(output, this.#name);
    const hasDistinctDisplayName = this.#name !== this.#displayName;
    output.writeBoolean(hasDistinctDisplayName);
    if (hasDistinctDisplayName) Text.writeString(output, this.#displayName);
    WritableUtils.writeVLong(output, this.#value);
  }

  readFields(input: DataInput): void {
    this.#name = Text.readString(input);
    this.#displayName = input.readBoolean()
      ? Text.readString(input)
      : this.#name;
    this.#value = WritableUtils.readVLong(input);
  }
}

/** A sorted group of counters. */
export class CounterGroup implements Writable, Iterable<Counter> {
  readonly #counters = new Map<string, Counter>();
  readonly #counterOrdinals: ReadonlyMap<string, number> | undefined;
  readonly #fileSystem: boolean;
  readonly #fileSystemSchemes = new Set<string>();
  #displayName: string;

  constructor(
    readonly name: string,
    displayName: string,
    private readonly limits: CounterLimits,
    frameworkNames?: readonly string[],
    fileSystem = false,
  ) {
    this.#displayName = fileSystem ? 'File System Counters' : displayName;
    this.#fileSystem = fileSystem;
    this.#counterOrdinals = frameworkNames === undefined
      ? undefined
      : new Map(frameworkNames.map((counterName, index) => [counterName, index]));
  }

  getName(): string {
    return this.name;
  }

  getDisplayName(): string {
    return this.#displayName;
  }

  setDisplayName(displayName: string): void {
    this.#displayName = displayName;
  }

  size(): number {
    return this.#counters.size;
  }

  isFrameworkGroup(): boolean {
    return this.#counterOrdinals !== undefined || this.#fileSystem;
  }

  isFileSystemGroup(): boolean {
    return this.#fileSystem;
  }

  getCounter(counterName: string, displayName = counterName): Counter {
    let filteredName: string;
    let resolvedDisplayName = displayName;
    if (this.#fileSystem) {
      const parsed = parseFileSystemCounterName(counterName);
      this.#registerFileSystemScheme(parsed.scheme);
      filteredName = parsed.name;
      if (displayName === counterName) resolvedDisplayName = `${parsed.scheme}: ${parsed.counterName}`;
    } else {
      filteredName = this.#counterOrdinals === undefined
        ? this.limits.filterCounterName(counterName)
        : counterName;
    }
    const existing = this.#counters.get(filteredName);
    if (existing !== undefined) return existing;
    if (this.#counterOrdinals !== undefined && !this.#counterOrdinals.has(filteredName)) {
      throw new IllegalArgumentException(`Unknown counter ${filteredName} in group ${this.name}`);
    }
    if (this.#counterOrdinals === undefined && !this.#fileSystem) this.limits.addCounter();
    const counter = new Counter(
      filteredName,
      resolvedDisplayName,
      0n,
      this.#counterOrdinals !== undefined && filteredName.endsWith('_MAX'),
    );
    this.#counters.set(filteredName, counter);
    return counter;
  }

  findCounter(counterName: string): Counter | undefined {
    let filteredName: string;
    try {
      filteredName = this.#fileSystem
        ? parseFileSystemCounterName(counterName).name
        : this.#counterOrdinals === undefined
          ? this.limits.filterCounterName(counterName)
          : counterName;
    } catch {
      return undefined;
    }
    const existing = this.#counters.get(filteredName);
    if (existing !== undefined) return existing;
    if (this.#fileSystem) {
      const parsed = parseFileSystemCounterName(filteredName);
      if (!fileSystemCounterNames.includes(parsed.counterName)) return undefined;
      return this.getCounter(filteredName);
    }
    return this.#counterOrdinals?.has(filteredName)
      ? this.getCounter(filteredName)
      : this.#counterOrdinals === undefined
        ? this.getCounter(filteredName)
        : undefined;
  }

  addCounter(counterName: string, displayName = counterName, value: number | bigint = 0n): Counter {
    const counter = this.getCounter(counterName, displayName);
    counter.setValue(value);
    return counter;
  }

  incrAllCounters(other: CounterGroup): void {
    for (const right of other) {
      this.getCounter(right.getName(), right.getDisplayName()).increment(right.getValue());
    }
  }

  *[Symbol.iterator](): Iterator<Counter> {
    const names = this.#fileSystem
      ? [...this.#counters.keys()].sort((left, right) => {
        const leftName = parseFileSystemCounterName(left);
        const rightName = parseFileSystemCounterName(right);
        return compareStrings(leftName.scheme, rightName.scheme)
          || fileSystemCounterNames.indexOf(leftName.counterName) - fileSystemCounterNames.indexOf(rightName.counterName);
      })
      : [...this.#counters.keys()].sort();
    for (const name of names) yield this.#counters.get(name)!;
  }

  write(output: DataOutput): void {
    if (this.#counterOrdinals !== undefined) {
      const counters = [...this.#counterOrdinals.entries()]
        .map(([name, ordinal]) => ({ name, ordinal, counter: this.#counters.get(name) }))
        .filter((entry): entry is { name: string; ordinal: number; counter: Counter } => entry.counter !== undefined);
      WritableUtils.writeVInt(output, counters.length);
      for (const { ordinal, counter } of counters) {
        WritableUtils.writeVInt(output, ordinal);
        WritableUtils.writeVLong(output, counter.getValue());
      }
      return;
    }
    if (this.#fileSystem) {
      const schemes = new Map<string, Counter[]>();
      for (const counter of this) {
        const parsed = parseFileSystemCounterName(counter.getName());
        const counters = schemes.get(parsed.scheme) ?? [];
        counters.push(counter);
        schemes.set(parsed.scheme, counters);
      }
      WritableUtils.writeVInt(output, schemes.size);
      for (const [scheme, counters] of schemes) {
        writeSchemeName(output, scheme);
        WritableUtils.writeVInt(output, counters.length);
        for (const counter of counters) {
          const parsed = parseFileSystemCounterName(counter.getName());
          WritableUtils.writeVInt(output, fileSystemCounterNames.indexOf(parsed.counterName));
          WritableUtils.writeVLong(output, counter.getValue());
        }
      }
      return;
    }
    Text.writeString(output, this.#displayName);
    WritableUtils.writeVInt(output, this.#counters.size);
    for (const counter of this) counter.write(output);
  }

  readFields(input: DataInput): void {
    this.#counters.clear();
    this.#fileSystemSchemes.clear();
    if (this.#counterOrdinals !== undefined) {
      const count = WritableUtils.readVInt(input);
      if (count < 0 || count > this.#counterOrdinals.size) {
        throw new HadoopIOException(`Invalid number of counters in group ${this.name}: ${count}`);
      }
      const names = [...this.#counterOrdinals.keys()];
      for (let index = 0; index < count; index += 1) {
        const ordinal = WritableUtils.readVInt(input);
        const name = names[ordinal];
        if (name === undefined) throw new HadoopIOException(`Invalid counter ordinal in group ${this.name}: ${ordinal}`);
        this.getCounter(name).setValue(WritableUtils.readVLong(input));
      }
      return;
    }

    if (this.#fileSystem) {
      const schemeCount = WritableUtils.readVInt(input);
      if (schemeCount < 0 || schemeCount > 100) {
        throw new HadoopIOException(`Invalid number of filesystem counter schemes: ${schemeCount}`);
      }
      for (let schemeIndex = 0; schemeIndex < schemeCount; schemeIndex += 1) {
        const scheme = readSchemeName(input);
        const counterCount = WritableUtils.readVInt(input);
        if (counterCount < 0 || counterCount > fileSystemCounterNames.length) {
          throw new HadoopIOException(`Invalid number of filesystem counters for ${scheme}: ${counterCount}`);
        }
        for (let counterIndex = 0; counterIndex < counterCount; counterIndex += 1) {
          const ordinal = WritableUtils.readVInt(input);
          const counterName = fileSystemCounterNames[ordinal];
          if (counterName === undefined) {
            throw new HadoopIOException(`Invalid filesystem counter ordinal: ${ordinal}`);
          }
          this.getCounter(`${scheme}_${counterName}`).setValue(WritableUtils.readVLong(input));
        }
      }
      return;
    }

    this.#displayName = Text.readString(input);
    const count = WritableUtils.readVInt(input);
    if (count < 0) throw new HadoopIOException(`Invalid number of counters in group ${this.name}: ${count}`);
    for (let index = 0; index < count; index += 1) {
      const counter = new Counter();
      counter.readFields(input);
      this.limits.addCounter();
      this.#counters.set(counter.getName(), counter);
    }
  }

  #registerFileSystemScheme(scheme: string): void {
    if (this.#fileSystemSchemes.has(scheme)) return;
    if (this.#fileSystemSchemes.size >= 100) {
      throw new IllegalArgumentException(`Too many filesystem counter schemes: ${this.#fileSystemSchemes.size + 1}`);
    }
    this.#fileSystemSchemes.add(scheme);
  }
}

/** Counters collected by one task attempt or aggregated for a job. */
export class Counters implements Writable, Iterable<CounterGroup> {
  readonly #groups = new Map<string, CounterGroup>();
  #limits: CounterLimits;

  constructor(private readonly configuration?: Configuration) {
    this.#limits = new CounterLimits(configuration);
  }

  getGroup(groupName: string): CounterGroup {
    const frameworkNames = getFrameworkCounterNames(groupName);
    const fileSystemGroup = groupName === FILE_SYSTEM_COUNTER_GROUP;
    const storedName = frameworkNames === undefined && !fileSystemGroup
      ? this.#limits.filterGroupName(groupName)
      : groupName;
    const existing = this.#groups.get(storedName);
    if (existing !== undefined) return existing;
    if (frameworkNames === undefined && !fileSystemGroup) {
      this.#limits.checkGroupCount([...this.#groups.values()].filter((group) => !group.isFrameworkGroup()).length + 1);
    }
    const group = new CounterGroup(storedName, storedName, this.#limits, frameworkNames, fileSystemGroup);
    this.#groups.set(storedName, group);
    return group;
  }

  getCounter(key: CounterKey): Counter;
  getCounter(groupName: string, counterName: string): Counter;
  getCounter(keyOrGroup: CounterKey | string, counterName?: string): Counter {
    if (keyOrGroup instanceof CounterKey) {
      return this.getGroup(keyOrGroup.groupName).getCounter(keyOrGroup.counterName, keyOrGroup.displayName);
    }
    if (counterName === undefined) throw new IllegalArgumentException('A counter name is required');
    return this.getGroup(keyOrGroup).getCounter(counterName);
  }

  getFileSystemCounter(scheme: string, counter: FileSystemCounter): Counter {
    return this.getGroup(FILE_SYSTEM_COUNTER_GROUP).getCounter(`${scheme}_${counter}`);
  }

  findCounter(key: CounterKey): Counter;
  findCounter(groupName: string, counterName: string): Counter;
  findCounter(keyOrGroup: CounterKey | string, counterName?: string): Counter {
    if (keyOrGroup instanceof CounterKey) {
      return this.getGroup(keyOrGroup.groupName).getCounter(keyOrGroup.counterName, keyOrGroup.displayName);
    }
    if (counterName === undefined) throw new IllegalArgumentException('A counter name is required');
    return this.getGroup(keyOrGroup).getCounter(counterName);
  }

  getGroupNames(): string[] {
    return [...this.#groups.keys()].sort();
  }

  countCounters(): number {
    return [...this.#groups.values()].reduce((count, group) => count + group.size(), 0);
  }

  incrAllCounters(other: Counters): void {
    for (const right of other) this.getGroup(right.getName()).incrAllCounters(right);
  }

  clear(): void {
    this.#groups.clear();
    this.#limits = new CounterLimits(this.configuration);
  }

  copy(): Counters {
    const copy = new Counters(this.configuration);
    copy.incrAllCounters(this);
    return copy;
  }

  *[Symbol.iterator](): Iterator<CounterGroup> {
    const groups = [...this.#groups.values()];
    groups.sort((left, right) => {
      if (left.isFrameworkGroup() !== right.isFrameworkGroup()) return left.isFrameworkGroup() ? -1 : 1;
      return compareStrings(left.getName(), right.getName());
    });
    yield* groups;
  }

  write(output: DataOutput): void {
    const groups = [...this];
    const frameworkGroups = groups.filter((group) => group.isFrameworkGroup());
    const genericGroups = groups.filter((group) => !group.isFrameworkGroup());
    WritableUtils.writeVInt(output, 1);
    WritableUtils.writeVInt(output, frameworkGroups.length);
    for (const group of frameworkGroups) {
      if (group.isFileSystemGroup()) {
        WritableUtils.writeVInt(output, 1);
      } else {
        WritableUtils.writeVInt(output, 0);
        WritableUtils.writeVInt(output, group.getName() === TASK_COUNTER_GROUP ? 0 : 1);
      }
      group.write(output);
    }
    WritableUtils.writeVInt(output, genericGroups.length);
    for (const group of genericGroups) {
      Text.writeString(output, group.getName());
      group.write(output);
    }
  }

  readFields(input: DataInput): void {
    const version = WritableUtils.readVInt(input);
    if (version !== 1) throw new HadoopIOException(`Counters version mismatch: ${version}`);
    this.clear();
    const frameworkGroupCount = WritableUtils.readVInt(input);
    if (frameworkGroupCount < 0 || frameworkGroupCount > 3) {
      throw new HadoopIOException(`Invalid number of framework counter groups: ${frameworkGroupCount}`);
    }
    for (let index = 0; index < frameworkGroupCount; index += 1) {
      const type = WritableUtils.readVInt(input);
      const groupName = type === 1
        ? FILE_SYSTEM_COUNTER_GROUP
        : type === 0
          ? (() => {
            const groupId = WritableUtils.readVInt(input);
            const frameworkName = groupId === 0 ? TASK_COUNTER_GROUP : groupId === 1 ? JOB_COUNTER_GROUP : undefined;
            if (frameworkName === undefined) {
              throw new HadoopIOException(`Unknown framework counter group ID: ${groupId}`);
            }
            return frameworkName;
          })()
          : undefined;
      if (groupName === undefined) throw new HadoopIOException(`Unsupported framework counter group type: ${type}`);
      this.getGroup(groupName).readFields(input);
    }
    const genericGroupCount = WritableUtils.readVInt(input);
    if (genericGroupCount < 0) throw new HadoopIOException(`Invalid number of counter groups: ${genericGroupCount}`);
    for (let index = 0; index < genericGroupCount; index += 1) {
      const groupName = Text.readString(input);
      const storedName = this.#limits.filterGroupName(groupName);
      this.#limits.checkGroupCount([...this.#groups.values()].filter((group) => !group.isFrameworkGroup()).length + 1);
      const group = new CounterGroup(storedName, storedName, this.#limits);
      group.readFields(input);
      this.#groups.set(storedName, group);
    }
  }
}

function getFrameworkCounterNames(groupName: string): readonly string[] | undefined {
  if (groupName === TASK_COUNTER_GROUP) return taskCounterNames;
  if (groupName === JOB_COUNTER_GROUP) return jobCounterNames;
  return undefined;
}

/** Hadoop writes scheme names after a four-byte length, unlike the other strings in this format. */
function writeSchemeName(output: DataOutput, scheme: string): void {
  const bytes = Buffer.from(scheme, 'utf8');
  output.writeInt(bytes.byteLength);
  output.write(bytes);
}

function readSchemeName(input: DataInput): string {
  const first = input.readByte();
  if (first < 0) throw new HadoopIOException(`Invalid filesystem counter scheme length: ${first}`);
  // Earlier versions wrote a one-byte length here, which is never zero.
  const length = first !== 0 ? first : (input.readUnsignedByte() << 16) | input.readUnsignedShort();
  const bytes = Buffer.alloc(length);
  input.readFully(bytes);
  return bytes.toString('utf8');
}

function compareStrings(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function parseFileSystemCounterName(counterName: string): {
  scheme: string;
  counterName: string;
  name: string;
} {
  const separator = counterName.indexOf('_');
  if (separator <= 0) throw new IllegalArgumentException(`Invalid filesystem counter name: ${counterName}`);
  const scheme = counterName.slice(0, separator).toUpperCase();
  const counter = counterName.slice(separator + 1);
  if (!fileSystemCounterNames.includes(counter)) {
    throw new IllegalArgumentException(`Unknown filesystem counter: ${counterName}`);
  }
  return { scheme, counterName: counter, name: `${scheme}_${counter}` };
}

function toLong(value: number | bigint): bigint {
  if (typeof value === 'bigint') {
    if (value < minimumLong || value > maximumLong) {
      throw new RangeError(`Counter value is outside the signed 64-bit range: ${value}`);
    }
    return value;
  }
  if (!Number.isSafeInteger(value)) throw new RangeError(`Counter value must be a safe integer: ${value}`);
  return BigInt(value);
}

class CounterLimits {
  #totalCounters = 0;

  constructor(private readonly configuration?: Configuration) {}

  filterGroupName(name: string): string {
    return filterName(name, this.configuration?.getInt('mapreduce.job.counters.group.name.max', 128) ?? 128);
  }

  filterCounterName(name: string): string {
    return filterName(name, this.configuration?.getInt('mapreduce.job.counters.counter.name.max', 64) ?? 64);
  }

  addCounter(): void {
    this.#totalCounters += 1;
    const maximum = this.configuration?.getInt('mapreduce.job.counters.max', 120) ?? 120;
    if (this.#totalCounters > maximum) {
      throw new HadoopIOException(`Too many counters: ${this.#totalCounters} max=${maximum}`);
    }
  }

  checkGroupCount(count: number): void {
    const maximum = this.configuration?.getInt('mapreduce.job.counters.groups.max', 50) ?? 50;
    if (count > maximum) throw new HadoopIOException(`Too many counter groups: ${count} max=${maximum}`);
  }
}

function filterName(name: string, maximumLength: number): string {
  if (name.length <= maximumLength) return name;
  return name.slice(0, Math.max(0, maximumLength - 1));
}
