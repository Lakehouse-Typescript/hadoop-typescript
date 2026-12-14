import { Configuration } from '../config/configuration.js';
import { BytesWritable, Text } from './bytes-writable.js';
import { IOException } from './errors.js';
import { MD5Hash } from './md5-hash.js';
import { NullWritable } from './null-writable.js';
import {
  BooleanWritable,
  ByteWritable,
  DoubleWritable,
  FloatWritable,
  IntWritable,
  LongWritable,
  ShortWritable,
  VIntWritable,
  VLongWritable,
} from './primitive-writables.js';
import {
  GLOBAL_WRITABLE_CLASS_REGISTRY,
  WritableClassRegistry,
} from './writable-class-registry.js';
import { WritableFactories } from './writable-factories.js';
import type { DataInput, DataOutput } from './data.js';
import type { Writable } from './writable.js';
import type { WritableClass } from './writable-factories.js';

export interface WritableMapOptions {
  readonly classRegistry?: WritableClassRegistry;
  readonly configuration?: Configuration;
}

export class ArrayWritable<T extends Writable = Writable> implements Writable {
  readonly #valueClass: WritableClass<T>;
  #values: T[];

  constructor(valueClass: WritableClass<T>, values: T[] = []) {
    if (valueClass === undefined || valueClass === null) throw new TypeError('valueClass is required');
    this.#valueClass = valueClass;
    this.#values = values;
  }

  getValueClass(): WritableClass<T> {
    return this.#valueClass;
  }

  get(): T[] {
    return this.#values;
  }

  set(values: T[]): void {
    this.#values = values;
  }

  toArray(): T[] {
    return this.#values.slice();
  }

  toStrings(): string[] {
    return this.#values.map((value) => value.toString());
  }

  readFields(input: DataInput): void {
    const length = readLength(input, 'ArrayWritable');
    const values = new Array<T>(length);
    for (let index = 0; index < length; index += 1) {
      const value = WritableFactories.newInstance(this.#valueClass);
      value.readFields(input);
      values[index] = value;
    }
    this.#values = values;
  }

  write(output: DataOutput): void {
    output.writeInt(this.#values.length);
    for (const value of this.#values) value.write(output);
  }

  toString(): string {
    return `ArrayWritable [valueClass=${this.#valueClass.name}, values=[${this.#values.join(', ')}]]`;
  }
}

export class TwoDArrayWritable<T extends Writable = Writable> implements Writable {
  readonly #valueClass: WritableClass<T>;
  #values: T[][];

  constructor(valueClass: WritableClass<T>, values: T[][] = []) {
    if (valueClass === undefined || valueClass === null) throw new TypeError('valueClass is required');
    this.#valueClass = valueClass;
    this.#values = values;
  }

  getValueClass(): WritableClass<T> {
    return this.#valueClass;
  }

  get(): T[][] {
    return this.#values;
  }

  set(values: T[][]): void {
    this.#values = values;
  }

  toArray(): T[][] {
    return this.#values.map((row) => row.slice());
  }

  readFields(input: DataInput): void {
    const rowCount = readLength(input, 'TwoDArrayWritable row count');
    const values = new Array<T[]>(rowCount);
    const rowLengths = new Array<number>(rowCount);
    for (let row = 0; row < rowCount; row += 1) {
      const length = readLength(input, `TwoDArrayWritable row ${row} length`);
      rowLengths[row] = length;
      values[row] = new Array<T>(length);
    }

    for (let row = 0; row < rowCount; row += 1) {
      const valuesInRow = values[row]!;
      for (let column = 0; column < rowLengths[row]!; column += 1) {
        const value = WritableFactories.newInstance(this.#valueClass);
        value.readFields(input);
        valuesInRow[column] = value;
      }
    }
    this.#values = values;
  }

  write(output: DataOutput): void {
    output.writeInt(this.#values.length);
    for (const row of this.#values) output.writeInt(row.length);
    for (const row of this.#values) {
      for (const value of row) value.write(output);
    }
  }
}

export abstract class AbstractMapWritable<K extends Writable = Writable>
implements Writable, Iterable<readonly [K, Writable]> {
  #configuration: Configuration | undefined;
  readonly #classRegistry: WritableClassRegistry;
  readonly #entries: Array<[K, Writable]> = [];
  readonly #dynamicClasses = new Map<number, WritableClass>();
  readonly #dynamicIds = new Map<Function, number>();
  #nextDynamicId = 1;

  protected constructor(options: WritableMapOptions = {}) {
    this.#configuration = options.configuration;
    this.#classRegistry = DEFAULT_WRITABLE_CLASS_REGISTRY.clone();
    for (const [name, valueClass] of options.classRegistry?.entries() ?? []) {
      this.#classRegistry.register(name, valueClass, options.classRegistry?.getClassId(valueClass));
    }
  }

  getConf(): Configuration | undefined {
    return this.#configuration;
  }

  setConf(configuration: Configuration): void {
    this.#configuration = configuration;
  }

  clear(): void {
    this.#entries.length = 0;
  }

  containsKey(key: K): boolean {
    return this.findEntry(key).found;
  }

  containsValue(value: Writable): boolean {
    return this.#entries.some(([, existing]) => writableEquals(value, existing));
  }

  entrySet(): readonly (readonly [K, Writable])[] {
    return this.#entries.map(([key, value]) => [key, value] as const);
  }

  get(key: K): Writable | undefined {
    const position = this.findEntry(key);
    return position.found ? this.#entries[position.index]?.[1] : undefined;
  }

  isEmpty(): boolean {
    return this.#entries.length === 0;
  }

  keySet(): readonly K[] {
    return this.#entries.map(([key]) => key);
  }

  put(key: K, value: Writable): Writable | undefined {
    this.addToClassTable(key.constructor as WritableClass);
    this.addToClassTable(value.constructor as WritableClass);
    const position = this.findEntry(key);
    if (position.found) {
      const prior = this.#entries[position.index]![1];
      this.#entries[position.index]![1] = value;
      return prior;
    }
    this.#entries.splice(position.index, 0, [key, value]);
    return undefined;
  }

  putAll(entries: Iterable<readonly [K, Writable]>): void {
    for (const [key, value] of entries) this.put(key, value);
  }

  remove(key: K): Writable | undefined {
    const position = this.findEntry(key);
    if (!position.found) return undefined;
    return this.#entries.splice(position.index, 1)[0]?.[1];
  }

  size(): number {
    return this.#entries.length;
  }

  values(): readonly Writable[] {
    return this.#entries.map(([, value]) => value);
  }

  write(output: DataOutput): void {
    this.writeClassTable(output);
    output.writeInt(this.#entries.length);
    for (const [key, value] of this.#entries) {
      output.writeByte(this.getClassId(key.constructor));
      key.write(output);
      output.writeByte(this.getClassId(value.constructor));
      value.write(output);
    }
  }

  readFields(input: DataInput): void {
    this.readClassTable(input);
    this.#entries.length = 0;
    const entryCount = readLength(input, 'MapWritable entry count');
    for (let index = 0; index < entryCount; index += 1) {
      const key = this.readWritable(input) as K;
      const value = this.readWritable(input);
      this.put(key, value);
    }
  }

  [Symbol.iterator](): Iterator<readonly [K, Writable]> {
    return this.entrySet()[Symbol.iterator]();
  }

  equals(other: unknown): boolean {
    if (!(other instanceof AbstractMapWritable) || other.constructor !== this.constructor) return false;
    if (this.size() !== other.size()) return false;
    for (const [key, value] of this.#entries) {
      const otherValue = other.get(key as Writable);
      if (otherValue === undefined || !writableEquals(value, otherValue)) return false;
    }
    return true;
  }

  hashCode(): number {
    let hash = 0;
    for (const [key, value] of this.#entries) hash = (hash + (writableHashCode(key) ^ writableHashCode(value))) | 0;
    return this instanceof SortedMapWritable ? hash : (hash + 1) | 0;
  }

  toString(): string {
    return `{${this.#entries.map(([key, value]) => `${key}=${value}`).join(', ')}}`;
  }

  protected get classRegistry(): WritableClassRegistry {
    return this.#classRegistry;
  }

  protected get rawEntries(): readonly (readonly [K, Writable])[] {
    return this.#entries;
  }

  protected get configuration(): Configuration | undefined {
    return this.#configuration;
  }

  protected findEntry(key: K): { readonly index: number; readonly found: boolean } {
    for (let index = 0; index < this.#entries.length; index += 1) {
      if (writableEquals(key, this.#entries[index]![0])) return { index, found: true };
    }
    return { index: this.#entries.length, found: false };
  }

  private addToClassTable(valueClass: WritableClass): number {
    const fixedId = this.#classRegistry.getClassId(valueClass);
    if (fixedId !== undefined) return fixedId;
    const existingId = this.#dynamicIds.get(valueClass);
    if (existingId !== undefined) return existingId;
    if (this.#nextDynamicId > 127) {
      throw new IOException('MapWritable cannot contain more than 127 custom Writable classes');
    }
    if (this.#classRegistry.getClassName(valueClass) === undefined) {
      throw new IOException(`Writable ${valueClass.name} has no Hadoop class name registration`);
    }
    const id = this.#nextDynamicId;
    this.#nextDynamicId += 1;
    this.#dynamicIds.set(valueClass, id);
    this.#dynamicClasses.set(id, valueClass);
    return id;
  }

  private getClassId(valueClass: Function): number {
    const fixedId = this.#classRegistry.getClassId(valueClass);
    if (fixedId !== undefined) return fixedId;
    const dynamicId = this.#dynamicIds.get(valueClass);
    if (dynamicId === undefined) throw new IOException(`Writable ${valueClass.name} has no class ID`);
    return dynamicId;
  }

  private writeClassTable(output: DataOutput): void {
    output.writeByte(this.#dynamicClasses.size);
    for (let id = 1; id < this.#nextDynamicId; id += 1) {
      const valueClass = this.#dynamicClasses.get(id);
      if (valueClass === undefined) throw new IOException(`Missing Writable class registered at ID ${id}`);
      const className = this.#classRegistry.getClassName(valueClass);
      if (className === undefined) throw new IOException(`Writable ${valueClass.name} has no Hadoop class name registration`);
      output.writeByte(id);
      output.writeUTF(className);
    }
  }

  private readClassTable(input: DataInput): void {
    const classCount = input.readByte();
    if (classCount < 0 || classCount > 127) {
      throw new IOException(`Invalid MapWritable class table size: ${classCount}`);
    }
    this.#dynamicClasses.clear();
    this.#dynamicIds.clear();
    this.#nextDynamicId = 1;
    for (let index = 0; index < classCount; index += 1) {
      const id = input.readByte();
      if (id !== index + 1) throw new IOException(`Invalid MapWritable class ID ${id}; expected ${index + 1}`);
      const className = input.readUTF();
      const valueClass = this.#classRegistry.getClass(className);
      if (valueClass === undefined) throw new IOException(`Unknown Writable class name: ${className}`);
      if (this.#classRegistry.getClassId(valueClass) !== undefined) {
        throw new IOException(`Writable ${className} uses a fixed MapWritable class ID`);
      }
      if (this.#dynamicIds.has(valueClass)) {
        throw new IOException(`Writable ${className} is listed more than once in the MapWritable class table`);
      }
      this.#dynamicClasses.set(id, valueClass);
      this.#dynamicIds.set(valueClass, id);
      this.#nextDynamicId = id + 1;
    }
  }

  private readWritable(input: DataInput): Writable {
    const id = input.readByte();
    const valueClass = id < 0 ? this.#classRegistry.getClassById(id) : this.#dynamicClasses.get(id);
    if (valueClass === undefined) throw new IOException(`Unknown MapWritable class ID: ${id}`);
    const writable = WritableFactories.newInstance(valueClass, this.#configuration);
    writable.readFields(input);
    return writable;
  }
}

export class MapWritable extends AbstractMapWritable<Writable> {
  constructor(options: WritableMapOptions = {}) {
    super(options);
  }
}

export class SortedMapWritable<K extends Writable = Writable> extends AbstractMapWritable<K> {
  constructor(options: WritableMapOptions = {}) {
    super(options);
  }

  comparator(): undefined {
    return undefined;
  }

  firstKey(): K {
    const first = this.rawEntries[0]?.[0];
    if (first === undefined) throw new RangeError('SortedMapWritable is empty');
    return first;
  }

  lastKey(): K {
    const entries = this.rawEntries;
    const last = entries.at(-1)?.[0];
    if (last === undefined) throw new RangeError('SortedMapWritable is empty');
    return last;
  }

  headMap(toKey: K): SortedMapWritable<K> {
    const result = this.newView();
    for (const [key, value] of this) {
      if (compareWritableKeys(key, toKey) < 0) result.put(key, value);
    }
    return result;
  }

  subMap(fromKey: K, toKey: K): SortedMapWritable<K> {
    if (compareWritableKeys(fromKey, toKey) > 0) throw new RangeError('fromKey must not be greater than toKey');
    const result = this.newView();
    for (const [key, value] of this) {
      if (compareWritableKeys(key, fromKey) >= 0 && compareWritableKeys(key, toKey) < 0) result.put(key, value);
    }
    return result;
  }

  tailMap(fromKey: K): SortedMapWritable<K> {
    const result = this.newView();
    for (const [key, value] of this) {
      if (compareWritableKeys(key, fromKey) >= 0) result.put(key, value);
    }
    return result;
  }

  protected override findEntry(key: K): { readonly index: number; readonly found: boolean } {
    const entries = this.rawEntries;
    for (let index = 0; index < entries.length; index += 1) {
      const currentKey = entries[index]![0];
      const comparison = compareWritableKeys(key, currentKey);
      if (comparison === 0) return { index, found: true };
      if (comparison < 0) return { index, found: false };
    }
    return { index: entries.length, found: false };
  }

  private newView(): SortedMapWritable<K> {
    return new SortedMapWritable<K>({
      classRegistry: this.classRegistry,
      ...(this.configuration === undefined ? {} : { configuration: this.configuration }),
    });
  }
}

export abstract class GenericWritable<T extends Writable = Writable> implements Writable {
  #type = -1;
  #instance: T | undefined;
  #configuration: Configuration | undefined;

  set(value: T): void {
    const typeIndex = this.getTypes().findIndex((valueClass) => value.constructor === valueClass);
    if (typeIndex < 0) throw new IOException(`Writable type ${value.constructor.name} is not registered in GenericWritable`);
    if (typeIndex > 254) throw new IOException('GenericWritable supports at most 255 types');
    this.#type = typeIndex;
    this.#instance = value;
  }

  get(): T | undefined {
    return this.#instance;
  }

  toString(): string {
    return `GW[${this.#instance === undefined ? '(null)' : `class=${this.#instance.constructor.name},value=${this.#instance}`}]`;
  }

  readFields(input: DataInput): void {
    const type = input.readByte();
    const typeIndex = type & 0xff;
    const valueClass = this.getTypes()[typeIndex];
    if (valueClass === undefined || typeIndex === 255) {
      throw new IOException(`Invalid GenericWritable type index: ${typeIndex}`);
    }
    const instance = WritableFactories.newInstance(valueClass, this.#configuration);
    instance.readFields(input);
    this.#type = typeIndex;
    this.#instance = instance;
  }

  write(output: DataOutput): void {
    if (this.#type < 0 || this.#instance === undefined) {
      throw new IOException(`GenericWritable has not been set: type=${this.#type}`);
    }
    output.writeByte(this.#type);
    this.#instance.write(output);
  }

  getConf(): Configuration | undefined {
    return this.#configuration;
  }

  setConf(configuration: Configuration): void {
    this.#configuration = configuration;
  }

  protected abstract getTypes(): readonly WritableClass<T>[];
}

export const DEFAULT_WRITABLE_CLASS_REGISTRY = GLOBAL_WRITABLE_CLASS_REGISTRY;

for (const registration of [
  { className: 'org.apache.hadoop.io.ArrayWritable', valueClass: ArrayWritable, classId: -127 },
  { className: 'org.apache.hadoop.io.BooleanWritable', valueClass: builtinClass(BooleanWritable), classId: -126 },
  { className: 'org.apache.hadoop.io.BytesWritable', valueClass: builtinClass(BytesWritable), classId: -125 },
  { className: 'org.apache.hadoop.io.ByteWritable', valueClass: builtinClass(ByteWritable) },
  { className: 'org.apache.hadoop.io.DoubleWritable', valueClass: builtinClass(DoubleWritable) },
  { className: 'org.apache.hadoop.io.FloatWritable', valueClass: builtinClass(FloatWritable), classId: -124 },
  { className: 'org.apache.hadoop.io.IntWritable', valueClass: builtinClass(IntWritable), classId: -123 },
  { className: 'org.apache.hadoop.io.LongWritable', valueClass: builtinClass(LongWritable), classId: -122 },
  { className: 'org.apache.hadoop.io.MapWritable', valueClass: MapWritable, classId: -121 },
  { className: 'org.apache.hadoop.io.MD5Hash', valueClass: builtinClass(MD5Hash), classId: -120 },
  { className: 'org.apache.hadoop.io.NullWritable', valueClass: builtinClass(NullWritable), classId: -119 },
  { className: 'org.apache.hadoop.io.SortedMapWritable', valueClass: SortedMapWritable, classId: -117 },
  { className: 'org.apache.hadoop.io.ShortWritable', valueClass: builtinClass(ShortWritable) },
  { className: 'org.apache.hadoop.io.Text', valueClass: builtinClass(Text), classId: -116 },
  { className: 'org.apache.hadoop.io.TwoDArrayWritable', valueClass: TwoDArrayWritable, classId: -115 },
  { className: 'org.apache.hadoop.io.VIntWritable', valueClass: builtinClass(VIntWritable), classId: -114 },
  { className: 'org.apache.hadoop.io.VLongWritable', valueClass: builtinClass(VLongWritable), classId: -113 },
]) {
  DEFAULT_WRITABLE_CLASS_REGISTRY.register(
    registration.className,
    registration.valueClass,
    registration.classId,
  );
}

function builtinClass<T extends Writable>(valueClass: Function & { readonly prototype: T }): WritableClass<T> {
  return valueClass;
}

function readLength(input: DataInput, description: string): number {
  const length = input.readInt();
  if (length < 0) throw new IOException(`Invalid ${description}: ${length}`);
  return length;
}

function writableEquals(left: Writable, right: Writable): boolean {
  if (left === right) return true;
  const equals = (left as Writable & { equals?: (other: unknown) => boolean }).equals;
  return typeof equals === 'function' && equals.call(left, right);
}

function writableHashCode(value: Writable): number {
  const hashCode = (value as Writable & { hashCode?: () => number }).hashCode;
  if (typeof hashCode === 'function') return hashCode.call(value);
  return identityHashCode(value);
}

const identityHashes = new WeakMap<object, number>();
let nextIdentityHash = 1;

function identityHashCode(value: object): number {
  let hash = identityHashes.get(value);
  if (hash === undefined) {
    hash = nextIdentityHash;
    nextIdentityHash = (nextIdentityHash + 1) | 0;
    identityHashes.set(value, hash);
  }
  return hash;
}

function compareWritableKeys(left: Writable, right: Writable): number {
  const compareTo = (left as Writable & { compareTo?: (other: unknown) => number }).compareTo;
  if (typeof compareTo !== 'function') throw new IOException(`SortedMapWritable key ${left.constructor.name} is not comparable`);
  const comparison = compareTo.call(left, right);
  if (!Number.isInteger(comparison)) {
    throw new IOException(`Writable ${left.constructor.name} returned an invalid comparison result`);
  }
  return comparison;
}
