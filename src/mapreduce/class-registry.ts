import { IOException } from '../common/io/errors.js';
import { IllegalArgumentException } from '../common/fs/errors.js';
import { DEFAULT_WRITABLE_CLASS_REGISTRY } from '../common/io/writable-collections.js';
import type { RawComparator } from '../common/io/writable-comparator.js';
import {
  KeyValueTextInputFormat,
  KEY_VALUE_TEXT_INPUT_FORMAT_CLASS_NAME,
} from './input/key-value-text-input-format.js';
import { TextInputFormat, TEXT_INPUT_FORMAT_CLASS_NAME } from './input/text-input-format.js';
import { FileSplit, FILE_SPLIT_CLASS_NAME } from './input/file-split.js';
import {
  HASH_PARTITIONER_CLASS_NAME,
  HashPartitioner,
  INPUT_FORMAT_CLASS_NAME,
  InputFormat,
  MAPPER_CLASS_NAME,
  Mapper,
  OUTPUT_FORMAT_CLASS_NAME,
  OutputFormat,
  PARTITIONER_CLASS_NAME,
  Partitioner,
  REDUCER_CLASS_NAME,
  Reducer,
  TEXT_OUTPUT_FORMAT_CLASS_NAME,
} from './classes.js';
import { TextOutputFormat } from './output/text-output-format.js';

export type MapReduceClass<T = unknown> = Function & { readonly prototype: T };

export type MapReduceClassRole =
  | 'inputFormat'
  | 'mapper'
  | 'reducer'
  | 'outputFormat'
  | 'partitioner'
  | 'comparator'
  | 'writable';

export type MapReduceComparator<T = unknown> = RawComparator<T>;

export class ClassNotFoundException extends Error {
  constructor(className: string, role: MapReduceClassRole) {
    super(`Class ${className} is not registered as a MapReduce ${role} class`);
    this.name = new.target.name;
  }
}

export class MapReduceClassRegistry {
  readonly #classesByName = new Map<string, { readonly role: MapReduceClassRole; readonly valueClass: MapReduceClass }>();
  readonly #namesByClass = new Map<Function, { readonly role: MapReduceClassRole; readonly className: string }>();

  constructor(includeDefaults = true) {
    if (!includeDefaults) return;
    this.register(TEXT_INPUT_FORMAT_CLASS_NAME, 'inputFormat', TextInputFormat);
    this.register(KEY_VALUE_TEXT_INPUT_FORMAT_CLASS_NAME, 'inputFormat', KeyValueTextInputFormat);
    this.register(INPUT_FORMAT_CLASS_NAME, 'inputFormat', InputFormat);
    this.register(MAPPER_CLASS_NAME, 'mapper', Mapper);
    this.register(REDUCER_CLASS_NAME, 'reducer', Reducer);
    this.register(OUTPUT_FORMAT_CLASS_NAME, 'outputFormat', OutputFormat);
    this.register(TEXT_OUTPUT_FORMAT_CLASS_NAME, 'outputFormat', TextOutputFormat);
    this.register(PARTITIONER_CLASS_NAME, 'partitioner', Partitioner);
    this.register(HASH_PARTITIONER_CLASS_NAME, 'partitioner', HashPartitioner);
    this.register(FILE_SPLIT_CLASS_NAME, 'writable', FileSplit);
    for (const [className, valueClass] of DEFAULT_WRITABLE_CLASS_REGISTRY.entries()) {
      this.register(className, 'writable', valueClass);
    }
  }

  register<T>(className: string, role: MapReduceClassRole, valueClass: MapReduceClass<T>): this {
    const name = className.trim();
    if (name.length === 0) throw new RangeError('MapReduce class name must not be empty');
    if (!isClassForRole(valueClass, role)) {
      throw new IllegalArgumentException(`Class ${valueClass.name} does not implement the MapReduce ${role} contract`);
    }
    const existingClass = this.#classesByName.get(name);
    if (existingClass !== undefined && (existingClass.valueClass !== valueClass || existingClass.role !== role)) {
      throw new IOException(`MapReduce class name ${name} is already registered`);
    }
    const existingName = this.#namesByClass.get(valueClass);
    if (existingName !== undefined && (existingName.className !== name || existingName.role !== role)) {
      throw new IOException(`MapReduce class ${valueClass.name} is already registered as ${existingName.className}`);
    }
    this.#classesByName.set(name, { role, valueClass });
    this.#namesByClass.set(valueClass, { role, className: name });
    return this;
  }

  getClass<T>(className: string, role: MapReduceClassRole): MapReduceClass<T> {
    const registration = this.#classesByName.get(className.trim());
    if (registration === undefined || registration.role !== role) {
      throw new ClassNotFoundException(className, role);
    }
    return registration.valueClass as MapReduceClass<T>;
  }

  getClassName(valueClass: MapReduceClass, role: MapReduceClassRole): string {
    const registration = this.#namesByClass.get(valueClass);
    if (registration === undefined || registration.role !== role) {
      throw new ClassNotFoundException(valueClass.name, role);
    }
    return registration.className;
  }

  clone(): MapReduceClassRegistry {
    const clone = new MapReduceClassRegistry(false);
    for (const [className, registration] of this.#classesByName) {
      clone.register(className, registration.role, registration.valueClass);
    }
    return clone;
  }

  entries(): IterableIterator<readonly [string, MapReduceClassRole, MapReduceClass]> {
    return [...this.#classesByName].map(([name, value]) => [name, value.role, value.valueClass] as const).values();
  }
}

export const DEFAULT_MAPREDUCE_CLASS_REGISTRY = new MapReduceClassRegistry();

function isClassForRole(valueClass: MapReduceClass, role: MapReduceClassRole): boolean {
  const prototype = valueClass.prototype as object;
  if (role === 'writable') {
    const writablePrototype = prototype as { readonly write?: unknown; readonly readFields?: unknown };
    return typeof writablePrototype.write === 'function'
      && typeof writablePrototype.readFields === 'function';
  }
  if (role === 'comparator') {
    return typeof (prototype as { readonly compare?: unknown }).compare === 'function';
  }

  const baseClass = {
    inputFormat: InputFormat,
    mapper: Mapper,
    reducer: Reducer,
    outputFormat: OutputFormat,
    partitioner: Partitioner,
  }[role];
  return prototype === baseClass.prototype || baseClass.prototype.isPrototypeOf(prototype);
}

