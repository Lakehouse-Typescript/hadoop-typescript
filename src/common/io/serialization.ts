import { Configuration } from '../config/configuration.js';
import { IOException } from './errors.js';
import { WritableFactories } from './writable-factories.js';
import type { DataInput, DataOutput } from './data.js';
import type { Writable } from './writable.js';
import type { WritableFactory, WritableFactoryRegistry } from './writable-factories.js';

export type { WritableFactory, WritableFactoryRegistry } from './writable-factories.js';

export type HadoopClass<T> = Function & { readonly prototype: T };

export interface Serializer<T> {
  open(output: DataOutput): void;
  serialize(value: T): void;
  close(): void;
}

export interface Deserializer<T> {
  open(input: DataInput): void;
  deserialize(value?: T | null): T;
  close(): void;
}

export interface Serialization<T> {
  accept(valueClass: Function): boolean;
  getSerializer(valueClass: HadoopClass<T>): Serializer<T>;
  getDeserializer(valueClass: HadoopClass<T>): Deserializer<T>;
}

export type SerializationClass = new (...args: never[]) => Serialization<unknown>;
export type SerializationClassRegistry = ReadonlyMap<string, SerializationClass>
  | Readonly<Record<string, SerializationClass>>;

export interface WritableSerializationOptions {
  readonly factories?: WritableFactoryRegistry;
}

export interface SerializationFactoryOptions {
  readonly classRegistry?: SerializationClassRegistry;
}

export const WRITABLE_SERIALIZATION_CLASS = 'org.apache.hadoop.io.serializer.WritableSerialization';

const defaultSerializationClassNames = [
  WRITABLE_SERIALIZATION_CLASS,
  'org.apache.hadoop.io.serializer.avro.AvroSpecificSerialization',
  'org.apache.hadoop.io.serializer.avro.AvroReflectSerialization',
] as const;

export class WritableSerialization implements Serialization<Writable> {
  readonly #configuration: Configuration;
  readonly #factories: ReadonlyMap<Function, WritableFactory>;

  constructor(configuration = new Configuration(), options: WritableSerializationOptions = {}) {
    this.#configuration = configuration;
    this.#factories = new Map(options.factories ?? []);
  }

  accept(valueClass: Function): boolean {
    return isWritableClass(valueClass);
  }

  getSerializer(_valueClass: HadoopClass<Writable>): Serializer<Writable> {
    return new WritableSerializer();
  }

  getDeserializer(valueClass: HadoopClass<Writable>): Deserializer<Writable> {
    return new WritableDeserializer(valueClass, this.#configuration, this.#factories);
  }
}

const defaultSerializationClasses: ReadonlyMap<string, SerializationClass> = new Map([
  [WRITABLE_SERIALIZATION_CLASS, WritableSerialization],
]);

export class SerializationFactory {
  readonly #serializations: Serialization<unknown>[];

  constructor(configuration = new Configuration(), options: SerializationFactoryOptions = {}) {
    const classes = new Map(defaultSerializationClasses);
    for (const [className, serializationClass] of entriesOf(options.classRegistry)) {
      classes.set(className, serializationClass);
    }

    const configuredNames = configuration.getTrimmedStrings('io.serializations');
    const classNames = configuration.has('io.serializations')
      ? configuredNames
      : [...defaultSerializationClassNames];

    this.#serializations = [];
    for (const className of classNames) {
      const serializationClass = classes.get(className);
      if (serializationClass !== undefined) {
        this.#serializations.push(
          Reflect.construct(serializationClass, [configuration]) as Serialization<unknown>,
        );
      }
    }
  }

  getSerializer<T>(valueClass: HadoopClass<T>): Serializer<T> | undefined {
    return this.getSerialization(valueClass)?.getSerializer(valueClass);
  }

  getDeserializer<T>(valueClass: HadoopClass<T>): Deserializer<T> | undefined {
    return this.getSerialization(valueClass)?.getDeserializer(valueClass);
  }

  getSerialization<T>(valueClass: HadoopClass<T>): Serialization<T> | undefined {
    for (const serialization of this.#serializations) {
      if (serialization.accept(valueClass)) return serialization as Serialization<T>;
    }
    return undefined;
  }
}

class WritableSerializer implements Serializer<Writable> {
  #output: DataOutput | undefined;

  open(output: DataOutput): void {
    this.#output = output;
  }

  serialize(value: Writable): void {
    const output = this.#output;
    if (output === undefined) throw new IOException('Writable serializer is not open');
    if (!isWritable(value)) throw new TypeError('Serialized value does not implement Writable');
    value.write(output);
  }

  close(): void {
    this.#output = undefined;
  }
}

class WritableDeserializer<T extends Writable> implements Deserializer<T> {
  readonly #valueClass: HadoopClass<T>;
  readonly #configuration: Configuration;
  readonly #factories: ReadonlyMap<Function, WritableFactory>;
  #input: DataInput | undefined;

  constructor(
    valueClass: HadoopClass<T>,
    configuration: Configuration,
    factories: ReadonlyMap<Function, WritableFactory>,
  ) {
    this.#valueClass = valueClass;
    this.#configuration = configuration;
    this.#factories = factories;
  }

  open(input: DataInput): void {
    this.#input = input;
  }

  deserialize(value?: T | null): T {
    const input = this.#input;
    if (input === undefined) throw new IOException('Writable deserializer is not open');

    const writable = value ?? this.createWritable();
    if (!isWritable(writable)) throw new TypeError('Deserialized value does not implement Writable');
    writable.readFields(input);
    return writable as T;
  }

  close(): void {
    this.#input = undefined;
  }

  private createWritable(): T {
    return WritableFactories.newInstance(this.#valueClass, this.#configuration, this.#factories);
  }
}

function isWritable(value: unknown): value is Writable {
  if (typeof value !== 'object' || value === null) return false;
  const candidate = value as Partial<Writable>;
  return typeof candidate.write === 'function' && typeof candidate.readFields === 'function';
}

function isWritableClass(valueClass: Function): valueClass is HadoopClass<Writable> {
  const prototype = (valueClass as { prototype?: Partial<Writable> }).prototype;
  return prototype !== undefined
    && typeof prototype.write === 'function'
    && typeof prototype.readFields === 'function';
}

function entriesOf(
  registry: SerializationClassRegistry | undefined,
): Iterable<readonly [string, SerializationClass]> {
  if (registry === undefined) return [];
  if (registry instanceof Map) return registry.entries();
  return Object.entries(registry);
}
