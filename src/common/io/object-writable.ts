import { Configuration } from '../config/configuration.js';
import { IOException } from './errors.js';
import { encodeDelimitedMessage } from './protobuf.js';
import { WritableUtils } from './writable-utils.js';
import { DEFAULT_WRITABLE_CLASS_REGISTRY } from './writable-collections.js';
import { WritableClassRegistry } from './writable-class-registry.js';
import { WritableFactories } from './writable-factories.js';
import type { DataInput, DataOutput } from './data.js';
import type { Writable } from './writable.js';
import type { WritableClass, WritableFactoryRegistry } from './writable-factories.js';

export type JavaPrimitiveTypeName =
  | 'boolean'
  | 'byte'
  | 'char'
  | 'short'
  | 'int'
  | 'long'
  | 'float'
  | 'double'
  | 'void';

export interface PrimitiveObjectWritableType {
  readonly kind: 'primitive';
  readonly className: JavaPrimitiveTypeName;
}

export interface StringObjectWritableType {
  readonly kind: 'string';
  readonly className: 'java.lang.String';
}

export interface WritableObjectWritableType {
  readonly kind: 'writable';
  readonly className: string;
}

export interface ArrayObjectWritableType {
  readonly kind: 'array';
  readonly className: string;
  readonly componentType: ObjectWritableType;
}

export interface EnumObjectWritableType {
  readonly kind: 'enum';
  readonly className: string;
  readonly encode: (value: unknown) => string;
  readonly decode: (name: string) => unknown;
}

export interface ProtobufObjectWritableType {
  readonly kind: 'protobuf';
  readonly className: string;
  readonly encode: (value: unknown) => Uint8Array;
  readonly decode: (bytes: Uint8Array) => unknown;
}

export type ObjectWritableType =
  | PrimitiveObjectWritableType
  | StringObjectWritableType
  | WritableObjectWritableType
  | ArrayObjectWritableType
  | EnumObjectWritableType
  | ProtobufObjectWritableType;

export interface ObjectWritableOptions {
  readonly configuration?: Configuration;
  readonly typeRegistry?: ObjectWritableTypeRegistry;
  readonly writableClassRegistry?: WritableClassRegistry;
  readonly writableFactories?: WritableFactoryRegistry;
}

export class ObjectWritableTypeRegistry {
  readonly #types = new Map<string, ObjectWritableType>();

  constructor(types: readonly ObjectWritableType[] = []) {
    for (const type of defaultObjectWritableTypes) this.register(type);
    for (const type of types) this.register(type);
  }

  register<T extends ObjectWritableType>(type: T): this {
    if (type.className.trim().length === 0) throw new RangeError('ObjectWritable class name must not be empty');
    this.#types.set(type.className, type);
    return this;
  }

  get(className: string): ObjectWritableType | undefined {
    return this.#types.get(className);
  }

  clone(): ObjectWritableTypeRegistry {
    const clone = new ObjectWritableTypeRegistry();
    for (const type of this.#types.values()) clone.register(type);
    return clone;
  }

  entries(): IterableIterator<readonly [string, ObjectWritableType]> {
    return this.#types.entries();
  }
}

export const ObjectWritableTypes = {
  boolean: primitiveType('boolean'),
  byte: primitiveType('byte'),
  char: primitiveType('char'),
  short: primitiveType('short'),
  int: primitiveType('int'),
  long: primitiveType('long'),
  float: primitiveType('float'),
  double: primitiveType('double'),
  void: primitiveType('void'),
  string: Object.freeze({ kind: 'string', className: 'java.lang.String' }) as StringObjectWritableType,
  writable: (className = 'org.apache.hadoop.io.Writable'): WritableObjectWritableType => ({
    kind: 'writable',
    className,
  }),
  array: (componentType: ObjectWritableType, className = javaArrayClassName(componentType)): ArrayObjectWritableType => ({
    kind: 'array',
    className,
    componentType,
  }),
  enum: (
    className: string,
    encode: (value: unknown) => string,
    decode: (name: string) => unknown,
  ): EnumObjectWritableType => ({ kind: 'enum', className, encode, decode }),
  protobuf: (
    className: string,
    encode: (value: unknown) => Uint8Array,
    decode: (bytes: Uint8Array) => unknown,
  ): ProtobufObjectWritableType => ({ kind: 'protobuf', className, encode, decode }),
} as const;

export class ObjectWritable implements Writable {
  #instance: unknown;
  #declaredType: ObjectWritableType | undefined;
  readonly #typeRegistry: ObjectWritableTypeRegistry;
  readonly #writableClassRegistry: WritableClassRegistry;
  readonly #writableFactories: WritableFactoryRegistry | undefined;
  #configuration: Configuration | undefined;

  constructor(instance?: unknown, declaredType?: ObjectWritableType, options: ObjectWritableOptions = {}) {
    this.#typeRegistry = mergeTypeRegistry(options.typeRegistry);
    this.#writableClassRegistry = mergeWritableClassRegistry(options.writableClassRegistry);
    this.#writableFactories = options.writableFactories;
    this.#configuration = options.configuration;
    if (arguments.length > 0) this.set(instance, declaredType);
  }

  get(): unknown {
    return this.#instance;
  }

  getDeclaredClass(): string | undefined {
    return this.#declaredType?.className;
  }

  getDeclaredType(): ObjectWritableType | undefined {
    return this.#declaredType;
  }

  set(instance: unknown, declaredType?: ObjectWritableType): void {
    if (instance === undefined) throw new TypeError('ObjectWritable does not support undefined values');
    const valueType = declaredType ?? inferType(instance, this.#writableClassRegistry);
    this.#instance = instance;
    this.#declaredType = valueType;
  }

  toString(): string {
    return `OW[class=${this.#declaredType?.className ?? '(unset)'},value=${String(this.#instance)}]`;
  }

  readFields(input: DataInput): void {
    const decoded = decodeObject(input, this.environment());
    this.#instance = decoded.value;
    this.#declaredType = decoded.declaredType;
  }

  write(output: DataOutput): void {
    const declaredType = this.#declaredType;
    if (declaredType === undefined) throw new IOException('ObjectWritable has no declared type');
    writeObject(output, this.#instance, declaredType, this.environment());
  }

  getConf(): Configuration | undefined {
    return this.#configuration;
  }

  setConf(configuration: Configuration): void {
    this.#configuration = configuration;
  }

  static writeObject(
    output: DataOutput,
    instance: unknown,
    declaredType: ObjectWritableType,
    options: ObjectWritableOptions = {},
  ): void {
    writeObject(output, instance, declaredType, createEnvironment(options));
  }

  static readObject(input: DataInput, options: ObjectWritableOptions = {}): unknown {
    return decodeObject(input, createEnvironment(options)).value;
  }

  static readObjectInto(
    input: DataInput,
    target: ObjectWritable,
    options: ObjectWritableOptions = {},
  ): unknown {
    const decoded = decodeObject(input, target.environment(options));
    target.#instance = decoded.value;
    target.#declaredType = decoded.declaredType;
    return decoded.value;
  }

  private environment(overrides: ObjectWritableOptions = {}): ObjectWritableEnvironment {
    return {
      configuration: overrides.configuration ?? this.#configuration,
      typeRegistry: overrides.typeRegistry === undefined
        ? this.#typeRegistry
        : mergeTypeRegistry(overrides.typeRegistry),
      writableClassRegistry: overrides.writableClassRegistry === undefined
        ? this.#writableClassRegistry
        : mergeWritableClassRegistry(overrides.writableClassRegistry),
      writableFactories: overrides.writableFactories ?? this.#writableFactories,
    };
  }
}

DEFAULT_WRITABLE_CLASS_REGISTRY.register(
  'org.apache.hadoop.io.ObjectWritable',
  ObjectWritable,
  -118,
);

interface ObjectWritableEnvironment {
  readonly configuration: Configuration | undefined;
  readonly typeRegistry: ObjectWritableTypeRegistry;
  readonly writableClassRegistry: WritableClassRegistry;
  readonly writableFactories: WritableFactoryRegistry | undefined;
}

interface DecodedObjectWritable {
  readonly value: unknown;
  readonly declaredType: ObjectWritableType;
}

const nullInstanceClassName = 'org.apache.hadoop.io.ObjectWritable$NullInstance';
const writableInterfaceClassName = 'org.apache.hadoop.io.Writable';
const maximumArrayLength = 0x7fffffff;
const primitiveArrayComponents: Readonly<Record<string, JavaPrimitiveTypeName>> = {
  Z: 'boolean',
  B: 'byte',
  C: 'char',
  S: 'short',
  I: 'int',
  J: 'long',
  F: 'float',
  D: 'double',
};

const defaultObjectWritableTypes: readonly ObjectWritableType[] = [
  ObjectWritableTypes.boolean,
  ObjectWritableTypes.byte,
  ObjectWritableTypes.char,
  ObjectWritableTypes.short,
  ObjectWritableTypes.int,
  ObjectWritableTypes.long,
  ObjectWritableTypes.float,
  ObjectWritableTypes.double,
  ObjectWritableTypes.void,
  ObjectWritableTypes.string,
  ObjectWritableTypes.writable(),
];

export const DEFAULT_OBJECT_WRITABLE_TYPE_REGISTRY = new ObjectWritableTypeRegistry();

function primitiveType(className: JavaPrimitiveTypeName): PrimitiveObjectWritableType {
  return Object.freeze({ kind: 'primitive', className });
}

function mergeTypeRegistry(registry: ObjectWritableTypeRegistry | undefined): ObjectWritableTypeRegistry {
  const result = DEFAULT_OBJECT_WRITABLE_TYPE_REGISTRY.clone();
  if (registry !== undefined) {
    for (const [, type] of registry.entries()) result.register(type);
  }
  return result;
}

function mergeWritableClassRegistry(registry: WritableClassRegistry | undefined): WritableClassRegistry {
  const result = DEFAULT_WRITABLE_CLASS_REGISTRY.clone();
  if (registry !== undefined) {
    for (const [className, valueClass] of registry.entries()) {
      result.register(className, valueClass, registry.getClassId(valueClass));
    }
  }
  return result;
}

function createEnvironment(options: ObjectWritableOptions): ObjectWritableEnvironment {
  return {
    configuration: options.configuration,
    typeRegistry: mergeTypeRegistry(options.typeRegistry),
    writableClassRegistry: mergeWritableClassRegistry(options.writableClassRegistry),
    writableFactories: options.writableFactories,
  };
}

function inferType(instance: unknown, classRegistry: WritableClassRegistry): ObjectWritableType {
  if (typeof instance === 'boolean') return ObjectWritableTypes.boolean;
  if (typeof instance === 'bigint') return ObjectWritableTypes.long;
  if (typeof instance === 'string') return ObjectWritableTypes.string;
  if (typeof instance === 'number') {
    throw new IOException('A numeric ObjectWritable value requires an explicit Java primitive type');
  }
  if (instance === null) throw new IOException('A null ObjectWritable value requires an explicit declared type');
  if (isWritable(instance)) {
    const className = classRegistry.getClassName(instance.constructor);
    if (className !== undefined) return ObjectWritableTypes.writable(className);
  }
  if (Array.isArray(instance) || ArrayBuffer.isView(instance)) {
    throw new IOException('An array ObjectWritable value requires an explicit Java array type');
  }
  throw new IOException(`Could not infer a Java class for ObjectWritable value ${String(instance)}`);
}

function writeObject(
  output: DataOutput,
  instance: unknown,
  declaredType: ObjectWritableType,
  environment: ObjectWritableEnvironment,
): void {
  if (instance === undefined) throw new IOException('ObjectWritable does not support undefined values');
  if (instance === null) {
    WritableUtils.writeString(output, writableInterfaceClassName);
    WritableUtils.writeString(output, nullInstanceClassName);
    WritableUtils.writeString(output, declaredType.className);
    return;
  }

  WritableUtils.writeString(output, declaredType.className);
  switch (declaredType.kind) {
    case 'primitive':
      writePrimitive(output, instance, declaredType.className);
      return;
    case 'string':
      if (typeof instance !== 'string') throw new IOException('ObjectWritable java.lang.String value must be a string');
      WritableUtils.writeString(output, instance);
      return;
    case 'array': {
      const values = arrayValues(instance);
      if (values.length > maximumArrayLength) throw new IOException(`ObjectWritable array is too large: ${values.length}`);
      output.writeInt(values.length);
      for (const value of values) {
        const arrayValue = declaredType.componentType.kind === 'primitive'
          && declaredType.componentType.className === 'byte'
          && typeof value === 'number'
          && value >= 128
          && value <= 255
          ? value - 256
          : value;
        writeObject(output, arrayValue, declaredType.componentType, environment);
      }
      return;
    }
    case 'writable': {
      if (!isWritable(instance)) throw new IOException(`ObjectWritable ${declaredType.className} value must implement Writable`);
      const actualClassName = environment.writableClassRegistry.getClassName(instance.constructor);
      if (actualClassName === undefined) {
        throw new IOException(`Writable ${instance.constructor.name} has no Hadoop class name registration`);
      }
      WritableUtils.writeString(output, actualClassName);
      instance.write(output);
      return;
    }
    case 'enum':
      WritableUtils.writeString(output, declaredType.encode(instance));
      return;
    case 'protobuf':
      output.write(encodeDelimitedMessage(declaredType.encode(instance)));
      return;
  }
}

function decodeObject(input: DataInput, environment: ObjectWritableEnvironment): DecodedObjectWritable {
  const className = WritableUtils.readString(input);
  const declaredType = resolveType(className, environment);
  switch (declaredType.kind) {
    case 'primitive':
      return { value: readPrimitive(input, declaredType.className), declaredType };
    case 'string':
      return { value: WritableUtils.readString(input), declaredType };
    case 'array': {
      const length = input.readInt();
      if (length < 0) throw new IOException(`Invalid ObjectWritable array length: ${length}`);
      const values = new Array<unknown>(length);
      for (let index = 0; index < length; index += 1) {
        const element = decodeObject(input, environment);
        if (element.declaredType.className !== declaredType.componentType.className) {
          throw new IOException(
            `ObjectWritable array element type ${element.declaredType.className} does not match ${declaredType.componentType.className}`,
          );
        }
        values[index] = element.value;
      }
      return { value: values, declaredType };
    }
    case 'writable': {
      const actualClassName = WritableUtils.readString(input);
      if (actualClassName === nullInstanceClassName) {
        const nullTypeName = WritableUtils.readString(input);
        return { value: null, declaredType: resolveType(nullTypeName, environment) };
      }
      const valueClass = environment.writableClassRegistry.getClass(actualClassName);
      if (valueClass === undefined) throw new IOException(`Unknown Writable class name: ${actualClassName}`);
      validateWritableAssignment(declaredType, valueClass, environment.writableClassRegistry);
      const value = WritableFactories.newInstance(valueClass, environment.configuration, environment.writableFactories);
      value.readFields(input);
      return { value, declaredType };
    }
    case 'enum':
      return { value: declaredType.decode(WritableUtils.readString(input)), declaredType };
    case 'protobuf':
      return { value: declaredType.decode(readDelimitedMessage(input)), declaredType };
  }
}

function resolveType(className: string, environment: ObjectWritableEnvironment): ObjectWritableType {
  const registered = environment.typeRegistry.get(className);
  if (registered !== undefined) return registered;
  const writableClass = environment.writableClassRegistry.getClass(className);
  if (writableClass !== undefined) return ObjectWritableTypes.writable(className);
  if (className.startsWith('[')) return resolveArrayType(className, environment);
  throw new IOException(`Unknown ObjectWritable declared class: ${className}`);
}

function resolveArrayType(className: string, environment: ObjectWritableEnvironment): ArrayObjectWritableType {
  if (className.length < 2) throw new IOException(`Invalid Java array class name: ${className}`);
  const componentName = className.slice(1);
  if (componentName.length === 1) {
    const primitive = primitiveArrayComponents[componentName];
    if (primitive === undefined) throw new IOException(`Invalid Java primitive array class name: ${className}`);
    return ObjectWritableTypes.array(ObjectWritableTypes[primitive], className);
  }
  if (componentName.startsWith('[')) {
    return ObjectWritableTypes.array(resolveType(componentName, environment), className);
  }
  if (componentName.startsWith('L') && componentName.endsWith(';')) {
    const elementName = componentName.slice(1, -1);
    return ObjectWritableTypes.array(resolveType(elementName, environment), className);
  }
  throw new IOException(`Invalid Java array class name: ${className}`);
}

function validateWritableAssignment(
  declaredType: WritableObjectWritableType,
  valueClass: WritableClass,
  classRegistry: WritableClassRegistry,
): void {
  if (declaredType.className === writableInterfaceClassName) return;
  const declaredClass = classRegistry.getClass(declaredType.className);
  if (declaredClass !== undefined && !(valueClass === declaredClass || valueClass.prototype instanceof declaredClass)) {
    throw new IOException(`Writable ${valueClass.name} is not assignable to ${declaredType.className}`);
  }
}

function writePrimitive(output: DataOutput, value: unknown, type: JavaPrimitiveTypeName): void {
  switch (type) {
    case 'boolean':
      if (typeof value !== 'boolean') throw new IOException('ObjectWritable boolean value must be a boolean');
      output.writeBoolean(value);
      return;
    case 'byte':
      output.writeByte(requireInteger(value, -128, 127, type));
      return;
    case 'char': {
      if (typeof value === 'string') {
        if (value.length !== 1) throw new IOException('ObjectWritable char value must contain one UTF-16 code unit');
        output.writeChar(value.charCodeAt(0));
        return;
      }
      output.writeChar(requireInteger(value, 0, 0xffff, type));
      return;
    }
    case 'short':
      output.writeShort(requireInteger(value, -0x8000, 0x7fff, type));
      return;
    case 'int':
      output.writeInt(requireInteger(value, -0x80000000, 0x7fffffff, type));
      return;
    case 'long':
      if (typeof value !== 'bigint' && !Number.isSafeInteger(value)) {
        throw new IOException('ObjectWritable long value must be a bigint or safe integer');
      }
      output.writeLong(value as bigint | number);
      return;
    case 'float':
    case 'double':
      if (typeof value !== 'number') throw new IOException(`ObjectWritable ${type} value must be a number`);
      if (type === 'float') output.writeFloat(value);
      else output.writeDouble(value);
      return;
    case 'void':
      throw new IOException('ObjectWritable void values must be null');
  }
}

function readPrimitive(input: DataInput, type: JavaPrimitiveTypeName): unknown {
  switch (type) {
    case 'boolean': return input.readBoolean();
    case 'byte': return input.readByte();
    case 'char': return input.readChar();
    case 'short': return input.readShort();
    case 'int': return input.readInt();
    case 'long': return input.readLong();
    case 'float': return input.readFloat();
    case 'double': return input.readDouble();
    case 'void': return null;
  }
}

function requireInteger(value: unknown, minimum: number, maximum: number, type: string): number {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < minimum || value > maximum) {
    throw new IOException(`ObjectWritable ${type} value must be an integer in ${minimum}..${maximum}`);
  }
  return value;
}

function isWritable(value: unknown): value is Writable {
  return typeof value === 'object'
    && value !== null
    && typeof (value as Writable).write === 'function'
    && typeof (value as Writable).readFields === 'function';
}

function arrayValues(value: unknown): readonly unknown[] {
  if (Array.isArray(value)) return value;
  if (ArrayBuffer.isView(value) && !(value instanceof DataView)) {
    return Array.from(value as unknown as ArrayLike<unknown>);
  }
  throw new IOException('ObjectWritable array type requires an array or typed array value');
}

function javaArrayClassName(componentType: ObjectWritableType): string {
  if (componentType.kind === 'primitive') {
    const primitiveCode: Readonly<Record<JavaPrimitiveTypeName, string>> = {
      boolean: 'Z', byte: 'B', char: 'C', short: 'S', int: 'I', long: 'J', float: 'F', double: 'D', void: 'V',
    };
    if (componentType.className === 'void') throw new RangeError('Java arrays cannot have void components');
    return `[${primitiveCode[componentType.className]}`;
  }
  if (componentType.className.startsWith('[')) return `[${componentType.className}`;
  return `[L${componentType.className};`;
}

function readDelimitedMessage(input: DataInput): Buffer {
  let length = 0n;
  let shift = 0n;
  for (let index = 0; index < 5; index += 1) {
    const byte = input.readUnsignedByte();
    length |= BigInt(byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) {
      if (length > BigInt(maximumArrayLength)) throw new IOException(`Protobuf message is too large: ${length}`);
      const message = Buffer.alloc(Number(length));
      input.readFully(message);
      return message;
    }
    shift += 7n;
  }
  throw new IOException('Invalid protobuf length delimiter');
}
