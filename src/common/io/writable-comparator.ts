import { Configuration } from '../config/configuration.js';
import { BytesWritable, Text } from './bytes-writable.js';
import { DataInputBuffer } from './data-input-buffer.js';
import { IOException } from './errors.js';
import { NullWritable } from './null-writable.js';
import {
  BooleanWritable,
  ByteWritable,
  DoubleWritable,
  FloatWritable,
  IntWritable,
  LongWritable,
  ShortWritable,
  compareNumbers,
} from './primitive-writables.js';
import { WritableUtils } from './writable-utils.js';
import type { WritableComparable } from './writable.js';

export type WritableComparableClass<T extends WritableComparable<T>> = Function & { readonly prototype: T };
export type WritableComparableFactory<T extends WritableComparable<T>> = () => T;

export interface RawComparator<T> {
  compare(left: T, right: T): number;
  compare(
    leftBytes: Uint8Array,
    leftStart: number,
    leftLength: number,
    rightBytes: Uint8Array,
    rightStart: number,
    rightLength: number,
  ): number;
}

const comparatorRegistry = new Map<Function, unknown>();
const emptyBytes = new Uint8Array();

type SerializedValueComparator = (
  leftBytes: Uint8Array,
  leftStart: number,
  leftLength: number,
  rightBytes: Uint8Array,
  rightStart: number,
  rightLength: number,
) => number;

/** Compares WritableComparable values and their serialized byte ranges. */
export class WritableComparator<T extends WritableComparable<T>> implements RawComparator<T> {
  readonly #keyClass: WritableComparableClass<T> | undefined;
  readonly #keyFactory: WritableComparableFactory<T> | undefined;
  readonly #firstKey: T | undefined;
  readonly #secondKey: T | undefined;
  readonly #firstInput = new DataInputBuffer();
  readonly #secondInput = new DataInputBuffer();
  #configuration: Configuration;

  constructor(
    keyClass?: WritableComparableClass<T>,
    configuration = new Configuration(),
    keyFactory?: WritableComparableFactory<T>,
  ) {
    this.#keyClass = keyClass;
    this.#configuration = configuration;
    this.#keyFactory = keyClass === undefined
      ? undefined
      : keyFactory ?? (() => new (keyClass as new () => T)());
    this.#firstKey = this.#keyFactory?.();
    this.#secondKey = this.#keyFactory?.();
  }

  static define<T extends WritableComparable<T>>(
    keyClass: WritableComparableClass<T>,
    comparator: WritableComparator<T>,
  ): void {
    comparatorRegistry.set(keyClass, comparator);
  }

  static get<T extends WritableComparable<T>>(
    keyClass: WritableComparableClass<T>,
    configuration?: Configuration,
  ): WritableComparator<T> {
    const comparator = comparatorRegistry.get(keyClass);
    if (comparator === undefined) return new WritableComparator(keyClass, configuration);
    const registered = comparator as WritableComparator<T>;
    if (configuration !== undefined) registered.setConf(configuration);
    return registered;
  }

  getKeyClass(): WritableComparableClass<T> | undefined {
    return this.#keyClass;
  }

  newKey(): T {
    if (this.#keyFactory === undefined) throw new IOException('WritableComparator has no key class');
    return this.#keyFactory();
  }

  setConf(configuration: Configuration): void {
    this.#configuration = configuration;
  }

  getConf(): Configuration {
    return this.#configuration;
  }

  compare(left: T, right: T): number;
  compare(
    leftBytes: Uint8Array,
    leftStart: number,
    leftLength: number,
    rightBytes: Uint8Array,
    rightStart: number,
    rightLength: number,
  ): number;
  compare(
    left: T | Uint8Array,
    rightOrStart: T | number,
    leftLength?: number,
    rightBytes?: Uint8Array,
    rightStart?: number,
    rightLength?: number,
  ): number {
    if (left instanceof Uint8Array) {
      if (typeof rightOrStart !== 'number'
        || leftLength === undefined
        || rightBytes === undefined
        || rightStart === undefined
        || rightLength === undefined) {
        throw new RangeError('Raw Writable comparison requires two byte ranges');
      }
      return this.compareRaw(left, rightOrStart, leftLength, rightBytes, rightStart, rightLength);
    }
    if (typeof rightOrStart === 'number') throw new TypeError('Writable comparison requires two values');
    return left.compareTo(rightOrStart);
  }

  compareRaw(
    leftBytes: Uint8Array,
    leftStart: number,
    leftLength: number,
    rightBytes: Uint8Array,
    rightStart: number,
    rightLength: number,
  ): number {
    validateRange(leftBytes.byteLength, leftStart, leftLength);
    validateRange(rightBytes.byteLength, rightStart, rightLength);
    const firstKey = this.#firstKey;
    const secondKey = this.#secondKey;
    if (firstKey === undefined || secondKey === undefined) {
      throw new IOException('WritableComparator needs a key class to compare serialized values');
    }
    try {
      this.#firstInput.reset(leftBytes, leftStart, leftLength);
      firstKey.readFields(this.#firstInput);
      this.#secondInput.reset(rightBytes, rightStart, rightLength);
      secondKey.readFields(this.#secondInput);
      return this.compare(firstKey, secondKey);
    } finally {
      this.#firstInput.reset(emptyBytes, 0, 0);
      this.#secondInput.reset(emptyBytes, 0, 0);
    }
  }

  static compareBytes(
    leftBytes: Uint8Array,
    leftStart: number,
    leftLength: number,
    rightBytes: Uint8Array,
    rightStart: number,
    rightLength: number,
  ): number {
    validateRange(leftBytes.byteLength, leftStart, leftLength);
    validateRange(rightBytes.byteLength, rightStart, rightLength);
    const sharedLength = Math.min(leftLength, rightLength);
    for (let index = 0; index < sharedLength; index += 1) {
      const difference = leftBytes[leftStart + index]! - rightBytes[rightStart + index]!;
      if (difference !== 0) return difference;
    }
    return leftLength - rightLength;
  }

  static hashBytes(bytes: Uint8Array, length: number): number;
  static hashBytes(bytes: Uint8Array, start: number, length: number): number;
  static hashBytes(bytes: Uint8Array, startOrLength: number, length?: number): number {
    const start = length === undefined ? 0 : startOrLength;
    const count = length ?? startOrLength;
    validateRange(bytes.byteLength, start, count);
    let hash = 1;
    for (let index = start; index < start + count; index += 1) {
      const value = bytes[index]!;
      hash = (Math.imul(hash, 31) + (value > 127 ? value - 256 : value)) | 0;
    }
    return hash;
  }

  static readUnsignedShort(bytes: Uint8Array, start: number): number {
    validateRange(bytes.byteLength, start, 2);
    return ((bytes[start]! << 8) | bytes[start + 1]!);
  }

  static readInt(bytes: Uint8Array, start: number): number {
    validateRange(bytes.byteLength, start, 4);
    return (bytes[start]! << 24)
      | (bytes[start + 1]! << 16)
      | (bytes[start + 2]! << 8)
      | bytes[start + 3]!;
  }

  static readFloat(bytes: Uint8Array, start: number): number {
    validateRange(bytes.byteLength, start, 4);
    return Buffer.from(bytes.buffer, bytes.byteOffset + start, 4).readFloatBE(0);
  }

  static readLong(bytes: Uint8Array, start: number): bigint {
    validateRange(bytes.byteLength, start, 8);
    return Buffer.from(bytes.buffer, bytes.byteOffset + start, 8).readBigInt64BE(0);
  }

  static readDouble(bytes: Uint8Array, start: number): number {
    validateRange(bytes.byteLength, start, 8);
    return Buffer.from(bytes.buffer, bytes.byteOffset + start, 8).readDoubleBE(0);
  }

  static readVLong(bytes: Uint8Array, start: number): bigint {
    validateRange(bytes.byteLength, start, 1);
    const input = new DataInputBuffer();
    input.reset(bytes, start, bytes.byteLength - start);
    return WritableUtils.readVLong(input);
  }

  static readVInt(bytes: Uint8Array, start: number): number {
    return Number(BigInt.asIntN(32, this.readVLong(bytes, start)));
  }
}

class FastWritableComparator<T extends WritableComparable<T>> extends WritableComparator<T> {
  readonly #compareSerialized: SerializedValueComparator;

  constructor(
    keyClass: WritableComparableClass<T>,
    compareSerialized: SerializedValueComparator,
    keyFactory?: WritableComparableFactory<T>,
  ) {
    super(keyClass, undefined, keyFactory);
    this.#compareSerialized = compareSerialized;
  }

  override compareRaw(
    leftBytes: Uint8Array,
    leftStart: number,
    leftLength: number,
    rightBytes: Uint8Array,
    rightStart: number,
    rightLength: number,
  ): number {
    validateRange(leftBytes.byteLength, leftStart, leftLength);
    validateRange(rightBytes.byteLength, rightStart, rightLength);
    return this.#compareSerialized(leftBytes, leftStart, leftLength, rightBytes, rightStart, rightLength);
  }
}

WritableComparator.define(
  NullWritable,
  new WritableComparator(NullWritable, new Configuration(), () => NullWritable.get()),
);
WritableComparator.define(BooleanWritable, new FastWritableComparator(
  BooleanWritable,
  (leftBytes, leftStart, leftLength, rightBytes, rightStart, rightLength) => (
    WritableComparator.compareBytes(leftBytes, leftStart, leftLength, rightBytes, rightStart, rightLength)
  ),
));
WritableComparator.define(ByteWritable, new FastWritableComparator(
  ByteWritable,
  (leftBytes, leftStart, leftLength, rightBytes, rightStart, rightLength) => {
    requireSegmentLength(leftLength, 1);
    requireSegmentLength(rightLength, 1);
    const left = signedByte(leftBytes[leftStart]!);
    const right = signedByte(rightBytes[rightStart]!);
    return compareOrdered(left, right);
  },
));
WritableComparator.define(ShortWritable, new FastWritableComparator(
  ShortWritable,
  (leftBytes, leftStart, leftLength, rightBytes, rightStart, rightLength) => {
    requireSegmentLength(leftLength, 2);
    requireSegmentLength(rightLength, 2);
    return compareOrdered(readSignedShort(leftBytes, leftStart), readSignedShort(rightBytes, rightStart));
  },
));
WritableComparator.define(IntWritable, new FastWritableComparator(
  IntWritable,
  (leftBytes, leftStart, leftLength, rightBytes, rightStart, rightLength) => {
    requireSegmentLength(leftLength, 4);
    requireSegmentLength(rightLength, 4);
    return compareOrdered(
      WritableComparator.readInt(leftBytes, leftStart),
      WritableComparator.readInt(rightBytes, rightStart),
    );
  },
));
WritableComparator.define(LongWritable, new FastWritableComparator(
  LongWritable,
  (leftBytes, leftStart, leftLength, rightBytes, rightStart, rightLength) => {
    requireSegmentLength(leftLength, 8);
    requireSegmentLength(rightLength, 8);
    return compareOrdered(
      WritableComparator.readLong(leftBytes, leftStart),
      WritableComparator.readLong(rightBytes, rightStart),
    );
  },
));
WritableComparator.define(FloatWritable, new FastWritableComparator(
  FloatWritable,
  (leftBytes, leftStart, leftLength, rightBytes, rightStart, rightLength) => {
    requireSegmentLength(leftLength, 4);
    requireSegmentLength(rightLength, 4);
    return compareNumbers(
      WritableComparator.readFloat(leftBytes, leftStart),
      WritableComparator.readFloat(rightBytes, rightStart),
    );
  },
));
WritableComparator.define(DoubleWritable, new FastWritableComparator(
  DoubleWritable,
  (leftBytes, leftStart, leftLength, rightBytes, rightStart, rightLength) => {
    requireSegmentLength(leftLength, 8);
    requireSegmentLength(rightLength, 8);
    return compareNumbers(
      WritableComparator.readDouble(leftBytes, leftStart),
      WritableComparator.readDouble(rightBytes, rightStart),
    );
  },
));
WritableComparator.define(BytesWritable, new FastWritableComparator(
  BytesWritable,
  (leftBytes, leftStart, leftLength, rightBytes, rightStart, rightLength) => {
    requireSegmentLength(leftLength, 4);
    requireSegmentLength(rightLength, 4);
    return WritableComparator.compareBytes(
      leftBytes,
      leftStart + 4,
      leftLength - 4,
      rightBytes,
      rightStart + 4,
      rightLength - 4,
    );
  },
));
WritableComparator.define(Text, new FastWritableComparator(
  Text,
  (leftBytes, leftStart, leftLength, rightBytes, rightStart, rightLength) => {
    requireSegmentLength(leftLength, 1);
    requireSegmentLength(rightLength, 1);
    const leftPrefixLength = WritableUtils.decodeVIntSize(signedByte(leftBytes[leftStart]!));
    const rightPrefixLength = WritableUtils.decodeVIntSize(signedByte(rightBytes[rightStart]!));
    requireSegmentLength(leftLength, leftPrefixLength);
    requireSegmentLength(rightLength, rightPrefixLength);
    return WritableComparator.compareBytes(
      leftBytes,
      leftStart + leftPrefixLength,
      leftLength - leftPrefixLength,
      rightBytes,
      rightStart + rightPrefixLength,
      rightLength - rightPrefixLength,
    );
  },
));

function validateRange(size: number, start: number, length: number): void {
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(length)
    || start < 0 || length < 0 || start + length > size) {
    throw new RangeError(`Invalid byte range: start=${start}, length=${length}, size=${size}`);
  }
}

function requireSegmentLength(length: number, minimum: number): void {
  if (length < minimum) throw new IOException(`Serialized Writable has ${length} bytes; expected at least ${minimum}`);
}

function signedByte(value: number): number {
  return value > 127 ? value - 256 : value;
}

function readSignedShort(bytes: Uint8Array, start: number): number {
  const value = WritableComparator.readUnsignedShort(bytes, start);
  return value > 0x7fff ? value - 0x1_0000 : value;
}

function compareOrdered<T extends number | bigint>(left: T, right: T): number {
  return left < right ? -1 : left > right ? 1 : 0;
}
