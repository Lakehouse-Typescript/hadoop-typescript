import { IOException } from './errors.js';
import type { DataInput, DataOutput } from './data.js';
import { encodeUtf8, WritableUtils } from './writable-utils.js';
import type { WritableComparable } from './writable.js';

export class BytesWritable implements WritableComparable<BytesWritable> {
  #bytes: Buffer;
  #length: number;

  constructor(bytes: Uint8Array = new Uint8Array(), length = bytes.byteLength) {
    validateRange(bytes.byteLength, 0, length);
    this.#bytes = Buffer.from(bytes);
    this.#length = length;
  }

  getBytes(): Buffer {
    return this.#bytes;
  }

  getLength(): number {
    return this.#length;
  }

  getCapacity(): number {
    return this.#bytes.byteLength;
  }

  copyBytes(): Buffer {
    return Buffer.from(this.#bytes.subarray(0, this.#length));
  }

  setSize(length: number): void {
    if (!Number.isSafeInteger(length) || length < 0) throw new RangeError(`Invalid byte-array length: ${length}`);
    if (length > this.#bytes.byteLength) {
      const capacity = Math.max(length, Math.floor(this.#bytes.byteLength * 1.5), 1);
      const replacement = Buffer.alloc(capacity);
      this.#bytes.copy(replacement, 0, 0, this.#length);
      this.#bytes = replacement;
    }
    this.#length = length;
  }

  set(bytes: Uint8Array, offset = 0, length = bytes.byteLength - offset): void {
    validateRange(bytes.byteLength, offset, length);
    const copy = Buffer.from(bytes.subarray(offset, offset + length));
    this.setSize(length);
    copy.copy(this.#bytes, 0);
  }

  write(output: DataOutput): void {
    output.writeInt(this.#length);
    output.write(this.#bytes, 0, this.#length);
  }

  readFields(input: DataInput): void {
    this.setSize(0);
    const length = input.readInt();
    if (length < 0) throw new IOException(`Invalid BytesWritable length: ${length}`);
    this.setSize(length);
    input.readFully(this.#bytes, 0, length);
  }

  compareTo(other: BytesWritable): number {
    const limit = Math.min(this.#length, other.#length);
    for (let index = 0; index < limit; index += 1) {
      const difference = (this.#bytes[index] ?? 0) - (other.#bytes[index] ?? 0);
      if (difference !== 0) return difference;
    }
    return this.#length - other.#length;
  }

  equals(other: unknown): boolean {
    return other instanceof BytesWritable
      && this.#length === other.#length
      && this.#bytes.subarray(0, this.#length).equals(other.#bytes.subarray(0, other.#length));
  }

  hashCode(): number {
    return hashBytes(this.#bytes, this.#length);
  }

  toString(): string {
    return this.#bytes.toString('hex', 0, this.#length).replace(/..(?=.)/g, '$& ');
  }

  static read(input: DataInput): BytesWritable {
    const value = new BytesWritable();
    value.readFields(input);
    return value;
  }
}

export class Text implements WritableComparable<Text> {
  #bytes: Buffer;

  constructor(value: string | Uint8Array = '') {
    this.#bytes = typeof value === 'string' ? Text.encode(value) : Buffer.from(value);
  }

  getBytes(): Buffer {
    return this.#bytes;
  }

  getLength(): number {
    return this.#bytes.byteLength;
  }

  set(value: string | Uint8Array, offset = 0, length?: number): void {
    if (typeof value === 'string') {
      if (offset !== 0 || length !== undefined) throw new RangeError('String values do not accept byte offsets');
      this.#bytes = Text.encode(value);
      return;
    }
    const count = length ?? value.byteLength - offset;
    validateRange(value.byteLength, offset, count);
    this.#bytes = Buffer.from(value.subarray(offset, offset + count));
  }

  write(output: DataOutput, maxLength?: number): void {
    if (maxLength !== undefined && this.#bytes.byteLength > maxLength) {
      throw new IOException(`Text byte length ${this.#bytes.byteLength} exceeds maximum ${maxLength}`);
    }
    WritableUtils.writeVInt(output, this.#bytes.byteLength);
    output.write(this.#bytes);
  }

  readFields(input: DataInput, maxLength?: number): void {
    const length = WritableUtils.readVInt(input);
    if (length < 0) throw new IOException(`Invalid Text byte length: ${length}`);
    if (maxLength !== undefined && (!Number.isSafeInteger(maxLength) || maxLength < 0 || length >= maxLength)) {
      throw new IOException(`Text byte length ${length} exceeds maximum ${maxLength}`);
    }
    const bytes = Buffer.alloc(length);
    input.readFully(bytes);
    this.#bytes = bytes;
  }

  compareTo(other: Text): number {
    const limit = Math.min(this.#bytes.byteLength, other.#bytes.byteLength);
    for (let index = 0; index < limit; index += 1) {
      const difference = (this.#bytes[index] ?? 0) - (other.#bytes[index] ?? 0);
      if (difference !== 0) return difference;
    }
    return this.#bytes.byteLength - other.#bytes.byteLength;
  }

  equals(other: unknown): boolean {
    return other instanceof Text && this.#bytes.equals(other.#bytes);
  }

  hashCode(): number {
    return hashBytes(this.#bytes);
  }

  toString(): string {
    return this.#bytes.toString('utf8');
  }

  static encode(value: string): Buffer {
    return encodeUtf8(value);
  }

  static decode(value: Uint8Array, offset = 0, length = value.byteLength - offset): string {
    validateRange(value.byteLength, offset, length);
    return Buffer.from(value.subarray(offset, offset + length)).toString('utf8');
  }

  static read(input: DataInput): Text {
    const value = new Text();
    value.readFields(input);
    return value;
  }

  /** Writes a string as a variable-length byte count and UTF-8. WritableUtils.writeString uses another format. */
  static writeString(output: DataOutput, value: string): number {
    const text = new Text(value);
    text.write(output);
    return text.getLength();
  }

  static readString(input: DataInput, maxLength?: number): string {
    return maxLength === undefined ? Text.read(input).toString() : WritableUtils.readStringSafely(input, maxLength);
  }
}

function hashBytes(value: Uint8Array, length = value.byteLength): number {
  let hash = 1;
  for (let index = 0; index < length; index += 1) {
    const byte = value[index] ?? 0;
    hash = Math.imul(31, hash) + (byte > 127 ? byte - 256 : byte) | 0;
  }
  return hash;
}

function validateRange(size: number, offset: number, length: number): void {
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length)
    || offset < 0 || length < 0 || offset + length > size) {
    throw new RangeError(`Invalid byte range: offset=${offset}, length=${length}, size=${size}`);
  }
}
