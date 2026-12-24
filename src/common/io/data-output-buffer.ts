import { IOException } from './errors.js';
import type { DataInput, DataOutput } from './data.js';

const maximumModifiedUtfLength = 0xffff;

export class DataOutputBuffer implements DataOutput {
  #data: Buffer;
  #length = 0;

  constructor(initialCapacity = 32) {
    if (!Number.isSafeInteger(initialCapacity) || initialCapacity < 0) {
      throw new RangeError(`Invalid initial buffer capacity: ${initialCapacity}`);
    }
    this.#data = Buffer.alloc(initialCapacity);
  }

  getData(): Buffer {
    return this.#data;
  }

  getLength(): number {
    return this.#length;
  }

  toBuffer(): Buffer {
    return Buffer.from(this.#data.subarray(0, this.#length));
  }

  reset(): this {
    this.#length = 0;
    return this;
  }

  write(bytes: Uint8Array, offset = 0, length = bytes.byteLength - offset): void {
    validateRange(bytes.byteLength, offset, length);
    this.ensureCapacity(length);
    Buffer.from(bytes.buffer, bytes.byteOffset + offset, length).copy(this.#data, this.#length);
    this.#length += length;
  }

  writeFrom(input: DataInput, length: number): void {
    if (!Number.isSafeInteger(length) || length < 0) throw new RangeError(`Invalid copy length: ${length}`);
    this.ensureCapacity(length);
    input.readFully(this.#data, this.#length, length);
    this.#length += length;
  }

  writeBoolean(value: boolean): void {
    this.writeByte(value ? 1 : 0);
  }

  writeByte(value: number): void {
    if (!Number.isInteger(value)) throw new RangeError(`Byte value must be an integer: ${value}`);
    this.ensureCapacity(1);
    this.#data.writeUInt8(value & 0xff, this.#length);
    this.#length += 1;
  }

  writeShort(value: number): void {
    if (!Number.isInteger(value)) throw new RangeError(`Short value must be an integer: ${value}`);
    this.ensureCapacity(2);
    this.#data.writeUInt16BE(value & 0xffff, this.#length);
    this.#length += 2;
  }

  writeChar(value: number): void {
    this.writeShort(value);
  }

  writeInt(value: number, offset?: number): void {
    if (offset !== undefined) {
      if (!Number.isSafeInteger(offset) || offset < 0 || offset + 4 > this.#length) {
        throw new RangeError(`Cannot patch int at byte ${offset}`);
      }
      this.#data.writeInt32BE(toInt32(value), offset);
      return;
    }
    this.ensureCapacity(4);
    this.#data.writeInt32BE(toInt32(value), this.#length);
    this.#length += 4;
  }

  writeLong(value: number | bigint): void {
    const longValue = toLong(value);
    this.ensureCapacity(8);
    this.#data.writeBigInt64BE(longValue, this.#length);
    this.#length += 8;
  }

  writeFloat(value: number): void {
    this.ensureCapacity(4);
    // Java writes every NaN with the same bits.
    if (Number.isNaN(value)) this.#data.writeUInt32BE(0x7fc0_0000, this.#length);
    else this.#data.writeFloatBE(value, this.#length);
    this.#length += 4;
  }

  writeDouble(value: number): void {
    this.ensureCapacity(8);
    if (Number.isNaN(value)) this.#data.writeBigUInt64BE(0x7ff8_0000_0000_0000n, this.#length);
    else this.#data.writeDoubleBE(value, this.#length);
    this.#length += 8;
  }

  writeBytes(value: string): void {
    this.ensureCapacity(value.length);
    for (let index = 0; index < value.length; index += 1) {
      this.#data.writeUInt8(value.charCodeAt(index) & 0xff, this.#length + index);
    }
    this.#length += value.length;
  }

  writeChars(value: string): void {
    this.ensureCapacity(value.length * 2);
    for (let index = 0; index < value.length; index += 1) {
      this.#data.writeUInt16BE(value.charCodeAt(index), this.#length + index * 2);
    }
    this.#length += value.length * 2;
  }

  writeUTF(value: string): void {
    let byteLength = 0;
    for (let index = 0; index < value.length; index += 1) {
      const unit = value.charCodeAt(index);
      byteLength += unit >= 0x0001 && unit <= 0x007f ? 1 : unit <= 0x07ff ? 2 : 3;
      if (byteLength > maximumModifiedUtfLength) {
        throw new IOException(`Modified UTF-8 value exceeds ${maximumModifiedUtfLength} bytes`);
      }
    }
    this.ensureCapacity(byteLength + 2);
    this.writeShort(byteLength);
    for (let index = 0; index < value.length; index += 1) {
      const unit = value.charCodeAt(index);
      if (unit >= 0x0001 && unit <= 0x007f) {
        this.writeByte(unit);
      } else if (unit <= 0x07ff) {
        this.writeByte(0xc0 | ((unit >> 6) & 0x1f));
        this.writeByte(0x80 | (unit & 0x3f));
      } else {
        this.writeByte(0xe0 | ((unit >> 12) & 0x0f));
        this.writeByte(0x80 | ((unit >> 6) & 0x3f));
        this.writeByte(0x80 | (unit & 0x3f));
      }
    }
  }

  private ensureCapacity(additional: number): void {
    const required = this.#length + additional;
    if (!Number.isSafeInteger(required) || required < 0) throw new RangeError('Output buffer size is outside the safe integer range');
    if (required <= this.#data.byteLength) return;
    let capacity = Math.max(this.#data.byteLength, 1);
    while (capacity < required) capacity = Math.max(capacity * 2, required);
    const data = Buffer.alloc(capacity);
    this.#data.copy(data, 0, 0, this.#length);
    this.#data = data;
  }
}

function toInt32(value: number): number {
  if (!Number.isInteger(value) || value < -0x80000000 || value > 0x7fffffff) {
    throw new RangeError(`Integer is outside the signed 32-bit range: ${value}`);
  }
  return value;
}

function toLong(value: number | bigint): bigint {
  if (typeof value === 'bigint') {
    if (value < -(1n << 63n) || value > (1n << 63n) - 1n) {
      throw new RangeError(`Long is outside the signed 64-bit range: ${value}`);
    }
    return value;
  }
  if (!Number.isSafeInteger(value)) throw new RangeError(`Long number must be a safe integer: ${value}`);
  return BigInt(value);
}

function validateRange(size: number, offset: number, length: number): void {
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length)
    || offset < 0 || length < 0 || offset + length > size) {
    throw new RangeError(`Invalid byte range: offset=${offset}, length=${length}, size=${size}`);
  }
}
