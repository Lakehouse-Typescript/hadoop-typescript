import { DataInputBuffer } from './data-input-buffer.js';
import { DataOutputBuffer } from './data-output-buffer.js';
import { IOException } from './errors.js';
import type { DataInput, DataOutput } from './data.js';
import type { Writable } from './writable.js';

const minimumLong = -(1n << 63n);
const maximumLong = (1n << 63n) - 1n;
const minimumInt = -(1n << 31n);
const maximumInt = (1n << 31n) - 1n;
const maximumArrayLength = 0x7fff_ffff;

export class WritableUtils {
  static writeVInt(output: DataOutput, value: number): void {
    if (!Number.isInteger(value) || value < -0x80000000 || value > 0x7fffffff) {
      throw new RangeError(`VInt is outside the signed 32-bit range: ${value}`);
    }
    this.writeVLong(output, BigInt(value));
  }

  static writeVLong(output: DataOutput, value: number | bigint): void {
    let longValue = toLong(value);
    if (longValue >= -112n && longValue <= 127n) {
      output.writeByte(Number(longValue));
      return;
    }

    let prefix = -112;
    if (longValue < 0n) {
      longValue ^= -1n;
      prefix = -120;
    }
    let remaining = longValue;
    while (remaining !== 0n) {
      remaining >>= 8n;
      prefix -= 1;
    }
    output.writeByte(prefix);
    const byteCount = prefix < -120 ? -(prefix + 120) : -(prefix + 112);
    for (let index = byteCount; index > 0; index -= 1) {
      const shift = BigInt((index - 1) * 8);
      output.writeByte(Number((longValue >> shift) & 0xffn));
    }
  }

  static readVInt(input: DataInput): number {
    const value = this.readVLong(input);
    if (value < minimumInt || value > maximumInt) throw new IOException(`VLong value ${value} does not fit in a signed 32-bit integer`);
    return Number(value);
  }

  static readVLong(input: DataInput): bigint {
    const firstByte = input.readByte();
    const length = this.decodeVIntSize(firstByte);
    if (length === 1) return BigInt(firstByte);
    let value = 0n;
    for (let index = 0; index < length - 1; index += 1) {
      value = (value << 8n) | BigInt(input.readUnsignedByte());
    }
    return BigInt.asIntN(64, this.isNegativeVInt(firstByte) ? value ^ -1n : value);
  }

  static decodeVIntSize(firstByte: number): number {
    const value = toSignedByte(firstByte);
    if (value >= -112) return 1;
    return value < -120 ? -119 - value : -111 - value;
  }

  static isNegativeVInt(firstByte: number): boolean {
    const value = toSignedByte(firstByte);
    return value < -120 || (value >= -112 && value < 0);
  }

  static getVIntSize(value: number | bigint): number {
    let longValue = toLong(value);
    if (longValue >= -112n && longValue <= 127n) return 1;
    if (longValue < 0n) longValue ^= -1n;
    let bytes = 0;
    while (longValue !== 0n) {
      longValue >>= 8n;
      bytes += 1;
    }
    return bytes + 1;
  }

  static readVIntInRange(input: DataInput, lower: number, upper: number): number {
    if (!Number.isInteger(lower) || !Number.isInteger(upper) || lower > upper) {
      throw new RangeError(`Invalid VInt bounds: ${lower}..${upper}`);
    }
    const value = this.readVLong(input);
    if (value < BigInt(lower) || value > BigInt(upper)) {
      throw new IOException(`VInt value ${value} is outside the permitted range ${lower}..${upper}`);
    }
    return Number(value);
  }

  /** Writes a string, or null, as a four-byte length and UTF-8. Most Hadoop formats use Text.writeString instead. */
  static writeString(output: DataOutput, value: string | null): void {
    if (value === null) {
      output.writeInt(-1);
      return;
    }
    const bytes = encodeUtf8(value);
    output.writeInt(bytes.length);
    output.write(bytes);
  }

  /** Reads what writeString wrote. The limit guards against a damaged length. */
  static readString(input: DataInput, maxLength = maximumArrayLength): string | null {
    const length = input.readInt();
    if (length === -1) return null;
    if (length < 0 || length > maxLength) throw new IOException(`Invalid string byte length: ${length}`);
    const bytes = Buffer.alloc(length);
    input.readFully(bytes);
    return bytes.toString('utf8');
  }

  /** Reads what Text.writeString wrote, as Java's method of this name does. */
  static readStringSafely(input: DataInput, maxLength: number): string {
    if (!Number.isSafeInteger(maxLength) || maxLength < 0) throw new RangeError(`Invalid maximum string length: ${maxLength}`);
    const length = this.readVInt(input);
    if (length < 0 || length > maxLength) {
      throw new IOException(`Serialized string length ${length} exceeds the permitted range 0..${maxLength}`);
    }
    const bytes = Buffer.alloc(length);
    input.readFully(bytes);
    return bytes.toString('utf8');
  }

  static skipFully(input: DataInput, length: number): void {
    if (!Number.isSafeInteger(length) || length < 0) throw new RangeError(`Invalid skip length: ${length}`);
    let remaining = length;
    while (remaining > 0) {
      const skipped = input.skipBytes(remaining);
      if (skipped <= 0) throw new IOException(`Could not skip the required ${length} bytes`);
      remaining -= skipped;
    }
  }

  static toByteArray(...writables: Writable[]): Buffer {
    const output = new DataOutputBuffer();
    for (const writable of writables) writable.write(output);
    return output.toBuffer();
  }

  static fromByteArray<T extends Writable>(bytes: Uint8Array, writable: T): T {
    writable.readFields(new DataInputBuffer(bytes));
    return writable;
  }
}

/** Encodes a string as UTF-8. Like Java, writes "?" for a surrogate without its pair. */
export function encodeUtf8(value: string): Buffer {
  return Buffer.from(value.isWellFormed() ? value : value.replace(/\p{Surrogate}/gu, '?'), 'utf8');
}

function toLong(value: number | bigint): bigint {
  if (typeof value === 'bigint') {
    if (value < minimumLong || value > maximumLong) throw new RangeError(`VLong is outside the signed 64-bit range: ${value}`);
    return value;
  }
  if (!Number.isSafeInteger(value)) throw new RangeError(`VLong number must be a safe integer: ${value}`);
  return BigInt(value);
}

function toSignedByte(value: number): number {
  if (!Number.isInteger(value) || value < -128 || value > 255) throw new RangeError(`Invalid byte value: ${value}`);
  return value > 127 ? value - 256 : value;
}
