import { EOFException, UTFDataFormatException } from './errors.js';
import type { DataInput } from './data.js';

export class DataInputBuffer implements DataInput {
  #data: Buffer;
  #position = 0;
  #end = 0;

  constructor(data: Uint8Array = new Uint8Array()) {
    this.#data = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
    this.#end = data.byteLength;
  }

  reset(data: Uint8Array, length: number): void;
  reset(data: Uint8Array, start: number, length: number): void;
  reset(data: Uint8Array, startOrLength: number, length?: number): void {
    const start = length === undefined ? 0 : startOrLength;
    const count = length === undefined ? startOrLength : length;
    validateRange(data.byteLength, start, count);
    this.#data = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
    this.#position = start;
    this.#end = start + count;
  }

  getData(): Buffer {
    return this.#data;
  }

  getPosition(): number {
    return this.#position;
  }

  getLength(): number {
    return this.#end;
  }

  available(): number {
    return this.#end - this.#position;
  }

  readFully(target: Uint8Array, offset = 0, length = target.byteLength - offset): void {
    validateRange(target.byteLength, offset, length);
    this.require(length);
    target.set(this.#data.subarray(this.#position, this.#position + length), offset);
    this.#position += length;
  }

  skipBytes(length: number): number {
    if (!Number.isSafeInteger(length) || length < 0) throw new RangeError(`Invalid skip length: ${length}`);
    const skipped = Math.min(length, this.available());
    this.#position += skipped;
    return skipped;
  }

  readBoolean(): boolean {
    return this.readUnsignedByte() !== 0;
  }

  readByte(): number {
    this.require(1);
    const value = this.#data.readInt8(this.#position);
    this.#position += 1;
    return value;
  }

  readUnsignedByte(): number {
    this.require(1);
    const value = this.#data.readUInt8(this.#position);
    this.#position += 1;
    return value;
  }

  readShort(): number {
    this.require(2);
    const value = this.#data.readInt16BE(this.#position);
    this.#position += 2;
    return value;
  }

  readUnsignedShort(): number {
    this.require(2);
    const value = this.#data.readUInt16BE(this.#position);
    this.#position += 2;
    return value;
  }

  readChar(): number {
    return this.readUnsignedShort();
  }

  readInt(): number {
    this.require(4);
    const value = this.#data.readInt32BE(this.#position);
    this.#position += 4;
    return value;
  }

  readLong(): bigint {
    this.require(8);
    const value = this.#data.readBigInt64BE(this.#position);
    this.#position += 8;
    return value;
  }

  readFloat(): number {
    this.require(4);
    const value = this.#data.readFloatBE(this.#position);
    this.#position += 4;
    return value;
  }

  readDouble(): number {
    this.require(8);
    const value = this.#data.readDoubleBE(this.#position);
    this.#position += 8;
    return value;
  }

  readUTF(): string {
    const byteLength = this.readUnsignedShort();
    this.require(byteLength);
    const start = this.#position;
    this.#position += byteLength;
    return decodeModifiedUtf8(this.#data, start, byteLength);
  }

  private require(length: number): void {
    if (!Number.isSafeInteger(length) || length < 0 || length > this.available()) {
      throw new EOFException(`Reached end of input at byte ${this.#position}; required ${length} bytes`);
    }
  }
}

export function decodeModifiedUtf8(data: Uint8Array, offset: number, length: number): string {
  validateRange(data.byteLength, offset, length);
  const end = offset + length;
  const units: number[] = [];
  let cursor = offset;
  while (cursor < end) {
    const first = data[cursor] ?? 0;
    if (first >= 0x01 && first <= 0x7f) {
      units.push(first);
      cursor += 1;
      continue;
    }
    if ((first & 0xe0) === 0xc0) {
      if (cursor + 1 >= end) throw new UTFDataFormatException('Truncated two-byte modified UTF-8 sequence');
      const second = data[cursor + 1] ?? 0;
      if ((second & 0xc0) !== 0x80) throw new UTFDataFormatException('Invalid continuation byte in modified UTF-8 sequence');
      units.push(((first & 0x1f) << 6) | (second & 0x3f));
      cursor += 2;
      continue;
    }
    if ((first & 0xf0) === 0xe0) {
      if (cursor + 2 >= end) throw new UTFDataFormatException('Truncated three-byte modified UTF-8 sequence');
      const second = data[cursor + 1] ?? 0;
      const third = data[cursor + 2] ?? 0;
      if ((second & 0xc0) !== 0x80 || (third & 0xc0) !== 0x80) {
        throw new UTFDataFormatException('Invalid continuation byte in modified UTF-8 sequence');
      }
      units.push(((first & 0x0f) << 12) | ((second & 0x3f) << 6) | (third & 0x3f));
      cursor += 3;
      continue;
    }
    throw new UTFDataFormatException(`Invalid modified UTF-8 leading byte: 0x${first.toString(16)}`);
  }
  let value = '';
  const chunkSize = 8192;
  for (let index = 0; index < units.length; index += chunkSize) {
    value += String.fromCharCode(...units.slice(index, index + chunkSize));
  }
  return value;
}

function validateRange(size: number, offset: number, length: number): void {
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length)
    || offset < 0 || length < 0 || offset + length > size) {
    throw new RangeError(`Invalid byte range: offset=${offset}, length=${length}, size=${size}`);
  }
}
