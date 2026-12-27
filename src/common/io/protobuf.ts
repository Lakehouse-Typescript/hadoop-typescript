import { EOFException, IOException } from './errors.js';
import { TextDecoder } from 'node:util';

export enum ProtobufWireType {
  VARINT = 0,
  FIXED64 = 1,
  LENGTH_DELIMITED = 2,
  START_GROUP = 3,
  END_GROUP = 4,
  FIXED32 = 5,
}

export interface ProtobufFieldTag {
  readonly fieldNumber: number;
  readonly wireType: ProtobufWireType;
}

const maximumFieldNumber = 0x1fffffff;
const maximumUInt32 = 0xffffffffn;
const maximumUInt64 = (1n << 64n) - 1n;
const minimumInt64 = -(1n << 63n);
const maximumInt64 = (1n << 63n) - 1n;
const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

/** Writes protobuf wire-format fields and length-delimited messages. */
export class ProtobufWriter {
  readonly #chunks: Buffer[] = [];
  #length = 0;

  getLength(): number {
    return this.#length;
  }

  writeInt32(fieldNumber: number, value: number): this {
    validateInt32(value);
    this.#writeVarintField(fieldNumber, BigInt.asUintN(64, BigInt(value)));
    return this;
  }

  writeUInt32(fieldNumber: number, value: number): this {
    validateUInt32(value);
    this.#writeVarintField(fieldNumber, BigInt(value));
    return this;
  }

  writeInt64(fieldNumber: number, value: number | bigint): this {
    const int64 = toInt64(value);
    this.#writeVarintField(fieldNumber, BigInt.asUintN(64, int64));
    return this;
  }

  writeUInt64(fieldNumber: number, value: number | bigint): this {
    this.#writeVarintField(fieldNumber, toUInt64(value));
    return this;
  }

  writeSInt32(fieldNumber: number, value: number): this {
    validateInt32(value);
    const zigzag = ((value << 1) ^ (value >> 31)) >>> 0;
    this.#writeVarintField(fieldNumber, BigInt(zigzag));
    return this;
  }

  writeSInt64(fieldNumber: number, value: number | bigint): this {
    const int64 = toInt64(value);
    const zigzag = BigInt.asUintN(64, (int64 << 1n) ^ (int64 >> 63n));
    this.#writeVarintField(fieldNumber, zigzag);
    return this;
  }

  writeEnum(fieldNumber: number, value: number): this {
    return this.writeInt32(fieldNumber, value);
  }

  writeBool(fieldNumber: number, value: boolean): this {
    this.#writeVarintField(fieldNumber, value ? 1n : 0n);
    return this;
  }

  writeFixed32(fieldNumber: number, value: number): this {
    validateUInt32(value);
    this.#writeTag(fieldNumber, ProtobufWireType.FIXED32);
    const bytes = Buffer.allocUnsafe(4);
    bytes.writeUInt32LE(value);
    this.#append(bytes);
    return this;
  }

  writeSFixed32(fieldNumber: number, value: number): this {
    validateInt32(value);
    this.#writeTag(fieldNumber, ProtobufWireType.FIXED32);
    const bytes = Buffer.allocUnsafe(4);
    bytes.writeInt32LE(value);
    this.#append(bytes);
    return this;
  }

  writeFixed64(fieldNumber: number, value: number | bigint): this {
    this.#writeTag(fieldNumber, ProtobufWireType.FIXED64);
    const bytes = Buffer.allocUnsafe(8);
    bytes.writeBigUInt64LE(toUInt64(value));
    this.#append(bytes);
    return this;
  }

  writeSFixed64(fieldNumber: number, value: number | bigint): this {
    this.#writeTag(fieldNumber, ProtobufWireType.FIXED64);
    const bytes = Buffer.allocUnsafe(8);
    bytes.writeBigInt64LE(toInt64(value));
    this.#append(bytes);
    return this;
  }

  writeFloat(fieldNumber: number, value: number): this {
    this.#writeTag(fieldNumber, ProtobufWireType.FIXED32);
    const bytes = Buffer.allocUnsafe(4);
    bytes.writeFloatLE(value);
    this.#append(bytes);
    return this;
  }

  writeDouble(fieldNumber: number, value: number): this {
    this.#writeTag(fieldNumber, ProtobufWireType.FIXED64);
    const bytes = Buffer.allocUnsafe(8);
    bytes.writeDoubleLE(value);
    this.#append(bytes);
    return this;
  }

  writeString(fieldNumber: number, value: string): this {
    return this.writeBytes(fieldNumber, Buffer.from(value, 'utf8'));
  }

  writeBytes(fieldNumber: number, value: Uint8Array): this {
    this.#writeTag(fieldNumber, ProtobufWireType.LENGTH_DELIMITED);
    this.#append(encodeVarint(BigInt(value.byteLength)));
    this.#append(Buffer.from(value));
    return this;
  }

  writeMessage(fieldNumber: number, message: Uint8Array | ProtobufWriter): this {
    return this.writeBytes(fieldNumber, message instanceof ProtobufWriter ? message.toBuffer() : message);
  }

  writeRaw(bytes: Uint8Array): this {
    this.#append(Buffer.from(bytes));
    return this;
  }

  toBuffer(): Buffer {
    return Buffer.concat(this.#chunks, this.#length);
  }

  toDelimitedBuffer(): Buffer {
    return encodeDelimitedMessage(this.toBuffer());
  }

  #writeVarintField(fieldNumber: number, value: bigint): void {
    this.#writeTag(fieldNumber, ProtobufWireType.VARINT);
    this.#append(encodeVarint(value));
  }

  #writeTag(fieldNumber: number, wireType: ProtobufWireType): void {
    validateFieldNumber(fieldNumber);
    this.#append(encodeVarint((BigInt(fieldNumber) << 3n) | BigInt(wireType)));
  }

  #append(bytes: Buffer): void {
    const newLength = this.#length + bytes.byteLength;
    if (!Number.isSafeInteger(newLength)) throw new RangeError('Protobuf message exceeds the safe integer range');
    if (bytes.byteLength === 0) return;
    this.#chunks.push(bytes);
    this.#length = newLength;
  }
}

/** Reads protobuf wire-format fields from a byte sequence. */
export class ProtobufReader {
  readonly #data: Buffer;
  #position = 0;

  constructor(data: Uint8Array) {
    this.#data = Buffer.from(data);
  }

  get position(): number {
    return this.#position;
  }

  get remaining(): number {
    return this.#data.byteLength - this.#position;
  }

  get isAtEnd(): boolean {
    return this.#position === this.#data.byteLength;
  }

  readRemainingBytes(): Buffer {
    const bytes = Buffer.from(this.#data.subarray(this.#position));
    this.#position = this.#data.byteLength;
    return bytes;
  }

  readRawVarint(): bigint {
    return this.#readVarint();
  }

  nextField(): ProtobufFieldTag | null {
    if (this.isAtEnd) return null;
    const tag = this.#readVarint();
    if (tag === 0n || tag > maximumUInt32) throw new IOException(`Invalid protobuf field tag: ${tag}`);
    const fieldNumber = Number(tag >> 3n);
    const wireType = Number(tag & 7n);
    validateFieldNumber(fieldNumber);
    if (wireType !== 0 && wireType !== 1 && wireType !== 2 && wireType !== 3 && wireType !== 4 && wireType !== 5) {
      throw new IOException(`Invalid protobuf wire type: ${wireType}`);
    }
    return { fieldNumber, wireType };
  }

  readInt32(tag: ProtobufFieldTag): number {
    this.#requireWireType(tag, ProtobufWireType.VARINT);
    return Number(BigInt.asIntN(32, this.#readVarint()));
  }

  readUInt32(tag: ProtobufFieldTag): number {
    this.#requireWireType(tag, ProtobufWireType.VARINT);
    const value = this.#readVarint();
    if (value > maximumUInt32) throw new IOException(`Protobuf uint32 value is out of range: ${value}`);
    return Number(value);
  }

  readInt64(tag: ProtobufFieldTag): bigint {
    this.#requireWireType(tag, ProtobufWireType.VARINT);
    return BigInt.asIntN(64, this.#readVarint());
  }

  readUInt64(tag: ProtobufFieldTag): bigint {
    this.#requireWireType(tag, ProtobufWireType.VARINT);
    return this.#readVarint();
  }

  readSInt32(tag: ProtobufFieldTag): number {
    this.#requireWireType(tag, ProtobufWireType.VARINT);
    const value = this.#readVarint();
    if (value > maximumUInt32) throw new IOException(`Protobuf sint32 value is out of range: ${value}`);
    const unsigned = Number(value);
    return (unsigned >>> 1) ^ -(unsigned & 1);
  }

  readSInt64(tag: ProtobufFieldTag): bigint {
    this.#requireWireType(tag, ProtobufWireType.VARINT);
    const value = this.#readVarint();
    if (value > maximumUInt64) throw new IOException(`Protobuf sint64 value is out of range: ${value}`);
    return (value >> 1n) ^ -(value & 1n);
  }

  readEnum(tag: ProtobufFieldTag): number {
    return this.readInt32(tag);
  }

  readBool(tag: ProtobufFieldTag): boolean {
    this.#requireWireType(tag, ProtobufWireType.VARINT);
    return this.#readVarint() !== 0n;
  }

  readFixed32(tag: ProtobufFieldTag): number {
    this.#requireWireType(tag, ProtobufWireType.FIXED32);
    this.#requireAvailable(4);
    const value = this.#data.readUInt32LE(this.#position);
    this.#position += 4;
    return value;
  }

  readSFixed32(tag: ProtobufFieldTag): number {
    this.#requireWireType(tag, ProtobufWireType.FIXED32);
    this.#requireAvailable(4);
    const value = this.#data.readInt32LE(this.#position);
    this.#position += 4;
    return value;
  }

  readFixed64(tag: ProtobufFieldTag): bigint {
    this.#requireWireType(tag, ProtobufWireType.FIXED64);
    this.#requireAvailable(8);
    const value = this.#data.readBigUInt64LE(this.#position);
    this.#position += 8;
    return value;
  }

  readSFixed64(tag: ProtobufFieldTag): bigint {
    this.#requireWireType(tag, ProtobufWireType.FIXED64);
    this.#requireAvailable(8);
    const value = this.#data.readBigInt64LE(this.#position);
    this.#position += 8;
    return value;
  }

  readFloat(tag: ProtobufFieldTag): number {
    this.#requireWireType(tag, ProtobufWireType.FIXED32);
    this.#requireAvailable(4);
    const value = this.#data.readFloatLE(this.#position);
    this.#position += 4;
    return value;
  }

  readDouble(tag: ProtobufFieldTag): number {
    this.#requireWireType(tag, ProtobufWireType.FIXED64);
    this.#requireAvailable(8);
    const value = this.#data.readDoubleLE(this.#position);
    this.#position += 8;
    return value;
  }

  readBytes(tag: ProtobufFieldTag): Buffer {
    this.#requireWireType(tag, ProtobufWireType.LENGTH_DELIMITED);
    return this.#readLengthDelimited();
  }

  readString(tag: ProtobufFieldTag): string {
    const bytes = this.readBytes(tag);
    try {
      return utf8Decoder.decode(bytes);
    } catch (error) {
      throw new IOException('Invalid UTF-8 in protobuf string', { cause: error });
    }
  }

  readMessage(tag: ProtobufFieldTag): ProtobufReader {
    return new ProtobufReader(this.readBytes(tag));
  }

  readDelimitedMessage(): ProtobufReader {
    return new ProtobufReader(this.#readLengthDelimited());
  }

  skipField(tag: ProtobufFieldTag): void {
    switch (tag.wireType) {
      case ProtobufWireType.VARINT:
        this.#readVarint();
        return;
      case ProtobufWireType.FIXED64:
        this.#skip(8);
        return;
      case ProtobufWireType.LENGTH_DELIMITED:
        this.#readLengthDelimited();
        return;
      case ProtobufWireType.START_GROUP:
        this.#skipGroup(tag.fieldNumber);
        return;
      case ProtobufWireType.END_GROUP:
        throw new IOException(`Unexpected protobuf end group for field ${tag.fieldNumber}`);
      case ProtobufWireType.FIXED32:
        this.#skip(4);
        return;
      default:
        throw new IOException(`Invalid protobuf wire type: ${tag.wireType}`);
    }
  }

  #readLengthDelimited(): Buffer {
    const length = this.#readVarint();
    if (length > BigInt(this.remaining)) {
      throw new EOFException(`Truncated protobuf length-delimited value: ${length} bytes requested, ${this.remaining} available`);
    }
    const end = this.#position + Number(length);
    const value = Buffer.from(this.#data.subarray(this.#position, end));
    this.#position = end;
    return value;
  }

  #readVarint(): bigint {
    let value = 0n;
    for (let index = 0; index < 10; index += 1) {
      if (this.#position >= this.#data.byteLength) throw new EOFException('Truncated protobuf varint');
      const byte = this.#data[this.#position++]!;
      if (index === 9 && byte > 1) throw new IOException('Protobuf varint exceeds 64 bits');
      value |= BigInt(byte & 0x7f) << BigInt(index * 7);
      if ((byte & 0x80) === 0) return value;
    }
    throw new IOException('Protobuf varint exceeds 10 bytes');
  }

  #skipGroup(fieldNumber: number): void {
    while (true) {
      const nested = this.nextField();
      if (nested === null) throw new EOFException(`Unterminated protobuf group for field ${fieldNumber}`);
      if (nested.wireType === ProtobufWireType.END_GROUP) {
        if (nested.fieldNumber !== fieldNumber) {
          throw new IOException(`Mismatched protobuf end group: expected ${fieldNumber}, received ${nested.fieldNumber}`);
        }
        return;
      }
      this.skipField(nested);
    }
  }

  #skip(length: number): void {
    this.#requireAvailable(length);
    this.#position += length;
  }

  #requireAvailable(length: number): void {
    if (length > this.remaining) throw new EOFException(`Truncated protobuf value: ${length} bytes requested, ${this.remaining} available`);
  }

  #requireWireType(tag: ProtobufFieldTag, expected: ProtobufWireType): void {
    validateFieldNumber(tag.fieldNumber);
    if (tag.wireType !== expected) {
      throw new IOException(`Protobuf field ${tag.fieldNumber} has wire type ${tag.wireType}; expected ${expected}`);
    }
  }
}

export function encodeDelimitedMessage(message: Uint8Array): Buffer {
  const bytes = Buffer.from(message);
  return Buffer.concat([encodeVarint(BigInt(bytes.byteLength)), bytes]);
}

/** Reads one length-prefixed protobuf message from a byte sequence. */
export function decodeDelimitedMessage(
  data: Uint8Array,
  offset = 0,
): { readonly message: Buffer; readonly nextOffset: number } | undefined {
  const bytes = Buffer.from(data);
  if (!Number.isSafeInteger(offset) || offset < 0 || offset > bytes.byteLength) {
    throw new RangeError(`Invalid protobuf delimited message offset: ${offset}`);
  }
  if (offset === bytes.byteLength) return undefined;

  let length = 0;
  let shift = 0;
  let position = offset;
  for (let index = 0; index < 5; index++) {
    if (position >= bytes.byteLength) {
      throw new EOFException('Truncated protobuf delimited message length');
    }
    const value = bytes[position++];
    if (value === undefined) throw new EOFException('Truncated protobuf delimited message length');
    if (index === 4 && value > 0x07) {
      throw new IOException('Protobuf delimited message length exceeds signed int32 range');
    }
    length |= (value & 0x7f) << shift;
    if ((value & 0x80) === 0) {
      if (length < 0) throw new IOException('Protobuf delimited message length exceeds signed int32 range');
      const end = position + length;
      if (end > bytes.byteLength) throw new EOFException('Truncated protobuf delimited message body');
      return { message: Buffer.from(bytes.subarray(position, end)), nextOffset: end };
    }
    shift += 7;
  }
  throw new IOException('Protobuf delimited message length exceeds five bytes');
}

function encodeVarint(value: bigint): Buffer {
  if (value < 0n || value > maximumUInt64) throw new RangeError(`Protobuf varint is outside uint64 range: ${value}`);
  const bytes = Buffer.allocUnsafe(10);
  let index = 0;
  let remaining = value;
  do {
    const hasMore = remaining >= 0x80n;
    bytes[index++] = Number(remaining & 0x7fn) | (hasMore ? 0x80 : 0);
    remaining >>= 7n;
  } while (remaining !== 0n);
  return bytes.subarray(0, index);
}

function validateFieldNumber(value: number): void {
  if (!Number.isInteger(value) || value < 1 || value > maximumFieldNumber) {
    throw new RangeError(`Protobuf field number must be between 1 and ${maximumFieldNumber}: ${value}`);
  }
}

function validateInt32(value: number): void {
  if (!Number.isInteger(value) || value < -0x80000000 || value > 0x7fffffff) {
    throw new RangeError(`Protobuf int32 value is out of range: ${value}`);
  }
}

function validateUInt32(value: number): void {
  if (!Number.isInteger(value) || value < 0 || value > 0xffffffff) {
    throw new RangeError(`Protobuf uint32 value is out of range: ${value}`);
  }
}

function toInt64(value: number | bigint): bigint {
  const result = typeof value === 'bigint' ? value : toSafeIntegerBigInt(value, 'int64');
  if (result < minimumInt64 || result > maximumInt64) {
    throw new RangeError(`Protobuf int64 value is out of range: ${result}`);
  }
  return result;
}

function toUInt64(value: number | bigint): bigint {
  const result = typeof value === 'bigint' ? value : toSafeIntegerBigInt(value, 'uint64');
  if (result < 0n || result > maximumUInt64) {
    throw new RangeError(`Protobuf uint64 value is out of range: ${result}`);
  }
  return result;
}

function toSafeIntegerBigInt(value: number, typeName: string): bigint {
  if (!Number.isSafeInteger(value)) throw new RangeError(`Protobuf ${typeName} number must be a safe integer: ${value}`);
  return BigInt(value);
}
