import { formatJavaDouble, formatJavaFloat } from '../java-number.js';
import type { DataInput, DataOutput } from './data.js';
import { IOException } from './errors.js';
import { WritableUtils } from './writable-utils.js';
import type { WritableComparable } from './writable.js';

export class BooleanWritable implements WritableComparable<BooleanWritable> {
  #value: boolean;

  constructor(value = false) {
    this.#value = value;
  }

  get(): boolean {
    return this.#value;
  }

  set(value: boolean): void {
    this.#value = value;
  }

  write(output: DataOutput): void {
    output.writeBoolean(this.#value);
  }

  readFields(input: DataInput): void {
    this.#value = input.readBoolean();
  }

  compareTo(other: BooleanWritable): number {
    return Number(this.#value) - Number(other.#value);
  }

  equals(other: unknown): boolean {
    return other instanceof BooleanWritable && other.#value === this.#value;
  }

  hashCode(): number {
    return this.#value ? 0 : 1;
  }

  toString(): string {
    return String(this.#value);
  }

  static read(input: DataInput): BooleanWritable {
    const value = new BooleanWritable();
    value.readFields(input);
    return value;
  }
}

export class ByteWritable implements WritableComparable<ByteWritable> {
  #value: number;

  constructor(value = 0) {
    this.#value = toSignedInteger(value, -128, 127, 'byte');
  }

  get(): number {
    return this.#value;
  }

  set(value: number): void {
    this.#value = toSignedInteger(value, -128, 127, 'byte');
  }

  write(output: DataOutput): void {
    output.writeByte(this.#value);
  }

  readFields(input: DataInput): void {
    this.#value = input.readByte();
  }

  compareTo(other: ByteWritable): number {
    return this.#value - other.#value;
  }

  equals(other: unknown): boolean {
    return other instanceof ByteWritable && other.#value === this.#value;
  }

  hashCode(): number {
    return this.#value;
  }

  toString(): string {
    return String(this.#value);
  }

  static read(input: DataInput): ByteWritable {
    const value = new ByteWritable();
    value.readFields(input);
    return value;
  }
}

export class ShortWritable implements WritableComparable<ShortWritable> {
  #value: number;

  constructor(value = 0) {
    this.#value = toSignedInteger(value, -0x8000, 0x7fff, 'short');
  }

  get(): number {
    return this.#value;
  }

  set(value: number): void {
    this.#value = toSignedInteger(value, -0x8000, 0x7fff, 'short');
  }

  write(output: DataOutput): void {
    output.writeShort(this.#value);
  }

  readFields(input: DataInput): void {
    this.#value = input.readShort();
  }

  compareTo(other: ShortWritable): number {
    return this.#value - other.#value;
  }

  equals(other: unknown): boolean {
    return other instanceof ShortWritable && other.#value === this.#value;
  }

  hashCode(): number {
    return this.#value;
  }

  toString(): string {
    return String(this.#value);
  }

  static read(input: DataInput): ShortWritable {
    const value = new ShortWritable();
    value.readFields(input);
    return value;
  }
}

export class IntWritable implements WritableComparable<IntWritable> {
  #value: number;

  constructor(value = 0) {
    this.#value = toSignedInteger(value, -0x80000000, 0x7fffffff, 'int');
  }

  get(): number {
    return this.#value;
  }

  set(value: number): void {
    this.#value = toSignedInteger(value, -0x80000000, 0x7fffffff, 'int');
  }

  write(output: DataOutput): void {
    output.writeInt(this.#value);
  }

  readFields(input: DataInput): void {
    this.#value = input.readInt();
  }

  compareTo(other: IntWritable): number {
    return this.#value < other.#value ? -1 : this.#value > other.#value ? 1 : 0;
  }

  equals(other: unknown): boolean {
    return other instanceof IntWritable && other.#value === this.#value;
  }

  hashCode(): number {
    return this.#value;
  }

  toString(): string {
    return String(this.#value);
  }

  static read(input: DataInput): IntWritable {
    const value = new IntWritable();
    value.readFields(input);
    return value;
  }
}

export class LongWritable implements WritableComparable<LongWritable> {
  #value: bigint;

  constructor(value: number | bigint = 0n) {
    this.#value = toLong(value);
  }

  get(): bigint {
    return this.#value;
  }

  set(value: number | bigint): void {
    this.#value = toLong(value);
  }

  write(output: DataOutput): void {
    output.writeLong(this.#value);
  }

  readFields(input: DataInput): void {
    this.#value = input.readLong();
  }

  compareTo(other: LongWritable): number {
    return this.#value < other.#value ? -1 : this.#value > other.#value ? 1 : 0;
  }

  equals(other: unknown): boolean {
    return other instanceof LongWritable && other.#value === this.#value;
  }

  hashCode(): number {
    return Number(BigInt.asIntN(32, this.#value));
  }

  toString(): string {
    return this.#value.toString();
  }

  static read(input: DataInput): LongWritable {
    const value = new LongWritable();
    value.readFields(input);
    return value;
  }
}

export class VIntWritable implements WritableComparable<VIntWritable> {
  #value: number;

  constructor(value = 0) {
    this.#value = toSignedInteger(value, -0x80000000, 0x7fffffff, 'VInt');
  }

  get(): number {
    return this.#value;
  }

  set(value: number): void {
    this.#value = toSignedInteger(value, -0x80000000, 0x7fffffff, 'VInt');
  }

  write(output: DataOutput): void {
    WritableUtils.writeVInt(output, this.#value);
  }

  readFields(input: DataInput): void {
    this.#value = WritableUtils.readVInt(input);
  }

  compareTo(other: VIntWritable): number {
    return this.#value < other.#value ? -1 : this.#value > other.#value ? 1 : 0;
  }

  equals(other: unknown): boolean {
    return other instanceof VIntWritable && other.#value === this.#value;
  }

  hashCode(): number {
    return this.#value;
  }

  toString(): string {
    return String(this.#value);
  }

  static read(input: DataInput): VIntWritable {
    const value = new VIntWritable();
    value.readFields(input);
    return value;
  }
}

export class VLongWritable implements WritableComparable<VLongWritable> {
  #value: bigint;

  constructor(value: number | bigint = 0n) {
    this.#value = toLong(value);
  }

  get(): bigint {
    return this.#value;
  }

  set(value: number | bigint): void {
    this.#value = toLong(value);
  }

  write(output: DataOutput): void {
    WritableUtils.writeVLong(output, this.#value);
  }

  readFields(input: DataInput): void {
    this.#value = WritableUtils.readVLong(input);
  }

  compareTo(other: VLongWritable): number {
    return this.#value < other.#value ? -1 : this.#value > other.#value ? 1 : 0;
  }

  equals(other: unknown): boolean {
    return other instanceof VLongWritable && other.#value === this.#value;
  }

  hashCode(): number {
    return Number(BigInt.asIntN(32, this.#value));
  }

  toString(): string {
    return this.#value.toString();
  }

  static read(input: DataInput): VLongWritable {
    const value = new VLongWritable();
    value.readFields(input);
    return value;
  }
}

export class FloatWritable implements WritableComparable<FloatWritable> {
  #value: number;

  constructor(value = 0) {
    this.#value = Math.fround(value);
  }

  get(): number {
    return this.#value;
  }

  set(value: number): void {
    this.#value = Math.fround(value);
  }

  write(output: DataOutput): void {
    output.writeFloat(this.#value);
  }

  readFields(input: DataInput): void {
    this.#value = input.readFloat();
  }

  compareTo(other: FloatWritable): number {
    return compareNumbers(this.#value, other.#value);
  }

  equals(other: unknown): boolean {
    return other instanceof FloatWritable && other.#value === this.#value;
  }

  hashCode(): number {
    if (Number.isNaN(this.#value)) return 0x7fc0_0000;
    const buffer = Buffer.allocUnsafe(4);
    buffer.writeFloatBE(this.#value);
    return buffer.readInt32BE(0);
  }

  toString(): string {
    return formatJavaFloat(this.#value);
  }

  static read(input: DataInput): FloatWritable {
    const value = new FloatWritable();
    value.readFields(input);
    return value;
  }
}

export class DoubleWritable implements WritableComparable<DoubleWritable> {
  #value: number;

  constructor(value = 0) {
    this.#value = value;
  }

  get(): number {
    return this.#value;
  }

  set(value: number): void {
    this.#value = value;
  }

  write(output: DataOutput): void {
    output.writeDouble(this.#value);
  }

  readFields(input: DataInput): void {
    this.#value = input.readDouble();
  }

  compareTo(other: DoubleWritable): number {
    return compareNumbers(this.#value, other.#value);
  }

  equals(other: unknown): boolean {
    return other instanceof DoubleWritable && other.#value === this.#value;
  }

  hashCode(): number {
    if (Number.isNaN(this.#value)) return 0;
    const buffer = Buffer.allocUnsafe(8);
    buffer.writeDoubleBE(this.#value);
    return buffer.readInt32BE(4);
  }

  toString(): string {
    return formatJavaDouble(this.#value);
  }

  static read(input: DataInput): DoubleWritable {
    const value = new DoubleWritable();
    value.readFields(input);
    return value;
  }
}

export function compareNumbers(left: number, right: number): number {
  if (left < right) return -1;
  if (left > right) return 1;
  if (Number.isNaN(left)) return Number.isNaN(right) ? 0 : 1;
  if (Number.isNaN(right)) return -1;
  if (Object.is(left, -0) && Object.is(right, 0)) return -1;
  if (Object.is(left, 0) && Object.is(right, -0)) return 1;
  return 0;
}

function toSignedInteger(value: number, minimum: number, maximum: number, name: string): number {
  if (!Number.isInteger(value) || value < minimum || value > maximum) {
    throw new RangeError(`${name} is outside the signed range ${minimum}..${maximum}: ${value}`);
  }
  return value;
}

function toLong(value: number | bigint): bigint {
  if (typeof value === 'bigint') {
    if (value < -(1n << 63n) || value > (1n << 63n) - 1n) throw new RangeError(`Long is outside the signed 64-bit range: ${value}`);
    return value;
  }
  if (!Number.isSafeInteger(value)) throw new RangeError(`Long number must be a safe integer: ${value}`);
  return BigInt(value);
}
