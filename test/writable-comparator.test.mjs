import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import {
  BooleanWritable, ByteWritable, BytesWritable, DoubleWritable, FloatWritable, IntWritable, LongWritable,
  NullWritable, ShortWritable, Text, VIntWritable, VLongWritable, WritableComparator, WritableUtils,
} from '../src/common/io/index.js';

const cases = [
  [BooleanWritable, [false, true]], [ByteWritable, [-128, -1, 0, 127]],
  [ShortWritable, [-32768, -1, 0, 32767]], [IntWritable, [-2147483648, -1, 0, 2147483647]],
  [LongWritable, [-(1n << 63n), -1n, 0n, (1n << 63n) - 1n]],
  [VIntWritable, [-113, -1, 0, 128]], [VLongWritable, [-(1n << 63n), 0n, 1n << 50n]],
  [FloatWritable, [-Infinity, -1.5, -0, 0, 2.25, Infinity, NaN]],
  [DoubleWritable, [-Infinity, -Math.PI, -0, 0, Math.PI, Infinity, NaN]],
  [Text, ['', 'a', 'a'.repeat(150), 'é', '🐘']],
  [BytesWritable, [Buffer.alloc(0), Buffer.from([0]), Buffer.from([0, 255]), Buffer.from([255])]],
];

it.each(cases)('compares serialized %s values like their writable objects', (Type, values) => {
  const comparator = WritableComparator.get(Type);
  const objects = values.map(value => new Type(value));
  const packed = objects.map(value => {
    const bytes = WritableUtils.toByteArray(value);
    return { bytes: Buffer.concat([Buffer.from([17]), bytes, Buffer.from([23])]), length: bytes.length };
  });
  for (let i = 0; i < objects.length; i++) for (let j = 0; j < objects.length; j++) {
    const left = packed[i], right = packed[j];
    const expected = Math.sign(objects[i].compareTo(objects[j]));
    expect(Math.sign(comparator.compare(objects[i], objects[j]))).toBe(expected);
    expect(Math.sign(comparator.compare(left.bytes, 1, left.length, right.bytes, 1, right.length))).toBe(expected);
  }
});

it('validates byte ranges and reads numeric values from slices', () => {
  const bytes = Buffer.from([0xff, 0x80, 0x00, 0x00, 0x00, 0x3f, 0x80, 0x00, 0x00]);
  expect(WritableComparator.hashBytes(bytes, 0, 2)).toBe(802);
  expect(WritableComparator.readFloat(bytes, 5)).toBe(1);
  const double = Buffer.alloc(10); double.writeDoubleBE(Math.PI, 1);
  expect(WritableComparator.readDouble(double, 1)).toBe(Math.PI);
  const encoded = WritableUtils.toByteArray(new VLongWritable(-(1n << 40n)));
  expect(WritableComparator.readVLong(Buffer.concat([Buffer.from([0]), encoded]), 1)).toBe(-(1n << 40n));
  expect(WritableComparator.readVInt(encoded, 0)).toBe(0);
  expect(WritableComparator.compareBytes(Buffer.from('ab'), 0, 2, Buffer.from('abc'), 0, 3)).toBeLessThan(0);
  expect(() => WritableComparator.hashBytes(bytes, -1, 2)).toThrow(RangeError);
  expect(() => WritableComparator.readDouble(bytes, 2)).toThrow(RangeError);
  expect(() => WritableComparator.get(IntWritable).compareRaw(bytes, 0, 2, bytes, 0, 4)).toThrow(/expected at least/);
  expect(WritableComparator.get(NullWritable).compareRaw(bytes, 0, 0, bytes, 0, 0)).toBe(0);
});

it('supports configurable comparators and rejects missing key factories', () => {
  const configuration = new Configuration();
  const generic = new WritableComparator(undefined, configuration);
  expect(generic.getConf()).toBe(configuration);
  expect(() => generic.newKey()).toThrow(/no key class/);
  expect(() => generic.compareRaw(Buffer.alloc(0), 0, 0, Buffer.alloc(0), 0, 0)).toThrow(/key class/);
  const typed = new WritableComparator(Text, configuration);
  expect(typed.getKeyClass()).toBe(Text);
  expect(typed.newKey()).toBeInstanceOf(Text);
  expect(() => typed.compare(Buffer.alloc(1), 0)).toThrow(RangeError);
  expect(() => typed.compare(new Text('a'), 0)).toThrow(TypeError);
  const registered = WritableComparator.get(Text, configuration);
  expect(registered.getConf()).toBe(configuration);
});
