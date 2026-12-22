import { expect, it } from 'vitest';
import {
  DataOutputBuffer, IntWritable, SequenceFileCompressionType, SequenceFileReader, Text, WritableClassRegistry,
} from '../src/common/io/index.js';

class LegacyKey extends Text {}
class LegacyValue extends IntWritable {}
const keyName = 'legacy.Clé漢😀';
const valueName = 'legacy.Value';
const registry = new WritableClassRegistry().register(keyName, LegacyKey).register(valueName, LegacyValue);
const legacyString = value => {
  const bytes = Buffer.isBuffer(value) ? value : Buffer.from(value);
  const size = Buffer.alloc(2);
  size.writeUInt16BE(bytes.length);
  return Buffer.concat([size, bytes]);
};

it.each([1, 2, 3])('reads version %i SequenceFiles with legacy class names', version => {
  const key = new DataOutputBuffer(), value = new DataOutputBuffer();
  new LegacyKey('record').write(key);
  new LegacyValue(42).write(value);
  const record = new DataOutputBuffer();
  record.writeInt(key.getLength() + value.getLength());
  record.writeInt(key.getLength());
  const data = Buffer.concat([
    Buffer.from([0x53, 0x45, 0x51, version]), legacyString(keyName), legacyString(valueName),
    ...(version > 2 ? [Buffer.from([0])] : []),
    ...(version > 1 ? [Buffer.alloc(16, 0x42)] : []),
    record.toBuffer(), key.toBuffer(), value.toBuffer(),
  ]);
  const reader = new SequenceFileReader(data, { classRegistry: registry });
  expect(reader.getKeyClassName()).toBe(keyName);
  expect(reader.getCompressionType()).toBe(SequenceFileCompressionType.NONE);
  const entry = reader.next();
  expect(entry.key.toString()).toBe('record');
  expect(entry.value.get()).toBe(42);
  expect(reader.next()).toBeNull();
  reader.close();
});

it.each([
  [[0xc2], /Truncated/], [[0xc2, 0x20], /continuation/],
  [[0xe1, 0x80], /Truncated/], [[0xe1, 0x80, 0x20], /continuation/],
  [[0xf0, 0x90, 0x80], /Truncated/], [[0xf0, 0x90, 0x20, 0x80], /continuation/],
  [[0xf4, 0x90, 0x80, 0x80], /code point/], [[0xff], /leading byte/],
])('rejects invalid legacy class name bytes %s', (bytes, message) => {
  const data = Buffer.concat([Buffer.from([0x53, 0x45, 0x51, 1]), legacyString(Buffer.from(bytes))]);
  expect(() => new SequenceFileReader(data)).toThrow(message);
});
