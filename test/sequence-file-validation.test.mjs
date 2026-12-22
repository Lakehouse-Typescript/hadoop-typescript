import { expect, it } from 'vitest';
import {
  DataInputBuffer, DataOutputBuffer, DefaultCodec, IntWritable, SequenceFileCompressionType,
  SequenceFileMetadata, SequenceFileReader, SequenceFileWriter, Text, WritableClassRegistry, WritableUtils,
} from '../src/common/io/index.js';

const options = { keyClass: Text, valueClass: IntWritable, syncMarker: Buffer.alloc(16, 0x42) };
function writeFile(compressionType, codec) {
  const writer = new SequenceFileWriter({ ...options, compressionType, codec });
  writer.append(new Text('k'), new IntWritable(7));
  writer.close();
  return writer.toBuffer();
}

it('validates SequenceFile versions and record boundaries', () => {
  const data = writeFile(SequenceFileCompressionType.NONE);
  const offset = new SequenceFileReader(data).getPosition();
  const version = Buffer.from(data);
  version[3] = 7;
  expect(() => new SequenceFileReader(version)).toThrow(/Unsupported SequenceFile version/);
  const blockWithoutCompression = Buffer.from(data);
  const header = new DataInputBuffer(data);
  header.skipBytes(4);
  WritableUtils.readString(header);
  WritableUtils.readString(header);
  blockWithoutCompression[header.getPosition()] = 0;
  blockWithoutCompression[header.getPosition() + 1] = 1;
  expect(() => new SequenceFileReader(blockWithoutCompression)).toThrow(/requires compression/);
  const keyLength = Buffer.from(data);
  keyLength.writeInt32BE(100, offset + 4);
  expect(() => new SequenceFileReader(keyLength).next()).toThrow(/Invalid SequenceFile key length/);
  const recordLength = Buffer.from(data);
  recordLength.writeInt32BE(data.length, offset);
  expect(() => new SequenceFileReader(recordLength).next()).toThrow(/exceeds the remaining input/);
  const reader = new SequenceFileReader(data);
  expect(reader.syncSeen()).toBe(false);
  expect(reader.next().value.get()).toBe(7);
});

it('checks metadata counts, text lengths and replacement', () => {
  const metadata = new SequenceFileMetadata([['author', 'old']]);
  metadata.set('author', 'new');
  expect(metadata.get('author').toString()).toBe('new');
  const truncated = new DataOutputBuffer();
  truncated.writeInt(1);
  WritableUtils.writeVInt(truncated, 10);
  truncated.writeByte(0);
  expect(() => metadata.readFields(new DataInputBuffer(truncated.toBuffer()))).toThrow(/Text length.*remaining input/);
  const count = new DataOutputBuffer();
  count.writeInt(1000001);
  const input = new DataInputBuffer(count.toBuffer());
  const withoutLength = new Proxy(input, { get(target, property) {
    if (property === 'available') return undefined;
    const value = Reflect.get(target, property, target);
    return typeof value === 'function' ? value.bind(target) : value;
  } });
  expect(() => metadata.readFields(withoutLength)).toThrow(/too many entries/);
  const longText = new DataOutputBuffer();
  longText.writeInt(1);
  WritableUtils.writeVInt(longText, 256 * 1024 * 1024 + 1);
  const unboundedInput = new DataInputBuffer(longText.toBuffer());
  const unbounded = new Proxy(unboundedInput, { get(target, property) {
    if (property === 'available') return undefined;
    const value = Reflect.get(target, property, target);
    return typeof value === 'function' ? value.bind(target) : value;
  } });
  expect(() => metadata.readFields(unbounded)).toThrow(/supported range/);
});

it('reports missing buffered codec operations in both directions', () => {
  const incomplete = { className: DefaultCodec.JAVA_CLASS_NAME, getDefaultExtension: () => '.deflate' };
  const writer = new SequenceFileWriter({ ...options, compressionType: SequenceFileCompressionType.RECORD, codec: incomplete });
  expect(() => writer.append(new Text('k'), new IntWritable(7))).toThrow(/buffered SequenceFile compression/);
  const data = writeFile(SequenceFileCompressionType.RECORD, new DefaultCodec());
  const reader = new SequenceFileReader(data, { compressionCodecs: [incomplete] });
  expect(() => reader.next()).toThrow(/buffered SequenceFile decompression/);
});

it.each(['key', 'value'])('checks the %s block length table against its payload', kind => {
  class IdentityCodec extends DefaultCodec {
    className = 'example.IdentityCodec';
    getDefaultExtension() { return '.identity'; }
    compressBuffer(data) { return Buffer.from(data); }
    decompressBuffer(data) { return Buffer.from(data); }
  }
  const codec = new IdentityCodec();
  const data = writeFile(SequenceFileCompressionType.BLOCK, codec);
  const header = new SequenceFileReader(data, { compressionCodecs: [codec] }).getPosition();
  const input = new DataInputBuffer(data);
  input.reset(data, header, data.length - header);
  expect(input.readInt()).toBe(-1);
  input.skipBytes(16);
  expect(WritableUtils.readVInt(input)).toBe(1);
  const blocks = [];
  for (let index = 0; index < 4; index++) {
    const length = WritableUtils.readVInt(input);
    blocks.push(input.getPosition());
    input.skipBytes(length);
  }
  const changed = Buffer.from(data);
  changed[blocks[kind === 'key' ? 0 : 2]] -= 1;
  const reader = new SequenceFileReader(changed, { compressionCodecs: [codec] });
  expect(() => reader.next()).toThrow(new RegExp(kind + ' lengths do not match'));
});

it('detects a Writable that leaves its record bytes unread', () => {
  class PartialText extends Text { readFields() {} }
  const registry = new WritableClassRegistry().register('example.PartialText', PartialText)
    .register('org.apache.hadoop.io.IntWritable', IntWritable);
  const writer = new SequenceFileWriter({ ...options, keyClass: PartialText, classRegistry: registry,
    compressionType: SequenceFileCompressionType.NONE });
  writer.append(new PartialText('key'), new IntWritable(1));
  writer.close();
  const reader = new SequenceFileReader(writer.toBuffer(), { classRegistry: registry });
  expect(() => reader.next()).toThrow(/key Writable left.*unread bytes/);
});
