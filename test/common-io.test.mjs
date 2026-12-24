import { describe, expect, it } from 'vitest';
import {
  BooleanWritable, ByteWritable, BytesWritable, ChecksumType, CRC32, CRC32C,
  DataChecksum, DataInputBuffer, DataOutputBuffer, DoubleWritable, EOFException,
  FloatWritable, IntWritable, IOException, LongWritable, MD5Hash, NullWritable,
  ShortWritable, Text, UTFDataFormatException, VIntWritable, VLongWritable,
  WritableComparator, WritableUtils, combineCrc32, compareNumbers, decodeModifiedUtf8,
} from '../src/common/io/index.js';

const inputOf = (...values) => new DataInputBuffer(WritableUtils.toByteArray(...values));

describe('Hadoop data buffers', () => {
  it('writes, patches, reads and resets primitive values', () => {
    const out = new DataOutputBuffer(0);
    out.writeBoolean(true);
    out.writeBoolean(false);
    out.writeByte(-128);
    out.writeByte(255);
    out.writeShort(-32768);
    out.writeShort(65535);
    out.writeChar(0x1234);
    const patch = out.getLength();
    out.writeInt(0);
    out.writeInt(-123456, patch);
    out.writeLong(-(1n << 63n));
    out.writeLong(42);
    out.writeFloat(1.5);
    out.writeDouble(-Math.PI);
    out.writeBytes('A\u0102');
    out.writeChars('A\u0102');
    out.writeUTF('a\0é漢😀');
    out.write(Buffer.from('abcd'), 1, 2);
    out.writeFrom(new DataInputBuffer(Buffer.from('xyz')), 3);
    const data = out.toBuffer();
    expect(data.length).toBe(out.getLength());
    expect(out.getData().length).toBeGreaterThanOrEqual(data.length);
    const input = new DataInputBuffer(data);
    expect(input.readBoolean()).toBe(true);
    expect(input.readBoolean()).toBe(false);
    expect(input.readByte()).toBe(-128);
    expect(input.readUnsignedByte()).toBe(255);
    expect(input.readShort()).toBe(-32768);
    expect(input.readUnsignedShort()).toBe(65535);
    expect(input.readChar()).toBe(0x1234);
    expect(input.readInt()).toBe(-123456);
    expect(input.readLong()).toBe(-(1n << 63n));
    expect(input.readLong()).toBe(42n);
    expect(input.readFloat()).toBe(1.5);
    expect(input.readDouble()).toBe(-Math.PI);
    const raw = Buffer.alloc(2);
    input.readFully(raw);
    expect(raw).toEqual(Buffer.from([0x41, 2]));
    expect(input.readChar()).toBe(0x41);
    expect(input.readChar()).toBe(0x102);
    expect(input.readUTF()).toBe('a\0é漢😀');
    const tail = Buffer.alloc(7);
    input.readFully(tail, 1, 2);
    expect(input.skipBytes(1)).toBe(1);
    input.readFully(tail, 3, 2);
    expect(tail).toEqual(Buffer.from([0, 98, 99, 121, 122, 0, 0]));
    expect(input.available()).toBe(0);
    expect(() => input.readByte()).toThrow(EOFException);
    input.reset(data, 2, 2);
    expect(input.getPosition()).toBe(2);
    expect(input.getLength()).toBe(4);
    expect(input.getData()).toEqual(data);
    expect(input.skipBytes(99)).toBe(2);
    input.reset(data, 1);
    expect(input.readBoolean()).toBe(true);
    out.reset();
    expect(out.toBuffer()).toHaveLength(0);
    expect(data.length).toBeGreaterThan(0);
  });

  it('uses Java modified UTF-8 and rejects invalid ranges and encodings', () => {
    const out = new DataOutputBuffer();
    out.writeUTF('\0Aé漢😀');
    expect(out.toBuffer().toString('hex')).toBe('000ec08041c3a9e6bca2eda0bdedb880');
    expect(decodeModifiedUtf8(out.toBuffer(), 2, 14)).toBe('\0Aé漢😀');
    for (const bytes of [[0], [0xc2], [0xc2, 0x41], [0xe1, 0x80], [0xe1, 0x41, 0x80], [0xf0, 0x90, 0x80, 0x80]]) {
      expect(() => decodeModifiedUtf8(Buffer.from(bytes), 0, bytes.length)).toThrow(UTFDataFormatException);
    }
    expect(() => decodeModifiedUtf8(Buffer.alloc(1), 1, 1)).toThrow(RangeError);
    expect(() => out.writeUTF('x'.repeat(65536))).toThrow(IOException);
    expect(() => new DataOutputBuffer(-1)).toThrow(RangeError);
    expect(() => out.write(Buffer.alloc(1), -1)).toThrow(RangeError);
    expect(() => out.writeFrom(new DataInputBuffer(), -1)).toThrow(RangeError);
    expect(() => out.writeByte(0.5)).toThrow(RangeError);
    expect(() => out.writeShort(NaN)).toThrow(RangeError);
    expect(() => out.writeInt(2, 999)).toThrow(RangeError);
    expect(() => out.writeInt(2 ** 31)).toThrow(RangeError);
    expect(() => out.writeLong(1n << 63n)).toThrow(RangeError);
    expect(() => out.writeLong(0.5)).toThrow(RangeError);
    const input = new DataInputBuffer(Buffer.alloc(1));
    expect(() => input.reset(Buffer.alloc(2), 1, 2)).toThrow(RangeError);
    expect(() => input.readFully(Buffer.alloc(1), 1, 1)).toThrow(RangeError);
    expect(() => input.skipBytes(-1)).toThrow(RangeError);
    expect(() => input.readUTF()).toThrow(EOFException);
  });
});

describe('Hadoop variable integers', () => {
  it('matches Java encodings and round trips signed 64-bit boundaries', () => {
    const cases = [
      [0n, '00'], [127n, '7f'], [-112n, '90'], [-1n, 'ff'],
      [128n, '8f80'], [255n, '8fff'], [256n, '8e0100'],
      [-113n, '8770'], [-256n, '87ff'], [-257n, '860100'],
      [-(1n << 63n), '807fffffffffffffff'], [(1n << 63n) - 1n, '887fffffffffffffff'],
    ];
    for (const [value, hex] of cases) {
      const out = new DataOutputBuffer();
      WritableUtils.writeVLong(out, value);
      expect(out.toBuffer().toString('hex')).toBe(hex);
      expect(WritableUtils.getVIntSize(value)).toBe(out.getLength());
      expect(WritableUtils.decodeVIntSize(out.toBuffer()[0])).toBe(out.getLength());
      expect(WritableUtils.readVLong(new DataInputBuffer(out.toBuffer()))).toBe(value);
    }
    expect(WritableUtils.isNegativeVInt(0xff)).toBe(true);
    expect(WritableUtils.isNegativeVInt(0x8f)).toBe(false);
    for (const value of [-2147483648, -113, -112, 0, 127, 128, 2147483647]) {
      const out = new DataOutputBuffer();
      WritableUtils.writeVInt(out, value);
      expect(WritableUtils.readVInt(new DataInputBuffer(out.toBuffer()))).toBe(value);
    }
  });

  it('writes Text strings with the bytes Java writes', () => {
    for (const [value, bytes, length] of [
      ['', '00', 0], ['a', '0161', 1], ['héllo', '0668c3a96c6c6f', 6], ['\u{1f600}', '04f09f9880', 4],
      ['\ud83d', '013f', 1], ['\ude00x', '023f78', 2],
    ]) {
      const out = new DataOutputBuffer();
      expect(Text.writeString(out, value)).toBe(length);
      expect(out.toBuffer().toString('hex')).toBe(bytes);
      expect(new Text(value).getBytes().toString('hex')).toBe(bytes.slice(2));
    }
    const encoded = Buffer.from('0668c3a96c6c6f', 'hex');
    expect(Text.readString(new DataInputBuffer(encoded))).toBe('héllo');
    expect(Text.readString(new DataInputBuffer(encoded), 6)).toBe('héllo');
    expect(() => Text.readString(new DataInputBuffer(encoded), 5)).toThrow(IOException);
    expect(() => Text.readString(new DataInputBuffer(Buffer.from([0xff])))).toThrow(IOException);
    expect(() => Text.readString(new DataInputBuffer(Buffer.from('0568656c6c', 'hex')))).toThrow(EOFException);
  });

  it('writes nullable strings with the bytes Java writes', () => {
    for (const [value, bytes, read = value] of [
      ['', '00000000'], ['a', '0000000161'], ['héllo', '0000000668c3a96c6c6f'], [null, 'ffffffff'],
      ['\ude00x', '000000023f78', '?x'],
    ]) {
      const out = new DataOutputBuffer();
      WritableUtils.writeString(out, value);
      expect(out.toBuffer().toString('hex')).toBe(bytes);
      expect(WritableUtils.readString(new DataInputBuffer(out.toBuffer()))).toBe(read);
    }
    const input = (hex) => new DataInputBuffer(Buffer.from(hex, 'hex'));
    expect(() => WritableUtils.readString(input('fffffffe'))).toThrow(IOException);
    expect(() => WritableUtils.readString(input('0000000161'), 0)).toThrow(IOException);
    expect(() => WritableUtils.readString(input('0000000261'))).toThrow(EOFException);
  });

  it('validates lengths, ranges, truncation and safe strings', () => {
    const out = new DataOutputBuffer();
    Text.writeString(out, 'héllo');
    expect(WritableUtils.readStringSafely(new DataInputBuffer(out.toBuffer()), 6)).toBe('héllo');
    expect(() => WritableUtils.readStringSafely(new DataInputBuffer(out.toBuffer()), 5)).toThrow(IOException);
    expect(() => WritableUtils.readStringSafely(new DataInputBuffer(), -1)).toThrow(RangeError);
    const vint = new DataOutputBuffer();
    WritableUtils.writeVLong(vint, 1n << 40n);
    expect(() => WritableUtils.readVInt(new DataInputBuffer(vint.toBuffer()))).toThrow(IOException);
    expect(() => WritableUtils.readVIntInRange(new DataInputBuffer(vint.toBuffer()), 0, 5)).toThrow(IOException);
    expect(() => WritableUtils.readVIntInRange(new DataInputBuffer(), 5, 0)).toThrow(RangeError);
    expect(WritableUtils.readVIntInRange(new DataInputBuffer(Buffer.from([5])), 0, 5)).toBe(5);
    expect(() => WritableUtils.writeVInt(out, 2 ** 31)).toThrow(RangeError);
    expect(() => WritableUtils.writeVLong(out, 1n << 63n)).toThrow(RangeError);
    expect(() => WritableUtils.getVIntSize(1.5)).toThrow(RangeError);
    expect(() => WritableUtils.decodeVIntSize(256)).toThrow(RangeError);
    expect(() => WritableUtils.readVLong(new DataInputBuffer(Buffer.from([0x80])))).toThrow(EOFException);
    const input = new DataInputBuffer(Buffer.from('abcd'));
    WritableUtils.skipFully(input, 3);
    expect(input.readByte()).toBe(100);
    expect(() => WritableUtils.skipFully(input, 1)).toThrow(IOException);
    expect(() => WritableUtils.skipFully(input, -1)).toThrow(RangeError);
  });
});

describe('Hadoop writables', () => {
  const cases = [
    [BooleanWritable, true, false], [ByteWritable, -128, 127], [ShortWritable, -32768, 32767],
    [IntWritable, -2147483648, 2147483647], [LongWritable, -(1n << 63n), 7n],
    [VIntWritable, -113, 128], [VLongWritable, -(1n << 63n), 1n << 60n],
    [FloatWritable, -1.5, 2.25], [DoubleWritable, -Math.PI, Math.PI],
  ];
  it.each(cases)('%s preserves values and comparison across serialization', (Type, first, second) => {
    const value = new Type(first);
    const copy = Type.read(inputOf(value));
    expect(copy.get()).toBe(first);
    expect(copy.equals(value)).toBe(true);
    expect(copy.equals({})).toBe(false);
    expect(copy.hashCode()).toBe(value.hashCode());
    expect(copy.toString()).toBe(String(first));
    expect(copy.compareTo(value)).toBe(0);
    copy.set(second);
    expect(copy.equals(value)).toBe(false);
    expect(Math.sign(value.compareTo(copy))).toBe(first < second ? -1 : 1);
  });

  it('validates integer ranges and orders NaN and signed zero', () => {
    expect(() => new ByteWritable(128)).toThrow(RangeError);
    expect(() => new ShortWritable(32768)).toThrow(RangeError);
    expect(() => new IntWritable(2 ** 31)).toThrow(RangeError);
    expect(() => new VIntWritable(0.5)).toThrow(RangeError);
    expect(() => new LongWritable(1n << 63n)).toThrow(RangeError);
    expect(() => new VLongWritable(Number.MAX_SAFE_INTEGER + 1)).toThrow(RangeError);
    expect(compareNumbers(NaN, NaN)).toBe(0);
    expect(compareNumbers(NaN, 1)).toBe(1);
    expect(compareNumbers(1, NaN)).toBe(-1);
    expect(compareNumbers(-0, 0)).toBe(-1);
    expect(compareNumbers(0, -0)).toBe(1);
    expect(compareNumbers(2, 1)).toBe(1);
  });

  it('copies and compares byte and UTF-8 values', () => {
    const bytes = new BytesWritable(Buffer.from([1, 2, 255]), 2);
    expect(bytes.getCapacity()).toBe(3);
    expect(bytes.copyBytes()).toEqual(Buffer.from([1, 2]));
    bytes.setSize(5);
    expect(bytes.getLength()).toBe(5);
    bytes.set(Buffer.from([0, 2, 3]), 1, 2);
    expect(bytes.toString()).toBe('02 03');
    const copy = BytesWritable.read(inputOf(bytes));
    expect(copy.equals(bytes)).toBe(true);
    expect(copy.hashCode()).toBe(bytes.hashCode());
    expect(copy.compareTo(new BytesWritable(Buffer.from([2, 4])))).toBeLessThan(0);
    expect(copy.compareTo(new BytesWritable(Buffer.from([2])))).toBeGreaterThan(0);
    expect(copy.equals(new BytesWritable())).toBe(false);
    expect(() => bytes.setSize(-1)).toThrow(RangeError);
    expect(() => bytes.set(Buffer.alloc(1), 2)).toThrow(RangeError);
    expect(() => BytesWritable.read(new DataInputBuffer(Buffer.from('ffffffff', 'hex')))).toThrow(IOException);

    const text = new Text('héllo');
    const serialized = WritableUtils.toByteArray(text);
    expect(Text.read(new DataInputBuffer(serialized)).toString()).toBe('héllo');
    expect(Text.decode(Text.encode('你好'))).toBe('你好');
    expect(Text.decode(Buffer.from('abc'), 1, 2)).toBe('bc');
    expect(text.getLength()).toBe(6);
    expect(text.getBytes()).toEqual(Buffer.from('héllo'));
    expect(text.equals(new Text('héllo'))).toBe(true);
    expect(text.hashCode()).toBe(new Text('héllo').hashCode());
    expect(new Text('a').compareTo(new Text('ab'))).toBeLessThan(0);
    expect(new Text('b').compareTo(new Text('a'))).toBeGreaterThan(0);
    text.set(Buffer.from('abc'), 1, 2);
    expect(text.toString()).toBe('bc');
    text.set('done');
    expect(() => text.set('bad', 1)).toThrow(RangeError);
    expect(() => Text.decode(Buffer.alloc(1), 1, 1)).toThrow(RangeError);
    expect(() => text.write(new DataOutputBuffer(), 2)).toThrow(IOException);
    expect(() => text.readFields(new DataInputBuffer(serialized), 6)).toThrow(IOException);
    expect(() => Text.read(new DataInputBuffer(Buffer.from([0xff])))).toThrow(IOException);
  });

  it('supports null values and Java MD5 hashes', () => {
    const nothing = NullWritable.get();
    expect(NullWritable.get()).toBe(nothing);
    expect(nothing.equals(NullWritable.get())).toBe(true);
    expect(nothing.compareTo(nothing)).toBe(0);
    expect(nothing.hashCode()).toBe(0);
    expect(WritableUtils.toByteArray(nothing)).toHaveLength(0);
    const hash = MD5Hash.digest('abc');
    expect(hash.toString()).toBe('900150983cd24fb0d6963f7d28e17f72');
    const copy = MD5Hash.read(inputOf(hash));
    expect(copy.equals(hash)).toBe(true);
    expect(copy.halfDigest()).toBe(hash.halfDigest());
    expect(copy.quarterDigest()).toBe(hash.hashCode());
    expect(copy.compareTo(hash)).toBe(0);
    copy.setDigest('00000000000000000000000000000000');
    expect(copy.compareTo(hash)).toBeLessThan(0);
    copy.set(hash);
    expect(copy.equals(hash)).toBe(true);
    expect(() => new MD5Hash('invalid')).toThrow(IOException);
    expect(() => new MD5Hash(Buffer.alloc(15))).toThrow(RangeError);
  });

  it('reads and compares raw writable bytes', () => {
    const bytes = Buffer.from('ff010203040506070809', 'hex');
    expect(WritableComparator.readUnsignedShort(bytes, 1)).toBe(0x102);
    expect(WritableComparator.readInt(bytes, 1)).toBe(0x1020304);
    expect(WritableComparator.readLong(bytes, 1)).toBe(0x102030405060708n);
    expect(WritableComparator.compareBytes(Buffer.from('abc'), 0, 3, Buffer.from('abd'), 0, 3)).toBeLessThan(0);
    expect(WritableComparator.hashBytes(Buffer.from('abc'), 3)).toBe(new Text('abc').hashCode());
    expect(() => WritableComparator.readInt(bytes, 12)).toThrow(RangeError);
  });
});

describe('Hadoop checksums', () => {
  it.each([[ChecksumType.CRC32, CRC32, 0xcbf43926], [ChecksumType.CRC32C, CRC32C, 0xe3069283]])(
    'computes and combines checksum type %s', (type, Crc, expected) => {
      const data = Buffer.from('123456789');
      const crc = (value) => new Crc().update(value).digest();
      expect(crc(data)).toBe(expected);
      expect(new Crc().update(data, 0, 4).update(data, 4).digest()).toBe(expected);
      expect(combineCrc32(crc(data.subarray(0, 4)), crc(data.subarray(4)), 5n, type)).toBe(expected);
      expect(combineCrc32(expected, 0, 0n, type)).toBe(expected);
      expect(() => new Crc().update(data, -1)).toThrow(RangeError);
      const checksum = new DataChecksum(type, 4);
      expect(checksum.getChecksumType()).toBe(type);
      expect(checksum.getBytesPerChecksum()).toBe(4);
      expect(checksum.getChecksumSize()).toBe(4);
      expect(checksum.getChecksumSizeForData(9)).toBe(12);
      const sums = checksum.computeChunkedSums(data);
      expect(() => checksum.verifyChunkedSums(data, sums, 100)).not.toThrow();
      const corrupt = Buffer.from(data);
      corrupt[5] ^= 1;
      try {
        checksum.verifyChunkedSums(corrupt, sums, 100n);
        throw new Error('Expected a checksum failure');
      } catch (error) {
        expect(error.name).toBe('ChecksumException');
        expect(error.position).toBe(104n);
      }
      expect(() => checksum.verifyChunkedSums(data, sums.subarray(1))).toThrow(IOException);
      expect(() => checksum.verifyChunkedSums(data, sums, -1)).toThrow(RangeError);
      expect(() => checksum.verifyChunkedSums(data, sums, 0.5)).toThrow(RangeError);
    });
  it('handles null checksums and invalid parameters', () => {
    const checksum = new DataChecksum(ChecksumType.NULL, 512);
    expect(checksum.getChecksumSize()).toBe(0);
    expect(checksum.computeChunkedSums(Buffer.from('abc'))).toHaveLength(0);
    checksum.verifyChunkedSums(Buffer.from('abc'), Buffer.alloc(0));
    expect(() => new DataChecksum(8, 1)).toThrow(RangeError);
    expect(() => new DataChecksum(1, 0)).toThrow(RangeError);
    expect(() => checksum.getChecksumSizeForData(-1)).toThrow(RangeError);
    expect(() => combineCrc32(0, 0, -1n, 1)).toThrow(RangeError);
    expect(() => combineCrc32(0, 0, 0n, 0)).toThrow(RangeError);
  });
});
