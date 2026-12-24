import { describe, expect, it } from 'vitest';
import {
  BooleanWritable, BytesWritable, DataInputBuffer, DataOutputBuffer, DoubleWritable, FloatWritable, IntWritable, LongWritable,
  MapWritable, ObjectWritable, ObjectWritableTypes as types, SortedMapWritable, Text, VLongWritable,
} from '../src/common/io/index.js';
import { decodeHadoopCredentials } from '../src/common/security/credentials.js';
import { HashPartitioner } from '../src/mapreduce/index.js';

// Every expected value in this file was produced by Hadoop 3.5.0.
const hex = data => Buffer.from(data).toString('hex');

describe('ObjectWritable', () => {
  const textType = types.writable('org.apache.hadoop.io.Text');
  it.each([
    ['int', 5, types.int, '0003696e7400000005'],
    ['long', -5n, types.long, '00046c6f6e67fffffffffffffffb'],
    ['boolean', true, types.boolean, '0007626f6f6c65616e01'],
    ['string', 'h\u00e9llo', types.string, '00106a6176612e6c616e672e537472696e67000668c3a96c6c6f'],
    ['string outside the BMP', '\u{1f600}', types.string, '00106a6176612e6c616e672e537472696e670006eda0bdedb880'],
    ['writable', new IntWritable(7), types.writable(), '001d6f72672e6170616368652e6861646f6f702e696f2e5772697461626c65'
      + '00206f72672e6170616368652e6861646f6f702e696f2e496e745772697461626c6500000007'],
    ['int array', [1, 2], types.array(types.int), '00025b49000000020003696e74000000010003696e7400000002'],
    ['null string', null, types.string, '001d6f72672e6170616368652e6861646f6f702e696f2e5772697461626c65'
      + '00306f72672e6170616368652e6861646f6f702e696f2e4f626a6563745772697461626c65244e756c6c496e7374616e6365'
      + '00106a6176612e6c616e672e537472696e67'],
    ['null text', null, textType, '001d6f72672e6170616368652e6861646f6f702e696f2e5772697461626c65'
      + '00306f72672e6170616368652e6861646f6f702e696f2e4f626a6563745772697461626c65244e756c6c496e7374616e6365'
      + '00196f72672e6170616368652e6861646f6f702e696f2e54657874'],
  ])('writes and reads the Java bytes of a %s', (_name, value, type, expected) => {
    const output = new DataOutputBuffer();
    ObjectWritable.writeObject(output, value, type);
    expect(hex(output.getData().subarray(0, output.getLength()))).toBe(expected);
    const input = new DataInputBuffer(Buffer.from(expected, 'hex'));
    expect(ObjectWritable.readObject(input)).toEqual(value);
    expect(input.available()).toBe(0);
  });

  it('reads string bytes the way Java does and rejects invalid ones', () => {
    const read = body => ObjectWritable.readObject(new DataInputBuffer(
      Buffer.from('00106a6176612e6c616e672e537472696e67' + body, 'hex')));
    expect(read('0004f09f9880')).toBe('\u{1f600}');
    expect(read('0002c080')).toBe('\0');
    expect(read('000100')).toBe('\0');
    expect(read('0000')).toBe('');
    for (const invalid of ['0001ff', '0002e4b8', '000280']) expect(() => read(invalid)).toThrow();
  });

  it('writes strings up to the 65,535 bytes that the format can hold', () => {
    const write = value => {
      const output = new DataOutputBuffer();
      ObjectWritable.writeObject(output, value, types.string);
      return Buffer.from(output.getData().subarray(0, output.getLength()));
    };
    const longest = '\u4e2d'.repeat(21845);
    expect(ObjectWritable.readObject(new DataInputBuffer(write(longest)))).toBe(longest);
    expect(ObjectWritable.readObject(new DataInputBuffer(write('x'.repeat(65535))))).toBe('x'.repeat(65535));
    expect(() => write('x'.repeat(65536))).toThrow(/too long/);
  });
});

describe('credential storage', () => {
  const written = '48445453018f020a0d0a016212080a0012001a0022000af2010a07616c696173c3a912e6010a0301020312c801'
    + '00'.repeat(200) + '1a044b494e44220e3132372e302e302e313a3830323012090a02736b1a030908ff';

  it('reads the protobuf form that Java writes', () => {
    const { tokens, secretKeys } = decodeHadoopCredentials(Buffer.from(written, 'hex'));
    expect([...tokens.keys()]).toEqual(['b', 'alias\u00e9']);
    expect(tokens.get('alias\u00e9')).toMatchObject({ kind: 'KIND', service: '127.0.0.1:8020',
      identifier: Buffer.from([1, 2, 3]), password: Buffer.alloc(200) });
    expect([...secretKeys]).toEqual([['sk', Buffer.from([9, 8, 255])]]);
    const empty = decodeHadoopCredentials(Buffer.from('484454530100', 'hex'));
    expect([empty.tokens.size, empty.secretKeys.size]).toEqual([0, 0]);
  });

  it('rejects truncated and trailing data', () => {
    for (const invalid of ['4844545301', written.slice(0, -2), written + '00']) {
      expect(() => decodeHadoopCredentials(Buffer.from(invalid, 'hex'))).toThrow();
    }
  });
});

describe('hash codes', () => {
  it.each([[0n, 0], [1n, 1], [-1n, -1], [-113n, -113], [2147483648n, -2147483648], [-2147483649n, 2147483647],
    [9223372036854775807n, -1], [-9223372036854775808n, 0], [9007199254740993n, 1]])('hashes the long %s', (value, expected) => {
    expect(new LongWritable(value).hashCode()).toBe(expected);
    expect(new VLongWritable(value).hashCode()).toBe(expected);
  });

  it('hashes booleans, bytes, text and maps', () => {
    expect([new BooleanWritable(true).hashCode(), new BooleanWritable(false).hashCode()]).toEqual([0, 1]);
    for (const [bytes, expected] of [['', 1], ['01', 32], ['01ff7f80', 956160], ['68c3a96c6c6f20f09f9880', -820207243]]) {
      expect(new BytesWritable(Buffer.from(bytes, 'hex')).hashCode()).toBe(expected);
      expect(new Text(Buffer.from(bytes, 'hex')).hashCode()).toBe(expected);
    }
    const map = new MapWritable();
    map.put(new Text('k'), new LongWritable(-5n));
    map.put(new Text('b'), new BooleanWritable(true));
    expect(map.hashCode()).toBe(-13);
    const sorted = new SortedMapWritable();
    sorted.put(new Text('k'), new LongWritable(-5n));
    expect(sorted.hashCode()).toBe(-143);
  });

  it.each([
    [DoubleWritable, ['7ff8000000000000', '7ff0000000000001', 'fff8000000000000', '7ff8000000001234'], 0, '7ff8000000000000'],
    [DoubleWritable, ['8000000000000000'], 0, '8000000000000000'],
    [FloatWritable, ['7fc00000', '7f800001', 'ffc00000', '7fc01234'], 2143289344, '7fc00000'],
    [FloatWritable, ['80000000'], -2147483648, '80000000'],
    [FloatWritable, ['00000000'], 0, '00000000'],
    [FloatWritable, ['7f800000'], 2139095040, '7f800000'],
  ])('hashes and rewrites special %O values', (Type, inputs, hash, output) => {
    for (const input of inputs) {
      const value = new Type();
      value.readFields(new DataInputBuffer(Buffer.from(input, 'hex')));
      expect(value.hashCode()).toBe(hash);
      const buffer = new DataOutputBuffer();
      value.write(buffer);
      expect(hex(buffer.getData().subarray(0, buffer.getLength()))).toBe(output);
    }
  });

  it('sends negative long keys to the same partition as Java', () => {
    const partitioner = new HashPartitioner();
    expect([-1n, -10n, 4294967296n, 5n].map(key => partitioner.getPartition(new LongWritable(key), 10)))
      .toEqual([7, 8, 0, 5]);
  });
});
