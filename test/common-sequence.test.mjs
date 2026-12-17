import { Readable, Writable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { describe, expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import {
  BZip2Codec, CompressionCodecFactory, DataInputBuffer, DataOutputBuffer, DefaultCodec,
  DeflateCodec, GzipCodec, IntWritable, IOException, Lz4Codec, SequenceFileCompressionType,
  SequenceFileMetadata, SequenceFileReader, SequenceFileWriter, SnappyCodec, Text,
  WritableClassRegistry, ZStandardCodec,
} from '../src/common/io/index.js';

async function collect(source, transform) {
  const chunks = [];
  await pipeline(
    Readable.from(source),
    transform,
    new Writable({ write(chunk, _encoding, callback) { chunks.push(Buffer.from(chunk)); callback(); } }),
  );
  return Buffer.concat(chunks);
}

describe('Hadoop compression codecs', () => {
  it.each([DefaultCodec, DeflateCodec, GzipCodec, BZip2Codec, Lz4Codec, SnappyCodec, ZStandardCodec])(
    '%s supports buffers, streams and empty data', async (Type) => {
      const conf = new Configuration({ loadDefaults: false });
      conf.setInt('io.compression.codec.lz4.buffersize', 128);
      conf.setInt('io.compression.codec.snappy.buffersize', 128);
      const codec = new Type(conf);
      const data = Buffer.from('Hadoop data with répétition and bytes\0'.repeat(30));
      expect(codec.getConf()).toBe(conf);
      expect(codec.getDefaultExtension()).toMatch(/^\./);
      const compressed = codec.compressBuffer(data);
      expect(codec.decompressBuffer(compressed)).toEqual(data);
      const empty = codec.compressBuffer(Buffer.alloc(0));
      expect(codec.decompressBuffer(empty)).toEqual(Buffer.alloc(0));
      const streamed = await collect([data.subarray(0, 10), data.subarray(10, 300), data.subarray(300)], codec.createCompressor());
      const restored = await collect([streamed.subarray(0, 2), streamed.subarray(2)], codec.createDecompressor());
      expect(restored).toEqual(data);
      const target = [];
      const destination = new Writable({ write(chunk, _encoding, callback) { target.push(Buffer.from(chunk)); callback(); } });
      const compressor = codec.createOutputStream(destination);
      compressor.end(data);
      await new Promise((resolve, reject) => { destination.on('finish', resolve); destination.on('error', reject); compressor.on('error', reject); });
      const input = codec.createInputStream(Readable.from([Buffer.concat(target)]));
      const decoded = [];
      for await (const chunk of input) decoded.push(chunk);
      expect(Buffer.concat(decoded)).toEqual(data);
    });

  it('resolves codec names, aliases and suffixes and validates configuration', () => {
    const conf = new Configuration({ loadDefaults: false });
    CompressionCodecFactory.setCodecClasses(conf, [new GzipCodec(), new Lz4Codec()]);
    const factory = new CompressionCodecFactory(conf);
    expect(factory.getCodec('/tmp/FILE.GZ')).toBeInstanceOf(GzipCodec);
    expect(factory.getCodec('file.lz4')).toBeInstanceOf(Lz4Codec);
    expect(factory.getCodec('file.unknown')).toBeUndefined();
    expect(factory.getCodecByName('GZIP')).toBeInstanceOf(GzipCodec);
    expect(factory.getCodecByClassName(GzipCodec.JAVA_CLASS_NAME)).toBeInstanceOf(GzipCodec);
    expect(factory.getCodecByName('missing')).toBeUndefined();
    expect(CompressionCodecFactory.removeSuffix('file.gz', '.gz')).toBe('file');
    expect(CompressionCodecFactory.removeSuffix('file', '.gz')).toBe('file');
    conf.set('io.compression.codecs', 'example.Missing');
    expect(() => new CompressionCodecFactory(conf)).toThrow(IOException);
    expect(() => new CompressionCodecFactory(new Configuration({ loadDefaults: false }), [{ className: '', getDefaultExtension: () => '.x' }])).toThrow(IOException);
    expect(() => new CompressionCodecFactory(new Configuration({ loadDefaults: false }), [{ className: 'example.Bad', getDefaultExtension: () => 'bad' }])).toThrow(IOException);
  });

  it('reports invalid codec settings and damaged block streams', () => {
    const conf = new Configuration({ loadDefaults: false });
    conf.set('zlib.compress.level', 'INVALID');
    expect(() => new DefaultCodec(conf).compressBuffer(Buffer.from('x'))).toThrow();
    conf.set('zlib.compress.level', 'DEFAULT_COMPRESSION');
    conf.set('zlib.compress.strategy', 'INVALID');
    expect(() => new GzipCodec(conf).createCompressor()).toThrow();
    conf.setInt('io.compression.codec.lz4.buffersize', 1);
    expect(() => new Lz4Codec(conf).compressBuffer(Buffer.from('x'))).toThrow();
    conf.setInt('io.compression.codec.snappy.buffersize', 1);
    expect(() => new SnappyCodec(conf).createCompressor()).toThrow();
    conf.setInt('io.compression.codec.zstd.buffersize', -1);
    expect(() => new ZStandardCodec(conf).compressBuffer(Buffer.from('x'))).toThrow();
    for (const codec of [new Lz4Codec(), new SnappyCodec()]) {
      const encoded = codec.compressBuffer(Buffer.from('test'));
      expect(() => codec.decompressBuffer(encoded.subarray(0, encoded.length - 1))).toThrow();
      expect(() => codec.decompressBuffer(Buffer.from([1, 2]))).toThrow();
    }
  });
});

describe('SequenceFile', () => {
  it.each([
    [SequenceFileCompressionType.NONE, undefined],
    [SequenceFileCompressionType.RECORD, new DefaultCodec()],
    [SequenceFileCompressionType.RECORD, new GzipCodec()],
    [SequenceFileCompressionType.BLOCK, new Lz4Codec()],
    [SequenceFileCompressionType.BLOCK, new SnappyCodec()],
    [SequenceFileCompressionType.BLOCK, new BZip2Codec()],
    [SequenceFileCompressionType.BLOCK, new ZStandardCodec()],
  ])('round trips %s files with %s', (compressionType, codec) => {
    const metadata = new SequenceFileMetadata([['author', 'Hadoop'], ['dataset', 'words']]);
    const writer = new SequenceFileWriter({
      keyClass: Text, valueClass: IntWritable, compressionType, codec, metadata,
      syncInterval: 24, compressionBlockSize: 20, syncMarker: Buffer.alloc(16, 0x7b),
    });
    expect(writer.getKeyClassName()).toBe('org.apache.hadoop.io.Text');
    expect(writer.getValueClassName()).toBe('org.apache.hadoop.io.IntWritable');
    expect(writer.getCompressionType()).toBe(compressionType);
    expect(writer.getMetadata().get('author').toString()).toBe('Hadoop');
    expect(() => writer.toBuffer()).toThrow(IOException);
    for (let i = 0; i < 9; i++) {
      writer.append(new Text('key-' + i), new IntWritable(i === 0 ? 0 : -100 * i));
      if (i === 4) writer.sync();
    }
    expect(writer.getLength()).toBeGreaterThan(0);
    writer.close();
    writer.close();
    const data = writer.toBuffer();
    expect(data.subarray(0, 4)).toEqual(Buffer.from('SEQ\x06', 'binary'));
    expect(() => writer.append(new Text(), new IntWritable())).toThrow(IOException);
    const reader = new SequenceFileReader(data);
    expect(reader.getKeyClassName()).toBe(writer.getKeyClassName());
    expect(reader.getValueClassName()).toBe(writer.getValueClassName());
    expect(reader.getCompressionType()).toBe(compressionType);
    expect(reader.getMetadata().equals(metadata)).toBe(true);
    expect(reader.getCompressionCodec()?.className).toBe(codec?.className);
    const records = [];
    let record;
    while ((record = reader.next()) !== null) records.push([record.key.toString(), record.value.get()]);
    expect(records).toEqual(Array.from({ length: 9 }, (_, i) => ['key-' + i, i === 0 ? 0 : -100 * i]));
    expect(reader.getPosition()).toBe(data.length);
    reader.close();
    expect(() => reader.next()).toThrow(IOException);
  });

  it('validates headers, class names, sync markers and record types', () => {
    const options = { keyClass: Text, valueClass: IntWritable, compressionType: SequenceFileCompressionType.NONE };
    expect(() => new SequenceFileWriter({ ...options, syncMarker: Buffer.alloc(1) })).toThrow(RangeError);
    expect(() => new SequenceFileWriter({ ...options, syncInterval: 0 })).toThrow(RangeError);
    expect(() => new SequenceFileWriter({ ...options, keyClass: class Unknown {} })).toThrow(IOException);
    const writer = new SequenceFileWriter({ ...options, syncMarker: Buffer.from('00112233445566778899aabbccddeeff', 'hex'), syncInterval: 1 });
    expect(() => writer.append(new IntWritable(), new IntWritable())).toThrow(IOException);
    expect(() => writer.append(new Text(), new Text())).toThrow(IOException);
    writer.append(new Text('one'), new IntWritable(1));
    writer.append(new Text('two'), new IntWritable(2));
    writer.close();
    const data = writer.toBuffer();
    expect(() => new SequenceFileReader(Buffer.from('BAD!'))).toThrow(IOException);
    const corrupt = Buffer.from(data);
    const sync = Buffer.from('00112233445566778899aabbccddeeff', 'hex');
    const marker = corrupt.indexOf(sync, 4);
    const firstSync = corrupt.indexOf(sync, marker + 16);
    const repeated = corrupt.indexOf(sync, firstSync + 16);
    expect(repeated).toBeGreaterThan(0);
    corrupt[repeated] ^= 1;
    const reader = new SequenceFileReader(corrupt);
    expect(reader.next().key.toString()).toBe('one');
    expect(() => reader.next()).toThrow(IOException);
    const registry = new WritableClassRegistry();
    expect(() => new SequenceFileReader(data, { classRegistry: registry })).toThrow(IOException);
    const conf = new Configuration({ loadDefaults: false });
    conf.set('io.seqfile.compression.type', 'invalid');
    expect(() => new SequenceFileWriter({ keyClass: Text, valueClass: IntWritable, configuration: conf })).toThrow();
  });

  it('serializes and validates metadata', () => {
    const metadata = new SequenceFileMetadata();
    metadata.set('b', 'two').set(new Text('a'), new Text('one'));
    expect(metadata.getMetadata().map(([key, value]) => [String(key), String(value)])).toEqual([['a', 'one'], ['b', 'two']]);
    expect(metadata.get('missing')).toBeUndefined();
    const out = new DataOutputBuffer();
    metadata.write(out);
    const copy = new SequenceFileMetadata();
    copy.readFields(new DataInputBuffer(out.toBuffer()));
    expect(copy.equals(metadata)).toBe(true);
    expect(copy.equals({})).toBe(false);
    const invalid = new DataOutputBuffer();
    invalid.writeInt(-1);
    expect(() => copy.readFields(new DataInputBuffer(invalid.toBuffer()))).toThrow(IOException);
  });
});
