import { Readable, Writable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { Lz4Codec, SnappyCodec } from '../src/common/io/index.js';

async function collect(chunks, transform) {
  const output = [];
  await pipeline(Readable.from(chunks), transform, new Writable({
    write(chunk, _encoding, done) { output.push(Buffer.from(chunk)); done(); },
  }));
  return Buffer.concat(output);
}

it.each([['LZ4', Lz4Codec], ['Snappy', SnappyCodec]])('handles fragmented and incomplete %s block streams', async (_name, Codec) => {
  const configuration = new Configuration({ loadDefaults: false });
  configuration.setInt('io.compression.codec.lz4.buffersize', 128);
  configuration.setInt('io.compression.codec.snappy.buffersize', 128);
  configuration.setBoolean('io.compression.codec.lz4.use.lz4hc', true);
  const codec = new Codec(configuration);
  const data = Buffer.from('one two three four\n'.repeat(40));
  const encoded = await collect([data.subarray(0, 10), data.subarray(10, 50), data.subarray(50)], codec.createCompressor());
  expect(await collect([...encoded].map(byte => Buffer.from([byte])), codec.createDecompressor())).toEqual(data);
  expect(await collect([], codec.createCompressor())).toEqual(Buffer.alloc(4));
  await expect(collect([encoded.subarray(0, 2)], codec.createDecompressor())).rejects.toThrow(/ended before/);
  await expect(collect([encoded.subarray(0, -1)], codec.createDecompressor())).rejects.toThrow(/ended before/);
  await expect(collect([Buffer.alloc(4), encoded], codec.createDecompressor())).rejects.toThrow(/follows the end/);
});
