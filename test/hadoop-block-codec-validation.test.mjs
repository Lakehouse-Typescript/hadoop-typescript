import { Readable, Writable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { expect, it } from 'vitest';
import { Lz4Codec, SnappyCodec } from '../src/common/io/index.js';

function frame(size, payload, compressedSize = payload.length) {
  const header = Buffer.alloc(8);
  header.writeUInt32BE(size, 0);
  header.writeUInt32BE(compressedSize, 4);
  return Buffer.concat([header, Buffer.from(payload)]);
}

async function decodeStream(codec, chunks) {
  await pipeline(Readable.from(chunks), codec.createDecompressor(), new Writable({
    write(_chunk, _encoding, callback) { callback(); },
  }));
}

it.each([Lz4Codec, SnappyCodec])('checks %s Hadoop framing in buffers and streams', async Type => {
  const codec = new Type();
  const zero = Buffer.alloc(4);
  const badSize = Buffer.alloc(4);
  badSize.writeUInt32BE(0x80000000);
  const cases = [
    [Buffer.from([1]), /truncated block size/],
    [Buffer.from([0, 0, 0, 1, 0]), /truncated compressed size/],
    [badSize, /invalid original size/],
    [frame(1, [], 0), /invalid compressed size/],
    [frame(1, [1], 2), /truncated block data/],
    [Buffer.concat([zero, Buffer.from([1])]), /follows the end/],
  ];
  for (const [bytes, message] of cases) expect(() => codec.decompressBuffer(bytes)).toThrow(message);
  await expect(decodeStream(codec, [badSize])).rejects.toThrow(/invalid original size/);
  await expect(decodeStream(codec, [frame(1, [], 0)])).rejects.toThrow(/invalid compressed size/);
  await expect(decodeStream(codec, [Buffer.from([0, 0, 0, 1])])).rejects.toThrow(/ended before/);
  async function* afterEnd() {
    yield zero;
    await new Promise(resolve => setImmediate(resolve));
    yield Buffer.from([1]);
  }
  await expect(decodeStream(codec, afterEnd())).rejects.toThrow(/follows the end/);
});

it('checks raw LZ4 literal and match lengths against the declared block', () => {
  const codec = new Lz4Codec();
  for (const [bytes, message] of [
    [frame(2, [0x20, 0x61]), /truncated literal/],
    [frame(2, [0x10, 0x61, 0, 0]), /invalid match offset/],
    [frame(1, [0]), /no uncompressed data/],
    [frame(1, [0x20, 0x61, 0x62]), /exceeds its declared/],
    [frame(1, [0xf0]), /truncated sequence length/],
  ]) expect(() => codec.decompressBuffer(bytes)).toThrow(message);
});

it('checks Snappy block size prefixes against the declared block', () => {
  const codec = new SnappyCodec();
  for (const bytes of [frame(1, [0]), frame(1, [2]), frame(1, [0xff, 0xff, 0xff, 0xff, 0x10]), frame(1, [0x80])]) {
    expect(() => codec.decompressBuffer(bytes)).toThrow(/Snappy block/);
  }
});
