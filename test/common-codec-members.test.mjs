import { PassThrough, Readable, Writable } from 'node:stream';
import { once } from 'node:events';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { deflateSync, zstdCompressSync } from 'node:zlib';
import { describe, expect, it, vi } from 'vitest';
import { BZip2Codec, DefaultCodec, GzipCodec, ZStandardCodec } from '../src/common/io/index.js';

// Written with Hadoop 3.5.0's codecs.
const first = 'first member\n', second = 'second member\n';
const members = {
  DefaultCodec: ['789c4bcb2c2a2e51c84dcd4d4a2de2020023be04cb',
    '789c2b4e4dcecf4b51c84dcd4d4a2de2020028d1051f'],
  GzipCodec: ['1f8b08000000000000004bcb2c2a2e51c84dcd4d4a2de20200a7f4850a0d000000',
    '1f8b08000000000000002b4e4dcecf4b51c84dcd4d4a2de2020036184b0e0e000000'],
  BZip2Codec: ['425a68393141592653593afab3de000002d1800010400013221c0020003100302007a41c9b2c084bbc5dc914e14240ebeacf78',
    '425a683931415926535994ac7e72000006d180001040001e03980020003100d34d040d069a75ee940d1482f17724538509094ac7e720'],
};
const zstdMembers = [zstdCompressSync(first), zstdCompressSync(second)];
const zstdWithChecksum = Buffer.from('28b52ffd04587100007365636f6e64206d656d6265720a39baccb2', 'hex');
const skippableFrame = Buffer.from('502a4d1803000000616263', 'hex');
const codecs = [
  ...[new DefaultCodec(), new GzipCodec(), new BZip2Codec()].map(codec => [codec.constructor.name, codec,
    members[codec.constructor.name].map(hex => Buffer.from(hex, 'hex'))]),
  ['ZStandardCodec', new ZStandardCodec(), zstdMembers],
];

function split(data, size) {
  const chunks = [];
  for (let offset = 0; offset < data.length; offset += size) chunks.push(data.subarray(offset, offset + size));
  return chunks;
}
const closed = stream => new Promise(resolve => { stream.on('close', resolve); });
async function decompress(codec, chunks) {
  const output = [];
  for await (const data of codec.createInputStream(Readable.from(chunks, { objectMode: false }))) output.push(data);
  return Buffer.concat(output).toString();
}
async function expectOutput(codec, data, expected) {
  expect(codec.decompressBuffer(data).toString()).toBe(expected);
  for (const size of [1, 7, data.length]) expect(await decompress(codec, split(data, size))).toBe(expected);
}
async function expectFailure(codec, data, message) {
  expect(() => codec.decompressBuffer(data)).toThrow(message);
  for (const size of [1, 7, data.length || 1]) await expect(decompress(codec, split(data, size))).rejects.toThrow(message);
}

describe.each(codecs)('%s with several members', (_name, codec, [one, two]) => {
  it('reads every member', async () => {
    await expectOutput(codec, one, first);
    await expectOutput(codec, Buffer.concat([one, two]), first + second);
    await expectOutput(codec, Buffer.concat([one, two, one]), first + second + first);
    expect(await decompress(codec, [one, two])).toBe(first + second);
  });

  it('reports a truncated last member', async () => {
    await expectFailure(codec, one.subarray(0, -1));
    await expectFailure(codec, Buffer.concat([one, two.subarray(0, -1)]));
    await expectFailure(codec, Buffer.concat([one, two.subarray(0, 2)]));
  });
});

it('decompresses large members at the pace of the consumer', async () => {
  const data = Buffer.alloc(4 * 1024 * 1024, 'abcdefgh');
  for (const codec of [new DefaultCodec(), new GzipCodec(), new ZStandardCodec()]) {
    const compressed = codec.compressBuffer(data);
    const input = codec.createInputStream(Readable.from([Buffer.concat([compressed, compressed])], { objectMode: false }));
    await once(input, 'readable');
    for (let turn = 0; turn < 50; turn++) await nextTurn();
    expect(input.readableLength).toBeLessThan(512 * 1024);
    expect(Buffer.concat(await input.toArray()).equals(Buffer.concat([data, data]))).toBe(true);
  }
});

it('treats bytes after a member as Java does', async () => {
  for (const codec of [new DefaultCodec(), new GzipCodec()]) {
    const one = Buffer.from(members[codec.constructor.name][0], 'hex');
    for (const trailing of ['trailing garbage', '\0', '\0'.repeat(16), '\n']) {
      await expectFailure(codec, Buffer.concat([one, Buffer.from(trailing)]));
    }
    await expectFailure(codec, Buffer.alloc(0));
  }
  const bzip2 = new BZip2Codec();
  const one = Buffer.from(members.BZip2Codec[0], 'hex');
  for (const trailing of ['trailing garbage', '\0', '\0'.repeat(16), '\n', 'BZh0']) {
    await expectOutput(bzip2, Buffer.concat([one, Buffer.from(trailing)]), first);
  }
  await expectOutput(bzip2, Buffer.alloc(0), '');
});

it('reads skippable ZStandard frames and rejects incomplete ones', async () => {
  const codec = new ZStandardCodec();
  const [one, two] = zstdMembers;
  await expectOutput(codec, Buffer.concat([skippableFrame, one, skippableFrame, two, skippableFrame]), first + second);
  await expectOutput(codec, Buffer.concat([one, zstdWithChecksum]), first + second);
  await expectOutput(codec, skippableFrame, '');
  await expectFailure(codec, Buffer.concat([one, zstdWithChecksum.subarray(0, -1)]), /Unexpected end of ZStandard stream/);
  await expectFailure(codec, Buffer.concat([one, skippableFrame.subarray(0, -1)]), /Unexpected end of ZStandard stream/);
  await expectFailure(codec, Buffer.alloc(0), /Unexpected end of ZStandard stream/);
  await expectFailure(codec, Buffer.concat([one, Buffer.from('trailing garbage')]));
});

describe('codec stream failures', () => {
  it('passes a source error to the reader and releases both streams', async () => {
    for (const codec of [new DefaultCodec(), new BZip2Codec(), new ZStandardCodec()]) {
      const failure = new Error('source failed');
      const source = new PassThrough();
      const input = codec.createInputStream(source);
      source.write(codec.compressBuffer(Buffer.from('partial')).subarray(0, 8));
      const reading = expect(input.toArray()).rejects.toBe(failure);
      source.destroy(failure);
      await reading;
      expect(input.destroyed).toBe(true);
    }
  });

  it('keeps a source error for a reader that starts later', async () => {
    const failure = new Error('source failed');
    const input = new DefaultCodec().createInputStream(new Readable({ read() { this.destroy(failure); } }));
    await nextTurn();
    await nextTurn();
    await expect(input.toArray()).rejects.toBe(failure);
  });

  it('closes the source when the reader closes the decompressor', async () => {
    const source = new PassThrough();
    const input = new DefaultCodec().createInputStream(source);
    source.write(deflateSync('data').subarray(0, 4));
    const sourceClosed = closed(source);
    input.destroy();
    await sourceClosed;
    expect(source.destroyed).toBe(true);
  });

  it('passes a destination error to the writer and closes the destination with the compressor', async () => {
    const failure = new Error('destination failed');
    const failing = new Writable({ write(_chunk, _encoding, callback) { callback(failure); } });
    const output = new DefaultCodec().createOutputStream(failing);
    const outputClosed = closed(output);
    const onError = vi.fn();
    output.on('error', onError);
    output.end('data');
    await outputClosed;
    expect(onError).toHaveBeenCalledWith(failure);

    const destination = new PassThrough();
    const abandoned = new DefaultCodec().createOutputStream(destination);
    const destinationClosed = closed(destination);
    abandoned.destroy();
    await destinationClosed;
    expect(destination.destroyed).toBe(true);
  });

  it('writes complete output through the compressor', async () => {
    const chunks = [];
    const destination = new Writable({ write(chunk, _encoding, callback) { chunks.push(chunk); callback(); } });
    const codec = new GzipCodec();
    const output = codec.createOutputStream(destination);
    const finished = once(destination, 'finish');
    output.write(first);
    output.end(second);
    await finished;
    expect(codec.decompressBuffer(Buffer.concat(chunks)).toString()).toBe(first + second);
  });
});
