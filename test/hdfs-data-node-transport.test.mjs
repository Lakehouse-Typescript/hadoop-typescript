import { Readable } from 'node:stream';
import { expect, it } from 'vitest';
import { EOFException, IOException } from '../src/common/io/index.js';
import { DataNodeSocketReader } from '../src/hdfs/protocol/data-node-transport.js';

const readerFor = chunks => new DataNodeSocketReader(Readable.from(chunks));

it('reads fragmented messages and preserves bytes for subsequent reads', async () => {
  const payload = Buffer.alloc(130, 0x61);
  const bytes = Buffer.concat([Buffer.from([0x82, 0x01]), payload, Buffer.from([0, 3, 1, 2, 3])]);
  const reader = readerFor([...bytes].map(byte => Buffer.from([byte])));
  expect(await reader.readDelimitedMessage(200)).toEqual(payload);
  expect(await reader.readDelimitedMessage(0)).toEqual(Buffer.alloc(0));
  expect(await reader.readDelimitedMessage(3)).toEqual(Buffer.from([1, 2, 3]));
  expect(await reader.readOptionalDelimitedMessage(3)).toBeUndefined();
  await expect(reader.readDelimitedMessage(3)).rejects.toThrow(EOFException);
});

it('reads bounded chunks and reports incomplete messages', async () => {
  const reader = readerFor([Buffer.alloc(0), Buffer.from('abc'), Buffer.from('def')]);
  expect(await reader.readSome(2)).toEqual(Buffer.from('ab'));
  expect(await reader.readExactly(3)).toEqual(Buffer.from('cde'));
  expect(await reader.readSome(10)).toEqual(Buffer.from('f'));
  expect(await reader.readSome(1)).toBeUndefined();
  await expect(reader.readExactly(1)).rejects.toThrow(EOFException);
  await expect(readerFor([Buffer.from([3, 1])]).readDelimitedMessage(3)).rejects.toThrow(EOFException);
  await expect(readerFor([Buffer.from([0x80])]).readOptionalDelimitedMessage(3)).rejects.toThrow(EOFException);
});

it('validates configured read limits and declared message sizes', async () => {
  const reader = readerFor([Buffer.from([4, 1, 2, 3, 4])]);
  await expect(reader.readSome(0)).rejects.toThrow(RangeError);
  await expect(reader.readExactly(-1)).rejects.toThrow(RangeError);
  await expect(reader.readOptionalDelimitedMessage(-1)).rejects.toThrow(RangeError);
  await expect(reader.readDelimitedMessage(3)).rejects.toThrow(IOException);
});
