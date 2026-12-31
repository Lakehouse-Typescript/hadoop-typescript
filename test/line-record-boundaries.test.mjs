import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { gzipSync } from 'node:zlib';
import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { Path, RawLocalFileSystem } from '../src/common/fs/index.js';
import { FileSplit } from '../src/mapreduce/input/file-split.js';
import {
  LINE_RECORD_READER_MAX_LINE_LENGTH, LineRecordReader, TEXT_INPUT_FORMAT_RECORD_DELIMITER,
} from '../src/mapreduce/input/line-record-reader.js';

async function readSplit(fs, path, start, length, options = {}) {
  const reader = new LineRecordReader(options);
  const records = [];
  try {
    await reader.initialize(fs, new FileSplit(path, start, length));
    while (await reader.nextKeyValue()) records.push([reader.getCurrentKey().get(), reader.getCurrentValue().toString()]);
    return records;
  } finally { await reader.close(); }
}

it('preserves overlapping multi-byte delimiters at every split boundary', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-delimiters-'));
  const configuration = new Configuration();
  configuration.set(TEXT_INPUT_FORMAT_RECORD_DELIMITER, 'abab');
  const fs = new RawLocalFileSystem(configuration);
  const data = Buffer.from('xxabaXababyyabababzababtailab');
  const name = join(root, 'records.txt');
  const path = new Path(pathToFileURL(name));
  try {
    await writeFile(name, data);
    const expected = await readSplit(fs, path, 0, data.length);
    expect(expected.map(([, value]) => value)).toEqual(['xxabaX', 'yy', 'abz', 'tailab']);
    for (let boundary = 1; boundary < data.length; boundary++) {
      const parts = [
        ...await readSplit(fs, path, 0, boundary),
        ...await readSplit(fs, path, boundary, data.length - boundary),
      ];
      expect(parts, 'split at ' + boundary).toEqual(expected);
    }
    const tinySplits = [];
    for (let start = 0; start < data.length; start++) tinySplits.push(...await readSplit(fs, path, start, 1));
    expect(tinySplits).toEqual(expected);
    expect((await readSplit(fs, path, 0, data.length, { recordDelimiter: Buffer.from('X') })).map(([, value]) => value))
      .toEqual(['xxaba', 'ababyyabababzababtailab']);
    expect(() => new LineRecordReader({ recordDelimiter: Buffer.alloc(0) })).toThrow();
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('reads full gzip splits and skips records beyond the configured limit', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-compressed-'));
  const configuration = new Configuration();
  const fs = new RawLocalFileSystem(configuration);
  const name = join(root, 'records.gz');
  const data = gzipSync(Buffer.from('\ufeffshort\r\nvery long record\nlast\n'));
  const path = new Path(pathToFileURL(name));
  try {
    await writeFile(name, data);
    expect((await readSplit(fs, path, 0, data.length)).map(([, value]) => value))
      .toEqual(['short', 'very long record', 'last']);
    await expect(readSplit(fs, path, 1, data.length - 1)).rejects.toThrow(/full-file split/);
    configuration.setInt(LINE_RECORD_READER_MAX_LINE_LENGTH, 10);
    const lastOffset = BigInt(Buffer.byteLength('\ufeffshort\r\nvery long record\n'));
    expect(await readSplit(fs, path, 0, data.length)).toEqual([[0n, 'short'], [lastOffset, 'last']]);
    // The compressed split size is not a boundary in the decoded byte stream.
    const long = 'x'.repeat(128 * 1024);
    const compressed = gzipSync(long + '\nlast');
    await writeFile(name, compressed);
    expect(await readSplit(fs, path, 0, compressed.length)).toEqual([[BigInt(long.length + 1), 'last']]);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it.each([
  ['||', 'one||two||||three|tail'],
  ['aba', 'ababaXabaabababaYabaend'],
  ['aaa', 'aaaaaaXaaaaaaaYaa'],
  ['aab', 'aaabaabXaabaab'],
  ['§', 'one§two§§last'],
])('aligns one-byte splits for delimiter %s', async (delimiter, text) => {
  const root = await mkdtemp(join(tmpdir(), 'mr-align-'));
  const fs = new RawLocalFileSystem();
  const name = join(root, 'records');
  const path = new Path(pathToFileURL(name));
  const data = Buffer.from(text);
  const options = { recordDelimiter: Buffer.from(delimiter) };
  try {
    await writeFile(name, data);
    const expected = await readSplit(fs, path, 0, data.length, options);
    const actual = [];
    for (let start = 0; start < data.length; start++) actual.push(...await readSplit(fs, path, start, 1, options));
    expect(actual).toEqual(expected);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('aligns splits across long runs of a self-overlapping delimiter', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-long-delimiter-'));
  const fs = new RawLocalFileSystem();
  const name = join(root, 'records');
  const path = new Path(pathToFileURL(name));
  const data = Buffer.from('prefixb' + 'a'.repeat(300) + 'tail');
  const options = { recordDelimiter: Buffer.from('aaa') };
  try {
    await writeFile(name, data);
    const expected = await readSplit(fs, path, 0, data.length, options);
    for (const boundary of [65, 130, 201, 299, 306]) {
      expect([
        ...await readSplit(fs, path, 0, boundary, options),
        ...await readSplit(fs, path, boundary, data.length - boundary, options),
      ]).toEqual(expected);
    }
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('reads mixed line endings and a BOM across one-byte splits', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-line-endings-'));
  const fs = new RawLocalFileSystem();
  const name = join(root, 'records');
  const path = new Path(pathToFileURL(name));
  const data = Buffer.from('\ufeffone\r\ntwo\rthree\nfour\r\nlast');
  try {
    await writeFile(name, data);
    const expected = await readSplit(fs, path, 0, data.length);
    expect(expected.map(([, value]) => value)).toEqual(['one', 'two', 'three', 'four', 'last']);
    const actual = [];
    for (let start = 0; start < data.length; start++) actual.push(...await readSplit(fs, path, start, 1));
    expect(actual).toEqual(expected);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('skips an over-long last record with a custom delimiter', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-last-record-'));
  const configuration = new Configuration();
  configuration.set(LINE_RECORD_READER_MAX_LINE_LENGTH, '6');
  const fs = new RawLocalFileSystem(configuration), name = join(root, 'records.txt'), path = new Path(pathToFileURL(name));
  try {
    for (const [delimiter, text, expected] of [
      ['|', 'ok|much too long|fine|also too long', [[0, 'ok'], [17, 'fine']]],
      ['|', 'ok|much too long|fine|also too long|', [[0, 'ok'], [17, 'fine']]],
      ['--', 'much too long', []],
      ['--', 'ok--much too long--', [[0, 'ok']]],
    ]) {
      await writeFile(name, text);
      const read = (start, length) => readSplit(fs, path, start, length, { recordDelimiter: Buffer.from(delimiter) });
      expect((await read(0, text.length)).map(([key, value]) => [Number(key), value]), text).toEqual(expected);
    }
    // The first split holds the whole text of the long record, but only half of its delimiter.
    const split = 'ok--much too long-'.length;
    await writeFile(name, 'ok--much too long--fine');
    const options = { recordDelimiter: Buffer.from('--') };
    expect((await readSplit(fs, path, 0, split, options)).map(([, value]) => value)).toEqual(['ok']);
    expect((await readSplit(fs, path, split, 5, options)).map(([, value]) => value)).toEqual(['fine']);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it.each(['\n', '\r', '\r\n', '||', 'abab'])('preserves byte offsets after rejected lines across %j splits', async (separator) => {
  const root = await mkdtemp(join(tmpdir(), 'mr-line-limit-'));
  const configuration = new Configuration();
  configuration.setInt(LINE_RECORD_READER_MAX_LINE_LENGTH, 8);
  const fs = new RawLocalFileSystem(configuration);
  const name = join(root, 'records');
  const path = new Path(pathToFileURL(name));
  const options = separator === '||' || separator === 'abab'
    ? { recordDelimiter: Buffer.from(separator) } : {};
  const data = Buffer.from(['ok', 'oversized', 'too long 🥝', 'end', 'oversized'].join(separator));
  const expected = [[0n, 'ok'], [BigInt(data.indexOf('end')), 'end']];
  try {
    await writeFile(name, data);
    expect(await readSplit(fs, path, 0, data.length, options)).toEqual(expected);
    for (let boundary = 1; boundary < data.length; boundary++) {
      const records = [
        ...await readSplit(fs, path, 0, boundary, options),
        ...await readSplit(fs, path, boundary, data.length - boundary, options),
      ];
      expect(records, 'split at ' + boundary).toEqual(expected);
    }
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it.each(['\r\n', 'END', '||'])('bounds reads when a long record spans many %j splits', async (separator) => {
  const root = await mkdtemp(join(tmpdir(), 'mr-long-record-'));
  const configuration = new Configuration();
  const fs = new RawLocalFileSystem(configuration);
  const name = join(root, 'records');
  const path = new Path(pathToFileURL(name));
  const options = separator === '\r\n' ? {} : { recordDelimiter: Buffer.from(separator) };
  const splitSize = 8192;
  const long = 'x'.repeat(32 * splitSize);
  const data = Buffer.from(long + separator + 'tail');
  const tail = [BigInt(data.length - 4), 'tail'];
  try {
    await writeFile(name, data);
    for (const skipLong of [false, true]) {
      if (skipLong) {
        configuration.setInt(LINE_RECORD_READER_MAX_LINE_LENGTH, 100);
      }
      const before = fs.getStatistics().snapshot().bytesRead;
      const records = [];
      for (let start = 0; start < data.length; start += splitSize) {
        const length = Math.min(splitSize, data.length - start);
        records.push(...await readSplit(fs, path, start, length, options));
      }
      expect(records).toEqual(skipLong ? [tail] : [[0n, long], tail]);
      // Only the owner needs the full record. Allow limited read-ahead and
      // lookbehind for delimiter alignment on the other splits.
      const bytesRead = fs.getStatistics().snapshot().bytesRead - before;
      const budget = (skipLong ? 1 : 2) * data.length + 2048 * Math.ceil(data.length / splitSize);
      expect(bytesRead).toBeLessThanOrEqual(BigInt(budget));
    }
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('avoids a full buffer read for short lines straddling a split', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-short-lines-'));
  const fs = new RawLocalFileSystem();
  const name = join(root, 'records');
  const path = new Path(pathToFileURL(name));
  const line = 'x'.repeat(250) + '\r\n';
  const splitSize = 8 * line.length;
  try {
    await writeFile(name, line.repeat(400));
    const records = await readSplit(fs, path, 1, splitSize);
    expect(records.map(([key]) => key)).toEqual(Array.from({ length: 8 }, (_, i) => BigInt((i + 1) * line.length)));
    expect(fs.getStatistics().snapshot().bytesRead).toBeLessThan(BigInt(2 * splitSize));
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it.each(['\r\n', '\r', 'abab'])('handles %j across the 64 KiB input buffer boundary', async (separator) => {
  const root = await mkdtemp(join(tmpdir(), 'mr-chunk-'));
  const fs = new RawLocalFileSystem();
  const name = join(root, 'records');
  const path = new Path(pathToFileURL(name));
  const options = separator === 'abab' ? { recordDelimiter: Buffer.from(separator) } : {};
  const first = 'x'.repeat(65535);
  const second = 'y'.repeat(131072) + 'aba';
  const data = Buffer.from([first, second, 'tail'].join(separator));
  try {
    await writeFile(name, data);
    const records = await readSplit(fs, path, 0, data.length, options);
    expect(records).toEqual([
      [0n, first],
      [BigInt(first.length + separator.length), second],
      [BigInt(data.length - 4), 'tail'],
    ]);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});
