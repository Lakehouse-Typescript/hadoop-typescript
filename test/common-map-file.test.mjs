import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { FSDataInputStream, Path, RawLocalFileSystem } from '../src/common/fs/index.js';
import {
  IntWritable, IOException, LongWritable, MapFileReader, SequenceFileCompressionType, SequenceFileWriter, Text,
} from '../src/common/io/index.js';

const classes = { keyClass: IntWritable, valueClass: Text };
const key = id => new IntWritable(id);
const row = id => 'row-' + id + ' 🥝';

function makeTable(compressionType = 'NONE', ids = [0, 2, 4, 6, 8, 10, 12, 14]) {
  const data = new SequenceFileWriter({ ...classes, compressionType, syncInterval: 20, compressionBlockSize: 1000 });
  const positions = [];
  for (let i = 0; i < ids.length; i++) {
    if (i % 2 === 0) {
      if (i > 0 && compressionType === 'BLOCK') data.sync();
      positions.push([ids[i], data.getLength()]);
    }
    data.append(key(ids[i]), new Text(row(ids[i])));
  }
  data.close();
  return { data: data.toBuffer(), positions };
}

function makeIndex(positions) {
  const index = new SequenceFileWriter({ keyClass: IntWritable, valueClass: LongWritable,
    compressionType: SequenceFileCompressionType.BLOCK, compressionBlockSize: 12 });
  for (const [id, pos] of positions) index.append(key(id), new LongWritable(pos));
  index.close();
  return index.toBuffer();
}

function memoryFS(data, index) {
  const opened = new Map();
  const conf = new Configuration({ loadDefaults: false });
  return { opened, getConf: () => conf, async open(path) {
    const name = path.getName();
    const bytes = name === 'data' ? data : index;
    const backend = { close: vi.fn(), readAt: vi.fn(async (buffer, position, offset, length) => {
      const start = Number(position);
      return bytes.copy(buffer, offset, start, start + length);
    }) };
    opened.set(name, backend);
    return new FSDataInputStream(backend, BigInt(bytes.length));
  } };
}

it.each(['NONE', 'RECORD', 'BLOCK'])('looks up %s MapFile values across sync markers using a compressed index', async type => {
  const { data, positions } = makeTable(type);
  const root = await mkdtemp(join(tmpdir(), 'hadoop-map-file-'));
  const fs = new RawLocalFileSystem();
  try {
    await writeFile(join(root, 'data'), data);
    await writeFile(join(root, 'index'), makeIndex(positions));
    const reader = await MapFileReader.open(fs, new Path(root), classes);
    try {
      expect(String(await reader.get(key(6)))).toBe(row(6));
      expect(await reader.get(key(15))).toBeNull();
      expect(await reader.getMany([])).toEqual([]);
      const ids = [14, -1, 0, 2, 12, 14, 1, 4, 5, 99];
      const values = await reader.getMany(ids.map(key));
      expect(values.map(value => value?.toString() ?? null)).toEqual([row(14), null, row(0), row(2),
        row(12), row(14), null, row(4), null, null]);
      values[0].set('changed');
      expect(values[5].toString()).toBe(row(14));
      await expect(reader.get(new Text('wrong'))).rejects.toThrow(/key class/);
    } finally { await reader.close(); }
    await reader.close();
    await expect(reader.get(key(0))).rejects.toThrow(/closed/);
    expect(await fs.exists(new Path(root))).toBe(true);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('fetches each selected interval once and leaves unselected intervals on disk', async () => {
  const { data, positions } = makeTable('BLOCK');
  const fs = memoryFS(data, makeIndex([positions[0], [2, positions[0][1]], ...positions.slice(1)]));
  const reader = await MapFileReader.open(fs, new Path('/table'), classes);
  expect(fs.opened.get('index').close).toHaveBeenCalledOnce();
  const { readAt, close } = fs.opened.get('data');
  expect(readAt.mock.calls.map(([, pos, , length]) => [pos, length])).toEqual([[0n, positions[0][1]]]);
  readAt.mockClear();
  const reason = new Error('preview finished');
  const signal = AbortSignal.abort(reason);
  await expect(reader.getMany([key(14)], { signal })).rejects.toBe(reason);
  await expect(reader.getMany([], { signal })).rejects.toBe(reason);
  expect(readAt).not.toHaveBeenCalled();
  const values = await reader.getMany([14, 4, 6, 4].map(key), { maxReadSize: 0 });
  expect(values.map(String)).toEqual([row(14), row(4), row(6), row(4)]);
  expect(readAt.mock.calls.map(([, pos, , length]) => [pos, length])).toEqual([
    [BigInt(positions[1][1]), positions[2][1] - positions[1][1]],
    [BigInt(positions[3][1]), data.length - positions[3][1]],
  ]);
  await reader.close();
  expect(close).toHaveBeenCalledOnce();
});

it('finds rows before an indexed key in the same compressed block, reading each interval once', async () => {
  const { data, positions } = makeTable('BLOCK');
  // Java indexes the current key with the offset of its entire buffered block.
  const index = makeIndex([positions[0], [6, positions[1][1]], [10, positions[2][1]], positions[3]]);
  const fs = memoryFS(data, index);
  const reader = await MapFileReader.open(fs, new Path('/table'), classes);
  try {
    expect(String(await reader.get(key(4)))).toBe(row(4));
    expect(String(await reader.get(key(6)))).toBe(row(6));
    expect(await reader.get(key(5))).toBeNull();
    const { readAt } = fs.opened.get('data');
    readAt.mockClear();
    const values = await reader.getMany([8, 4, 6, 10, 3, 4, 5, 9].map(key), { maxReadSize: 0 });
    expect(values.map(v => v?.toString() ?? null)).toEqual([row(8), row(4), row(6), row(10), null, row(4), null, null]);
    expect(readAt.mock.calls.map(([, pos]) => pos)).toEqual(positions.slice(0, 3).map(([, pos]) => BigInt(pos)));
  } finally { await reader.close(); }
});

it('handles empty tables and respects a custom key order', async () => {
  const empty = makeTable('NONE', []);
  const fs = memoryFS(empty.data, makeIndex([]));
  const reader = await MapFileReader.open(fs, new Path('/table'), classes);
  expect(await reader.getMany([key(0), key(1)])).toEqual([null, null]);
  await reader.close();
  const { data, positions } = makeTable('RECORD', [10, 8, 6, 4, 2, 0]);
  const reverse = await MapFileReader.open(memoryFS(data, makeIndex(positions)), new Path('/table'),
    { ...classes, comparator: { compare: (a, b) => b.compareTo(a) } });
  expect((await reverse.getMany([0, 6, 10, 9].map(key))).map(v => v?.toString() ?? null))
    .toEqual([row(0), row(6), row(10), null]);
  await reverse.close();
});

it('validates index ordering, offsets, key and value types and closes streams on failures', async () => {
  const { data, positions } = makeTable();
  const [[, first], [, second]] = positions;
  for (const [index, options, error] of [
    [makeIndex([[2, first], [0, second]]), classes, /out of order/],
    [makeIndex([[0, second], [4, first]]), classes, /Invalid MapFile index offset/],
    [makeIndex([[0, -1]]), classes, /Invalid MapFile index offset/],
    [makeIndex([[0, data.length]]), classes, /outside the data file/],
    [makeIndex([[0, first + 1]]), classes, /first data record/],
    [makeIndex(positions), { ...classes, valueClass: IntWritable }, /data classes/],
    [makeIndex(positions), { ...classes, keyClass: Text }, /index must use/],
    [data, classes, /LongWritable/], [Buffer.from('BAD!'), classes, IOException],
  ]) {
    const fs = memoryFS(data, index);
    await expect(MapFileReader.open(fs, new Path('/table'), options)).rejects.toThrow(error);
    for (const backend of fs.opened.values()) expect(backend.close).toHaveBeenCalledOnce();
  }
  const reader = await MapFileReader.open(memoryFS(data, makeIndex([[0, first], [3, second]])), new Path('/table'), classes);
  try { await expect(reader.get(key(4))).rejects.toThrow(/index key does not match/); }
  finally { await reader.close(); }
});
