import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { Path, RawLocalFileSystem } from '../src/common/fs/index.js';
import { DataInputBuffer, DataOutputBuffer, IOException } from '../src/common/io/index.js';
import { JobID, TaskID, TaskAttemptID, TaskType } from '../src/mapreduce/ids.js';
import { FileSplit } from '../src/mapreduce/input/file-split.js';
import { KEY_VALUE_SEPARATOR, KeyValueLineRecordReader } from '../src/mapreduce/input/key-value-line-record-reader.js';
import { decodeJobSplitFiles, decodeJobSplitMetaInfo } from '../src/mapreduce/split/job-split-reader.js';
import { encodeJobSplitFiles, writeJobSplitFiles } from '../src/mapreduce/split/job-split-writer.js';

it('round trips split artifacts with locality and rejects damaged records', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-splits-'));
  const fs = new RawLocalFileSystem();
  const dir = new Path(pathToFileURL(root));
  try {
    const splits = [new FileSplit('/input/one', 0, 200, ['rack-a', 'rack-b']),
      new FileSplit('/input/two', 200, 42), new FileSplit('/input/three', 242, 0, ['rack-c'])];
    const encoded = encodeJobSplitFiles(splits, { maxBlockLocations: 1 });
    expect(decodeJobSplitMetaInfo(encoded.metaInfoFile)).toEqual(encoded.splits);
    const decoded = decodeJobSplitFiles(encoded.splitFile, encoded.metaInfoFile);
    expect(decoded.map(({ split }) => [split.getPath().toString(), split.getStart(), split.getLength()]))
      .toEqual([['/input/one', 0n, 200n], ['/input/two', 200n, 42n], ['/input/three', 242n, 0n]]);
    expect(decoded.map(({ metaInfo }) => metaInfo.locations)).toEqual([['rack-a'], [], ['rack-c']]);
    const written = await writeJobSplitFiles(fs, dir, splits);
    expect(written.splitCount).toBe(3);
    expect(decodeJobSplitFiles(await readFile(join(root, 'job.split')), await readFile(join(root, 'job.splitmetainfo')))).toHaveLength(3);
    const empty = encodeJobSplitFiles([]);
    expect(decodeJobSplitFiles(empty.splitFile, empty.metaInfoFile)).toEqual([]);
    for (const [split, meta] of [
      [Buffer.from('BAD'), encoded.metaInfoFile],
      [encoded.splitFile, Buffer.from('BAD')],
      [Buffer.concat([encoded.splitFile, Buffer.from([0])]), encoded.metaInfoFile],
      [encoded.splitFile, Buffer.concat([encoded.metaInfoFile, Buffer.from([0])])],
    ]) expect(() => decodeJobSplitFiles(split, meta)).toThrow();
    const unknown = { className: 'custom.Split', getLength: () => 0n, getLocations: () => [],
      write: () => {}, readFields: () => {} };
    const custom = encodeJobSplitFiles([unknown]);
    expect(() => decodeJobSplitFiles(custom.splitFile, custom.metaInfoFile)).toThrow('No Writable split factory');
    expect(decodeJobSplitFiles(custom.splitFile, custom.metaInfoFile, { createSplit: () => unknown })[0].className)
      .toBe('custom.Split');
    expect(() => encodeJobSplitFiles(splits, { maxBlockLocations: -1 })).toThrow(RangeError);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('reads key/value records across split boundaries and honors the configured separator', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-keyvalue-'));
  const conf = new Configuration(); conf.set(KEY_VALUE_SEPARATOR, '=');
  const fs = new RawLocalFileSystem(conf);
  const name = join(root, 'records.txt'), data = Buffer.from('alpha=one\r\nplain\n=empty\nlast=two=three');
  await writeFile(name, data);
  const path = new Path(pathToFileURL(name));
  try {
    const records = [];
    for (const [start, length] of [[0, 8], [8, 11], [19, data.length - 19]]) {
      const reader = new KeyValueLineRecordReader();
      expect(reader.getProgress()).toBe(0);
      await reader.initialize(fs, new FileSplit(path, start, length));
      expect(() => reader.getKeyClass()).not.toThrow();
      while (await reader.nextKeyValue()) records.push([reader.getCurrentKey().toString(), reader.getCurrentValue().toString()]);
      expect(reader.getProgress()).toBeGreaterThanOrEqual(0);
      await reader.close(); await reader.close();
      await expect(reader.nextKeyValue()).rejects.toThrow();
    }
    expect(records).toEqual([['alpha', 'one'], ['plain', ''], ['', 'empty'], ['last', 'two=three']]);
    conf.set(KEY_VALUE_SEPARATOR, '');
    await expect(new KeyValueLineRecordReader().initialize(fs, new FileSplit(path, 0, data.length))).rejects.toThrow(RangeError);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('formats, compares, parses, and serializes Hadoop IDs', () => {
  const job = new JobID('123456', 42);
  expect(job.toString()).toBe('job_123456_0042');
  expect(JobID.forName(job.toString()).equals(job)).toBe(true);
  expect(JobID.forName(null)).toBeNull();
  for (const type of Object.values(TaskType)) {
    const task = new TaskID(job, type, 17);
    const attempt = new TaskAttemptID(task, 2);
    expect(TaskID.forName(task.toString()).equals(task)).toBe(true);
    expect(TaskAttemptID.forName(attempt.toString()).equals(attempt)).toBe(true);
    expect(attempt.getJobID().equals(job)).toBe(true);
    expect(attempt.getTaskType()).toBe(type);
    expect(attempt.isMap()).toBe(type === TaskType.MAP);
    const output = new DataOutputBuffer(); attempt.write(output);
    const restored = new TaskAttemptID(); restored.readFields(new DataInputBuffer(output.toBuffer()));
    expect(restored.equals(attempt)).toBe(true);
    expect(restored.hashCode()).toBe(attempt.hashCode());
    expect(restored.compareTo(attempt)).toBe(0);
    expect(new TaskAttemptID(task, 3).compareTo(attempt)).toBeGreaterThan(0);
  }
  for (const [parse, value] of [[JobID.forName, 'job_x_9999999999999'], [TaskID.forName, 'task_1_2_z_3'],
    [TaskAttemptID.forName, 'attempt_1_2_m_no_0']]) expect(() => parse(value)).toThrow();
  expect(() => new JobID('x', 2 ** 32)).toThrow();
  expect(() => new TaskID(job, 'INVALID', 1)).toThrow();
});
