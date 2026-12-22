import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { FileSystem, Path, RawLocalFileSystem } from '../src/common/fs/index.js';
import { collectFileSystemStatistics } from '../src/common/fs/file-system-statistics.js';
import {
  DataInputBuffer, DataOutputBuffer, MD5Hash, ObjectWritable, ObjectWritableTypes, Text, WritableClassRegistry,
} from '../src/common/io/index.js';
import { Counter, Counters, FILE_SYSTEM_COUNTER_GROUP, TASK_COUNTER_GROUP } from '../src/mapreduce/counters.js';
import { JobID, TaskID, TaskAttemptID, TaskType } from '../src/mapreduce/ids.js';
import { FileInputFormat, FileOutputFormat, Job } from '../src/mapreduce/index.js';

it('isolates filesystem statistics between asynchronous tasks', async () => {
  const fs = new RawLocalFileSystem();
  const statistics = fs.getStatistics();
  const tasks = await Promise.all([3n, 7n].map(async amount => collectFileSystemStatistics(async () => {
    statistics.registerTaskActivity();
    await Promise.resolve();
    statistics.incrementBytesWritten(amount);
    statistics.incrementReadOps();
    statistics.incrementLargeReadOps(2);
    statistics.incrementWriteOps(3);
    statistics.incrementBytesReadErasureCoded(4);
    return amount;
  })));
  expect(tasks.map(task => task.result)).toEqual([3n, 7n]);
  for (const [index, task] of tasks.entries()) {
    expect(task.statistics.get('FILE')).toEqual({
      bytesRead: 0n, bytesWritten: [3n, 7n][index], readOps: 1n, largeReadOps: 2n,
      writeOps: 3n, bytesReadErasureCoded: 4n,
    });
  }
  expect(statistics.snapshot().bytesWritten).toBe(10n);
  expect(fs.getUri().toString()).toBe('file:///');
  expect(FileSystem.getDefaultUri(new Configuration({ loadDefaults: false })).toString()).toBe('file:///');
  expect(() => statistics.incrementWriteOps(-1)).toThrow(RangeError);
  await fs.close();
});

it('reads and copies MD5 digests using the Hadoop binary representation', () => {
  const digest = MD5Hash.digest('abc');
  expect(digest.toString()).toBe('900150983cd24fb0d6963f7d28e17f72');
  expect(digest.getDigest()).toEqual(Buffer.from(digest.toString(), 'hex'));
  expect(digest.quarterDigest()).toBe(digest.hashCode());
  expect(digest.halfDigest()).toBe(Buffer.from('900150983cd24fb0', 'hex').readBigInt64BE());
  const output = new DataOutputBuffer();
  digest.write(output);
  const restored = MD5Hash.read(new DataInputBuffer(output.toBuffer()));
  expect(restored.equals(digest)).toBe(true);
  const copy = new MD5Hash();
  copy.set(digest);
  digest.setDigest('00000000000000000000000000000000');
  expect(copy.compareTo(digest)).toBeGreaterThan(0);
  expect(copy.equals(restored)).toBe(true);
});

it('exposes job and counter identities through their public accessors', () => {
  const job = new JobID('tracker', 12);
  const task = new TaskID(job, TaskType.MAP, 4);
  const attempt = new TaskAttemptID(task, 2);
  expect(job.getJtIdentifier()).toBe('tracker');
  expect(job.appendTo('job')).toBe('job_tracker_0012');
  expect(attempt.getTaskID()).toBe(task);
  expect(TaskID.getAllTaskTypes()).toBe('(m|r|s|c|t)');
  const counters = new Counters();
  expect(counters.getGroup(TASK_COUNTER_GROUP).isFrameworkGroup()).toBe(true);
  expect(counters.getGroup(FILE_SYSTEM_COUNTER_GROUP).isFileSystemGroup()).toBe(true);
  expect(counters.getGroup('custom').isFrameworkGroup()).toBe(false);
  const counter = new Counter('rows');
  counter.setValue(42n);
  expect(counter.getValue()).toBe(42n);
});

it('serializes registered writable subclasses and typed arrays with an explicit configuration', () => {
  class TaggedText extends Text {}
  const registry = new WritableClassRegistry([{ className: 'example.TaggedText', valueClass: TaggedText }]);
  const configuration = new Configuration({ loadDefaults: false }).set('example.setting', 'value');
  const options = { configuration, writableClassRegistry: registry };
  const output = new DataOutputBuffer();
  ObjectWritable.writeObject(output, new TaggedText('hello'), ObjectWritableTypes.writable('org.apache.hadoop.io.Text'), options);
  const value = ObjectWritable.readObject(new DataInputBuffer(output.toBuffer()), options);
  expect(value).toBeInstanceOf(TaggedText);
  expect(value.toString()).toBe('hello');
  const writable = new ObjectWritable();
  writable.setConf(configuration);
  expect(writable.getConf()).toBe(configuration);
  ObjectWritable.readObjectInto(new DataInputBuffer(output.toBuffer()), writable, options);
  expect(writable.get().toString()).toBe('hello');

  output.reset();
  ObjectWritable.writeObject(output, Uint8Array.from([0, 128, 255]), ObjectWritableTypes.array(ObjectWritableTypes.byte));
  expect(ObjectWritable.readObject(new DataInputBuffer(output.toBuffer()))).toEqual([0, -128, -1]);
});

it('runs a local job through its direct entry point and exposes the configured output path', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mapreduce-direct-job-'));
  try {
    const input = join(root, 'input'), output = join(root, 'output');
    await mkdir(input);
    await writeFile(join(input, 'data'), 'one\ntwo\n');
    const job = Job.getInstance().setJobName('direct').setNumReduceTasks(0);
    expect(FileOutputFormat.getOutputPath(job)).toBeNull();
    FileInputFormat.setInputPaths(job, pathToFileURL(input).href);
    FileOutputFormat.setOutputPath(job, pathToFileURL(output).href);
    expect(FileOutputFormat.getOutputPath(job).toUri().path).toBe(output);
    await job.runLocal();
    const part = (await readdir(output)).find(name => name.startsWith('part-'));
    expect(await readFile(join(output, part), 'utf8')).toBe('0\tone\n4\ttwo\n');
  } finally { await rm(root, { recursive: true, force: true }); }
});
