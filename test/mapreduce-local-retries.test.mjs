import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { Text } from '../src/common/io/index.js';
import { FileInputFormat, FileOutputFormat, Job, Mapper, Reducer, JobCounter, JOB_COUNTER_GROUP,
  TaskCounter, TASK_COUNTER_GROUP } from '../src/mapreduce/index.js';

it('retries failed map and reduce attempts with compressed shuffle output', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-local-retries-'));
  const configuration = new YarnConfiguration();
  configuration.setBoolean('mapreduce.map.output.compress', true);
  configuration.set('mapreduce.map.output.compress.codec', 'org.apache.hadoop.io.compress.GzipCodec');
  let mapAttempts = 0, reduceAttempts = 0;
  class RetryMapper extends Mapper {
    setup(context) {
      mapAttempts++;
      expect(context.getJobID()).toBeDefined();
      expect(context.getConfiguration()).toBeDefined();
      expect(context.getProgress()).toBeGreaterThanOrEqual(0);
      context.getCounter('custom', 'records').increment();
    }
    map(_key, value, context) {
      context.write(new Text('all'), value);
      if (context.getTaskAttemptID().getId() === 0) throw new Error('retry map');
    }
  }
  class RetryReducer extends Reducer {
    setup(context) {
      reduceAttempts++;
      expect(context.getJobID()).toBeDefined();
      expect(context.getConfiguration()).toBeDefined();
      expect(context.getProgress()).toBeGreaterThanOrEqual(0);
      context.getCounter('custom', 'groups').increment();
    }
    reduce(key, values, context) {
      let count = 0;
      for (const _value of values) count++;
      if (context.getTaskAttemptID().getId() === 0) throw new Error('retry reduce');
      context.write(key, new Text(String(count)));
    }
  }
  try {
    const input = join(root, 'input'), output = join(root, 'output');
    await writeFile(input, 'a\nb\nc\n');
    const job = Job.getInstance(configuration, 'retries').setNumReduceTasks(1)
      .registerClass('test.RetryMapper', 'mapper', RetryMapper)
      .registerClass('test.RetryReducer', 'reducer', RetryReducer)
      .setMapperClass(RetryMapper).setReducerClass(RetryReducer)
      .setMapOutputKeyClass(Text).setMapOutputValueClass(Text)
      .setOutputKeyClass(Text).setOutputValueClass(Text);
    FileInputFormat.setInputPaths(job, input);
    FileOutputFormat.setOutputPath(job, output);
    expect(await job.waitForCompletion()).toBe(true);
    expect([mapAttempts, reduceAttempts]).toEqual([2, 2]);
    expect(await readFile(join(output, 'part-r-00000'), 'utf8')).toBe('all\t3\n');
    const counters = job.getCounters();
    expect(counters.getCounter(JOB_COUNTER_GROUP, JobCounter.TOTAL_LAUNCHED_MAPS).getValue()).toBe(2n);
    expect(counters.getCounter(JOB_COUNTER_GROUP, JobCounter.TOTAL_LAUNCHED_REDUCES).getValue()).toBe(2n);
    expect(counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_OUTPUT_RECORDS).getValue()).toBe(3n);
    expect(counters.getCounter('custom', 'records').getValue()).toBe(1n);
  } finally { await rm(root, { recursive: true, force: true }); }
}, 30_000);

it('aborts failed jobs and removes staging output', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-local-abort-'));
  class FailingMapper extends Mapper { map() { throw new Error('record failed'); } }
  try {
    const input = join(root, 'input'), output = join(root, 'output');
    await writeFile(input, 'one\n');
    const configuration = new YarnConfiguration();
    configuration.setInt('mapreduce.map.maxattempts', 2);
    const job = Job.getInstance(configuration, 'failed').setNumReduceTasks(0)
      .registerClass('test.FailingMapper', 'mapper', FailingMapper).setMapperClass(FailingMapper);
    FileInputFormat.setInputPaths(job, input);
    FileOutputFormat.setOutputPath(job, output);
    await expect(job.waitForCompletion()).rejects.toThrow('record failed');
    expect(await readdir(root)).toEqual(['input']);
    expect(job.getCounters().getCounter(JOB_COUNTER_GROUP, JobCounter.NUM_FAILED_MAPS).getValue()).toBe(1n);
  } finally { await rm(root, { recursive: true, force: true }); }
}, 30_000);
