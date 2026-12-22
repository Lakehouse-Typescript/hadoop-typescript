import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { Text, WritableComparator } from '../src/common/io/index.js';
import { FileInputFormat, FileOutputFormat, HashPartitioner, Job, Mapper, Reducer, TextOutputFormat } from '../src/mapreduce/index.js';
import { KeyValueTextInputFormat } from '../src/mapreduce/input/key-value-text-input-format.js';
import { KEY_VALUE_SEPARATOR } from '../src/mapreduce/input/key-value-line-record-reader.js';

class TextComparator extends WritableComparator {
  constructor() { super(Text); }
}

it('configures a local job with registered classes and comparators', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mapreduce-job-'));
  try {
    const input = join(root, 'input'), output = join(root, 'output');
    await mkdir(input);
    await writeFile(join(input, 'records'), 'pear=two\napple=one\n');
    const config = new Configuration();
    config.set(KEY_VALUE_SEPARATOR, '=');
    const job = Job.getInstance(config, 'key-value')
      .registerClass('example.TextComparator', 'comparator', TextComparator)
      .setWorkingDirectory(root)
      .setInputFormatClass(KeyValueTextInputFormat).setMapperClass(Mapper)
      .setCombinerClass(Reducer).setReducerClass(Reducer).setOutputFormatClass(TextOutputFormat)
      .setPartitionerClass(HashPartitioner)
      .setSortComparatorClass(TextComparator).setGroupingComparatorClass(TextComparator)
      .setCombinerKeyGroupingComparatorClass(TextComparator)
      .setMapOutputKeyClass(Text).setMapOutputValueClass(Text).setOutputKeyClass(Text).setOutputValueClass(Text)
      .setNumReduceTasks(1).setJar('job.jar').setUser('user03')
      .setJobSetupCleanupNeeded(true).setTaskCleanupNeeded(false);
    expect(job.getJobName()).toBe('key-value');
    expect(job.getInputFormatClass()).toBe(KeyValueTextInputFormat);
    expect(job.getMapperClass()).toBe(Mapper);
    expect(job.getCombinerClass()).toBe(Reducer);
    expect(job.getReducerClass()).toBe(Reducer);
    expect(job.getOutputFormatClass()).toBe(TextOutputFormat);
    expect(job.getPartitionerClass()).toBe(HashPartitioner);
    expect(job.getMapOutputKeyClass()).toBe(Text);
    expect(job.getMapOutputValueClass()).toBe(Text);
    expect(job.getOutputKeyClass()).toBe(Text);
    expect(job.getOutputValueClass()).toBe(Text);
    expect(job.getSortComparator()).toBeInstanceOf(TextComparator);
    expect(job.getGroupingComparator()).toBeInstanceOf(TextComparator);
    expect(job.getCombinerKeyGroupingComparator()).toBeInstanceOf(TextComparator);
    expect(job.getJar()).toBe('job.jar');
    expect(job.getUser()).toBe('user03');
    expect(job.getJobSetupCleanupNeeded()).toBe(true);
    expect(job.getTaskCleanupNeeded()).toBe(false);
    expect(job.getYarnJobHandle()).toBeUndefined();
    FileInputFormat.setInputPaths(job, pathToFileURL(input).href);
    FileOutputFormat.setOutputPath(job, pathToFileURL(output).href);
    expect(await job.waitForCompletion()).toBe(true);
    const part = (await readdir(output)).find(name => name.startsWith('part-'));
    expect(await readFile(join(output, part), 'utf8')).toBe('apple\tone\npear\ttwo\n');
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('requires YARN options before submitting a YARN job', async () => {
  const job = Job.getInstance();
  job.getConfiguration().set('mapreduce.framework.name', 'yarn');
  await expect(job.waitForCompletion()).rejects.toThrow(/YARN execution options/);
  expect(job.setYarnExecution({})).toBe(job);
  expect(job.getYarnJobHandle()).toBeUndefined();
});
