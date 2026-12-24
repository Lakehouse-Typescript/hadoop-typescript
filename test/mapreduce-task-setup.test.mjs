import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { Text } from '../src/common/io/index.js';
import { FileInputFormat, FileOutputFormat, Job, Mapper, Partitioner, Reducer } from '../src/mapreduce/index.js';
import { sortSplitsBySize } from '../src/mapreduce/local-job-runner.js';

async function runJob(files, reducers, configure = () => {}) {
  const root = await mkdtemp(join(tmpdir(), 'mr-task-setup-'));
  class WordMapper extends Mapper {
    map(_key, value, context) { context.write(value, new Text('1')); }
  }
  try {
    const input = join(root, 'input'), output = join(root, 'output');
    await mkdir(input);
    for (const [name, text] of Object.entries(files)) await writeFile(join(input, name), text);
    const job = Job.getInstance().setNumReduceTasks(reducers)
      .registerClass('test.WordMapper', 'mapper', WordMapper).setMapperClass(WordMapper)
      .setOutputKeyClass(Text).setOutputValueClass(Text);
    configure(job);
    FileInputFormat.setInputPaths(job, input);
    FileOutputFormat.setOutputPath(job, output);
    expect(await job.waitForCompletion()).toBe(true);
    const parts = (await readdir(output)).filter(name => name.startsWith('part-')).sort();
    return Promise.all(parts.map(name => readFile(join(output, name), 'utf8')));
  } finally { await rm(root, { recursive: true, force: true }); }
}

it('numbers map tasks from the largest split to the smallest', async () => {
  expect(await runJob({ f0: 'a\n', f1: 'b\nc\nd\n', f2: 'e\nf\n' }, 0))
    .toEqual(['b\t1\nc\t1\nd\t1\n', 'e\t1\nf\t1\n', 'a\t1\n']);
  const splits = [1, 5n, 3, 5, (1n << 40n), 3n].map((length, index) => ({ index, getLength: () => length }));
  expect(sortSplitsBySize(splits).map(split => split.index)).toEqual([4, 1, 3, 2, 5, 0]);
  expect(splits.map(split => split.index)).toEqual([0, 1, 2, 3, 4, 5]);
});

it('uses the partitioner only with more than one reducer', async () => {
  let created = 0;
  class LastPartitioner extends Partitioner {
    constructor() { super(); created++; }
    getPartition(_key, partitions) { return partitions === 1 ? -1 : partitions - 1; }
  }
  const configure = job => job.registerClass('test.LastPartitioner', 'partitioner', LastPartitioner)
    .setPartitionerClass(LastPartitioner);
  expect(await runJob({ words: 'b\na\n' }, 1, configure)).toEqual(['a\t1\nb\t1\n']);
  expect(created).toBe(0);
  expect(await runJob({ words: 'b\na\n' }, 2, configure)).toEqual(['', 'a\t1\nb\t1\n']);
  expect(created).toBeGreaterThan(0);
});

it('does not count combiner output towards the spill limit', async () => {
  class FirstReducer extends Reducer {
    reduce(key, values, context) { for (const value of values) { context.write(key, value); break; } }
  }
  const configure = limit => job => job.registerClass('test.FirstReducer', 'reducer', FirstReducer)
    .setCombinerClass(FirstReducer).getConfiguration().setInt('mapreduce.task.spill.files.count.limit', limit);
  expect(await runJob({ words: 'a\nb\na\n' }, 1, configure(1))).toEqual(['a\t1\nb\t1\n']);
  await expect(runJob({ words: 'a\n' }, 1, configure(0))).rejects.toThrow(/spill.files.count.limit/);
});
