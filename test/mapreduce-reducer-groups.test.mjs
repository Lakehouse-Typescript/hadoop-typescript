import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { Text } from '../src/common/io/index.js';
import { FileInputFormat, FileOutputFormat, Job, Mapper, Reducer,
  TASK_COUNTER_GROUP, TaskCounter } from '../src/mapreduce/index.js';

it.each(['skip', 'break', 'manual', 'all'])('drains reducer groups when values are consumed with %s', async mode => {
  const root = await mkdtemp(join(tmpdir(), 'mr-reducer-groups-'));
  class GroupMapper extends Mapper {
    map(_key, value, context) {
      context.write(new Text(value.toString()[0]), value);
    }
  }
  class FirstValueReducer extends Reducer {
    reduce(key, values, context) {
      let first;
      if (mode === 'manual') first = values[Symbol.iterator]().next().value;
      else if (mode !== 'skip') {
        for (const value of values) {
          first ??= value;
          if (mode === 'break') break;
        }
      }
      context.write(key, first ?? new Text('skipped'));
    }
  }
  try {
    const input = join(root, 'input'), output = join(root, 'output');
    await writeFile(input, 'a1\na2\nb1\nb2\nc1\nc2\n');
    const job = Job.getInstance().setNumReduceTasks(1)
      .registerClass('test.GroupMapper', 'mapper', GroupMapper)
      .registerClass('test.FirstValueReducer', 'reducer', FirstValueReducer)
      .setMapperClass(GroupMapper).setReducerClass(FirstValueReducer)
      .setMapOutputKeyClass(Text).setMapOutputValueClass(Text)
      .setOutputKeyClass(Text).setOutputValueClass(Text);
    FileInputFormat.setInputPaths(job, input);
    FileOutputFormat.setOutputPath(job, output);
    expect(await job.waitForCompletion()).toBe(true);
    const lines = (await readFile(join(output, 'part-r-00000'), 'utf8')).trim().split('\n');
    expect(lines.map(line => line.split('\t')[0])).toEqual(['a', 'b', 'c']);
    const counters = job.getCounters();
    expect(counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.REDUCE_INPUT_GROUPS).getValue()).toBe(3n);
    expect(counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.REDUCE_INPUT_RECORDS).getValue()).toBe(6n);
  } finally { await rm(root, { recursive: true, force: true }); }
}, 30_000);

async function runKeyJob(records, configure) {
  const root = await mkdtemp(join(tmpdir(), 'mr-reducer-keys-'));
  class PairMapper extends Mapper {
    map(_key, value, context) {
      const [key, text] = value.toString().split(' ');
      context.write(new Text(key), new Text(text));
    }
  }
  class PrefixComparator {
    compare(left, leftStart, _leftLength, right, rightStart) { return left[leftStart + 1] - right[rightStart + 1]; }
  }
  try {
    const input = join(root, 'input'), output = join(root, 'output');
    await writeFile(input, records.map(record => record + '\n').join(''));
    const job = Job.getInstance().setNumReduceTasks(1)
      .registerClass('test.PairMapper', 'mapper', PairMapper).setMapperClass(PairMapper)
      .registerClass('test.PrefixComparator', 'comparator', PrefixComparator)
      .setOutputKeyClass(Text).setOutputValueClass(Text);
    configure(job, PrefixComparator);
    FileInputFormat.setInputPaths(job, input);
    FileOutputFormat.setOutputPath(job, output);
    expect(await job.waitForCompletion()).toBe(true);
    return (await readFile(join(output, 'part-r-00000'), 'utf8')).trimEnd().split('\n');
  } finally { await rm(root, { recursive: true, force: true }); }
}

// The expected keys were recorded from the same reducers on Hadoop 3.5.0.
it.each([
  ['all', ['in:a#1', 'a#1=v1', 'a#2=v2', 'a#3=v3', 'after:a#3', 'in:b#1', 'b#1=w1', 'b#2=w2', 'after:b#2',
    'in:c#1', 'c#1=x1', 'after:c#1']],
  ['two', ['in:a#1', 'a#1=v1', 'a#2=v2', 'after:a#2', 'in:b#1', 'b#1=w1', 'b#2=w2', 'after:b#2',
    'in:c#1', 'c#1=x1', 'after:c#1']],
  ['none', ['in:a#1', 'after:a#1', 'in:b#1', 'after:b#1', 'in:c#1', 'after:c#1']],
])('advances one key object with the values when a reducer reads %s of them', async (mode, expected) => {
  const keys = [], trace = [];
  class KeyReducer extends Reducer {
    setup(context) { trace.push('setup:' + context.getCurrentKey()); }
    reduce(key, values, context) {
      keys.push(key);
      trace.push('in:' + key);
      let count = 0;
      if (mode !== 'none') {
        for (const value of values) {
          expect(context.getCurrentKey()).toBe(key);
          trace.push(key + '=' + value);
          if (mode === 'two' && ++count === 2) break;
        }
      }
      trace.push('after:' + key);
    }
    cleanup(context) { trace.push('cleanup:' + context.getCurrentKey()); }
  }
  await runKeyJob(['a#2 v2', 'b#1 w1', 'a#1 v1', 'a#3 v3', 'b#2 w2', 'c#1 x1'], (job, PrefixComparator) => job
    .registerClass('test.KeyReducer', 'reducer', KeyReducer).setReducerClass(KeyReducer)
    .setGroupingComparatorClass(PrefixComparator));
  expect(trace).toEqual(['setup:null', ...expected, 'cleanup:c#1']);
  expect(new Set(keys).size).toBe(1);
  expect(keys.map(String)).toEqual(['c#1', 'c#1', 'c#1']);
}, 30_000);

it('gives a grouping combiner the key of each value', async () => {
  class CopyReducer extends Reducer {
    reduce(key, values, context) { for (const value of values) context.write(key, value); }
  }
  expect(await runKeyJob(['a#2 v2', 'b#1 w1', 'a#1 v1', 'b#2 w2'], (job, PrefixComparator) => job
    .registerClass('test.CopyReducer', 'reducer', CopyReducer).setCombinerClass(CopyReducer).setReducerClass(CopyReducer)
    .setCombinerKeyGroupingComparatorClass(PrefixComparator)))
    .toEqual(['a#1\tv1', 'a#2\tv2', 'b#1\tw1', 'b#2\tw2']);
}, 30_000);
