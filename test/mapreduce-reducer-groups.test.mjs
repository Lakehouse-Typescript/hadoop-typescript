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
