import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { BooleanWritable, DoubleWritable, IntWritable, LongWritable, NullWritable, Text } from '../src/common/io/index.js';
import { FileInputFormat, FileOutputFormat, Job, Mapper, Reducer, TASK_COUNTER_GROUP, TaskCounter,
  TextOutputFormat } from '../src/mapreduce/index.js';

async function runJob(write, reducers, outputFormat = TextOutputFormat, attempts = 1) {
  const root = await mkdtemp(join(tmpdir(), 'mr-output-types-'));
  class WritingMapper extends Mapper {
    map(key, value, context) { if (reducers === 0) write(context); else context.write(value, value); }
  }
  class WritingReducer extends Reducer {
    reduce(_key, _values, context) { write(context); }
  }
  try {
    const input = join(root, 'input'), output = join(root, 'output');
    await writeFile(input, 'line\n');
    const job = Job.getInstance().setNumReduceTasks(reducers)
      .registerClass('test.WritingMapper', 'mapper', WritingMapper).setMapperClass(WritingMapper)
      .registerClass('test.WritingReducer', 'reducer', WritingReducer).setReducerClass(WritingReducer)
      .setOutputKeyClass(Text).setOutputValueClass(Text);
    if (outputFormat !== TextOutputFormat) job.registerClass('test.OutputFormat', 'outputFormat', outputFormat);
    job.setOutputFormatClass(outputFormat);
    job.getConfiguration().setInt('mapreduce.map.maxattempts', attempts);
    job.getConfiguration().setInt('mapreduce.reduce.maxattempts', attempts);
    FileInputFormat.setInputPaths(job, input);
    FileOutputFormat.setOutputPath(job, output);
    expect(await job.waitForCompletion()).toBe(true);
    const text = await readFile(join(output, reducers === 0 ? 'part-m-00000' : 'part-r-00000'), 'utf8');
    return { text, counters: job.getCounters() };
  } finally { await rm(root, { recursive: true, force: true }); }
}

// Hadoop 3.5.0 writes the same lines for these records when Text is declared for both types.
it.each([0, 1])('passes any output types to the output format with %s reducers', async reducers => {
  const { text, counters } = await runJob(context => {
    context.write(new IntWritable(7), new LongWritable(-8n));
    context.write(new Text('t'), new DoubleWritable(1.5));
    context.write('string', 9);
    context.write(NullWritable.get(), new Text('nw'));
    context.write(null, new IntWritable(3));
    context.write(new BooleanWritable(true), null);
    context.write(3000000000n, true);
    context.write(null, null);
  }, reducers);
  expect(text).toBe('7\t-8\nt\t1.5\nstring\t9\nnw\n3\ntrue\n3000000000\ttrue\n');
  const name = reducers === 0 ? TaskCounter.MAP_OUTPUT_RECORDS : TaskCounter.REDUCE_OUTPUT_RECORDS;
  expect(counters.getCounter(TASK_COUNTER_GROUP, name).getValue()).toBe(8n);
}, 30_000);

it('copies output values and keeps their classes', async () => {
  const seen = [];
  class RecordingFormat extends TextOutputFormat {
    async getRecordWriter(...args) {
      const writer = await super.getRecordWriter(...args);
      return { write: (key, value) => { seen.push([key, value]); return writer.write(key, value); }, close: () => writer.close() };
    }
  }
  class OtherText extends Text {}
  const { text } = await runJob(context => {
    const value = new OtherText('first');
    context.write(undefined, value);
    value.set('second');
    context.write(1.5, value);
  }, 0, RecordingFormat);
  expect(text).toBe('first\n1.5\tsecond\n');
  expect(seen.map(([key, value]) => [key, value.constructor])).toEqual([[null, OtherText], [1.5, OtherText]]);
});

it('rejects output objects that cannot be stored', async () => {
  await expect(runJob(context => context.write({ plain: true }, new Text('value')), 0))
    .rejects.toThrow(/output key must be a Writable, a primitive value or null/);
  await expect(runJob(context => context.write(null, []), 0)).rejects.toThrow(/output value must be a Writable/);
});
