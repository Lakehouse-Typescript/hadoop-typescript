import { access } from 'node:fs/promises';
import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { Text, WritableComparator } from '../src/common/io/index.js';
import { Counters, JobID, TaskAttemptID, TaskID, TaskType, Reducer, TASK_COUNTER_GROUP, TaskCounter } from '../src/mapreduce/index.js';
import { HashPartitioner } from '../src/mapreduce/classes.js';
import { LocalJobCommitContext, LocalReducerContext, LocalTaskAttemptContext, combineMapOutputSegments }
  from '../src/mapreduce/local-job-runner.js';
import { LocalMapOutputSpiller, LocalShuffleWorkspace, openRecordSegment } from '../src/mapreduce/local-shuffle.js';

function fixture() {
  const configuration = new Configuration();
  const classes = { configuration, keyClass: Text, valueClass: Text };
  const workspace = new LocalShuffleWorkspace(configuration);
  const job = new JobID('123', 1), attempt = new TaskAttemptID(new TaskID(job, TaskType.MAP, 0), 0);
  const comparator = WritableComparator.get(Text, configuration);
  const spiller = new LocalMapOutputSpiller(workspace, classes, new HashPartitioner(), 1, comparator);
  for (const [key, value] of [['a', '1'], ['a', '2'], ['b', '3']]) spiller.write(new Text(key), new Text(value));
  return { configuration, classes, workspace, job, attempt, comparator, segment: spiller.finish()[0] };
}

it('drains partially consumed reducer groups and reports invalid comparators', () => {
  const f = fixture();
  const source = openRecordSegment(f.segment, f.classes);
  const counters = new Counters(f.configuration), output = [];
  try {
    const jobContext = new LocalJobCommitContext(f.configuration, f.job);
    const taskContext = new LocalTaskAttemptContext(f.configuration, f.attempt);
    expect(jobContext.getConfiguration()).toBe(f.configuration);
    expect(jobContext.getJobID()).toBe(f.job);
    expect(taskContext.getJobID()).toBe(f.job);
    const context = new LocalReducerContext(source, f.configuration, f.attempt, counters, 'reduce', f.comparator,
      (key, value) => output.push([key.toString(), value.toString()]));
    expect(context.nextKey()).toBe(true);
    for (const value of context.getValues()) { context.write(context.getCurrentKey(), value); break; }
    expect(context.nextKey()).toBe(true);
    expect([...context.getValues()].map(value => value.toString())).toEqual(['3']);
    expect(context.nextKey()).toBe(false);
    expect(output).toEqual([['a', '1']]);
    expect(counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.REDUCE_INPUT_RECORDS).getValue()).toBe(3n);

    const invalidSource = openRecordSegment(f.segment, f.classes);
    try {
      const invalid = new LocalReducerContext(invalidSource, f.configuration, f.attempt, counters, 'reduce',
        { compare: () => NaN }, () => {});
      expect(invalid.nextKey()).toBe(true);
      expect(() => [...invalid.getValues()]).toThrow(/non-finite/);
    } finally { invalidSource.close(); }
  } finally { source.close(); f.workspace.cleanup(); }
});

it('keeps input runs available when a combiner fails', async () => {
  const f = fixture(), failure = new Error('combine failed');
  class FailingCombiner extends Reducer {
    async reduce() { throw failure; }
  }
  try {
    await expect(combineMapOutputSegments(FailingCombiner, [f.segment], f.workspace, f.classes,
      new HashPartitioner(), 1, f.comparator, f.comparator, f.configuration,
      f.attempt, new Counters(f.configuration))).rejects.toBe(failure);
    await expect(access(f.segment.file.path)).resolves.toBeUndefined();
    const source = openRecordSegment(f.segment, f.classes);
    try { expect(source.next().value.toString()).toBe('1'); } finally { source.close(); }
  } finally { f.workspace.cleanup(); }
});
