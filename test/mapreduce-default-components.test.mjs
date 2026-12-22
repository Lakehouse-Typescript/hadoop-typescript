import { expect, it, vi } from 'vitest';
import { IllegalArgumentException } from '../src/common/fs/index.js';
import { HashPartitioner, Mapper, OutputCommitter, OutputFormat, Reducer } from '../src/mapreduce/classes.js';

it('runs the default mapper and reducer and cleans up after a failed record', async () => {
  const records = [['a', 1], ['b', 2]], written = [];
  let index = -1;
  const context = {
    nextKeyValue: async () => ++index < records.length,
    getCurrentKey: () => records[index][0], getCurrentValue: () => records[index][1],
    write: (key, value) => written.push([key, value]),
  };
  await new Mapper().run(context);
  expect(written).toEqual(records);

  let keyIndex = -1;
  const groups = [['a', [1, 2]], ['b', [3]]];
  const reduceContext = { nextKey: () => ++keyIndex < groups.length,
    getCurrentKey: () => groups[keyIndex][0], getValues: () => groups[keyIndex][1],
    write: (key, value) => written.push([key, value]) };
  await new Reducer().run(reduceContext);
  expect(written.slice(2)).toEqual([['a', 1], ['a', 2], ['b', 3]]);

  const mapper = new Mapper();
  const cleanup = vi.spyOn(mapper, 'cleanup');
  mapper.map = () => { throw new Error('record failed'); };
  index = -1;
  await expect(mapper.run(context)).rejects.toThrow('record failed');
  expect(cleanup).toHaveBeenCalledOnce();
  const reducer = new Reducer();
  const reduceCleanup = vi.spyOn(reducer, 'cleanup');
  reducer.reduce = () => { throw new Error('group failed'); };
  keyIndex = -1;
  await expect(reducer.run(reduceContext)).rejects.toThrow('group failed');
  expect(reduceCleanup).toHaveBeenCalledOnce();
});

it('provides default output lifecycle and partitions Hadoop key types', async () => {
  class Committer extends OutputCommitter {
    async cleanupJob(context) { context.cleaned++; }
    async setupJob() {}
    async setupTask() {}
    async needsTaskCommit() { return false; }
    async commitTask() {}
    async abortTask() {}
  }
  const committer = new Committer(), context = { cleaned: 0 };
  expect(committer.getWorkPath(context)).toBeUndefined();
  expect(committer.isRecoverySupported(context)).toBe(false);
  expect(committer.isCommitJobRepeatable(context)).toBe(false);
  await committer.commitJob(context);
  await committer.abortJob(context, 'FAILED');
  await committer.recoverTask(context);
  expect(context.cleaned).toBe(2);
  expect(new OutputFormat().getOutputCommitter(context)).toBeUndefined();

  const partitioner = new HashPartitioner();
  for (const [key, hash] of [['abc', 96354], [17, 17], [17n, 17], [true, 1231], [false, 1237],
    [{ hashCode: () => -5 }, -5]]) {
    expect(partitioner.getPartition(key, 7)).toBe((hash & 0x7fffffff) % 7);
  }
  expect(() => partitioner.getPartition('x', 0)).toThrow(IllegalArgumentException);
  expect(() => partitioner.getPartition(null, 1)).toThrow(TypeError);
});
