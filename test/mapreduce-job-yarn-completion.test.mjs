import { afterEach, expect, it, vi } from 'vitest';
import { Counters } from '../src/mapreduce/counters.js';
import { Job } from '../src/mapreduce/job.js';
import { YarnMapReduceRunner } from '../src/mapreduce/yarn-job-runner.js';
import { YarnFinalApplicationStatus } from '../src/yarn/protocol/application-client-protocol.js';

afterEach(() => vi.restoreAllMocks());

it('submits a YARN job once and applies successful counters once across repeated waits', async () => {
  const counters = new Counters();
  counters.findCounter('group', 'records').increment(7n);
  const handle = {
    waitForCompletion: vi.fn(async () => ({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED })),
    getCounters: vi.fn(async () => counters),
  };
  const submit = vi.spyOn(YarnMapReduceRunner.prototype, 'submit').mockResolvedValue(handle);
  const options = { command: ['node', 'runtime.js'] };
  const job = Job.getInstance().setYarnExecution(options);
  job.getCounters().findCounter('old', 'records').increment(2n);
  expect(await Promise.all([job.waitForCompletion(), job.waitForCompletion()])).toEqual([true, true]);
  expect(submit).toHaveBeenCalledExactlyOnceWith(job, options);
  expect(job.getYarnJobHandle()).toBe(handle);
  expect(job.getCounters().findCounter('group', 'records').getValue()).toBe(7n);
  expect(job.getCounters().findCounter('old', 'records').getValue()).toBe(0n);
  expect(() => job.setYarnExecution(options)).toThrow(/already been submitted/);
});

it('returns failure without merging counters for an unsuccessful YARN job', async () => {
  const handle = { waitForCompletion: async () => ({ finalStatus: YarnFinalApplicationStatus.FAILED }),
    getCounters: vi.fn() };
  vi.spyOn(YarnMapReduceRunner.prototype, 'submit').mockResolvedValue(handle);
  const job = Job.getInstance().setYarnExecution({ command: ['node'] });
  expect(await job.waitForCompletion()).toBe(false);
  expect(handle.getCounters).not.toHaveBeenCalled();
});
