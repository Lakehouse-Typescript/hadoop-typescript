import { setImmediate as flush } from 'node:timers/promises';
import { performance } from 'node:perf_hooks';
import { expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { Path } from '../src/common/fs/index.js';
import { YarnMapReduceSpeculator } from '../src/mapreduce/yarn-speculator.js';

it('updates progress estimates and selects stalled tasks after the reporting interval', async () => {
  let now = 10_000;
  const clock = vi.spyOn(performance, 'now').mockImplementation(() => now);
  const config = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'mapreduce.job.speculative.retry-after-no-speculate': '1',
    'mapreduce.job.speculative.retry-after-speculate': '1',
    'mapreduce.task.progress-report.interval': '1',
    'yarn.app.mapreduce.am.job.task.estimator.simple.exponential.smooth.lambda-ms': '5',
    'yarn.app.mapreduce.am.job.task.estimator.simple.exponential.smooth.stagnated-ms': '10',
  })) config.set(key, value);
  let sample = { sequence: 1, progress: 0 };
  const fs = {
    async getFileStatus(path) {
      if (path.getName() !== 'progress-1.json') throw new Error('No sample in this slot');
      return { getLen: () => BigInt(Buffer.byteLength(JSON.stringify(sample))) };
    },
    async open() {
      const bytes = Buffer.from(JSON.stringify(sample));
      return { async readFully(destination) { bytes.copy(destination); }, async close() {} };
    },
  };
  const speculator = new YarnMapReduceSpeculator(fs, new Path('/job'), 1, config, 2, 0);
  const task = { taskId: 'm-1', stage: 0, speculationRequested: false,
    attempts: [{ attempt: 1, startedAtMs: 0 }] };
  try {
    speculator.complete('m-0', 100);
    speculator.start('m-1', 1);
    expect(speculator.duration('m-1', 1)).toBe(1);
    expect(speculator.select([task])).toEqual([]);
    await flush();
    now += 10;
    sample = { sequence: 2, progress: 0.00001 };
    expect(speculator.select([task])).toEqual([]);
    await flush();
    now += 10;
    sample = { sequence: 4, progress: 0.00002 };
    expect(speculator.select([task])).toEqual(['m-1']);
    await flush();
    now += 21;
    sample = { sequence: 6, progress: 0.00002 };
    expect(speculator.select([task])).toEqual(['m-1']);
    await flush();
    expect(speculator.select([task])).toEqual(['m-1']);
    await flush();
    now += 2;
    expect(speculator.select([{ ...task, attempts: [{ attempt: 2, startedAtMs: 0 }] }])).toEqual([]);
    speculator.clearAttempts('m-1');
    expect(speculator.duration('m-1', 1)).toBeUndefined();
  } finally { speculator.close(); clock.mockRestore(); }
});
