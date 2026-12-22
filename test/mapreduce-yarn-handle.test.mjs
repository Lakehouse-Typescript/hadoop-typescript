import { mkdtemp, mkdir, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { afterEach, expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { Path } from '../src/common/fs/index.js';
import { DataOutputBuffer } from '../src/common/io/index.js';
import { Counters } from '../src/mapreduce/counters.js';
import { FileInputFormat } from '../src/mapreduce/input/file-input-format.js';
import { Job } from '../src/mapreduce/job.js';
import { FileOutputFormat } from '../src/mapreduce/output/file-output-format.js';
import { YarnMapReduceJobHandle, YarnMapReduceRunner } from '../src/mapreduce/yarn-job-runner.js';
import { YarnClient } from '../src/yarn/client/yarn-client.js';
import { YarnApplicationState as State, YarnFinalApplicationStatus as Final } from '../src/yarn/protocol/application-client-protocol.js';

afterEach(() => vi.restoreAllMocks());
const path = value => new Path(pathToFileURL(value).href);

it('retries finalization after counters arrive and preserves unpublished history', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-job-handle-'));
  const jobDir = join(root, 'job'), staging = join(root, 'staging'), history = join(root, 'history');
  let report = { state: State.RUNNING, finalStatus: Final.UNDEFINED };
  const close = vi.fn();
  const connect = vi.spyOn(YarnClient, 'connect').mockResolvedValue({ getApplicationReport: async () => report, close });
  const handle = new YarnMapReduceJobHandle({ clusterTimestamp: 1n, id: 1 }, path(jobDir), path(staging),
    new YarnConfiguration(), { command: ['node'] });
  try {
    await mkdir(jobDir); await mkdir(staging);
    await expect(handle.cleanup()).rejects.toThrow(/running/);
    report = { state: State.FINISHED, finalStatus: Final.SUCCEEDED };
    await expect(handle.waitForCompletion()).rejects.toThrow();
    const counters = new Counters(); counters.findCounter('group', 'records').increment(3n);
    const output = new DataOutputBuffer(); counters.write(output);
    await writeFile(join(jobDir, 'counters.bin'), output.toBuffer());
    expect(await handle.waitForCompletion()).toBe(report);
    expect(handle.cleanupError.message).toMatch(/history was not published/);
    expect((await handle.getCounters()).findCounter('group', 'records').getValue()).toBe(3n);
    const calls = connect.mock.calls.length;
    expect(await handle.getReport()).toBe(report);
    expect(await handle.waitForCompletion()).toBe(report);
    expect(connect).toHaveBeenCalledTimes(calls);
    expect(await handle.getHistoryPath()).toBeUndefined();
    await writeFile(join(jobDir, 'history-path.txt'), history);
    expect((await handle.getHistoryPath()).toString()).toBe(history);
    await handle.cleanup();
    await expect(stat(jobDir)).rejects.toMatchObject({ code: 'ENOENT' });
    await expect(stat(staging)).rejects.toMatchObject({ code: 'ENOENT' });
    expect(close).toHaveBeenCalledTimes(calls);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('validates submission options and required job settings before contacting YARN', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-job-validation-'));
  const connect = vi.spyOn(YarnClient, 'connect').mockRejectedValue(new Error('Unexpected YARN connection'));
  const runner = new YarnMapReduceRunner();
  const job = Job.getInstance(new YarnConfiguration());
  try {
    await expect(runner.submit(job, { command: [] })).rejects.toThrow(/runtime command/);
    await expect(runner.submit(job, { command: ['node'], pollIntervalMs: 0 })).rejects.toThrow(/poll interval/);
    await expect(runner.submit(job, { command: ['node'], environment: { 'bad name': 'x' } })).rejects.toThrow(/environment/);
    await expect(runner.submit(job, { command: ['node'] })).rejects.toThrow(/input paths/);
    await mkdir(join(root, 'input'));
    FileInputFormat.setInputPaths(job, path(join(root, 'input')));
    FileOutputFormat.setOutputPath(job, path(join(root, 'output')));
    job.getConfiguration().set('mapreduce.am.max-attempts', '0');
    await expect(runner.submit(job, { command: ['node'] })).rejects.toThrow(/application attempts/);
    expect(connect).not.toHaveBeenCalled();
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('retains staging artifacts when YARN submission has an uncertain outcome', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-job-submission-'));
  const close = vi.fn(), failure = new Error('response unavailable');
  const submitApplication = vi.fn().mockRejectedValue(failure);
  vi.spyOn(YarnClient, 'connect').mockResolvedValue({ close, submitApplication,
    getNewApplication: async () => ({ applicationId: { clusterTimestamp: 123n, id: 1 },
      maximumCapability: { memory: 8192n, virtualCores: 8 } }) });
  try {
    await mkdir(join(root, 'input')); await writeFile(join(root, 'input', 'part'), 'one\ntwo\n');
    const job = Job.getInstance(new YarnConfiguration());
    FileInputFormat.setInputPaths(job, path(join(root, 'input')));
    FileOutputFormat.setOutputPath(job, path(join(root, 'output')));
    const staging = join(root, 'staging');
    const error = await new YarnMapReduceRunner().submit(job, { command: ['node'], stagingDirectory: path(staging) })
      .catch(value => value);
    expect(error.message).toMatch(/Submission may have reached YARN/);
    expect(error.cause).toBe(failure);
    expect(submitApplication).toHaveBeenCalledOnce();
    expect(close).toHaveBeenCalledOnce();
    const directories = await readdir(staging);
    expect(directories).toHaveLength(1);
    expect(await readdir(join(staging, directories[0]))).toContain('job.json');
  } finally { await rm(root, { recursive: true, force: true }); }
});
