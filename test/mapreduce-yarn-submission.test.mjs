import { mkdir, readdir, rm, mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { afterEach, expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { FileSystem, Path } from '../src/common/fs/index.js';
import { RawLocalFileSystem } from '../src/common/fs/raw-local-file-system.js';
import { FileInputFormat } from '../src/mapreduce/input/file-input-format.js';
import { FileSplit } from '../src/mapreduce/input/file-split.js';
import { TextInputFormat } from '../src/mapreduce/input/text-input-format.js';
import { Job } from '../src/mapreduce/job.js';
import { FileOutputFormat } from '../src/mapreduce/output/file-output-format.js';
import { readJobSplit } from '../src/mapreduce/yarn-job-artifacts.js';
import { YarnMapReduceRunner } from '../src/mapreduce/yarn-job-runner.js';
import { YarnClient } from '../src/yarn/client/yarn-client.js';
import { YarnApplicationState, YarnFinalApplicationStatus } from '../src/yarn/protocol/application-client-protocol.js';

afterEach(() => vi.restoreAllMocks());
const path = value => new Path(pathToFileURL(value).href);

function jobAt(root) {
  const job = Job.getInstance(new YarnConfiguration());
  job.getConfiguration().set('mapreduce.job.user.name', 'user03');
  FileInputFormat.setInputPaths(job, path(join(root, 'input')));
  FileOutputFormat.setOutputPath(job, path(join(root, 'output')));
  return job;
}

it('qualifies custom file splits and runs a submitted job to its terminal report', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-submit-splits-'));
  const config = new YarnConfiguration();
  config.set('mapreduce.job.user.name', 'user03');
  const job = jobAt(root);
  const input = new Path('relative-input');
  vi.spyOn(TextInputFormat.prototype, 'getSplits').mockResolvedValue([new FileSplit(input, 3n, 10n, ['worker'])]);
  const report = { state: YarnApplicationState.FAILED, finalStatus: YarnFinalApplicationStatus.FAILED };
  const close = vi.fn();
  const submitApplication = vi.fn();
  vi.spyOn(YarnClient, 'connect').mockResolvedValue({
    close, submitApplication, getApplicationReport: async () => report,
    getNewApplication: async () => ({ applicationId: { clusterTimestamp: 123n, id: 1 },
      maximumCapability: { memory: 8192n, virtualCores: 8 } }),
  });
  try {
    const options = { command: ['node'], stagingDirectory: path(join(root, 'staging')) };
    const runner = new YarnMapReduceRunner();
    const handle = await runner.submit(job, options);
    const fs = FileSystem.get(handle.jobDirectory, config);
    const split = await readJobSplit(fs, handle.jobDirectory, 0, 1, job.getClassRegistry(), config);
    expect(split.getPath().toString()).toBe(fs.makeQualified(input).toString());
    expect(split.getStart()).toBe(3n);
    expect(split.getLength()).toBe(10n);
    expect(await runner.run(jobAt(root), options)).toBe(report);
    expect(submitApplication).toHaveBeenCalledTimes(2);
    await handle.cleanup();
    expect(close).toHaveBeenCalledTimes(4);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('cleans up a failed staging directory and rejects oversized resources', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-submit-staging-'));
  const staging = join(root, 'staging');
  await mkdir(staging);
  const close = vi.fn(), submitApplication = vi.fn();
  vi.spyOn(YarnClient, 'connect').mockResolvedValue({
    close, submitApplication, getNewApplication: async () => ({
      applicationId: { clusterTimestamp: 123n, id: 1 }, maximumCapability: { memory: 8192n, virtualCores: 8 },
    }),
  });
  vi.spyOn(TextInputFormat.prototype, 'getSplits').mockResolvedValue([]);
  const mkdirs = vi.spyOn(RawLocalFileSystem.prototype, 'mkdirs').mockResolvedValueOnce(false);
  try {
    const runner = new YarnMapReduceRunner();
    const options = { command: ['node'], stagingDirectory: path(staging) };
    await expect(runner.submit(jobAt(root), options)).rejects.toThrow(/Could not create job directory/);
    expect(mkdirs).toHaveBeenCalled();
    expect(await readdir(staging)).toEqual([]);
    await expect(runner.submit(jobAt(root), { ...options, taskResource: { memory: 8193n, virtualCores: 1 } }))
      .rejects.toThrow(/exceeds the available capability/);
    expect(submitApplication).not.toHaveBeenCalled();
    expect(close).toHaveBeenCalledTimes(2);
  } finally { await rm(root, { recursive: true, force: true }); }
});
