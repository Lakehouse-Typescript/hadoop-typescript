import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it, vi } from 'vitest';
import { RawLocalFileSystem, Path } from '../src/common/fs/index.js';
import { encodeHadoopCredentials, HADOOP_TOKEN_FILE_LOCATION_ENV } from '../src/common/security/credentials.js';
import { writeHadoopJobHistory } from '../src/mapreduce/history/hadoop-history-format.js';
import { Job } from '../src/mapreduce/job.js';
import { runYarnMapReduceCli } from '../src/mapreduce/yarn-cli.js';
import { YarnMapReduceRunner } from '../src/mapreduce/yarn-job-runner.js';
import { readJobManifest } from '../src/mapreduce/yarn-job-artifacts.js';
import { runYarnMapReduceApplication } from '../src/mapreduce/yarn-application-master.js';
import { runYarnMapReduceTask } from '../src/mapreduce/yarn-task-runtime.js';
import { YarnClient } from '../src/yarn/client/yarn-client.js';
import { YarnApplicationState, YarnFinalApplicationStatus } from '../src/yarn/protocol/application-client-protocol.js';
import { createYarnAMRMToken } from '../src/yarn/protocol/amrm-token.js';

vi.mock('../src/mapreduce/yarn-job-artifacts.js', async original => ({ ...await original(), readJobManifest: vi.fn() }));
vi.mock('../src/mapreduce/yarn-application-master.js', () => ({ runYarnMapReduceApplication: vi.fn() }));
vi.mock('../src/mapreduce/yarn-task-runtime.js', () => ({ runYarnMapReduceTask: vi.fn() }));

it('dispatches submission, status, kill, history and task commands', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-cli-'));
  const fs = new RawLocalFileSystem(), output = [];
  const stdout = vi.spyOn(process.stdout, 'write').mockImplementation(chunk => { output.push(String(chunk)); return true; });
  const originalExitCode = process.exitCode;
  const app = { clusterTimestamp: 123n, id: 1 }, attempt = { applicationId: app, attemptId: 1 };
  const report = { applicationId: app, state: YarnApplicationState.FINISHED,
    finalStatus: YarnFinalApplicationStatus.SUCCEEDED, progress: 1, diagnostics: '', trackingUrl: '' };
  const close = vi.fn(), client = { getApplicationReport: vi.fn(async () => report),
    forceKillApplication: vi.fn(async () => true), close };
  const connect = vi.spyOn(YarnClient, 'connect').mockResolvedValue(client);
  const submit = vi.spyOn(YarnMapReduceRunner.prototype, 'submit').mockResolvedValue({
    applicationId: app, jobDirectory: new Path('/staging/job'), waitForCompletion: async () => report });
  const manifest = { version: 1 }; vi.mocked(readJobManifest).mockResolvedValue(manifest);
  vi.mocked(runYarnMapReduceTask).mockResolvedValue(undefined);
  vi.mocked(runYarnMapReduceApplication).mockResolvedValue({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED, diagnostics: '' });
  try {
    for (const option of ['-help', '--help', '-h']) {
      await runYarnMapReduceCli([option]);
      expect(output.pop()).toMatch(/^Usage: hadoop-mapreduce submit/);
    }
    await runYarnMapReduceCli(['status', 'application_123_0001']);
    expect(JSON.parse(output.pop())).toMatchObject({ applicationId: 'application_123_0001', state: 'FINISHED', finalStatus: 'SUCCEEDED' });
    await runYarnMapReduceCli(['kill', 'application_123_0001']);
    expect(JSON.parse(output.pop()).killCompleted).toBe(true); expect(close).toHaveBeenCalledTimes(2);
    const job = Job.getInstance(undefined, 'fixture');
    globalThis.yarnCliFixture = { job, options: { command: ['worker'] } };
    const fixture = new URL('./fixtures/yarn-cli-job.mjs', import.meta.url).pathname;
    await runYarnMapReduceCli(['submit', fixture, '--wait']);
    expect(submit).toHaveBeenCalledOnce();
    expect(output.splice(0).map(line => JSON.parse(line).applicationId)).toEqual(['application_123_0001', 'application_123_0001']);
    globalThis.yarnCliFixture = { job: null, options: {} };
    await expect(runYarnMapReduceCli(['submit', fixture])).rejects.toThrow(/must return a Job/);
    await expect(runYarnMapReduceCli([])).rejects.toThrow(/Usage/);
    await expect(runYarnMapReduceCli(['task', '/staging/job', 'z', '1', '1', '1'])).rejects.toThrow(/task type/);
    await expect(runYarnMapReduceCli(['task', '/staging/job', 'm', 'x', '1', '1'])).rejects.toThrow(/task number/);
    await runYarnMapReduceCli(['task', '/staging/job', 'm', '2', '1', '1']);
    expect(runYarnMapReduceTask).toHaveBeenCalledWith(manifest, expect.any(Path), 'm', 2, 1, 1);
    const credential = join(root, 'credentials');
    const token = createYarnAMRMToken(attempt, 1, Buffer.from('key'));
    await writeFile(credential, encodeHadoopCredentials({ tokens: new Map([['am', token]]), secretKeys: new Map() }));
    vi.stubEnv(HADOOP_TOKEN_FILE_LOCATION_ENV, credential);
    await runYarnMapReduceCli(['master', '/staging/job']);
    expect(runYarnMapReduceApplication).toHaveBeenCalledOnce();
    const historyPath = new Path(pathToFileURL(join(root, 'history')));
    await writeHadoopJobHistory(fs, historyPath, [{ type: 'JOB_FAILED', name: 'JobUnsuccessfulCompletion', datum: {
      jobid: 'job_123_0001', finishTime: 123n, finishedMaps: 0, finishedReduces: 0, jobStatus: 'FAILED',
      diagnostics: null, failedMaps: 1, failedReduces: 0, killedMaps: 0, killedReduces: 0,
    } }], 'json');
    await runYarnMapReduceCli(['history', historyPath.toString()]);
    expect(JSON.parse(output.pop()).type).toBe('JOB_FAILED');
  } finally {
    delete globalThis.yarnCliFixture; vi.unstubAllEnvs(); stdout.mockRestore(); connect.mockRestore(); submit.mockRestore();
    process.exitCode = originalExitCode; await fs.close(); await rm(root, { recursive: true, force: true });
  }
});
