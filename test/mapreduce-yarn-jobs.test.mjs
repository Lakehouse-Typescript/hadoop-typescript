import { mkdtemp, mkdir, readFile, readdir, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { afterEach, expect, it, vi } from 'vitest';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { YarnConfiguration } from '../src/common/config/index.js';
import { FileSystem, Path } from '../src/common/fs/index.js';
import { FileInputFormat, FileOutputCommitter, FileOutputFormat, JOB_COUNTER_GROUP, Job, JobCounter,
  MapReduceClassRegistry, YarnMapReduceRunner, readHadoopJobHistory } from '../src/mapreduce/index.js';
import { runYarnMapReduceApplication } from '../src/mapreduce/yarn-application-master.js';
import { readJobManifest, readJobSplit } from '../src/mapreduce/yarn-job-artifacts.js';
import { YarnJobRecovery } from '../src/mapreduce/yarn-job-recovery.js';
import { runYarnMapReduceTask } from '../src/mapreduce/yarn-task-runtime.js';
import { YarnApplicationMasterClient } from '../src/yarn/client/application-master-client.js';
import { YarnApplicationState, YarnClient, YarnFinalApplicationStatus, YarnNodeManagerServer,
  YarnResourceManagerServer } from '../src/yarn/index.js';
import { createYarnAMRMToken, decodeYarnAMRMTokenIdentifier, getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';

afterEach(() => vi.restoreAllMocks());

/** Runs masters and tasks in this process on a ResourceManager and a NodeManager. */
async function withCluster(settings, run) {
  const root = await mkdtemp(join(tmpdir(), 'mr-yarn-jobs-'));
  const config = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username,
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '50',
    'yarn.app.mapreduce.am.scheduler.heartbeat.interval-ms': '50',
    'mapreduce.jobhistory.intermediate-done-dir': pathToFileURL(join(root, 'history')).href,
    'mapreduce.map.speculative': 'false', 'mapreduce.reduce.speculative': 'false',
    ...settings,
  })) config.set(key, value);
  const resourceManager = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0,
    resourceTrackerPort: 0, schedulerPort: 0, adminPort: 0, webappPort: 0, configuration: config });
  const cluster = { root, config, launches: [], stopped: [], masters: [], runTask: (_task, start) => start() };
  let nodeManager;
  try {
    await resourceManager.listen();
    config.set('yarn.resourcemanager.address', '127.0.0.1:' + resourceManager.getAddress().port);
    config.set('yarn.resourcemanager.scheduler.address', '127.0.0.1:' + resourceManager.getApplicationMasterAddress().port);
    config.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + resourceManager.getResourceTrackerAddress().port);
    nodeManager = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration: config,
      resource: { memory: 8192n, virtualCores: 8 },
      containerExecutor: {
        startContainer(input) {
          const args = [...input.launchContextSpec.commands[0].matchAll(/'([^']*)'/g)].map(match => match[1]);
          const [, mode, directory, kind, index, attempt, application] = args;
          const name = mode === 'master' ? mode : [kind, index, attempt].join('-');
          const controller = new AbortController();
          const completion = FileSystem.withFileSystemScope(async () => {
            const path = new Path(directory);
            const manifest = await readJobManifest(FileSystem.get(path, config), path);
            if (mode === 'master') {
              const token = getYarnAMRMTokenFromCredentials(input.launchContextSpec.tokens);
              const { applicationAttemptId } = decodeYarnAMRMTokenIdentifier(token.identifier);
              const master = { manifest, directory: path, applicationAttemptId };
              cluster.masters.push(master);
              master.result = await runYarnMapReduceApplication(manifest, path, applicationAttemptId, token, undefined, controller.signal);
              return { exitStatus: master.result.finalStatus === YarnFinalApplicationStatus.SUCCEEDED ? 0 : 1 };
            }
            cluster.launches.push(name);
            await cluster.runTask({ name, signal: controller.signal },
              () => runYarnMapReduceTask(manifest, path, kind, Number(index), Number(attempt), Number(application)));
            return { exitStatus: 0 };
          }).catch(error => ({ exitStatus: 1, diagnostics: error.stack ?? String(error) }));
          return { completion, async stop() { cluster.stopped.push(name); controller.abort(); await completion; } };
        },
      },
    });
    await nodeManager.listen();
    await run(cluster);
  } finally {
    await nodeManager?.close(); await resourceManager.close();
    await rm(root, { recursive: true, force: true });
  }
}

async function submit({ root, config }, files, options = {}, properties = {}) {
  const input = join(root, 'input');
  await mkdir(input);
  for (const [name, text] of Object.entries(files)) await writeFile(join(input, name), text);
  const job = Job.getInstance(config, 'test').setNumReduceTasks(0);
  FileInputFormat.setInputPaths(job, pathToFileURL(input).href);
  FileOutputFormat.setOutputPath(job, pathToFileURL(join(root, 'out')).href);
  for (const [key, value] of Object.entries(properties)) job.getConfiguration().set(key, value);
  return new YarnMapReduceRunner().submit(job, { command: ['fixture'], pollIntervalMs: 50,
    stagingDirectory: pathToFileURL(join(root, 'staging')).href, keepStagingFiles: true, ...options });
}

function waitForStop(signal) {
  return new Promise((_resolve, reject) => {
    if (signal.aborted) reject(new Error('Stopped'));
    signal.addEventListener('abort', () => reject(new Error('Stopped')), { once: true });
  });
}

/** Replaces the ResourceManager for masters that a test starts itself. */
function mockResourceManager(overrides = {}) {
  vi.spyOn(YarnApplicationMasterClient, 'connect').mockImplementation(async () => ({
    registerApplicationMaster: async () => ({ maximumCapability: { memory: 8192n, virtualCores: 8 },
      containersFromPreviousAttempts: [], nmTokensFromPreviousAttempts: [] }),
    allocate: async request => ({ responseId: (request.responseId + 1) & 0x7fffffff,
      allocatedContainers: [], completedContainerStatuses: [], nmTokens: [] }),
    finishApplicationMaster: async () => ({ isUnregistered: true }), updateToken() {}, close() {}, ...overrides,
  }));
}

function runNextAttempt({ manifest, directory, applicationAttemptId }) {
  const next = { ...applicationAttemptId, attemptId: 2 };
  return FileSystem.withFileSystemScope(() =>
    runYarnMapReduceApplication(manifest, directory, next, createYarnAMRMToken(next, 1, Buffer.from('next attempt'))));
}

const spyOnAbort = () => vi.spyOn(FileOutputCommitter.prototype, 'abortJob');

it('aborts the output of a job whose task failed and keeps its files', () => withCluster({
  'mapreduce.map.maxattempts': '1',
}, async cluster => {
  const abort = spyOnAbort();
  let finished;
  const second = new Promise(resolve => { finished = resolve; });
  cluster.runTask = async ({ name }, start) => {
    if (name === 'm-1-1') { await second; throw new Error('Simulated task failure'); }
    await start();
    finished();
  };
  const handle = await submit(cluster, { a: 'long line\n', b: 'x\n' });
  const report = await handle.waitForCompletion();
  expect(report.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
  expect(abort.mock.calls.map(([, state]) => state)).toEqual(['FAILED']);
  const names = await readdir(cluster.root);
  expect(names).not.toContain('out');
  const staging = names.filter(name => name.startsWith('.out.'));
  expect(staging).toHaveLength(2);
  expect(await readdir(join(cluster.root, staging.find(name => name.endsWith('.tmp'))))).toEqual([]);
  expect((await readdir(join(cluster.root, staging.find(name => name.endsWith('.tasks'))), { recursive: true }))
    .some(name => name.endsWith('part-m-00000'))).toBe(true);
}), 30_000);

it.each([['commitTask', ['FAILED']], ['commitJob', []]])(
  'aborts a job after a failed %s only when no job commit had started', (method, states) => withCluster({}, async cluster => {
    const abort = spyOnAbort();
    vi.spyOn(FileOutputCommitter.prototype, method).mockRejectedValue(new Error('Commit failed'));
    const handle = await submit(cluster, { a: 'one\n' });
    const report = await handle.waitForCompletion();
    expect(report.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
    expect(report.diagnostics).toContain('Commit failed');
    expect(abort.mock.calls.map(([, state]) => state)).toEqual(states);
  }), 30_000);

it('stops the tasks and aborts the output of a killed job', () => withCluster({}, async cluster => {
  const abort = spyOnAbort();
  let running;
  const started = new Promise(resolve => { running = resolve; });
  cluster.runTask = async ({ name, signal }, start) => {
    if (name === 'm-0-1') { await start(); return; }
    running();
    await waitForStop(signal);
  };
  const handle = await submit(cluster, { a: 'long line\n', b: 'x\n' });
  await started;
  const client = await YarnClient.connect({ configuration: cluster.config });
  try { await client.forceKillApplication(handle.applicationId); } finally { client.close(); }
  const report = await handle.waitForCompletion();
  expect(report.state).toBe(YarnApplicationState.KILLED);
  await vi.waitFor(() => expect(cluster.masters[0].result?.finalStatus).toBeDefined(), { timeout: 10_000 });
  await vi.waitFor(() => expect(cluster.stopped).toContain('m-1-1'), { timeout: 10_000 });
  expect(abort.mock.calls.map(([, state]) => state)).toEqual(['KILLED']);
  expect(cluster.masters).toHaveLength(1);
  expect(await readdir(cluster.root)).not.toContain('out');
}), 30_000);

it('leaves the output alone when another application attempt may continue the job', () => withCluster({}, async cluster => {
  const handle = await submit(cluster, { a: 'one\n' });
  await handle.waitForCompletion();
  const { directory, applicationAttemptId } = cluster.masters[0];
  await rm(join(cluster.root, 'out'), { recursive: true });
  await rm(join(directory.toUri().path, 'recovery'), { recursive: true });
  const abort = spyOnAbort();
  const replaced = async () => { throw new Error('This attempt was replaced'); };
  mockResourceManager({ allocate: replaced, finishApplicationMaster: replaced });
  const report = { state: YarnApplicationState.RUNNING, currentApplicationAttemptId: { ...applicationAttemptId, attemptId: 3 } };
  const connect = vi.spyOn(YarnClient, 'connect');
  const run = () => runNextAttempt(cluster.masters[0]);

  connect.mockResolvedValue({ getApplicationReport: async () => report, close() {} });
  expect((await run()).finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
  connect.mockRejectedValue(new Error('ResourceManager is unreachable'));
  expect((await run()).diagnostics).toContain('ResourceManager is unreachable');
  expect(connect).toHaveBeenCalledTimes(2);
  expect(abort).not.toHaveBeenCalled();

  connect.mockResolvedValue({ getApplicationReport: async () => ({ ...report, state: YarnApplicationState.KILLED }), close() {} });
  await run();
  expect(abort.mock.calls.map(([, state]) => state)).toEqual(['KILLED']);

  await new YarnJobRecovery(FileSystem.get(directory, cluster.config), directory, 1, 1, 0).markJobCommit();
  await run();
  expect(abort).toHaveBeenCalledTimes(1);
}), 30_000);

it.each(['1', '2'])('repeats a job commit after its pending directory was removed with algorithm %s', version => withCluster({
  'mapreduce.fileoutputcommitter.algorithm.version': version,
}, async cluster => {
  const handle = await submit(cluster, { a: 'one\n' });
  const report = await handle.waitForCompletion();
  expect(report.finalStatus, report.diagnostics).toBe(YarnFinalApplicationStatus.SUCCEEDED);
  // The state after a master stopped between committing the job and marking its output as complete.
  const output = join(cluster.root, 'out'), staging = new Path(cluster.masters[0].manifest.outputStagingPath).toUri().path;
  await rename(output, staging);
  expect((await readdir(staging)).sort()).toEqual(['_SUCCESS', 'part-m-00000']);
  mockResourceManager();
  const result = await runNextAttempt(cluster.masters[0]);
  expect(result.finalStatus, result.diagnostics).toBe(YarnFinalApplicationStatus.SUCCEEDED);
  expect((await readdir(output)).sort()).toEqual(['_SUCCESS', 'part-m-00000']);
  expect(await readFile(join(output, 'part-m-00000'), 'utf8')).toBe('0\tone\n');
}), 30_000);

it('starts a second attempt of a slow map and keeps the first result', () => withCluster({
  'mapreduce.map.speculative': 'true',
  'mapreduce.job.speculative.retry-after-no-speculate': '1',
  'mapreduce.job.speculative.retry-after-speculate': '1',
  'mapreduce.task.progress-report.interval': '1',
}, async cluster => {
  const abort = spyOnAbort();
  const modulePath = join(cluster.root, 'slow.mjs');
  await writeFile(modulePath, `export function registerMapReduceClasses(registry) {
    const Mapper = registry.getClass('org.apache.hadoop.mapreduce.Mapper', 'mapper');
    registry.register('test.SlowMapper', 'mapper', class extends Mapper {
      async map(key, value, context) {
        await globalThis.slowMap(context.getTaskAttemptID().toString());
        context.write(key, value);
      }
    });
  }`);
  let stop;
  globalThis.slowMap = async name => {
    if (/_m_000001_0$/.test(name)) await new Promise((_resolve, reject) => { stop = () => reject(new Error('Stopped')); });
  };
  cluster.runTask = async ({ signal }, start) => {
    signal.addEventListener('abort', () => stop?.(), { once: true });
    await start();
  };
  try {
    const handle = await submit(cluster, { a: 'long line\n'.repeat(10), b: 'x\n'.repeat(10) }, { modulePath },
      { 'mapreduce.job.map.class': 'test.SlowMapper' });
    const report = await handle.waitForCompletion();
    expect(report.finalStatus, report.diagnostics).toBe(YarnFinalApplicationStatus.SUCCEEDED);
    expect(cluster.launches).toEqual(['m-0-1', 'm-1-1', 'm-1-2']);
    await vi.waitFor(() => expect(cluster.stopped).toContain('m-1-1'), { timeout: 10_000 });
    expect(await readFile(join(cluster.root, 'out', 'part-m-00001'), 'utf8'))
      .toBe(Array.from({ length: 10 }, (_, line) => 2 * line + '\tx\n').join(''));
    expect((await readdir(join(cluster.root, 'out'))).sort()).toEqual(['_SUCCESS', 'part-m-00000', 'part-m-00001']);
    const counters = await handle.getCounters();
    expect(counters.getCounter(JOB_COUNTER_GROUP, JobCounter.TOTAL_LAUNCHED_MAPS).getValue()).toBe(3n);
    expect(counters.getCounter(JOB_COUNTER_GROUP, JobCounter.NUM_KILLED_MAPS).getValue()).toBe(1n);
    expect(abort).not.toHaveBeenCalled();

    const historyPath = await handle.getHistoryPath(), finish = new Map();
    for await (const { type, datum } of readHadoopJobHistory(FileSystem.get(historyPath, cluster.config), historyPath)) {
      if (/FINISHED|KILLED/.test(type)) finish.set(type + ' ' + (datum.attemptId ?? datum.taskid), datum.finishTime);
    }
    const task = cluster.masters[0].manifest.jobId.replace('job', 'task') + '_m_00000', attempt = task.replace('task', 'attempt');
    expect(finish.has('MAP_ATTEMPT_KILLED ' + attempt + '1_0')).toBe(true);
    expect(finish.get('TASK_FINISHED ' + task + '0')).toBe(finish.get('MAP_ATTEMPT_FINISHED ' + attempt + '0_0'));
    expect(finish.get('TASK_FINISHED ' + task + '1')).toBe(finish.get('MAP_ATTEMPT_FINISHED ' + attempt + '1_1'));
    expect(finish.get('TASK_FINISHED ' + task + '0')).toBeLessThan(finish.get('TASK_FINISHED ' + task + '1'));
  } finally { delete globalThis.slowMap; }
}), 30_000);

it('orders splits, reuses keys and partitions like Hadoop', () => withCluster({}, async cluster => {
  const modulePath = join(cluster.root, 'secondary-sort.mjs');
  await writeFile(modulePath, `export function registerMapReduceClasses(registry) {
    const Mapper = registry.getClass('org.apache.hadoop.mapreduce.Mapper', 'mapper');
    const Reducer = registry.getClass('org.apache.hadoop.mapreduce.Reducer', 'reducer');
    const Partitioner = registry.getClass('org.apache.hadoop.mapreduce.Partitioner', 'partitioner');
    const Text = registry.getClass('org.apache.hadoop.io.Text', 'writable');
    registry.register('test.PairMapper', 'mapper', class extends Mapper {
      map(key, value, context) { context.write(...value.toString().split(' ').map(part => new Text(part))); }
    });
    registry.register('test.KeyReducer', 'reducer', class extends Reducer {
      reduce(key, values, context) { for (const value of values) context.write(null, new Text(key + '=' + value)); }
    });
    registry.register('test.UnusedPartitioner', 'partitioner', class extends Partitioner {
      getPartition() { throw new Error('A single reducer needs no partitioner'); }
    });
    registry.register('test.PrefixComparator', 'comparator', class {
      compare(left, leftStart, leftLength, right, rightStart) { return left[leftStart + 1] - right[rightStart + 1]; }
    });
  }`);
  const text = 'org.apache.hadoop.io.Text';
  const handle = await submit(cluster, { a: 'b#1 w1\n', b: 'a#2 v2\na#1 v1\na#3 v3\n' }, { modulePath }, {
    'mapreduce.job.reduces': '1', 'mapreduce.job.map.class': 'test.PairMapper', 'mapreduce.job.reduce.class': 'test.KeyReducer',
    'mapreduce.job.partitioner.class': 'test.UnusedPartitioner',
    'mapreduce.job.output.group.comparator.class': 'test.PrefixComparator',
    'mapreduce.job.output.key.class': text, 'mapreduce.job.output.value.class': text,
  });
  const report = await handle.waitForCompletion();
  expect(report.finalStatus, report.diagnostics).toBe(YarnFinalApplicationStatus.SUCCEEDED);
  expect(await readFile(join(cluster.root, 'out', 'part-r-00000'), 'utf8')).toBe('a#1=v1\na#2=v2\na#3=v3\nb#1=w1\n');
  const { directory } = cluster.masters[0];
  const splits = await Promise.all([0, 1].map(index => readJobSplit(FileSystem.get(directory, cluster.config), directory, index, 2,
    new MapReduceClassRegistry(), cluster.config)));
  expect(splits.map(split => split.getPath().getName())).toEqual(['b', 'a']);
}), 30_000);
