import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { FileSystem, Path } from '../src/common/fs/index.js';
import { FileInputFormat, FileOutputFormat, Job, Reducer, YarnMapReduceRunner, readHadoopJobHistory } from '../src/mapreduce/index.js';
import { runYarnMapReduceApplication } from '../src/mapreduce/yarn-application-master.js';
import { YarnJobHistory } from '../src/mapreduce/history/yarn-job-history.js';
import { markPublication, publicationMatches } from '../src/mapreduce/yarn-job-recovery.js';
import { runYarnMapReduceTask } from '../src/mapreduce/yarn-task-runtime.js';
import { readJobManifest } from '../src/mapreduce/yarn-job-artifacts.js';
import { YarnFinalApplicationStatus, YarnNodeManagerServer, YarnResourceManagerServer } from '../src/yarn/index.js';
import { createYarnAMRMToken, decodeYarnAMRMTokenIdentifier, getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { YarnApplicationMasterClient } from '../src/yarn/client/application-master-client.js';
import { YarnApplicationMasterTaskRunner } from '../src/yarn/application-master-task-runner.js';

it('runs map-only and shuffled jobs through a YARN application master', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-mapreduce-'));
  const config = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username,
    'yarn.nodemanager.local-dirs': join(root, 'nm'),
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '100',
    'yarn.app.mapreduce.am.scheduler.heartbeat.interval-ms': '100',
    'mapreduce.jobhistory.intermediate-done-dir': pathToFileURL(join(root, 'history')).href,
    'mapreduce.map.speculative': 'false', 'mapreduce.reduce.speculative': 'false',
  })) config.set(key, value);
  const rmServer = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0,
    resourceTrackerPort: 0, schedulerPort: 0, adminPort: 0, webappPort: 0, configuration: config });
  let nm;
  const launches = [];
  const masters = [];
  const masterCompletions = [];
  let failedAttempt = false;
  try {
    await rmServer.listen();
    config.set('yarn.resourcemanager.address', '127.0.0.1:' + rmServer.getAddress().port);
    config.set('yarn.resourcemanager.scheduler.address', '127.0.0.1:' + rmServer.getApplicationMasterAddress().port);
    config.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rmServer.getResourceTrackerAddress().port);
    nm = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration: config,
      resource: { memory: 8192n, virtualCores: 8 },
      containerExecutor: {
        startContainer(input) {
          const args = [...input.launchContextSpec.commands[0].matchAll(/'([^']*)'/g)].map(match => match[1]);
          const [, kind, directory, ...task] = args;
          launches.push(kind + (task[0] ?? ''));
          const controller = new AbortController();
          const completion = FileSystem.withFileSystemScope(async () => {
            const dir = new Path(directory);
            const fs = FileSystem.get(dir, config);
            const manifest = await readJobManifest(fs, dir);
            if (kind === 'master') {
              const token = getYarnAMRMTokenFromCredentials(input.launchContextSpec.tokens);
              const attempt = decodeYarnAMRMTokenIdentifier(token.identifier).applicationAttemptId;
              masters.push({ manifest, directory: dir, attempt });
              const result = await runYarnMapReduceApplication(manifest, dir, attempt, token, undefined, controller.signal);
              return { exitStatus: result.finalStatus === YarnFinalApplicationStatus.SUCCEEDED ? 0 : 1, diagnostics: result.diagnostics };
            }
            if (!failedAttempt && task[0] === 'm' && Number(task[2]) === 1) {
              failedAttempt = true;
              return { exitStatus: 1, diagnostics: 'Simulated task failure' };
            }
            await runYarnMapReduceTask(manifest, dir, task[0], Number(task[1]), Number(task[2]), Number(task[3]));
            return { exitStatus: 0 };
          }).catch(error => ({ exitStatus: 1, diagnostics: error.stack ?? String(error) }));
          if (args[1] === 'master') masterCompletions.push(completion);
          return { completion, async stop() { controller.abort(); await completion; } };
        },
      },
    });
    await nm.listen();
    const input = join(root, 'input');
    await mkdir(input);
    await writeFile(join(input, 'one'), 'pear\napple\n');
    await writeFile(join(input, 'two'), 'plum\n');
    for (const reducers of [0, 1]) {
      if (reducers === 1) {
        config.set('mapreduce.jobhistory.jhist.format', 'json');
        config.setBoolean('mapreduce.map.output.compress', true);
        config.set('mapreduce.map.output.compress.codec', 'org.apache.hadoop.io.compress.GzipCodec');
      }
      const output = join(root, 'out' + reducers);
      const job = Job.getInstance(config, 'yarn-test-' + reducers).setNumReduceTasks(reducers);
      if (reducers === 1) job.setCombinerClass(Reducer);
      FileInputFormat.setInputPaths(job, pathToFileURL(input).href);
      FileOutputFormat.setOutputPath(job, pathToFileURL(output).href);
      const handle = await new YarnMapReduceRunner().submit(job, { command: ['fixture'],
        stagingDirectory: pathToFileURL(join(root, 'staging')).href, keepStagingFiles: true, pollIntervalMs: 100 });
      const report = await handle.waitForCompletion();
      expect(report.finalStatus, report.diagnostics).toBe(YarnFinalApplicationStatus.SUCCEEDED);
      // The resource manager reports success before the master finishes marker cleanup.
      // Wait for that cleanup before simulating a new publication in the same directory.
      await Promise.all(masterCompletions);
      const files = await readdir(output);
      expect(files).toContain('_SUCCESS');
      const parts = await Promise.all(files.filter(name => name.startsWith('part-')).map(name => readFile(join(output, name), 'utf8')));
      expect(parts.join('')).toContain('pear');
      expect(parts.join('')).toContain('apple');
      expect(parts.join('')).toContain('plum');
      expect((await handle.getCounters()).countCounters()).toBeGreaterThan(0);
      const historyPath = await handle.getHistoryPath();
      expect(historyPath).toBeDefined();
      const events = [];
      const historyFs = FileSystem.get(historyPath, config);
      for await (const event of readHadoopJobHistory(historyFs, historyPath)) events.push(event.type);
      expect(events).toContain('JOB_FINISHED');
      if (reducers === 1) {
        const { manifest, directory, attempt } = masters.at(-1);
        const fs = FileSystem.get(directory, config);
        const finalPath = new Path(pathToFileURL(output).href);
        const staging = new Path(manifest.outputStagingPath);
        expect(await fs.rename(finalPath, staging)).toBe(true);
        await markPublication(fs, staging, staging);
        const connect = vi.spyOn(YarnApplicationMasterClient, 'connect').mockImplementation(async () => ({
          registerApplicationMaster: async () => ({ maximumCapability: { memory: 8192n, virtualCores: 8 },
            containersFromPreviousAttempts: [], nmTokensFromPreviousAttempts: [] }),
          allocate: async request => ({ responseId: (request.responseId + 1) & 0x7fffffff,
            allocatedContainers: [], completedContainerStatuses: [], nmTokens: [] }),
          finishApplicationMaster: async () => ({ isUnregistered: true }), updateToken() {}, close() {},
        }));
        try {
          for (const attemptId of [2, 3]) {
            if (attemptId === 3) await markPublication(fs, finalPath, staging);
            const next = { ...attempt, attemptId };
            const token = createYarnAMRMToken(next, 1, Buffer.from('recovery'));
            const result = await FileSystem.withFileSystemScope(() => runYarnMapReduceApplication(manifest, directory, next, token));
            expect(result.finalStatus, result.diagnostics).toBe(YarnFinalApplicationStatus.SUCCEEDED);
            expect(await publicationMatches(fs, finalPath, staging)).toBe(false);
            expect(await readdir(output)).toContain('_SUCCESS');
          }
          const collision = { ...attempt, attemptId: 4 };
          await expect(runYarnMapReduceApplication(manifest, directory, collision, createYarnAMRMToken(collision, 1, Buffer.from('recovery'))))
            .rejects.toThrow(/Output directory already exists/);
        } finally { connect.mockRestore(); }
        expect(await fs.rename(finalPath, staging)).toBe(true);
        await markPublication(fs, staging, staging);
        const disabled = { ...manifest, configuration: [
          ...manifest.configuration.filter(([key]) => key !== 'yarn.app.mapreduce.am.job.recovery.enable'),
          ['yarn.app.mapreduce.am.job.recovery.enable', 'false'],
        ] };
        const historyStart = vi.spyOn(YarnJobHistory.prototype, 'start').mockRejectedValue(new Error('History unavailable'));
        const historyError = vi.spyOn(YarnJobHistory.prototype, 'recordError').mockResolvedValue();
        const run = vi.spyOn(YarnApplicationMasterTaskRunner.prototype, 'run').mockResolvedValue({
          finalStatus: YarnFinalApplicationStatus.FAILED, tasks: [], diagnostics: 'Stopped before launch',
        });
        try {
          await expect(runYarnMapReduceApplication(manifest, directory, attempt,
            createYarnAMRMToken(attempt, 1, Buffer.from('recovery')))).rejects.toThrow(/staging output already exists/);
          const reset = { ...attempt, attemptId: 4 };
          const result = await runYarnMapReduceApplication(disabled, directory, reset,
            createYarnAMRMToken(reset, 1, Buffer.from('recovery')));
          expect(result.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
          expect(run).toHaveBeenCalledOnce();
          expect(await fs.exists(new Path(directory, 'counters.bin'))).toBe(false);
          expect(await publicationMatches(fs, staging, staging)).toBe(false);
          expect(await fs.exists(staging)).toBe(true);
          expect(historyError).toHaveBeenCalledTimes(2);
        } finally { run.mockRestore(); historyError.mockRestore(); historyStart.mockRestore(); }
      }
      await handle.cleanup();
    }
    expect(launches.some(value => value.startsWith('taskm'))).toBe(true);
    expect(launches.some(value => value.startsWith('taskr'))).toBe(true);
    expect(failedAttempt).toBe(true);
  } finally {
    await nm?.close();
    await rmServer.close();
    await rm(root, { recursive: true, force: true });
  }
}, 120_000);
