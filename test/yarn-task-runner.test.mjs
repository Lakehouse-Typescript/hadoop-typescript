import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import {
  YarnApplicationMasterTaskRunner, YarnClient, YarnFinalApplicationStatus,
  YarnNodeManagerServer, YarnResourceManagerServer,
} from '../src/yarn/index.js';
import { createYarnAMRMToken, decodeYarnAMRMTokenIdentifier, getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import { YarnContainerExitStatus } from '../src/yarn/protocol/scheduling-protocol.js';

it('retries failed and interrupted tasks, respects stages and reports completion', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-task-runner-'));
  const configuration = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '30',
    'yarn.nodemanager.local-dirs': join(root, 'local'),
    'yarn.nodemanager.log-dirs': join(root, 'logs'),
    'yarn.node-labels.fs-store.root-dir': join(root, 'labels'),
    'yarn.node-attribute.fs-store.root-dir': join(root, 'attributes'),
  })) configuration.set(key, value);
  const rmServer = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0,
    resourceTrackerPort: 0, schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  const updates = [], progress = [], launches = [], runs = new Map();
  let nm, client, completionHook = false;
  try {
    await rmServer.listen();
    configuration.set('yarn.resourcemanager.scheduler.address', '127.0.0.1:' + rmServer.getApplicationMasterAddress().port);
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rmServer.getResourceTrackerAddress().port);
    nm = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 8192n, virtualCores: 8 },
      containerExecutor: {
        startContainer(input) {
          const command = input.launchContextSpec.commands[0];
          if (command.endsWith('master')) {
            const token = getYarnAMRMTokenFromCredentials(input.launchContextSpec.tokens);
            const attempt = decodeYarnAMRMTokenIdentifier(token.identifier).applicationAttemptId;
            const runner = new YarnApplicationMasterTaskRunner({ applicationAttemptId: attempt, amrmToken: token,
              resource: { memory: 1024n, virtualCores: 1 }, configuration, heartbeatIntervalMs: 20,
              maximumAttempts: 2, maximumInfrastructureRetries: 1, signal: AbortSignal.timeout(20000),
              onTaskStatus: status => updates.push(status), onProgress: value => progress.push(value),
              ...(command === 'spec-master' ? { selectSpeculativeTasks: tasks =>
                tasks.filter(task => task.taskId === 'slow' && !task.speculationRequested).map(task => task.taskId) } : {}),
              onTasksComplete: async () => { await sleep(100); completionHook = true; } });
            const tasks = command === 'spec-master' ? [
              { id: 'slow', createLaunchContext: ({ attempt }) => ({ commands: ['slow-' + attempt] }) },
            ] : command === 'fail-master' ? [
              { id: 'broken', createLaunchContext() { throw new Error('launch preparation failed'); } },
            ] : [
              { id: 'retry', stage: 0, createLaunchContext: ({ attempt }) => ({ commands: ['retry-' + attempt] }) },
              { id: 'interrupt', stage: 0, createLaunchContext: ({ attempt }) => ({ commands: ['interrupt-' + attempt] }) },
              { id: 'finish', stage: 1, createLaunchContext: () => ({ commands: ['finish'] }) },
            ];
            const run = runner.run(tasks);
            runs.set(command, run);
            return { completion: run.then(result => ({
              exitStatus: result.finalStatus === YarnFinalApplicationStatus.SUCCEEDED ? 0 : 1,
              diagnostics: result.diagnostics,
            })), stop() {} };
          }
          launches.push(command);
          if (command === 'slow-1') {
            let stop;
            const completion = new Promise(resolve => { stop = () => resolve({ exitStatus: YarnContainerExitStatus.KILLED_BY_APPMASTER }); });
            return { completion, stop };
          }
          const exitStatus = command === 'retry-1' ? 1
            : command === 'interrupt-1' ? YarnContainerExitStatus.PREEMPTED : 0;
          return { completion: Promise.resolve({ exitStatus, diagnostics: exitStatus ? 'retry requested' : '' }), stop() {} };
        },
      },
    });
    await nm.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rmServer.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const submit = async command => {
      const { applicationId } = await client.getNewApplication();
      await client.submitApplication({ applicationId, applicationName: command,
        resource: { memory: 1024n, virtualCores: 1 },
        applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: [command] }) });
      for (let i = 0; i < 300 && !runs.has(command); i++) await sleep(50);
      expect(runs.has(command)).toBe(true);
      return runs.get(command);
    };
    const result = await submit('master');
    expect(result.finalStatus, result.diagnostics).toBe(YarnFinalApplicationStatus.SUCCEEDED);
    expect(result.tasks.map(task => [task.taskId, task.state, task.attempts])).toEqual([
      ['retry', 'SUCCEEDED', 2], ['interrupt', 'SUCCEEDED', 2], ['finish', 'SUCCEEDED', 1],
    ]);
    expect(result.tasks[0].failedAttempts).toBe(1);
    expect(result.tasks[1].interruptedAttempts).toBe(1);
    expect(launches.indexOf('finish')).toBeGreaterThan(launches.indexOf('retry-2'));
    expect(launches.indexOf('finish')).toBeGreaterThan(launches.indexOf('interrupt-2'));
    expect(updates.some(status => status.attemptUpdates?.some(update => update.state === 'KILLED'))).toBe(true);
    expect(progress.at(-1).progress).toBe(1);
    expect(completionHook).toBe(true);
    const speculative = await submit('spec-master');
    expect(speculative.finalStatus, speculative.diagnostics).toBe(YarnFinalApplicationStatus.SUCCEEDED);
    expect(speculative.tasks[0]).toMatchObject({ state: 'SUCCEEDED', attempts: 2, successfulAttempt: 2 });
    expect(speculative.tasks[0].interruptedAttempts).toBe(1);
    const failed = await submit('fail-master');
    expect(failed.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
    expect(failed.tasks[0]).toMatchObject({ state: 'FAILED', attempts: 2, failedAttempts: 2 });
    expect(failed.diagnostics).toContain('launch preparation failed');
  } finally {
    client?.close();
    await nm?.close();
    await rmServer.close();
    await rm(root, { recursive: true, force: true });
  }
}, 40000);

const attemptId = { applicationId: { clusterTimestamp: 100n, id: 1 }, attemptId: 2 };
const token = createYarnAMRMToken(attemptId, 1, Buffer.from('test key'));
const options = { applicationAttemptId: attemptId, amrmToken: token, resource: { memory: 1024n, virtualCores: 1 } };
const task = { id: 'task', createLaunchContext: () => ({ commands: ['task'] }) };

it('validates runner settings and token ownership before connecting', () => {
  for (const overrides of [
    { priority: -1 }, { maximumAttempts: 0 }, { maximumInfrastructureRetries: -1 },
    { statusUpdateConcurrency: 257 }, { heartbeatIntervalMs: 0 }, { resource: { memory: 0n, virtualCores: 1 } },
    { resource: { memory: 1024n, virtualCores: 0 } },
  ]) expect(() => new YarnApplicationMasterTaskRunner({ ...options, ...overrides })).toThrow();
  expect(() => new YarnApplicationMasterTaskRunner({ ...options, applicationAttemptId: { ...attemptId, attemptId: 3 } }))
    .toThrow(/token belongs/);
  const configuration = new YarnConfiguration();
  configuration.set('yarn.resourcemanager.connect.retry-interval.ms', '0');
  expect(() => new YarnApplicationMasterTaskRunner({ ...options, configuration })).toThrow(/retry interval/);
});

it('validates task definitions and restored attempts before connecting', async () => {
  for (const definitions of [
    [{ ...task, id: '' }], [{ ...task, id: ' task' }], [task, task],
    [{ ...task, stage: -1 }], [{ ...task, maximumAttempts: 0 }], [{ id: 'task' }],
  ]) {
    const runner = new YarnApplicationMasterTaskRunner(options);
    await expect(runner.run(definitions)).rejects.toThrow();
    await expect(runner.run(definitions)).rejects.toThrow(/only run once/);
  }
  const invalidStatuses = [
    new Map([['unknown', { taskId: 'unknown', state: 'PENDING', attempts: 0 }]]),
    new Map([['task', { taskId: 'task', state: 'RUNNING', attempts: 0 }]]),
    new Map([['task', { taskId: 'task', state: 'SUCCEEDED', attempts: 1, successfulAttempt: 2 }]]),
    new Map([['task', { taskId: 'task', state: 'PENDING', attempts: 1, failedAttempts: 2 }]]),
  ];
  for (const initialTaskStatuses of invalidStatuses) {
    await expect(new YarnApplicationMasterTaskRunner({ ...options, initialTaskStatuses }).run([task])).rejects.toThrow();
  }
  await expect(new YarnApplicationMasterTaskRunner({ ...options, retainedTaskAttempts: [{
    taskId: 'task', attempt: 1, containerId: { applicationAttemptId: attemptId, id: 1n },
    nodeId: { host: 'localhost', port: 1 }, startedAtMs: 0,
  }] }).run([task])).rejects.toThrow(/retained/);
});

