import { afterEach, expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { IOException } from '../src/common/io/index.js';
import { YarnApplicationMasterClient } from '../src/yarn/client/application-master-client.js';
import { YarnContainerManagementClient } from '../src/yarn/client/container-management-client.js';
import { YarnApplicationMasterTaskRunner } from '../src/yarn/application-master-task-runner.js';
import { YarnFinalApplicationStatus } from '../src/yarn/protocol/application-client-protocol.js';
import { createYarnAMRMToken } from '../src/yarn/protocol/amrm-token.js';
import { createYarnNMToken, encodeYarnNMToken } from '../src/yarn/protocol/nm-token.js';
import { encodeContainer, encodeContainerStatus, YarnContainerState } from '../src/yarn/protocol/scheduling-protocol.js';

const { SUCCEEDED, FAILED, KILLED } = YarnFinalApplicationStatus;
const attempt = { applicationId: { clusterTimestamp: 100n, id: 1 }, attemptId: 1 };
const node = { host: 'localhost', port: 1234 };
const resource = { memory: 1024n, virtualCores: 1 };
const containerId = { applicationAttemptId: attempt, id: 3n };
const nmToken = encodeYarnNMToken(createYarnNMToken({
  applicationAttemptId: attempt, nodeId: node, appSubmitter: 'user', keyId: 1,
}, Buffer.from('node master')));
const allocated = encodeContainer({ id: containerId, nodeId: node, nodeHttpAddress: 'localhost:1235', resource, priority: 1,
  containerToken: { identifier: Buffer.from('container'), password: Buffer.from('password'), kind: 'ContainerToken', service: 'localhost:1234' } });
const task = { id: 'task', createLaunchContext: () => ({ commands: ['work'] }) };

afterEach(() => vi.restoreAllMocks());

/** Prepares a runner whose single task ends with the given status, and records the order of the final steps. */
function prepare({ exitStatus = 0, options = {} } = {}) {
  const steps = [];
  const configuration = new YarnConfiguration();
  configuration.set('yarn.resourcemanager.connect.max-wait.ms', '50');
  configuration.set('yarn.resourcemanager.connect.retry-interval.ms', '1');
  const response = (responseId, extra = {}) => ({ responseId, allocatedContainers: [], completedContainerStatuses: [], nmTokens: [], ...extra });
  let calls = 0;
  const client = {
    registerApplicationMaster: vi.fn(async () => ({ maximumCapability: resource, containersFromPreviousAttempts: [],
      nmTokensFromPreviousAttempts: [], applicationAcls: [], schedulerResourceTypes: [], resourceTypes: [] })),
    allocate: vi.fn(async () => {
      calls++;
      if (calls === 1) return response(1, { allocatedContainers: [allocated], nmTokens: [nmToken] });
      return response(calls, calls === 2 ? { completedContainerStatuses: [
        encodeContainerStatus({ containerId, state: YarnContainerState.COMPLETE, exitStatus })] } : {});
    }),
    finishApplicationMaster: vi.fn(async () => { steps.push('unregister'); return { isUnregistered: true }; }),
    updateToken: vi.fn(), close: vi.fn(),
  };
  const nodeClient = { startContainers: vi.fn(async () => ({ succeededRequests: [containerId], failedRequests: [] })),
    stopContainers: vi.fn(async () => ({ succeededRequests: [containerId], failedRequests: [] })),
    getContainerStatuses: vi.fn(async () => ({ statuses: [], failedRequests: [] })), close: vi.fn() };
  const connect = vi.spyOn(YarnApplicationMasterClient, 'connect').mockResolvedValue(client);
  const connectNode = vi.spyOn(YarnContainerManagementClient, 'connect').mockResolvedValue(nodeClient);
  const onTasksStopped = vi.fn(async () => { steps.push('clean up'); });
  const runner = new YarnApplicationMasterTaskRunner({ applicationAttemptId: attempt,
    amrmToken: createYarnAMRMToken(attempt, 1, Buffer.from('master')), resource, configuration,
    heartbeatIntervalMs: 1, maximumAttempts: 1, onTasksStopped, ...options });
  return { runner, client, connect, connectNode, configuration, onTasksStopped, steps };
}

it('connects to NodeManagers with its configuration and an NMToken', async () => {
  const { runner, connectNode, configuration } = prepare();
  expect((await runner.run([task])).finalStatus).toBe(SUCCEEDED);
  expect(connectNode).toHaveBeenCalled();
  for (const [options] of connectNode.mock.calls) {
    expect(options.configuration).toBe(configuration);
    expect(options.token.identifier).toBeDefined();
  }
});

it('runs the clean-up once, before it unregisters, when a task failed', async () => {
  const { runner, onTasksStopped, steps } = prepare({ exitStatus: 1 });
  const result = await runner.run([task]);
  expect(result.finalStatus).toBe(FAILED);
  expect(steps).toEqual(['clean up', 'unregister']);
  expect(onTasksStopped).toHaveBeenCalledOnce();
  expect(onTasksStopped.mock.calls[0][0]).toMatchObject({ finalStatus: FAILED, tasks: [{ taskId: 'task', state: 'FAILED' }] });
});

it('runs the clean-up after the completion hook failed and reports a failing clean-up', async () => {
  const { runner, client } = prepare({ options: {
    onTasksComplete: async () => { throw new Error('commit failed'); },
    onTasksStopped: async () => { throw new Error('directory is locked'); },
  } });
  const result = await runner.run([task]);
  expect(result.finalStatus).toBe(FAILED);
  expect(result.diagnostics).toContain('commit failed');
  expect(result.diagnostics).toContain('Could not clean up after the stopped tasks: directory is locked');
  expect(client.finishApplicationMaster).toHaveBeenCalledOnce();
});

it('runs the clean-up for a master that was cancelled or never registered', async () => {
  const controller = new AbortController();
  controller.abort();
  const cancelled = prepare({ options: { signal: controller.signal } });
  expect((await cancelled.runner.run([task])).finalStatus).toBe(KILLED);
  expect(cancelled.onTasksStopped).toHaveBeenCalledOnce();
  expect(cancelled.onTasksStopped.mock.calls[0][0].finalStatus).toBe(KILLED);

  const unreachable = prepare();
  unreachable.connect.mockRejectedValue(new IOException('no ResourceManager'));
  expect((await unreachable.runner.run([task])).finalStatus).toBe(FAILED);
  expect(unreachable.onTasksStopped).toHaveBeenCalledOnce();
});

it('skips the clean-up when the tasks succeeded, even if unregistering fails', async () => {
  const succeeded = prepare();
  expect((await succeeded.runner.run([task])).finalStatus).toBe(SUCCEEDED);
  expect(succeeded.onTasksStopped).not.toHaveBeenCalled();

  const lost = prepare();
  lost.client.finishApplicationMaster.mockRejectedValue(new Error('unregister refused'));
  expect((await lost.runner.run([task])).finalStatus).toBe(FAILED);
  expect(lost.onTasksStopped).not.toHaveBeenCalled();
});
