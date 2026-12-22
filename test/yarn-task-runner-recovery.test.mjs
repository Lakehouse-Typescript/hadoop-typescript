import { afterEach, expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { IOException } from '../src/common/io/index.js';
import { RemoteRpcException } from '../src/common/ipc/rpc-client.js';
import { YarnApplicationMasterClient } from '../src/yarn/client/application-master-client.js';
import { YarnContainerManagementClient } from '../src/yarn/client/container-management-client.js';
import { YarnApplicationMasterTaskRunner } from '../src/yarn/application-master-task-runner.js';
import { YarnApplicationMasterCommand } from '../src/yarn/protocol/application-master-protocol.js';
import { YarnFinalApplicationStatus } from '../src/yarn/protocol/application-client-protocol.js';
import { createYarnAMRMToken } from '../src/yarn/protocol/amrm-token.js';
import { createYarnNMToken, encodeYarnNMToken } from '../src/yarn/protocol/nm-token.js';
import { encodeYarnStrictPreemptionMessage } from '../src/yarn/protocol/preemption-protocol.js';
import { encodeContainer, encodeContainerId, encodeContainerStatus, encodeYarnContainerToken, YarnContainerExitStatus,
  YarnContainerState } from '../src/yarn/protocol/scheduling-protocol.js';

const app = { clusterTimestamp: 100n, id: 1 };
const attempt = { applicationId: app, attemptId: 2 };
const previous = { applicationId: app, attemptId: 1 };
const node = { host: 'localhost', port: 1234 };
const resource = { memory: 1024n, virtualCores: 1 };
const amToken = createYarnAMRMToken(attempt, 1, Buffer.from('master'));
const nmToken = encodeYarnNMToken(createYarnNMToken({
  applicationAttemptId: attempt, nodeId: node, appSubmitter: 'user03', keyId: 1,
}, Buffer.from('node master')));
const container = (id, applicationAttemptId = attempt) => ({
  id: { applicationAttemptId, id: BigInt(id) }, nodeId: node, nodeHttpAddress: 'localhost:1235',
  resource, priority: 1, containerToken: { identifier: Buffer.from('container'),
    password: Buffer.from('password'), kind: 'ContainerToken', service: 'localhost:1234' },
});
const status = (containerId, exitStatus = 0) => encodeContainerStatus({
  containerId, state: YarnContainerState.COMPLETE, exitStatus,
});
const registration = (extra = {}) => ({ maximumCapability: resource, containersFromPreviousAttempts: [],
  nmTokensFromPreviousAttempts: [], applicationAcls: [], schedulerResourceTypes: [], resourceTypes: [], ...extra });
const response = (responseId, extra = {}) => ({ responseId, allocatedContainers: [], completedContainerStatuses: [],
  nmTokens: [], ...extra });
const options = () => {
  const configuration = new YarnConfiguration();
  configuration.set('yarn.resourcemanager.connect.max-wait.ms', '1000');
  configuration.set('yarn.resourcemanager.connect.retry-interval.ms', '1');
  return { applicationAttemptId: attempt, amrmToken: amToken, resource, configuration,
    heartbeatIntervalMs: 1, maximumAttempts: 1 };
};
const task = { id: 'task', createLaunchContext: () => ({ commands: ['work'] }) };
const fakeClient = () => ({
  registerApplicationMaster: vi.fn(async () => registration()),
  allocate: vi.fn(async () => { throw new Error('Unexpected allocation'); }),
  finishApplicationMaster: vi.fn(async () => ({ isUnregistered: true })),
  updateToken: vi.fn(), close: vi.fn(),
});
afterEach(() => vi.restoreAllMocks());

it('reconciles retained tasks after resync and releases untracked containers', async () => {
  const retained = container(1, previous), unknown = container(2, previous);
  const client = fakeClient();
  client.registerApplicationMaster.mockResolvedValue(registration({
    containersFromPreviousAttempts: [encodeContainer(retained), encodeContainer(unknown)],
  }));
  const rotated = createYarnAMRMToken(attempt, 2, Buffer.from('rotated'));
  client.allocate
    .mockResolvedValueOnce(response(0, { command: YarnApplicationMasterCommand.RESYNC,
      amRmToken: encodeYarnContainerToken(rotated) }))
    .mockResolvedValueOnce(response(1, { completedContainerStatuses: [status(retained.id)] }));
  vi.spyOn(YarnApplicationMasterClient, 'connect').mockResolvedValue(client);
  const updates = [];
  const runner = new YarnApplicationMasterTaskRunner({ ...options(),
    initialTaskStatuses: new Map([['task', { taskId: 'task', state: 'RUNNING', attempts: 1 }]]),
    retainedTaskAttempts: [{ taskId: 'task', attempt: 1, containerId: retained.id, nodeId: node, startedAtMs: Date.now() }],
    onTaskStatus: value => updates.push(value),
  });
  const result = await runner.run([task]);
  expect(result.finalStatus).toBe(YarnFinalApplicationStatus.SUCCEEDED);
  expect(result.tasks[0]).toMatchObject({ state: 'SUCCEEDED', successfulAttempt: 1 });
  expect(client.registerApplicationMaster).toHaveBeenCalledTimes(2);
  expect(client.updateToken).toHaveBeenCalledOnce();
  expect(client.allocate.mock.calls[1][0].releases).toHaveLength(1);
  expect(updates.at(-1).attemptUpdates[0].state).toBe('SUCCEEDED');
  expect(client.close).toHaveBeenCalledOnce();
});

it('retries ResourceManager connections and reports missing retained attempts', async () => {
  const previousContainer = container(1, previous);
  const client = fakeClient();
  const connect = vi.spyOn(YarnApplicationMasterClient, 'connect')
    .mockRejectedValueOnce(new IOException('connecting')).mockResolvedValue(client);
  client.allocate.mockResolvedValueOnce(response(1));
  client.finishApplicationMaster.mockRejectedValueOnce(new IOException('reconnect'))
    .mockResolvedValueOnce({ isUnregistered: true });
  const updates = [];
  const result = await new YarnApplicationMasterTaskRunner({ ...options(), maximumInfrastructureRetries: 0,
    initialTaskStatuses: new Map([['task', { taskId: 'task', state: 'RUNNING', attempts: 1 }]]),
    retainedTaskAttempts: [{ taskId: 'task', attempt: 1, containerId: previousContainer.id,
      nodeId: node, startedAtMs: Date.now() }],
    onTaskStatus: value => updates.push(value),
  }).run([task]);
  expect(result.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
  expect(result.tasks[0]).toMatchObject({ state: 'FAILED', interruptedAttempts: 1 });
  expect(updates[0].attemptUpdates[0].state).toBe('KILLED');
  expect(connect).toHaveBeenCalledTimes(3);
});

it.each(['running', 'complete', 'missing'])('reconciles a lost launch response with a %s container', async state => {
  const allocated = container(3);
  const client = fakeClient();
  client.allocate.mockResolvedValueOnce(response(1, { allocatedContainers: [encodeContainer(allocated)], nmTokens: [nmToken] }))
    .mockResolvedValueOnce(response(2, { completedContainerStatuses: [status(allocated.id,
      state === 'missing' ? YarnContainerExitStatus.ABORTED : 0)] }));
  const nodeClient = { startContainers: vi.fn(async () => { throw new IOException('launch response lost'); }),
    getContainerStatuses: vi.fn(async () => ({ statuses: state === 'missing' ? [] : [{
      containerId: allocated.id, state: state === 'running' ? YarnContainerState.RUNNING : YarnContainerState.COMPLETE,
      ...(state === 'complete' ? { exitStatus: 0 } : {}),
    }] })), close: vi.fn() };
  vi.spyOn(YarnApplicationMasterClient, 'connect').mockResolvedValue(client);
  vi.spyOn(YarnContainerManagementClient, 'connect').mockResolvedValue(nodeClient);
  const result = await new YarnApplicationMasterTaskRunner(options()).run([task]);
  expect(result.finalStatus).toBe(state === 'missing' ? YarnFinalApplicationStatus.FAILED : YarnFinalApplicationStatus.SUCCEEDED);
  expect(nodeClient.getContainerStatuses).toHaveBeenCalledOnce();
  expect(nodeClient.close).toHaveBeenCalledTimes(2);
  if (state === 'missing') expect(result.tasks[0].diagnostics).toContain('launch response lost');
});

it('reports cancellation and completion hook failures', async () => {
  const controller = new AbortController();
  controller.abort();
  const connect = vi.spyOn(YarnApplicationMasterClient, 'connect');
  const cancelled = await new YarnApplicationMasterTaskRunner({ ...options(), signal: controller.signal }).run([task]);
  expect(cancelled.finalStatus).toBe(YarnFinalApplicationStatus.KILLED);
  expect(cancelled.tasks[0].state).toBe('KILLED');
  expect(connect).not.toHaveBeenCalled();
  const client = fakeClient();
  client.allocate.mockResolvedValueOnce(response(1));
  connect.mockResolvedValue(client);
  const failed = await new YarnApplicationMasterTaskRunner({ ...options(),
    onTasksComplete: async () => { throw new Error('completion failed'); },
  }).run([]);
  expect(failed.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
  expect(failed.diagnostics).toContain('completion failed');
  expect(client.finishApplicationMaster.mock.calls[0][0].finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
});

it.each(['resync', 'unregister'])('bounds repeated ResourceManager %s requests', async phase => {
  const opts = options();
  opts.configuration.set('yarn.resourcemanager.connect.max-wait.ms', '25');
  const client = fakeClient();
  if (phase === 'resync') client.allocate.mockResolvedValue(response(0, { command: YarnApplicationMasterCommand.RESYNC }));
  else {
    client.allocate.mockResolvedValue(response(1));
    client.finishApplicationMaster.mockResolvedValue({ isUnregistered: false });
  }
  vi.spyOn(YarnApplicationMasterClient, 'connect').mockResolvedValue(client);
  const result = await new YarnApplicationMasterTaskRunner(opts).run([]);
  expect(result.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
  expect(result.diagnostics).toMatch(phase === 'resync' ? /repeatedly requested.*resynchronization/ : /did not confirm.*unregistration/);
  expect(client.close).toHaveBeenCalledOnce();
});

it('reconnects after an allocation transport failure', async () => {
  const first = fakeClient(), second = fakeClient();
  first.allocate.mockRejectedValueOnce(new IOException('connection lost'));
  second.allocate.mockResolvedValue(response(1));
  const connect = vi.spyOn(YarnApplicationMasterClient, 'connect')
    .mockResolvedValueOnce(first).mockResolvedValueOnce(second);
  const result = await new YarnApplicationMasterTaskRunner(options()).run([]);
  expect(result.finalStatus).toBe(YarnFinalApplicationStatus.SUCCEEDED);
  expect(connect).toHaveBeenCalledTimes(2);
  expect(first.close).toHaveBeenCalledOnce();
  expect(second.close).toHaveBeenCalledOnce();
});

it('resynchronizes and releases unassigned containers while completing a job', async () => {
  const client = fakeClient(), unassigned = container(9);
  const rotated = createYarnAMRMToken(attempt, 2, Buffer.from('rotated'));
  let complete;
  const hook = new Promise(resolve => { complete = resolve; });
  client.allocate.mockResolvedValueOnce(response(1))
    .mockResolvedValueOnce(response(0, { command: YarnApplicationMasterCommand.RESYNC }))
    .mockImplementationOnce(async () => {
      complete();
      return response(1, { amRmToken: encodeYarnContainerToken(rotated), allocatedContainers: [encodeContainer(unassigned)] });
    }).mockResolvedValue(response(2));
  vi.spyOn(YarnApplicationMasterClient, 'connect').mockResolvedValue(client);
  const result = await new YarnApplicationMasterTaskRunner({ ...options(), onTasksComplete: () => hook }).run([]);
  expect(result.finalStatus, result.diagnostics).toBe(YarnFinalApplicationStatus.SUCCEEDED);
  expect(client.registerApplicationMaster).toHaveBeenCalledTimes(2);
  expect(client.updateToken).toHaveBeenCalledWith(expect.objectContaining({
    identifier: rotated.identifier, password: rotated.password,
  }));
  expect(client.allocate.mock.calls.at(-1)[0].releases).toEqual([encodeContainerId(unassigned.id)]);
});

it('aborts the completion hook when the ResourceManager response is out of sequence', async () => {
  const client = fakeClient();
  client.allocate.mockResolvedValueOnce(response(1)).mockResolvedValueOnce(response(7)).mockResolvedValue(response(2));
  vi.spyOn(YarnApplicationMasterClient, 'connect').mockResolvedValue(client);
  let aborted = false;
  const result = await new YarnApplicationMasterTaskRunner({ ...options(), onTasksComplete: signal => new Promise(resolve => {
    signal.addEventListener('abort', () => { aborted = true; resolve(); }, { once: true });
  }) }).run([]);
  expect(result.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
  expect(result.diagnostics).toMatch(/response ID during job completion/);
  expect(aborted).toBe(true);
});

it.each([
  ['shutdown', response(1, { command: YarnApplicationMasterCommand.SHUTDOWN }), /shutdown/],
  ['invalid response ID', response(7), /response ID/],
])('reports a ResourceManager %s during allocation', async (_name, allocation, message) => {
  const client = fakeClient();
  client.allocate.mockResolvedValueOnce(allocation).mockResolvedValue(response(1));
  vi.spyOn(YarnApplicationMasterClient, 'connect').mockResolvedValue(client);
  const result = await new YarnApplicationMasterTaskRunner(options()).run([]);
  expect(result.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
  expect(result.diagnostics).toMatch(message);
  expect(client.finishApplicationMaster).toHaveBeenCalledOnce();
});

it('reports an unsupported resource and failures while unregistering', async () => {
  const client = fakeClient();
  client.registerApplicationMaster.mockResolvedValue(registration({ maximumCapability: { memory: 1n, virtualCores: 1 } }));
  client.allocate.mockResolvedValue(response(1));
  vi.spyOn(YarnApplicationMasterClient, 'connect').mockResolvedValue(client);
  const limited = await new YarnApplicationMasterTaskRunner(options()).run([task]);
  expect(limited.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
  expect(limited.diagnostics).toMatch(/exceeds.*maximum/);

  client.registerApplicationMaster.mockResolvedValue(registration());
  client.finishApplicationMaster.mockRejectedValueOnce(new Error('unregister failed'));
  const unregistered = await new YarnApplicationMasterTaskRunner(options()).run([]);
  expect(unregistered.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
  expect(unregistered.diagnostics).toContain('Could not unregister ApplicationMaster: unregister failed');
});

it('preserves status reporting failures during cleanup', async () => {
  const client = fakeClient();
  client.allocate.mockResolvedValue(response(1));
  vi.spyOn(YarnApplicationMasterClient, 'connect').mockResolvedValue(client);
  const result = await new YarnApplicationMasterTaskRunner({ ...options(),
    onTaskStatus: async () => { throw new Error('status store unavailable'); },
  }).run([task]);
  expect(result.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
  expect(result.diagnostics).toContain('status store unavailable');
  expect(result.diagnostics).toContain('Could not report task');
});

it('registers again when the ResourceManager forgets the application master', async () => {
  const client = fakeClient();
  client.allocate.mockRejectedValueOnce(new RemoteRpcException({ callId: 1, status: 1,
    exceptionClassName: 'ApplicationMasterNotRegisteredException', errorMsg: 'register again' }))
    .mockResolvedValueOnce(response(1));
  vi.spyOn(YarnApplicationMasterClient, 'connect').mockResolvedValue(client);
  const result = await new YarnApplicationMasterTaskRunner(options()).run([]);
  expect(result.finalStatus).toBe(YarnFinalApplicationStatus.SUCCEEDED);
  expect(client.registerApplicationMaster).toHaveBeenCalledTimes(2);
  expect(client.allocate.mock.calls[1][0].responseId).toBe(0);
});

it.each([
  ['missing node token', container(1), [], /NodeManager token/],
  ['missing container token', { ...container(1), containerToken: undefined }, [nmToken], /no container token/],
  ['another application attempt', container(1, previous), [nmToken], /unexpected attempt/],
])('reports a launch with %s', async (_name, allocated, tokens, message) => {
  const client = fakeClient();
  client.allocate.mockResolvedValueOnce(response(1, { allocatedContainers: [encodeContainer(allocated)], nmTokens: tokens }))
    .mockResolvedValue(response(2));
  vi.spyOn(YarnApplicationMasterClient, 'connect').mockResolvedValue(client);
  const result = await new YarnApplicationMasterTaskRunner(options()).run([task]);
  expect(result.finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
  expect(result.diagnostics + ' ' + result.tasks[0].diagnostics).toMatch(message);
});

it('releases a preempted task and completes its replacement', async () => {
  const first = container(1), second = container(2);
  const client = fakeClient();
  client.allocate
    .mockResolvedValueOnce(response(1, { allocatedContainers: [encodeContainer(first)], nmTokens: [nmToken] }))
    .mockResolvedValueOnce(response(2, { preemptionMessage: encodeYarnStrictPreemptionMessage([first.id]) }))
    .mockResolvedValueOnce(response(3, { completedContainerStatuses: [status(first.id, YarnContainerExitStatus.PREEMPTED)] }))
    .mockResolvedValueOnce(response(4, { allocatedContainers: [encodeContainer(second)] }))
    .mockResolvedValueOnce(response(5, { completedContainerStatuses: [status(second.id)] }));
  const nodeClient = { startContainers: vi.fn().mockResolvedValueOnce({ succeededRequests: [first.id], failedRequests: [] })
    .mockResolvedValueOnce({ succeededRequests: [second.id], failedRequests: [] }), close: vi.fn() };
  vi.spyOn(YarnApplicationMasterClient, 'connect').mockResolvedValue(client);
  vi.spyOn(YarnContainerManagementClient, 'connect').mockResolvedValue(nodeClient);
  const result = await new YarnApplicationMasterTaskRunner(options()).run([task]);
  expect(result.finalStatus, result.diagnostics).toBe(YarnFinalApplicationStatus.SUCCEEDED);
  expect(result.tasks[0]).toMatchObject({ successfulAttempt: 2, interruptedAttempts: 1 });
  expect(client.allocate.mock.calls[2][0].releases).toEqual([encodeContainerId(first.id)]);
});
