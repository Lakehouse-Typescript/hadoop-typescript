import { setTimeout as sleep } from 'node:timers/promises';
import { afterEach, expect, it, vi } from 'vitest';
import { connectWithNMToken } from './helpers/yarn-nm-client.mjs';
import { allocateContainers, ask, startRequest, waitFor, withYarnCluster } from './helpers/yarn-test-cluster.mjs';
import { YarnApplicationState, YarnFinalApplicationStatus } from '../src/yarn/index.js';
import { YarnContainerManagementClient } from '../src/yarn/client/container-management-client.js';
import { decodeYarnNMToken, decodeYarnNMTokenIdentifier } from '../src/yarn/protocol/nm-token.js';
import { decodeContainer, decodeContainerStatus, encodeContainerId } from '../src/yarn/protocol/scheduling-protocol.js';

const { SUCCEEDED, FAILED, KILLED } = YarnFinalApplicationStatus;

afterEach(() => vi.restoreAllMocks());

it('rejects every call from a master whose attempt was replaced', async () => {
  await withYarnCluster({}, async cluster => {
    const { node, executions, waitForExecution } = await cluster.startNode();
    const client = await cluster.connectClient();
    const applicationId = await cluster.submitManaged(client, { maxAppAttempts: 2 });
    const stale = await cluster.connectLaunchedMaster(await waitForExecution(0));
    await stale.register();
    executions[0].complete({ exitStatus: 1 });
    const current = await cluster.connectLaunchedMaster(await waitForExecution(1));
    await current.register();
    const { containers } = await allocateContainers(current, node, [ask(2)], 2);
    expect(containers).toHaveLength(2);

    // The old connection authenticated before its attempt ended, so only the attempt check can stop it.
    const rejected = { remoteClassName: 'org.apache.hadoop.yarn.exceptions.ApplicationAttemptNotFoundException' };
    await expect(stale.allocate({ asks: [ask(3)] })).rejects.toMatchObject(rejected);
    await expect(stale.register()).rejects.toMatchObject(rejected);
    await expect(stale.finish(SUCCEEDED)).rejects.toMatchObject(rejected);
    expect((await client.getApplicationReport(applicationId)).state).toBe(YarnApplicationState.RUNNING);
    expect((await cluster.metrics()).containersAllocated).toBe(3);

    await current.finish(SUCCEEDED);
    expect(await current.finish(SUCCEEDED)).toEqual({ isUnregistered: true });
  });
});

it('hands uncollected completions and usable NMTokens to the next attempt', async () => {
  await withYarnCluster({}, async cluster => {
    const { node, executions, waitForExecution } = await cluster.startNode();
    const client = await cluster.connectClient();
    await cluster.submitManaged(client, { maxAppAttempts: 2, keepContainersAcrossApplicationAttempts: true });
    const first = await cluster.connectLaunchedMaster(await waitForExecution(0));
    await first.register();
    const { containers, nmTokens } = await allocateContainers(first, node, [ask(2)], 2);
    const nodeClient = cluster.onClose(await connectWithNMToken(nmTokens[0], cluster.configuration));
    await nodeClient.startContainers([startRequest(containers[0], 'done'), startRequest(containers[1], 'busy')]);
    executions.find(execution => execution.command === 'done').complete({ exitStatus: 7 });
    await waitFor(async () => { await node.heartbeat(); return (await cluster.metrics()).containersAllocated === 2; });
    executions[0].complete({ exitStatus: 1 });

    const second = await cluster.connectLaunchedMaster(await waitForExecution(3));
    const registration = await second.register();
    expect(registration.containersFromPreviousAttempts.map(bytes => decodeContainer(bytes).id)).toEqual([containers[1].id]);
    const completed = (await second.allocate()).completedContainerStatuses.map(decodeContainerStatus);
    expect(completed.map(status => [status.containerId, status.exitStatus])).toEqual([[containers[0].id, 7]]);
    // A NodeManager accepts new containers only with a token of the attempt that owns them.
    const token = decodeYarnNMToken(registration.nmTokensFromPreviousAttempts[0]);
    expect(decodeYarnNMTokenIdentifier(token.token.identifier).applicationAttemptId.attemptId).toBe(2);
    const reconnected = cluster.onClose(await connectWithNMToken(registration.nmTokensFromPreviousAttempts[0], cluster.configuration));
    expect((await reconnected.getContainerStatuses([containers[1].id])).statuses).toHaveLength(1);
  });
});

it('keeps an unregistered master until its process ends and releases its other containers', async () => {
  let now = Date.now();
  await withYarnCluster({ settings: { 'yarn.am.liveness-monitor.expiry-interval-ms': '600000' },
    resourceManager: { clock: () => now } }, async cluster => {
    const { node, executions, waitForExecution } = await cluster.startNode();
    const client = await cluster.connectClient();
    const unregister = async index => {
      const applicationId = await cluster.submitManaged(client);
      const master = await cluster.connectLaunchedMaster(await waitForExecution(index));
      await master.register();
      await allocateContainers(master, node, [ask(2)], 2);
      expect(await master.finish(SUCCEEDED)).toEqual({ isUnregistered: false });
      for (let i = 0; i < 3; i++) await node.heartbeat();
      expect(executions[index].stopped).toBe(false);
      expect((await cluster.metrics()).allocatedMB).toBe(1024);
      expect((await client.getApplicationReport(applicationId)).state).toBe(YarnApplicationState.FINISHED);
    };

    await unregister(0);
    executions[0].complete({ exitStatus: 0 });
    await waitFor(async () => { await node.heartbeat(); return (await cluster.metrics()).allocatedMB === 0; });

    await unregister(1);
    now += 599_999;
    cluster.rm.expireInactiveApplicationMasterAttempts();
    expect((await cluster.metrics()).allocatedMB).toBe(1024);
    now += 1;
    cluster.rm.expireInactiveApplicationMasterAttempts();
    expect((await cluster.metrics()).allocatedMB).toBe(0);
    await waitFor(async () => { await node.heartbeat(); return executions[1].stopped; });
  });
});

it.each([[SUCCEEDED, 'SUCCEEDED'], [FAILED, 'FAILED'], [KILLED, 'KILLED']])(
  'finishes an application whose master reports final status %s', async (finalStatus, name) => {
    await withYarnCluster({}, async cluster => {
      const client = await cluster.connectClient();
      const master = await cluster.startUnmanaged(client);
      await master.finish(finalStatus);
      expect(await client.getApplicationReport(master.applicationId))
        .toMatchObject({ state: YarnApplicationState.FINISHED, finalStatus });
      expect((await cluster.web('apps')).apps.app[0]).toMatchObject({ state: 'FINISHED', finalStatus: name });
      expect(await cluster.metrics()).toMatchObject({ appsCompleted: 1, appsFailed: 0, appsKilled: 0 });
    });
  });

it.each(['authentication', 'integrity', 'privacy'])('launches a master with an NMToken when hadoop.rpc.protection is %s', async protection => {
  const connect = vi.spyOn(YarnContainerManagementClient, 'connect');
  await withYarnCluster({ settings: { 'hadoop.rpc.protection': protection } }, async cluster => {
    const { node, executions } = await cluster.startNode();
    const client = await cluster.connectClient();
    const applicationId = await cluster.submitManaged(client, { maxAppAttempts: 1 });
    await waitFor(async () => {
      await node.heartbeat();
      const report = await client.getApplicationReport(applicationId);
      if (report.state === YarnApplicationState.FAILED) throw new Error(report.diagnostics);
      return executions[0];
    });
    expect(connect).toHaveBeenCalledOnce();
    const [{ configuration, token }] = connect.mock.calls[0];
    expect(configuration).toBe(cluster.configuration);
    const { applicationAttemptId, nodeId } = decodeYarnNMTokenIdentifier(token.identifier);
    expect(applicationAttemptId).toEqual({ applicationId, attemptId: 1 });
    expect(nodeId.port).toBe(node.getAddress().port);
  });
});

it('answers heartbeats while a master is still being launched', async () => {
  await withYarnCluster({}, async cluster => {
    let release;
    const launching = new Promise(resolve => { release = resolve; });
    const launched = [];
    const { node } = await cluster.startNode({ containerExecutor: { async startContainer(input) {
      launched.push(input);
      await launching;
      return { completion: new Promise(() => {}), stop() {} };
    } } });
    const client = await cluster.connectClient();
    const applicationId = await cluster.submitManaged(client);
    try {
      await waitFor(async () => {
        // The launch ends only when this test releases it, so a heartbeat that waits for it never returns.
        await Promise.race([node.heartbeat(), sleep(5000).then(() => { throw new Error('The heartbeat waits for the launch'); })]);
        return launched.length > 0;
      });
      for (let i = 0; i < 3; i++) await node.heartbeat();
      expect(node.lastHeartbeatError).toBeUndefined();
      expect((await cluster.metrics()).containersAllocated).toBe(1);
      expect((await client.getApplicationReport(applicationId)).state).toBe(YarnApplicationState.ACCEPTED);
    } finally { release(); }
  });
});

it('accepts an application only once when two submissions of its ID overlap', async () => {
  const pending = [];
  const settings = { 'yarn.acl.enable': 'true' };
  const groupResolver = () => new Promise(resolve => { pending.push(resolve); });
  await withYarnCluster({ settings, resourceManager: { groupResolver } }, async cluster => {
    const alice = await cluster.connectClient('alice'), bob = await cluster.connectClient('bob');
    const { applicationId } = await alice.getNewApplication();
    const submit = (client, applicationName) => client.submitApplication({ applicationId, applicationName, unmanagedApplication: true });
    // Both submissions pass the first duplicate check and then wait for their users' groups.
    const first = submit(alice, 'first');
    await waitFor(() => pending.length === 1);
    const second = submit(bob, 'second');
    await waitFor(() => pending.length === 2);
    pending[0](['users']);
    await first;
    pending[1](['users']);
    await second;
    expect(await alice.getApplicationReport(applicationId)).toMatchObject({ name: 'first', user: 'alice' });
  });
});

it('releases a container of a replaced attempt only through the attempt that owns it', async () => {
  await withYarnCluster({}, async cluster => {
    const { node, executions, waitForExecution } = await cluster.startNode();
    const client = await cluster.connectClient();
    await cluster.submitManaged(client, { maxAppAttempts: 2, keepContainersAcrossApplicationAttempts: true });
    const first = await cluster.connectLaunchedMaster(await waitForExecution(0));
    await first.register();
    const { containers, nmTokens } = await allocateContainers(first, node, [ask(1)], 1);
    const nodeClient = cluster.onClose(await connectWithNMToken(nmTokens[0], cluster.configuration));
    await nodeClient.startContainers([startRequest(containers[0])]);
    executions[0].complete({ exitStatus: 1 });
    const second = await cluster.connectLaunchedMaster(await waitForExecution(2));
    await second.register();
    const releases = [encodeContainerId(containers[0].id)];
    await expect(first.allocate({ releases })).rejects.toThrow();
    expect((await cluster.metrics()).containersAllocated).toBe(2);
    await second.allocate({ releases });
    await waitFor(async () => { await node.heartbeat(); return executions[1].stopped; });
  });
});
