import { writeFile } from 'node:fs/promises';
import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { afterEach, expect, it, vi } from 'vitest';
import { connectWithNMToken, signNMToken } from './helpers/yarn-nm-client.mjs';
import { allocateContainers, ask, startRequest, waitFor, withYarnCluster } from './helpers/yarn-test-cluster.mjs';
import { YarnDecommissionType, YarnResourceManagerAdminClient } from '../src/yarn/index.js';
import { YarnContainerManagementClient } from '../src/yarn/client/container-management-client.js';
import { YarnResourceTrackerClient } from '../src/yarn/client/resource-tracker-client.js';
import { decodeContainerStatus, YarnContainerState } from '../src/yarn/protocol/scheduling-protocol.js';

const { RUNNING, COMPLETE } = YarnContainerState;
const allocationExpiryKey = 'yarn.resourcemanager.rm.container-allocation.expiry-interval-ms';

afterEach(() => vi.restoreAllMocks());

/** Records the container IDs and states that every heartbeat of a node sends. */
function recordHeartbeats() {
  const heartbeats = [];
  const nodeHeartbeat = YarnResourceTrackerClient.prototype.nodeHeartbeat;
  vi.spyOn(YarnResourceTrackerClient.prototype, 'nodeHeartbeat').mockImplementation(function (status, ...rest) {
    heartbeats.push(status.containersStatuses.map(decodeContainerStatus).map(item => [item.containerId.id, item.state]));
    return nodeHeartbeat.call(this, status, ...rest);
  });
  return heartbeats;
}

const completions = async master =>
  (await master.allocate()).completedContainerStatuses.map(decodeContainerStatus);

it('stops sending completed containers once the ResourceManager has received them', async () => {
  await withYarnCluster({}, async cluster => {
    const { node, executions } = await cluster.startNode();
    const master = await cluster.startUnmanaged(await cluster.connectClient());
    const heartbeats = recordHeartbeats();
    const { containers, nmTokens } = await allocateContainers(master, node, [ask(2)], 2);
    const nodeClient = cluster.onClose(await connectWithNMToken(nmTokens[0], cluster.configuration));
    await nodeClient.startContainers(containers.map(container => startRequest(container)));
    executions[0].complete({ exitStatus: 0 });
    await sleep(0);

    // A heartbeat that fails has not delivered the completion, so the next one must repeat it.
    YarnResourceTrackerClient.prototype.nodeHeartbeat.mockImplementationOnce(async status => {
      heartbeats.push(status.containersStatuses.map(decodeContainerStatus).map(item => [item.containerId.id, item.state]));
      throw new Error('response lost');
    });
    const [done, busy] = containers.map(container => container.id.id);
    heartbeats.length = 0;
    await node.heartbeat().catch(() => undefined);
    await node.heartbeat();
    await node.heartbeat();
    expect(heartbeats).toEqual([[[done, COMPLETE], [busy, RUNNING]], [[done, COMPLETE], [busy, RUNNING]], [[busy, RUNNING]]]);
    expect((await completions(master)).map(status => status.containerId.id)).toEqual([done]);
    // The master can still ask about a container that the node has already reported.
    expect((await nodeClient.getContainerStatuses([containers[0].id])).statuses[0].state).toBe(COMPLETE);
  });
});

it('reports a container that could not be started', async () => {
  await withYarnCluster({}, async cluster => {
    const { node } = await cluster.startNode({ containerExecutor: { startContainer() { throw new Error('no such command'); } } });
    const master = await cluster.startUnmanaged(await cluster.connectClient());
    const { containers, nmTokens } = await allocateContainers(master, node, [ask(1)], 1);
    const nodeClient = cluster.onClose(await connectWithNMToken(nmTokens[0], cluster.configuration));
    expect((await nodeClient.startContainers([startRequest(containers[0])])).failedRequests[0].message).toContain('no such command');
    await node.heartbeat();
    const [status] = await completions(master);
    expect(status).toMatchObject({ containerId: containers[0].id, exitStatus: -1 });
    expect(status.diagnostics).toContain('no such command');
    expect((await cluster.metrics()).allocatedMB).toBe(0);
  });
});

it.each([
  ['the Hadoop name', { [allocationExpiryKey]: '5000' }],
  ['the misspelt name of earlier releases', { 'yarn.resourcemanager.container-allocation.expiry-interval-ms': '5000' }],
  ['both names', { [allocationExpiryKey]: '5000', 'yarn.resourcemanager.container-allocation.expiry-interval-ms': '1' }],
])('expires containers that nobody started, configured with %s', async (_name, settings) => {
  let now = Date.now();
  await withYarnCluster({ settings, resourceManager: { clock: () => now } }, async cluster => {
    const { node } = await cluster.startNode();
    const master = await cluster.startUnmanaged(await cluster.connectClient());
    const { containers, nmTokens } = await allocateContainers(master, node, [ask(2)], 2);
    const nodeClient = cluster.onClose(await connectWithNMToken(nmTokens[0], cluster.configuration));
    await nodeClient.startContainers([startRequest(containers[0])]);
    await node.heartbeat();
    now += 4999;
    cluster.rm.expireUnusedContainers();
    expect((await cluster.metrics()).containersAllocated).toBe(2);
    now += 1;
    cluster.rm.expireUnusedContainers();
    expect((await cluster.metrics()).containersAllocated).toBe(1);
    const [status] = await completions(master);
    expect(status).toMatchObject({ containerId: containers[1].id, exitStatus: -100,
      diagnostics: 'Container expired since it was unused' });
  });
});

it('expires unused containers without a test calling the monitor', async () => {
  await withYarnCluster({ settings: { [allocationExpiryKey]: '150' } }, async cluster => {
    const { node } = await cluster.startNode();
    const master = await cluster.startUnmanaged(await cluster.connectClient());
    await allocateContainers(master, node, [ask(1)], 1);
    await waitFor(async () => (await cluster.metrics()).containersAllocated === 0);
  });
});

it('releases the containers of a node that becomes unhealthy', async () => {
  await withYarnCluster({}, async cluster => {
    const { node, executions } = await cluster.startNode();
    const master = await cluster.startUnmanaged(await cluster.connectClient());
    const { containers, nmTokens } = await allocateContainers(master, node, [ask(1)], 1);
    const nodeClient = cluster.onClose(await connectWithNMToken(nmTokens[0], cluster.configuration));
    await nodeClient.startContainers([startRequest(containers[0])]);
    const nodeHeartbeat = YarnResourceTrackerClient.prototype.nodeHeartbeat;
    vi.spyOn(YarnResourceTrackerClient.prototype, 'nodeHeartbeat').mockImplementation(function (status, ...rest) {
      return nodeHeartbeat.call(this, { ...status, healthy: false }, ...rest);
    });
    await node.heartbeat();
    const response = await master.allocate();
    expect(response.completedContainerStatuses.map(decodeContainerStatus))
      .toMatchObject([{ containerId: containers[0].id, exitStatus: -100 }]);
    expect(response.numClusterNodes).toBe(0);
    expect(await cluster.metrics()).toMatchObject({ allocatedMB: 0, unhealthyNodes: 1 });
    await waitFor(() => executions[0].stopped);
  });
});

it('stops its containers when the ResourceManager decommissions the node', async () => {
  await withYarnCluster({}, async cluster => {
    const excludePath = cluster.configuration.get('yarn.nodemanager.local-dirs') + '-exclude';
    await writeFile(excludePath, '');
    cluster.configuration.set('yarn.resourcemanager.nodes.exclude-path', excludePath);
    const { node, executions } = await cluster.startNode();
    const master = await cluster.startUnmanaged(await cluster.connectClient());
    const { containers, nmTokens } = await allocateContainers(master, node, [ask(3)], 3);
    const nodeClient = cluster.onClose(await connectWithNMToken(nmTokens[0], cluster.configuration));
    await nodeClient.startContainers(containers.slice(0, 2).map(container => startRequest(container)));
    const admin = cluster.onClose(await YarnResourceManagerAdminClient.connect({ host: '127.0.0.1',
      port: cluster.rm.getAdminAddress().port, configuration: cluster.configuration,
      userInfo: { effectiveUser: userInfo().username } }));
    await writeFile(excludePath, '127.0.0.1\n');
    await admin.refreshNodes({ decommissionType: YarnDecommissionType.NORMAL });
    await expect(node.heartbeat()).rejects.toThrow(/decommissioned/);
    await waitFor(() => executions.every(execution => execution.stopped));
    const late = await nodeClient.startContainers([startRequest(containers[2])]);
    expect(late.failedRequests[0].message).toContain('shutting down');
    expect(executions).toHaveLength(2);
  });
});

it('answers and sends heartbeats while a container takes long to stop', async () => {
  await withYarnCluster({}, async cluster => {
    let release;
    const stopping = new Promise(resolve => { release = resolve; });
    const stops = [];
    const { node } = await cluster.startNode({ containerExecutor: { startContainer: () => ({
      completion: stopping.then(() => ({ exitStatus: 137 })), stop() { stops.push(Date.now()); return stopping; },
    }) } });
    const client = await cluster.connectClient();
    const master = await cluster.startUnmanaged(client);
    const { containers, nmTokens } = await allocateContainers(master, node, [ask(1)], 1);
    const nodeClient = cluster.onClose(await connectWithNMToken(nmTokens[0], cluster.configuration));
    await nodeClient.startContainers([startRequest(containers[0])]);
    try {
      await client.forceKillApplication(master.applicationId);
      for (let i = 0; i < 3; i++) {
        await Promise.race([node.heartbeat(), sleep(5000).then(() => { throw new Error('The heartbeat waits for the stop'); })]);
      }
      expect(stops).toHaveLength(1);
    } finally { release(); }
  });
});

it('keeps a container stopped when the stop arrives during its launch and state is stored', async () => {
  await withYarnCluster({}, async cluster => {
    let release, entered = false, stopped = false;
    const launching = new Promise(resolve => { release = resolve; });
    const records = new Map();
    const stateStore = {
      async loadContainers() { return []; }, async saveContainer(record) { records.set(record.key, record); },
      async removeContainer(key) { records.delete(key); }, async close() {},
    };
    const { node } = await cluster.startNode({ stateStore, containerExecutor: {
      recoverContainer() { throw new Error('unexpected recovery'); },
      async startContainer(input) {
        entered = true;
        await launching;
        await input.onProcessStarted?.('process-1');
        let finish;
        const completion = new Promise(resolve => { finish = resolve; });
        return { completion, recoveryState: 'process-1', stop() { stopped = true; finish({ exitStatus: 143 }); } };
      },
    } });
    const master = await cluster.startUnmanaged(await cluster.connectClient());
    const { containers, nmTokens } = await allocateContainers(master, node, [ask(1)], 1);
    const starter = cluster.onClose(await connectWithNMToken(nmTokens[0], cluster.configuration));
    const stopper = cluster.onClose(await connectWithNMToken(nmTokens[0], cluster.configuration));
    const starting = starter.startContainers([startRequest(containers[0])]);
    try {
      await waitFor(() => entered);
      expect((await stopper.stopContainers([containers[0].id])).succeededRequests).toHaveLength(1);
    } finally { release(); }
    expect((await starting).failedRequests[0].message).toContain('stopped while it was starting');
    expect(stopped).toBe(true);
    expect((await stopper.getContainerStatuses([containers[0].id])).statuses[0].state).toBe(COMPLETE);
    expect([...records.values()].map(record => record.state)).toEqual([COMPLETE]);
  });
});

it('serves container requests only to callers with a valid NMToken', async () => {
  const nmTokenMasterKey = Buffer.from('node manager token test key');
  await withYarnCluster({ resourceManager: { nmTokenMasterKey } }, async cluster => {
    const { node, executions } = await cluster.startNode();
    const master = await cluster.startUnmanaged(await cluster.connectClient());
    const { containers, nmTokens } = await allocateContainers(master, node, [ask(1)], 1);
    const [{ id, nodeId, containerToken }] = containers;
    const owner = cluster.onClose(await connectWithNMToken(nmTokens[0], cluster.configuration));
    await owner.startContainers([startRequest(containers[0])]);

    const calls = client => [client.startContainers([startRequest(containers[0])]), client.stopContainers([id]),
      client.getContainerStatuses([id])];
    const connect = extra => YarnContainerManagementClient.connect({ host: '127.0.0.1', port: nodeId.port,
      configuration: cluster.configuration, ...extra });
    for (const effectiveUser of [userInfo().username, 'appattempt_1_0001_000001']) {
      const attempt = async () => {
        const client = cluster.onClose(await connect({ userInfo: { effectiveUser } }));
        for (const result of await Promise.allSettled(calls(client))) if (result.status === 'fulfilled') return result.value;
        throw new Error('rejected');
      };
      await expect(attempt()).rejects.toThrow();
    }
    // The container token authorizes one start, not a connection.
    await expect(connect({ token: { identifier: containerToken.identifier, password: containerToken.password } })
      .then(client => { client.close(); })).rejects.toThrow();
    const forged = signNMToken(Buffer.from('another key'), nodeId, id.applicationAttemptId, userInfo().username);
    await expect(connectWithNMToken(forged, cluster.configuration).then(client => { client.close(); })).rejects.toThrow();
    expect(executions).toHaveLength(1);
    expect(executions[0].stopped).toBe(false);
    expect((await owner.getContainerStatuses([id])).statuses[0].state).toBe(RUNNING);
  });
});
