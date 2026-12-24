import { expect, it } from 'vitest';
import { allocateContainers, ask, waitFor, withYarnCluster } from './helpers/yarn-test-cluster.mjs';
import { encodeContainerId } from '../src/yarn/protocol/scheduling-protocol.js';

const pending = async cluster => (await cluster.web('apps')).apps.app[0].resourceRequests
  .map(request => [request.priority.priority, request.allocationRequestId, request.numContainers]);
const summary = containers => containers.map(item => [item.priority, item.allocationRequestId, item.resource.memory]);

it('keeps requests with different allocation request IDs apart', async () => {
  await withYarnCluster({}, async cluster => {
    const { node } = await cluster.startNode();
    const master = await cluster.startUnmanaged(await cluster.connectClient());
    await master.allocate({ asks: [ask(1, { allocationRequestId: 12n, memory: 2048n }),
      ask(1, { priority: 0, allocationRequestId: 30n }), ask(1, { allocationRequestId: 11n })] });
    expect((await cluster.metrics()).pendingMB).toBe(4096);
    expect(await pending(cluster)).toEqual([[1, 12, 1], [0, 30, 1], [1, 11, 1]]);
    const { containers } = await allocateContainers(master, node, [], 3);
    // Priority decides first, then the lower ID.
    expect(summary(containers)).toEqual([[0, 30n, 1024n], [1, 11n, 1024n], [1, 12n, 2048n]]);
    expect((await cluster.metrics()).pendingMB).toBe(0);
  });
});

it('replaces and cancels one allocation request ID without touching another', async () => {
  await withYarnCluster({}, async cluster => {
    const { node } = await cluster.startNode();
    const master = await cluster.startUnmanaged(await cluster.connectClient());
    await master.allocate({ asks: [ask(3, { allocationRequestId: 1n }), ask(2, { allocationRequestId: 2n })] });
    await master.allocate({ asks: [ask(0, { allocationRequestId: 1n }), ask(1, { allocationRequestId: 2n })] });
    const { containers } = await allocateContainers(master, node, [], 1);
    await node.heartbeat();
    expect((await master.allocate()).allocatedContainers).toEqual([]);
    expect(summary(containers)).toEqual([[1, 2n, 1024n]]);
  });
});

it('reserves a node for the allocation request ID that needs it', async () => {
  await withYarnCluster({ settings: { 'yarn.scheduler.maximum-allocation-mb': '4096' } }, async cluster => {
    const { node } = await cluster.startNode({ memory: 4096n });
    await cluster.startNode({ memory: 2048n });
    const master = await cluster.startUnmanaged(await cluster.connectClient());
    const first = await allocateContainers(master, node, [ask(1, { memory: 2048n, allocationRequestId: 1n })], 1);
    await master.allocate({ asks: [ask(1, { memory: 3072n, allocationRequestId: 2n })] });
    await waitFor(async () => { await node.heartbeat(); return (await cluster.metrics()).reservedMB === 3072; });
    await master.allocate({ releases: [encodeContainerId(first.containers[0].id)] });
    const { containers } = await allocateContainers(master, node, [], 1);
    expect(summary(containers)).toEqual([[1, 2n, 3072n]]);
    expect(await cluster.metrics()).toMatchObject({ reservedMB: 0, pendingMB: 0, allocatedMB: 3072 });
  });
});

it('forgets satisfied allocation request IDs', async () => {
  await withYarnCluster({}, async cluster => {
    const { node } = await cluster.startNode();
    const master = await cluster.startUnmanaged(await cluster.connectClient());
    for (let id = 1n; id <= 6n; id++) await allocateContainers(master, node, [ask(1, { allocationRequestId: id })], 1);
    expect(await pending(cluster)).toEqual([[1, 6, 0]]);
    // A request without an ID stays visible after it is satisfied, as before.
    await allocateContainers(master, node, [ask(1, { priority: 2 })], 1);
    await master.allocate({ asks: [ask(0, { priority: 3 })] });
    expect(await pending(cluster)).toEqual([[1, 6, 0], [2, -1, 0], [3, -1, 0]]);
  });
});

it('limits the reported headroom to what the queue may still use', async () => {
  const settings = {
    'yarn.scheduler.capacity.root.queues': 'small,large',
    'yarn.scheduler.capacity.root.small.capacity': '25', 'yarn.scheduler.capacity.root.small.maximum-capacity': '50',
    'yarn.scheduler.capacity.root.small.user-limit-factor': '4', 'yarn.scheduler.capacity.root.large.capacity': '75',
  };
  await withYarnCluster({ settings }, async cluster => {
    const { node } = await cluster.startNode();
    const client = await cluster.connectClient();
    const master = await cluster.startUnmanaged(client, { queue: 'small' });
    // One user of an empty queue may use its guaranteed capacity, and more as the queue fills up.
    expect((await master.allocate()).limit.memory).toBe(2048n);
    await allocateContainers(master, node, [ask(3)], 3);
    expect((await master.allocate()).limit.memory).toBe(1024n);
    await allocateContainers(master, node, [ask(1)], 1);
    expect((await master.allocate()).limit).toMatchObject({ memory: 0n, virtualCores: 0 });
    // Free memory on the nodes is the smaller limit once the other queue has taken most of it.
    const other = await cluster.startUnmanaged(client, { queue: 'large' });
    await allocateContainers(other, node, [ask(3)], 3);
    expect((await other.allocate()).limit.memory).toBe(1024n);
  });
});
