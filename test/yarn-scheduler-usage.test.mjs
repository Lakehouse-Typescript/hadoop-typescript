import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { CapacitySchedulerQueues } from '../src/yarn/server/capacity-scheduler-queues.js';
import { buildYarnSchedulerQueueUsage } from '../src/yarn/server/scheduler-usage.js';

it('aggregates application and container usage through queue ancestors and partitions', () => {
  const config = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'yarn.scheduler.capacity.root.queues': 'analytics,batch',
    'yarn.scheduler.capacity.root.analytics.capacity': '60',
    'yarn.scheduler.capacity.root.batch.capacity': '40',
  })) config.set(key, value);
  const queues = new CapacitySchedulerQueues(config);
  const resource = (memory, virtualCores) => ({ memory: BigInt(memory), virtualCores });
  const usage = buildYarnSchedulerQueueUsage({ queues, applications: [
    { queue: 'root.analytics', user: 'user03', active: true },
    { queue: 'root.batch', user: 'user06', active: false },
  ], activities: [
    { queue: 'root.analytics', user: 'user03', partition: '', kind: 'used', resource: resource(1024, 1),
      count: 1, applicationMaster: true },
    { queue: 'root.analytics', user: 'user03', partition: 'gpu', kind: 'reserved', resource: resource(2048, 2), count: 1 },
    { queue: 'root.batch', user: 'user06', partition: '', kind: 'pending', resource: resource(4096, 4), count: 2 },
    { queue: 'root.batch', user: 'user03', partition: '', kind: 'used', resource: resource(512, 1), count: 1 },
  ] });
  const root = usage.get('root');
  expect([root.active, root.pending, root.allocatedContainers, root.reservedContainers, root.pendingContainers])
    .toEqual([1, 1, 2, 1, 2]);
  expect(root.partitions.get('').used).toEqual(resource(1536, 2));
  expect(root.partitions.get('').amUsed).toEqual(resource(1024, 1));
  expect(root.partitions.get('gpu').reserved).toEqual(resource(2048, 2));
  expect(root.users.get('user03').allocatedContainers).toBe(2);
  expect(usage.get('root.batch').users.get('user06').pendingContainers).toBe(2);
});
