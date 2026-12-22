import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { DominantYarnResourceCalculator } from '../src/yarn/resource-calculator.js';
import { CapacitySchedulerQueues } from '../src/yarn/server/capacity-scheduler-queues.js';

const prefix = 'yarn.scheduler.capacity.';
function configuration(settings = {}) {
  const config = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    [prefix + 'root.queues']: 'a,b',
    [prefix + 'root.a.capacity']: '60',
    [prefix + 'root.b.capacity']: '40',
    ...Object.fromEntries(Object.entries(settings).map(([key, value]) => [prefix + key, value])),
  })) config.set(key, value);
  return config;
}

it('uses maximum capacity for unlimited user limits on labelled partitions', () => {
  const queues = new CapacitySchedulerQueues(configuration({
    'root.a.minimum-user-limit-percent': '-1',
    'root.a.maximum-capacity': '80',
    'root.a.accessible-node-labels': 'gpu',
    'root.a.accessible-node-labels.gpu.capacity': '50',
    'root.a.accessible-node-labels.gpu.maximum-capacity': '75',
    'root.b.accessible-node-labels.gpu.capacity': '50',
  }), new DominantYarnResourceCalculator());
  const queue = queues.resolve('root.a');
  const cluster = { memory: 10000n, virtualCores: 10 };
  const minimum = { memory: 1000n, virtualCores: 1 };
  const used = { memory: 2000n, virtualCores: 2 };
  expect(queues.getUserLimitMemory(queue, cluster.memory, used.memory, 3, minimum.memory)).toBe(8000n);
  expect(queues.getUserLimitMemory(queue, cluster.memory, used.memory, 3, minimum.memory, 'gpu')).toBe(7500n);
  expect(queues.getUserLimitResource(queue, cluster, used, 3, minimum, 'gpu'))
    .toEqual({ memory: 7000n, virtualCores: 7 });
  expect(queues.getUserLimitResource(queue, cluster, used, 3, minimum, 'gpu', true)).toEqual(cluster);
  expect(queues.getPartitionCapacities(queue, 'unavailable')).toMatchObject({
    absoluteCapacity: 0, absoluteMaximumCapacity: 0,
  });
});

it('reports inconsistent labelled capacity when the partition is queried', () => {
  const queues = new CapacitySchedulerQueues(configuration({
    'root.a.accessible-node-labels': 'gpu',
    'root.a.accessible-node-labels.gpu.capacity': '100',
    'root.a.accessible-node-labels.gpu.maximum-capacity': '50',
  }));
  expect(() => queues.getPartitionCapacities(queues.resolve('root.a'), 'gpu'))
    .toThrow(/maximum capacity.*lower than its capacity/);
});

it.each([
  [{ 'root.a.auto-create-child-queue.enabled': 'true', 'root.a.leaf-queue-template.capacity': '50',
    'root.a.leaf-queue-template.maximum-capacity': '40' }, /maximum capacity.*lower/],
  [{ 'root.a.auto-queue-creation-v2.enabled': 'true',
    'root.a.auto-queue-creation-v2.leaf-template.capacity': '70',
    'root.a.auto-queue-creation-v2.leaf-template.maximum-capacity': '60' }, /maximum capacity.*lower/],
  [{ 'root.a.auto-queue-creation-v2.enabled': 'true',
    'root.a.auto-queue-creation-v2.leaf-template.minimum-user-limit-percent': '101' }, /between 0 and 100/],
  [{ 'root.a.auto-queue-creation-v2.enabled': 'true',
    'root.a.auto-queue-creation-v2.leaf-template.user-limit-factor': '-2' }, /non-negative or -1/],
])('validates queue templates %j', (settings, message) => {
  const config = configuration(settings);
  if (settings['root.a.auto-queue-creation-v2.enabled']) {
    config.set(prefix + 'root.a.capacity', '3w');
    config.set(prefix + 'root.b.capacity', '2w');
    const queues = new CapacitySchedulerQueues(config);
    expect(() => queues.createAutoCreatedQueuePath('root.a.user', true)).toThrow(message);
  } else {
    expect(() => new CapacitySchedulerQueues(config)).toThrow(message);
  }
});

it('keeps zero-capacity reservations inactive until their entitlement changes', () => {
  const queues = new CapacitySchedulerQueues(configuration({ 'root.a.reservable': 'true' }));
  const reservation = { clusterTimestamp: 123n, id: 1n };
  queues.setReservationQueueEntitlement('root.a', reservation, 0, 1);
  expect(() => queues.resolveSubmissionQueue('root.a', reservation)).toThrow(/not active/);
  queues.setReservationQueueEntitlement('root.a', reservation, 0.5, 1);
  expect(queues.resolveSubmissionQueue('root.a', reservation).capacity).toBe(50);
});
