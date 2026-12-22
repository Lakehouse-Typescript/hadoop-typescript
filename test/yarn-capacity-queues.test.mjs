import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { CapacitySchedulerQueues } from '../src/yarn/server/capacity-scheduler-queues.js';
import { DominantYarnResourceCalculator } from '../src/yarn/resource-calculator.js';

function configuration(overrides = {}) {
  const config = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'yarn.acl.enable': 'true',
    'yarn.acl.reservation-enable': 'true',
    'yarn.cluster.max-application-priority': '10',
    'yarn.scheduler.capacity.root.queues': 'analytics,batch',
    'yarn.scheduler.capacity.root.acl_submit_applications': 'rootuser',
    'yarn.scheduler.capacity.root.acl_administer_queue': 'admin,~admin',
    'yarn.scheduler.capacity.root.analytics.capacity': '60',
    'yarn.scheduler.capacity.root.analytics.maximum-capacity': '80',
    'yarn.scheduler.capacity.root.analytics.acl_submit_applications': 'user03 analysts',
    'yarn.scheduler.capacity.root.analytics.acl_administer_queue': 'owner ops',
    'yarn.scheduler.capacity.root.analytics.acl_application_max_priority': '[user=user03 max_priority=8 default_priority=5] [group=analysts max_priority=4 default_priority=2]',
    'yarn.scheduler.capacity.root.analytics.maximum-application-lifetime': '1000',
    'yarn.scheduler.capacity.root.analytics.default-application-lifetime': '700',
    'yarn.scheduler.capacity.root.analytics.maximum-allocation-mb': '4096',
    'yarn.scheduler.capacity.root.analytics.minimum-user-limit-percent': '25',
    'yarn.scheduler.capacity.root.analytics.user-limit-factor': '2',
    'yarn.scheduler.capacity.root.analytics.accessible-node-labels': 'gpu',
    'yarn.scheduler.capacity.root.analytics.accessible-node-labels.gpu.capacity': '75',
    'yarn.scheduler.capacity.root.analytics.accessible-node-labels.gpu.maximum-capacity': '90',
    'yarn.scheduler.capacity.root.analytics.default-node-label-expression': 'gpu',
    'yarn.scheduler.capacity.root.batch.capacity': '40',
    'yarn.scheduler.capacity.root.batch.accessible-node-labels': 'gpu',
    'yarn.scheduler.capacity.root.batch.accessible-node-labels.gpu.capacity': '25',
    ...overrides,
  })) config.set(key, value);
  return config;
}

it('enforces inherited queue access, priorities and lifetime limits', () => {
  const config = configuration();
  const queues = new CapacitySchedulerQueues(config);
  expect(queues.isAccessAllowed('root.analytics', 'submit', 'user03', [])).toBe(true);
  expect(queues.isAccessAllowed('root.analytics', 'submit', 'user06', ['analysts'])).toBe(true);
  expect(queues.isAccessAllowed('root.analytics', 'submit', 'rootuser', [])).toBe(true);
  expect(queues.isAccessAllowed('root.analytics', 'submit', 'user06', [])).toBe(false);
  expect(queues.isAccessAllowed('root.analytics', 'administer', 'user06', ['ops'])).toBe(true);
  expect(queues.isAccessAllowed('root.analytics', 'administer', 'user06', [], 'admin')).toBe(true);
  expect(queues.resolveApplicationPriority('root.analytics', undefined, 'user03', [])).toBe(5);
  expect(queues.resolveApplicationPriority('root.analytics', 8, 'user03', [])).toBe(8);
  expect(queues.resolveApplicationPriority('root.analytics', 7, 'user06', ['analysts'])).toBeUndefined();
  expect(queues.resolveApplicationPriority('root.analytics', undefined, 'user06', ['analysts'])).toBe(2);
  expect(queues.resolveApplicationPriority('root.analytics', 1, 'user06', [])).toBeUndefined();
  expect(() => queues.resolveApplicationPriority('root.analytics', 0.5, 'user03', [])).toThrow();
  expect(queues.getApplicationLifetimeLimits('root.analytics')).toEqual({ maximum: 1000n, defaultLifetime: 700n });
  expect(queues.getMaximumAllocationMemory('root.analytics', 8192n, 1024n)).toBe(4096n);
  expect(queues.getMaximumAllocationMemory('root.batch', 8192n, 1024n)).toBe(8192n);
  config.set('yarn.cluster.max-application-priority', '3');
  queues.refreshClusterMaxPriority(config);
  expect(queues.resolveApplicationPriority('root.analytics', 9, 'user03', [])).toBe(3);
});

it('accounts for labelled capacity, user limits and scheduling order', () => {
  const queues = new CapacitySchedulerQueues(configuration(), new DominantYarnResourceCalculator());
  const queue = queues.resolve('root.analytics');
  const cluster = { memory: 10000n, virtualCores: 100 };
  const minimum = { memory: 100n, virtualCores: 1 };
  expect(queues.isNodeLabelAccessible(queue.path, 'gpu')).toBe(true);
  expect(queues.isNodeLabelAccessible(queue.path, 'other')).toBe(false);
  expect(queues.isNodeLabelUsedByQueue('gpu')).toBe(true);
  expect(queues.getPartitionCapacities(queue, 'gpu')).toMatchObject({
    capacity: 75, maximumCapacity: 90, absoluteCapacity: 0.75, absoluteMaximumCapacity: 0.9,
  });
  expect(queues.getMaximumCapacityMemoryForNodeLabel(queue.path, 10000n, 'gpu')).toBe(9000n);
  expect(queues.getMaximumCapacityMemoryForNodeLabel(queue.path, 10000n, 'gpu', true)).toBe(10000n);
  expect(queues.getMaximumCapacityResourceForNodeLabel(queue.path, cluster, minimum, 'gpu'))
    .toEqual({ memory: 9000n, virtualCores: 90 });
  expect(queues.getMaximumCapacityResourceForNodeLabel('root.missing', cluster, minimum, 'gpu'))
    .toEqual({ memory: 0n, virtualCores: 0 });
  expect(queues.getUserLimitMemory(queue, 10000n, 6000n, 4, 100n)).toBe(1600n);
  expect(queues.getUserLimitMemory(queue, 10000n, 100n, 4, 100n, 'gpu', true)).toBe(1900n);
  expect(queues.getUserLimitResource(queue, cluster, { memory: 6000n, virtualCores: 60 }, 4, minimum))
    .toEqual({ memory: 1600n, virtualCores: 16 });
  const used = path => path === 'root.analytics' ? 6000n : 1000n;
  expect(queues.compareForScheduling('root.analytics', 'root.batch', used)).toBeGreaterThan(0);
  const resources = path => ({ memory: used(path), virtualCores: Number(used(path) / 100n) });
  expect(queues.compareForSchedulingResources('root.analytics', 'root.batch', resources, cluster, minimum))
    .toBeGreaterThan(0);
  expect(queues.compareForScheduling('root.analytics', 'root.analytics', used)).toBe(0);
  expect(queues.compareForScheduling('root.missing', 'root.batch', used)).toBe(0);
});

it('validates reservations and preserves their entitlements on reconfiguration', () => {
  const config = configuration({
    'yarn.scheduler.capacity.root.analytics.reservable': 'true',
    'yarn.scheduler.capacity.root.analytics.acl_submit_reservations': 'user03 analysts',
    'yarn.scheduler.capacity.root.analytics.acl_administer_reservations': 'owner',
  });
  const queues = new CapacitySchedulerQueues(config);
  const first = { clusterTimestamp: 100n, id: 1n };
  const second = { clusterTimestamp: 100n, id: 2n };
  expect(queues.isReservationAccessAllowed('root.analytics', 'submit', 'user06', ['analysts'])).toBe(true);
  expect(queues.isReservationAccessAllowed('root.analytics', 'administer', 'user06', [])).toBe(false);
  expect(queues.isReservationAccessAllowed('root.batch', 'submit', 'user03', [])).toBe(false);
  const reservation = queues.setReservationQueueEntitlement('root.analytics', first, 0.4, 0.7);
  queues.setReservationQueueEntitlement('root.analytics', second, 0.2, 0.3);
  expect(queues.resolveSubmissionQueue('root.analytics', first)).toBe(reservation);
  expect(queues.resolveSubmissionQueue('root.analytics').capacity).toBeCloseTo(40);
  expect(() => queues.setReservationQueueEntitlement('root.analytics', first, 0.9, 0.8)).toThrow();
  expect(() => queues.setReservationQueueEntitlement('root.analytics', first, 0.9, 1)).toThrow();
  expect(() => queues.setReservationQueueEntitlement('root.batch', first, 0.1, 1)).toThrow();
  const restored = queues.reconfigured(config, []);
  expect(restored.resolveSubmissionQueue('root.analytics', first).capacity).toBeCloseTo(40);
  expect(restored.removeReservationQueue('root.analytics', first)).toBe(true);
  expect(restored.resolveSubmissionQueue('root.analytics').capacity).toBeCloseTo(80);
  expect(restored.removeReservationQueue('root.analytics', first)).toBe(false);
  expect(() => restored.resolveSubmissionQueue('root.analytics', first)).toThrow();
});
