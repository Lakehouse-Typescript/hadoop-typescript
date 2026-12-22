import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { CapacitySchedulerQueues } from '../src/yarn/server/capacity-scheduler-queues.js';

function configuration(extra = {}) {
  const config = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'yarn.scheduler.capacity.root.queues': 'a,b,c,d',
    'yarn.scheduler.capacity.root.a.capacity': '60', 'yarn.scheduler.capacity.root.b.capacity': '40',
    'yarn.scheduler.capacity.root.c.capacity': '0', 'yarn.scheduler.capacity.root.d.capacity': '0',
    'yarn.scheduler.capacity.root.a.minimum-user-limit-percent': '25',
    'yarn.scheduler.capacity.root.a.user-limit-factor': '1', ...extra,
  })) config.set(key, value);
  return config;
}

it('compares queue usage at zero capacity and at equal relative utilization', () => {
  const queues = new CapacitySchedulerQueues(configuration());
  const used = new Map([['root.a', 600n], ['root.b', 400n], ['root.c', 1n], ['root.d', 2n]]);
  const memory = path => used.get(path) ?? 0n;
  expect(queues.compareForScheduling('root.c', 'root.a', memory)).toBe(1);
  expect(queues.compareForScheduling('root.c', 'root.d', memory)).toBe(-1);
  expect(queues.compareForScheduling('root.a', 'root.b', memory)).toBe(-1);
  used.set('root.a', 900n);
  expect(queues.compareForScheduling('root.a', 'root.b', memory)).toBe(1);
  const resources = path => ({ memory: memory(path), virtualCores: 0 });
  const cluster = { memory: 10000n, virtualCores: 10 }, minimum = { memory: 1000n, virtualCores: 1 };
  used.set('root.a', 600n);
  expect(queues.compareForSchedulingResources('root.a', 'root.b', resources, cluster, minimum)).toBe(-1);
  expect(queues.compareForSchedulingResources('root.a', 'root.a', resources, cluster, minimum)).toBe(0);
  expect(queues.getMaximumCapacityMemory('root.missing', 10000n)).toBe(0n);
  expect(queues.getMaximumAllocationMemory('root.missing', 4096n, 1024n)).toBe(4096n);
  expect(queues.getUserLimitMemory(queues.resolve('root.a'), 10000n, 2000n, 2, 1000n)).toBe(2000n);
});

it('validates queue allocation limits and flexible templates', () => {
  const queues = new CapacitySchedulerQueues(configuration({ 'yarn.scheduler.capacity.root.a.maximum-allocation-mb': '512' }));
  expect(() => queues.getMaximumAllocationMemory('root.a', 8192n, 1024n)).toThrow(/maximum allocation/);
  const flexible = configuration({ 'yarn.scheduler.capacity.root.a.auto-queue-creation-v2.enabled': 'true',
    'yarn.scheduler.capacity.root.a.auto-queue-creation-v2.leaf-template.maximum-capacity': 'invalid' });
  expect(() => new CapacitySchedulerQueues(flexible).createAutoCreatedQueuePath('root.a.user', true)).toThrow(/between 0 and 100/);
  const legacy = configuration({ 'yarn.scheduler.capacity.root.a.auto-create-child-queue.enabled': 'true',
    'yarn.scheduler.capacity.root.a.leaf-queue-template.capacity': '25',
    'yarn.scheduler.capacity.root.a.auto-create-child-queue.management-policy': 'unknown' });
  expect(() => new CapacitySchedulerQueues(legacy)).toThrow(/auto-created leaf queues/);
});
