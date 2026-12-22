import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { CapacityReservationSystem } from '../src/yarn/server/capacity-reservation-system.js';
import { CapacitySchedulerQueues } from '../src/yarn/server/capacity-scheduler-queues.js';
import { YarnReservationRequestInterpreter } from '../src/yarn/protocol/reservation-protocol.js';

const now = 1700000000000n;
const id = number => ({ clusterTimestamp: 100n, id: BigInt(number) });
function definition(start, end, period = '0') {
  return { arrival: now + start, deadline: now + end, recurrenceExpression: period,
    reservationRequests: { interpreter: YarnReservationRequestInterpreter.ALL, reservationResources: [{
      capability: { memory: 4096n, virtualCores: 1 }, numContainers: 1, concurrency: 1, duration: 1000n,
    }] } };
}

it('checks future fixed reservations when planning a recurring allocation', () => {
  const configuration = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'yarn.scheduler.capacity.root.queues': 'plan,default',
    'yarn.scheduler.capacity.root.plan.capacity': '50',
    'yarn.scheduler.capacity.root.default.capacity': '50',
    'yarn.scheduler.capacity.root.plan.reservable': 'true',
    'yarn.scheduler.capacity.root.plan.reservation-window': '60000',
    'yarn.resourcemanager.reservation-system.planfollower.time-step': '1000',
    'yarn.resourcemanager.reservation-system.max-periodicity': '60000',
  })) configuration.set(key, value);
  const system = new CapacityReservationSystem({
    configuration, capacityScheduler: new CapacitySchedulerQueues(configuration), clusterTimestamp: 100n,
    clock: () => Number(now), getClusterResources: () => ({ memory: 8192n, virtualCores: 8 }),
    maximumAllocation: { memory: 8192n, virtualCores: 8 }, handleExpiredReservationQueue() {},
  });
  system.submit('root.plan', id(1), definition(40000n, 42000n), 'user03');
  expect(() => system.submit('root.plan', id(2), definition(20000n, 21000n, '10000'), 'user06')).toThrow();
  system.delete(id(1), 'user03');
  system.submit('root.plan', id(2), definition(20000n, 21000n, '10000'), 'user06');
  const result = system.list({ queue: 'root.plan', startTime: now + 40000n, endTime: now + 41000n,
    includeResourceAllocations: true });
  expect(result).toHaveLength(1);
  expect(result[0].reservationId).toEqual(id(2));
});
