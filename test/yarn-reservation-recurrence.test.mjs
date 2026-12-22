import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { CapacityReservationSystem } from '../src/yarn/server/capacity-reservation-system.js';
import { CapacitySchedulerQueues } from '../src/yarn/server/capacity-scheduler-queues.js';
import { YarnReservationRequestInterpreter } from '../src/yarn/protocol/reservation-protocol.js';

const now = 1_700_000_000_000n;
const id = value => ({ clusterTimestamp: 100n, id: BigInt(value) });
const definition = (start, end, recurrence = '0') => ({
  arrival: now + start, deadline: now + end, recurrenceExpression: recurrence,
  reservationRequests: { interpreter: YarnReservationRequestInterpreter.ALL, reservationResources: [{
    capability: { memory: 4096n, virtualCores: 4 }, numContainers: 1, concurrency: 1, duration: 1000n,
  }] },
});

function planner(early) {
  const config = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'yarn.scheduler.capacity.root.queues': 'plan,default', 'yarn.scheduler.capacity.root.plan.capacity': '50',
    'yarn.scheduler.capacity.root.default.capacity': '50', 'yarn.scheduler.capacity.root.plan.reservable': 'true',
    'yarn.scheduler.capacity.root.plan.reservation-window': '60000',
    'yarn.resourcemanager.reservation-system.planfollower.time-step': '1000',
    'yarn.resourcemanager.reservation-system.max-periodicity': '60000',
    'yarn.resourcemanager.reservation-system.favor-early-allocation': String(early),
  })) config.set(key, value);
  return new CapacityReservationSystem({ configuration: config, capacityScheduler: new CapacitySchedulerQueues(config),
    clusterTimestamp: 100n, clock: () => Number(now), getClusterResources: () => ({ memory: 8192n, virtualCores: 8 }),
    maximumAllocation: { memory: 8192n, virtualCores: 8 }, handleExpiredReservationQueue() {} });
}

it.each([true, false])('checks future overlaps when early allocation is %s', early => {
  const system = planner(early);
  system.submit('root.plan', id(1), definition(10_000n, 11_000n), 'user03');
  expect(() => system.submit('root.plan', id(2), definition(0n, 1000n, '10000'), 'user06'))
    .toThrow(/cannot be satisfied/);
  system.submit('root.plan', id(2), definition(1000n, 2000n, '10000'), 'user06');
  expect(system.list({ queue: 'root.plan', startTime: now + 11_000n, endTime: now + 12_000n }))
    .toHaveLength(1);
  expect(() => system.submit('root.plan', id(3), definition(11_000n, 12_000n), 'user07'))
    .toThrow(/cannot be satisfied/);
});
