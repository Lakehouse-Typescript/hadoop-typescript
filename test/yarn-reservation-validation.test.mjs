import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnReservationRequestInterpreter } from '../src/yarn/protocol/reservation-protocol.js';
import { CapacityReservationSystem } from '../src/yarn/server/capacity-reservation-system.js';
import { CapacitySchedulerQueues } from '../src/yarn/server/capacity-scheduler-queues.js';

const now = 1700000000000n;
const queue = 'yarn.scheduler.capacity.root.plan.';

function reservationSystem(settings, cluster) {
  const configuration = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'yarn.scheduler.capacity.root.queues': 'plan,default', [queue + 'capacity']: '50',
    'yarn.scheduler.capacity.root.default.capacity': '50', [queue + 'reservable']: 'true', ...settings,
  })) configuration.set(key, String(value));
  return new CapacityReservationSystem({ configuration, capacityScheduler: new CapacitySchedulerQueues(configuration),
    clusterTimestamp: 100n, clock: () => Number(now), getClusterResources: () => cluster, maximumAllocation: cluster,
    handleExpiredReservationQueue() {} });
}

/** Finds which limits a user exceeds by looking at every millisecond of the plan. */
function exceededLimits(reservations, { window, horizon, averageMemory, instantaneousMemory }) {
  const usage = Array(horizon + window).fill(0);
  for (const { user, periodicity, allocationRequests } of reservations) {
    if (user !== 'user') continue;
    for (const { startTime, endTime, resource } of allocationRequests) {
      for (let start = Number(startTime); start < usage.length; start += Number(periodicity)) {
        for (let time = start; time < start + Number(endTime - startTime) && time < usage.length; time++) {
          usage[time] += Number(resource.memory);
        }
        if (periodicity === 0n) break;
      }
    }
  }
  const exceeded = new Set();
  let integral = usage.slice(0, window).reduce((sum, value) => sum + value, 0);
  for (let time = 0; time < horizon; time++) {
    if (integral > averageMemory * window) exceeded.add('average');
    if (usage[time] > instantaneousMemory) exceeded.add('instantaneous');
    integral += usage[time + window] - usage[time];
  }
  return exceeded;
}

it('finds the same capacity violations as an exhaustive check', () => {
  let seed = 20240229;
  const random = limit => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return Math.floor(seed / 2 ** 32 * limit);
  };
  const seen = { fits: 0, average: 0, instantaneous: 0 };
  for (let plan = 0; plan < 400; plan++) {
    const window = [1, 7, 20, 45][random(4)], maximumPeriodicity = 60;
    const averagePercent = [10, 25, 50][random(3)], instantaneousPercent = [25, 50, 75][random(3)];
    const capacity = { memory: 100n, virtualCores: 100 };
    const system = reservationSystem({ [queue + 'reservation-window']: window, [queue + 'average-capacity']: averagePercent,
      [queue + 'instantaneous-max-capacity']: instantaneousPercent,
      'yarn.resourcemanager.reservation-system.max-periodicity': maximumPeriodicity }, capacity);
    const recurring = random(2) === 1;
    const reservations = Array.from({ length: 1 + random(5) }, () => ({
      user: random(5) === 0 ? 'someone else' : 'user',
      periodicity: recurring && random(3) > 0 ? BigInt([60, 30, 20][random(3)]) : 0n,
      allocationRequests: Array.from({ length: 1 + random(3) }, () => {
        const startTime = BigInt(60 + random(60));
        return { startTime, endTime: startTime + BigInt(1 + random(18)), resource: { memory: BigInt(random(30)), virtualCores: 1 } };
      }),
    }));
    const exceeded = exceededLimits(reservations, { window, horizon: 400,
      averageMemory: averagePercent, instantaneousMemory: instantaneousPercent });
    let actual = 'fits';
    try {
      system.validateAverageCapacity({ queue: { path: 'root.plan' } }, reservations, 'user', capacity);
    } catch (error) {
      actual = /exceeds the (average|instantaneous) capacity/.exec(error.message)?.[1] ?? error.message;
    }
    seen[actual]++;
    if (exceeded.size === 0) expect(actual, `plan ${plan}`).toBe('fits');
    else expect([...exceeded], `plan ${plan}`).toContain(actual);
  }
  for (const count of Object.values(seen)) expect(count).toBeGreaterThan(20);
});

it('plans a frequently recurring reservation without blocking the ResourceManager', () => {
  const system = reservationSystem({}, { memory: 1048576n, virtualCores: 1024 });
  const started = performance.now();
  system.submit('root.plan', { clusterTimestamp: 100n, id: 1n }, { arrival: now, deadline: now + 60_000n,
    recurrenceExpression: '60000', reservationRequests: { interpreter: YarnReservationRequestInterpreter.ALL,
      reservationResources: [{ capability: { memory: 1024n, virtualCores: 1 }, numContainers: 1, concurrency: 1, duration: 10_000n }] } }, 'user');
  // This takes a fraction of a second; comparing every occurrence with every other took about half a minute.
  expect(performance.now() - started).toBeLessThan(8000);
}, 60_000);
