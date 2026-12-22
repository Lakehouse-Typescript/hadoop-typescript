import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { CapacityReservationSystem } from '../src/yarn/server/capacity-reservation-system.js';
import { CapacitySchedulerQueues } from '../src/yarn/server/capacity-scheduler-queues.js';
import { decodeReservationDefinition, encodeReservationDefinition, YarnReservationRequestInterpreter } from '../src/yarn/protocol/reservation-protocol.js';

const now = 1700000000000n;
const id = number => ({ clusterTimestamp: 100n, id: BigInt(number) });
const definition = (arrival, deadline, duration, extra = {}) => ({
  arrival: now + arrival, deadline: now + deadline, reservationName: 'batch',
  reservationRequests: { interpreter: YarnReservationRequestInterpreter.ALL, reservationResources: [{
    capability: { memory: 4096n, virtualCores: 1 }, numContainers: 1, concurrency: 1, duration,
  }] }, ...extra,
});

function planner(early, clock = () => Number(now)) {
  const configuration = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'yarn.scheduler.capacity.root.queues': 'plan,default',
    'yarn.scheduler.capacity.root.plan.capacity': '50',
    'yarn.scheduler.capacity.root.default.capacity': '50',
    'yarn.scheduler.capacity.root.plan.reservable': 'true',
    'yarn.scheduler.capacity.root.plan.reservation-window': '60000',
    'yarn.resourcemanager.reservation-system.planfollower.time-step': '1000',
    'yarn.resourcemanager.reservation-system.max-periodicity': '60000',
    'yarn.resourcemanager.reservation-system.favor-early-allocation': String(early),
  })) configuration.set(key, value);
  const scheduler = new CapacitySchedulerQueues(configuration);
  const system = new CapacityReservationSystem({ configuration, capacityScheduler: scheduler, clusterTimestamp: 100n,
    clock, getClusterResources: () => ({ memory: 8192n, virtualCores: 8 }),
    maximumAllocation: { memory: 8192n, virtualCores: 8 }, handleExpiredReservationQueue() {} });
  return { configuration, scheduler, system };
}

it('preserves reservation priority in the wire format', () => {
  const original = definition(10000n, 12000n, 1000n, { priority: 3, recurrenceExpression: '0' });
  expect(decodeReservationDefinition(encodeReservationDefinition(original))).toEqual(original);
  expect(decodeReservationDefinition(encodeReservationDefinition({}))).toEqual({ recurrenceExpression: '0' });
});

it('enforces reservation ownership and archives completed plans before reconfiguration', () => {
  let time = now;
  const { system, configuration } = planner(true, () => Number(time));
  configuration.set('yarn.acl.enable', 'true');
  configuration.set('yarn.acl.reservation-enable', 'true');
  const initial = definition(10000n, 12000n, 1000n);
  expect(() => system.getPlanQueuePath(undefined)).toThrow(/queue must be specified/);
  expect(() => system.getPlanQueuePath('root.missing')).toThrow();
  expect(() => system.getPlanQueuePath('root.default')).toThrow(/not a reservation plan/);
  expect(() => system.requireReservationAccessContext(undefined)).toThrow(/ID must be specified/);
  expect(() => system.requireReservationAccessContext({ clusterTimestamp: 99n, id: 1n })).toThrow(/not valid/);
  expect(() => system.requireReservationAccessContext(id(1))).toThrow(/does not exist/);
  system.submit('root.plan', id(1), initial, 'user03');
  expect(system.requireReservationAccessContext(id(1))).toEqual({ queuePath: 'root.plan', user: 'user03' });
  expect(() => system.update(id(2), initial, 'user03')).toThrow(/does not exist/);
  expect(() => system.delete(id(2), 'user03')).toThrow(/does not exist/);
  expect(() => system.update(id(1), initial, 'user06')).toThrow(/does not own/);
  expect(() => system.delete(id(1), 'user06')).toThrow(/does not own/);
  expect(system.list({ queue: 'root.plan' }, 'user06')).toEqual([]);
  system.update(id(1), definition(10000n, 13000n, 2000n), 'user03');
  expect(system.list({ queue: 'root.plan' }, 'user06', true)).toHaveLength(1);

  const withoutPlan = new YarnConfiguration(configuration);
  withoutPlan.set('yarn.scheduler.capacity.root.plan.reservable', 'false');
  const scheduler = new CapacitySchedulerQueues(withoutPlan);
  expect(() => system.reconfigured(withoutPlan, scheduler)).toThrow(/active reservations/);
  time = now + 100000n;
  system.synchronizePlanQueues();
  expect(system.getReservationAccessContext(id(1))).toBeUndefined();
  expect(system.list({ queue: 'root.plan' })).toEqual([]);
  expect(system.reconfigured(withoutPlan, scheduler)).toBeDefined();
});

it.each([true, false])('finds unaligned capacity gaps with early allocation set to %s', early => {
  const { system, configuration, scheduler } = planner(early);
  const occupiedStart = early ? 10000n : 12000n;
  system.submit('root.plan', id(1), definition(occupiedStart, occupiedStart + 1000n, 1000n), 'user03');
  system.submit('root.plan', id(2), definition(10000n, 13000n, 2000n), 'user06');
  const list = system.list({ queue: 'root.plan', includeResourceAllocations: true });
  const allocation = list.find(item => item.reservationId.id === 2n).allocationRequests[0];
  expect(allocation.startTime).toBe(now + (early ? 11000n : 10000n));
  expect(allocation.endTime - allocation.startTime).toBe(2000n);
  const replacement = system.reconfigured(configuration, scheduler);
  expect(replacement.list({ queue: 'root.plan', includeResourceAllocations: true })).toEqual(list);
  replacement.delete(id(1), 'user03');
  expect(replacement.list({ queue: 'root.plan' })).toHaveLength(1);
});

it('validates recurring reservations and filters their later occurrences', () => {
  const { system } = planner(true);
  const recurring = definition(20000n, 22000n, 1000n, { recurrenceExpression: '10000' });
  system.submit('root.plan', id(1), recurring, 'user03');
  expect(system.list({ queue: 'root.plan', startTime: now + 30000n, endTime: now + 32000n })).toHaveLength(1);
  for (const recurrenceExpression of ['invalid', '-1', '9223372036854775808', '1000', '7000']) {
    expect(() => system.submit('root.plan', id(2), { ...recurring, recurrenceExpression }, 'user06')).toThrow();
  }
  expect(() => system.submit('root.plan', id(2), definition(0n, 1000n, 0n), 'user06')).toThrow();
  expect(() => system.list({ queue: 'root.plan', startTime: now + 2n, endTime: now + 1n })).toThrow();
});

it('validates reservation definitions and resource requests before planning', () => {
  const { system } = planner(true);
  const valid = definition(10000n, 12000n, 1000n);
  const request = valid.reservationRequests.reservationResources[0];
  const withRequest = changes => ({ ...valid, reservationRequests: {
    ...valid.reservationRequests, reservationResources: [{ ...request, ...changes }],
  } });
  const withInterpreter = interpreter => ({ ...valid, reservationRequests: { ...valid.reservationRequests, interpreter } });
  const cases = [
    [undefined, /definition must be specified/], [{ ...valid, arrival: undefined }, /arrival and deadline/],
    [{ ...valid, deadline: now }, /future/], [{ ...valid, arrival: valid.deadline }, /earlier/],
    [{ ...valid, reservationRequests: undefined }, /at least one/],
    [{ ...valid, reservationRequests: { reservationResources: [] } }, /at least one/],
    [withInterpreter(99), /Unsupported/], [withRequest({ duration: 3000n }), /time difference/],
    [withRequest({ capability: undefined }), /capability must be specified/],
    [withRequest({ capability: { memory: -1n, virtualCores: 1 } }), /non-negative/],
    [withRequest({ capability: { memory: 1n, virtualCores: 0.5 } }), /non-negative/],
    [withRequest({ numContainers: 0 }), /positive container count/],
    [withRequest({ concurrency: 0 }), /concurrency/],
    [withRequest({ numContainers: 3, concurrency: 2 }), /exact multiple/],
    [withRequest({ duration: 0n }), /duration must be positive/],
    [withRequest({ capability: { memory: 9000n, virtualCores: 1 } }), /maximum allocation/],
  ];
  const withResources = resourceValueMap => withRequest({ capability: { ...request.capability, resourceValueMap } });
  cases.push(
    [withResources([{ name: '', value: 1n }]), /empty or duplicate/],
    [withResources([{ name: 'unknown', value: 1n }]), /unconfigured resource/],
    [withResources([{ name: 'memory-mb', value: -1n }]), /non-negative/],
    [withResources([{ name: 'memory-mb', value: 1n }]), /memory-mb must match/],
    [withResources([{ name: 'vcores', value: 2n }]), /vcores must match/],
    [withResources([{ name: 'vcores', value: 1n }, { name: 'vcores', value: 1n }]), /empty or duplicate/],
  );
  for (const [value, message] of cases) expect(() => system.submit('root.plan', id(1), value, 'user03')).toThrow(message);
  expect(system.list({ queue: 'root.plan' })).toEqual([]);
});
