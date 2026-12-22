import { describe, expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { CapacitySchedulerQueues, getTemplateQueuePaths } from '../src/yarn/server/capacity-scheduler-queues.js';

function config(overrides = {}) {
  const result = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'yarn.scheduler.capacity.root.queues': 'a,b',
    'yarn.scheduler.capacity.root.a.capacity': '60',
    'yarn.scheduler.capacity.root.b.capacity': '40',
    ...overrides,
  })) result.set(key, value);
  return result;
}
const key = name => `yarn.scheduler.capacity.${name}`;

describe('capacity scheduler configuration', () => {
  it.each([
    [{ [key('root.queues')]: 'a,a' }, /Duplicate/],
    [{ [key('root.queues')]: 'a,bad name' }, /Invalid.*queue name/],
    [{ [key('root.a.capacity')]: '0w' }, /weight.*positive/],
    [{ [key('root.a.capacity')]: '101' }, /percentage/],
    [{ [key('root.a.capacity')]: '-1' }, /percentage/],
    [{ [key('root.a.capacity')]: 'bad' }, /percentage/],
    [{ [key('root.a.maximum-capacity')]: '50' }, /lower/],
    [{ [key('root.a.maximum-capacity')]: '-2' }, /between/],
    [{ [key('root.a.state')]: 'PAUSED' }, /state/],
    [{ [key('root.a.capacity')]: '50' }, /sum to 100/],
    [{ [key('root.a.capacity')]: '3w' }, /same capacity mode/],
    [{ [key('root.a.auto-queue-creation-v2.enabled')]: 'true',
      [key('root.a.queues')]: 'child', [key('root.a.child.capacity')]: '100' }, /requires weight/],
    [{ [key('root.a.minimum-user-limit-percent')]: '101' }, /user-limit-percent/],
    [{ [key('root.a.user-limit-factor')]: '-2' }, /user-limit-factor/],
    [{ [key('root.a.accessible-node-labels')]: 'gpu,,cpu' }, /empty node label/],
    [{ [key('root.a.accessible-node-labels')]: '*,gpu' }, /combine/],
    [{ [key('root.a.accessible-node-labels')]: 'gpu' }, /node-label capacities/],
    [{ [key('root.a.reservable')]: 'true', [key('root.a.queues')]: 'child' }, /cannot have/],
    [{ [key('root.a.auto-create-child-queue.enabled')]: 'true', [key('root.a.queues')]: 'child' }, /cannot have/],
    [{ [key('root.a.auto-create-child-queue.enabled')]: 'true' }, /template requires/],
    [{ [key('root.a.auto-queue-creation-v2.enabled')]: 'true',
      [key('root.a.auto-queue-creation-v2.max-queues')]: '-1' }, /non-negative integer/],
    [{ [key('root.a.auto-queue-creation-v2.maximum-queue-depth')]: '-1' }, /non-negative integer/],
  ])('rejects invalid settings %j', (settings, message) => {
    expect(() => new CapacitySchedulerQueues(config(settings))).toThrow(message);
  });

  it('resolves unique and stopped queues and inherits label restrictions', () => {
    const queues = new CapacitySchedulerQueues(config({
      [key('root.a.queues')]: 'shared', [key('root.a.shared.capacity')]: '100',
      [key('root.b.queues')]: 'shared', [key('root.b.shared.capacity')]: '100',
      [key('root.a.state')]: 'STOPPED',
      [key('root.a.accessible-node-labels')]: 'gpu',
      [key('root.a.accessible-node-labels.gpu.capacity')]: '100',
      [key('root.a.shared.accessible-node-labels.gpu.capacity')]: '100',
    }));
    expect(() => queues.resolve('shared')).toThrow(/ambiguous/);
    expect(() => queues.resolve('missing')).toThrow(/Unknown/);
    expect(() => queues.resolve('root.b')).toThrow(/parent queue/);
    expect(() => queues.resolve('root.a.shared')).toThrow(/stopped/);
    expect(queues.resolve('root.b.shared').path).toBe('root.b.shared');
    expect(queues.isNodeLabelAccessible('root.a.shared', 'gpu')).toBe(true);
    expect(queues.isNodeLabelAccessible('root.a.shared', 'cpu')).toBe(false);
    expect(() => new CapacitySchedulerQueues(config({
      [key('root.a.accessible-node-labels')]: 'gpu',
      [key('root.a.accessible-node-labels.gpu.capacity')]: '100',
      [key('root.a.queues')]: 'child', [key('root.a.child.capacity')]: '100',
      [key('root.a.child.accessible-node-labels')]: 'cpu',
    }))).toThrow(/outside its parent/);
  });

  it('normalizes unlimited capacities and validates lifetime and priority settings', () => {
    const queues = new CapacitySchedulerQueues(config({
      [key('root.a.maximum-capacity')]: '-1',
      [key('root.a.minimum-user-limit-percent')]: '-1',
      [key('root.a.user-limit-factor')]: '-1',
      [key('root.a.maximum-application-lifetime')]: '100',
      [key('root.a.default-application-lifetime')]: '101',
      'yarn.acl.enable': 'true', 'yarn.cluster.max-application-priority': '10',
      [key('root.a.acl_application_max_priority')]: '[user=user03 max_priority=5] [group=ops max_priority=3 default_priority=2]',
    }));
    expect(queues.resolve('root.a')).toMatchObject({ maximumCapacity: 100, minimumUserLimitPercent: -1, userLimitFactor: -1 });
    expect(() => queues.getApplicationLifetimeLimits('root.a')).toThrow(/lifetime/);
    expect(queues.resolveApplicationPriority('root.a', undefined, 'user06', ['ops'])).toBe(2);
    expect(queues.resolveApplicationPriority('root.a', 6, 'user03', [])).toBeUndefined();
    expect(queues.resolveApplicationPriority('root.a', 3, 'user03', [])).toBe(3);
    expect(() => new CapacitySchedulerQueues(config({ 'yarn.cluster.max-application-priority': '-1' }))).toThrow(/priority/);
    for (const acl of ['bad', '[user=user03 bad=1 max_priority=1]', '[user=user03 max_priority=x]',
      '[user=user03 user=user06 max_priority=1]', '[user=user03 max_priority=99999999999]']) {
      const invalid = new CapacitySchedulerQueues(config({ 'yarn.acl.enable': 'true',
        [key('root.a.acl_application_max_priority')]: acl }));
      expect(() => invalid.resolveApplicationPriority('root.a', 1, 'user03', [])).toThrow(/priority ACL/);
    }
  });

  it('updates reservation queues and drains expired applications', () => {
    const queues = new CapacitySchedulerQueues(config({ [key('root.a.reservable')]: 'true',
      'yarn.acl.enable': 'true', 'yarn.acl.reservation-enable': 'true',
      [key('root.a.acl_list_reservations')]: 'user03',
    }));
    const first = { clusterTimestamp: 123n, id: 1n }, second = { clusterTimestamp: 123n, id: 2n };
    const entitlement = (reservationId, capacity) => ({ reservationId, capacity, maximumCapacity: 1 });
    const update = (values, drain = () => {}) => queues.setReservationQueueEntitlements('root.a', values, drain);
    expect(queues.getReservableQueues().map(q => q.path)).toEqual(['root.a']);
    expect(queues.isReservationAccessAllowed('root.a', 'list', 'user03', [])).toBe(true);
    expect(queues.isReservationAccessAllowed('root.a', 'list', 'user06', [])).toBe(false);
    expect(queues.isReservationAccessAllowed('root.b', 'list', 'user03', [])).toBe(false);
    expect(() => update([entitlement(first, 0.2), entitlement(first, 0.3)])).toThrow(/Duplicate/);
    expect(() => update([entitlement(first, 0.7), entitlement(second, 0.5)])).toThrow(/exceed/);
    expect(() => update([entitlement(first, -1)])).toThrow(/entitlements/);
    expect(() => queues.setReservationQueueEntitlements('root.b', [], () => {})).toThrow(/not a reservation plan/);
    update([entitlement(first, 0.3), entitlement(second, 0.2)]);
    const firstQueue = queues.resolveSubmissionQueue('root.a', first);
    expect(queues.resolveSubmissionQueue('root.a').capacity).toBeCloseTo(50);
    queues.registerApplication(firstQueue.path, 'app', 1000n);
    expect(queues.removeReservationQueue('root.a', first)).toBe(false);
    expect(() => update([entitlement(second, 0.4)])).toThrow(/Applications remain/);
    const drained = [];
    update([entitlement(second, 0.4)], (from, to, apps) => {
      drained.push({ from, to, apps });
      for (const app of apps) queues.unregisterApplication(app);
    });
    expect(drained).toEqual([{ from: firstQueue.path, to: 'root.a.a-default', apps: ['app'] }]);
    expect(queues.getReservationQueues('root.a')).toHaveLength(1);
    expect(() => queues.resolveSubmissionQueue('root.a', first)).toThrow(/not active/);
    expect(queues.resolveSubmissionQueue('root.a').capacity).toBeCloseTo(60);
  });

  it('applies flexible queue template overrides and removal settings', () => {
    const settings = config({ [key('root.a.capacity')]: '3w', [key('root.b.capacity')]: '2w',
      [key('root.a.auto-queue-creation-v2.enabled')]: 'true',
      [key('root.a.auto-queue-creation-v2.maximum-queue-depth')]: '3',
      [key('root.a.auto-queue-creation-v2.template.capacity')]: '1w',
      [key('root.a.auto-queue-creation-v2.leaf-template.capacity')]: '2w',
      [key('root.a.auto-queue-creation-v2.leaf-template.minimum-user-limit-percent')]: '25',
      [key('root.a.auto-queue-creation-v2.leaf-template.user-limit-factor')]: '-1',
      [key('root.a.auto-queue-creation-v2.leaf-template.auto-queue-creation-v2.queue-auto-removal.enable')]: 'FALSE',
      [key('root.a.child.capacity')]: '4w',
      [key('auto-queue-creation-v2.queue-expiration-time')]: '1',
    });
    const queues = new CapacitySchedulerQueues(settings);
    expect(getTemplateQueuePaths('root.a.team', 2)).toEqual(['root.a.team', 'root.a.*', 'root.*.*']);
    const child = queues.createAutoCreatedQueuePath('root.a.child', true, 1000);
    expect(child).toMatchObject({ configuredCapacity: 4, minimumUserLimitPercent: 25, userLimitFactor: -1 });
    expect(queues.getQueueCreationMethod(child)).toBe('dynamicFlexible');
    expect(queues.getQueuePropertyKey(child, 'minimum-user-limit-percent'))
      .toBe(key('root.a.auto-queue-creation-v2.leaf-template.minimum-user-limit-percent'));
    queues.removeExpiredDynamicQueues(5000);
    expect(queues.getConfiguredQueue('root.a.child')).toBe(child);
    const invalid = config({ [key('root.a.capacity')]: '3w', [key('root.b.capacity')]: '2w',
      [key('root.a.auto-queue-creation-v2.enabled')]: 'true',
      [key('root.a.auto-queue-creation-v2.template.auto-queue-creation-v2.queue-auto-removal.enable')]: 'maybe',
    });
    expect(() => new CapacitySchedulerQueues(invalid).createAutoCreatedQueuePath('root.a.child', true)).toThrow(/true or false/);
  });
});
