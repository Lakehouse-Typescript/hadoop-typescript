import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { CapacitySchedulerQueues } from '../src/yarn/server/capacity-scheduler-queues.js';
import { CapacitySchedulerJsonMappingRules } from '../src/yarn/server/capacity-scheduler-json-mapping-rules.js';
import { CapacitySchedulerQueueMappings } from '../src/yarn/server/capacity-scheduler-queue-mappings.js';

function configuration() {
  const config = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'yarn.scheduler.capacity.root.queues': 'default,team,legacy',
    'yarn.scheduler.capacity.root.default.capacity': '1w',
    'yarn.scheduler.capacity.root.team.capacity': '3w',
    'yarn.scheduler.capacity.root.legacy.capacity': '1w',
    'yarn.scheduler.capacity.root.team.auto-queue-creation-v2.enabled': 'true',
    'yarn.scheduler.capacity.root.team.auto-queue-creation-v2.maximum-queue-depth': '3',
    'yarn.scheduler.capacity.root.team.auto-queue-creation-v2.template.capacity': '1w',
    'yarn.scheduler.capacity.root.legacy.auto-create-child-queue.enabled': 'true',
    'yarn.scheduler.capacity.root.legacy.leaf-queue-template.capacity': '25',
    'yarn.scheduler.capacity.auto-queue-creation-v2.queue-expiration-time': '1',
  })) config.set(key, value);
  return config;
}

it('places applications with JSON rules and manages flexible queues', async () => {
  const root = await mkdtemp(join(tmpdir(), 'queue-rules-'));
  const config = configuration();
  const queues = new CapacitySchedulerQueues(config);
  const context = { submittedQueue: 'default', user: 'user03', applicationName: 'report',
    groups: ['primary', 'engineering'], rawGroups: ['primary', 'engineering'] };
  const resolve = (rules, changes = {}) => new CapacitySchedulerJsonMappingRules(JSON.stringify({ rules }), '', queues)
    .resolve({ ...context, ...changes }, 1000);
  const rule = (policy, extra = {}) => ({ type: 'user', matches: '*', policy, ...extra });
  try {
    expect(queues.createAutoCreatedQueuePath('root.team.engineering', true, 1000, true).isParent).toBe(true);
    expect(queues.createAutoCreatedQueuePath('root.team.batch', true, 1000).autoCreated).toBe(true);
    expect(resolve([rule('primaryGroupUser', { parentQueue: 'root.team' })]).path).toBe('root.team.primary.user03');
    expect(resolve([rule('secondaryGroupUser', { parentQueue: 'root.team' })]).path).toBe('root.team.engineering.user03');
    expect(resolve([rule('secondaryGroup', { parentQueue: 'root.team' })], { groups: ['primary', 'batch'] }).path).toBe('root.team.batch');
    expect(resolve([rule('applicationName', { parentQueue: 'root.team' })]).path).toBe('root.team.report');
    expect(resolve([rule('custom', { customPlacement: 'root.team.%user' })]).path).toBe('root.team.user03');
    expect(resolve([rule('setDefaultQueue', { value: 'root.team.batch' }), rule('defaultQueue')]).path).toBe('root.team.batch');
    expect(resolve([rule('specified')], { submittedQueue: 'root.default' }).path).toBe('root.default');
    expect(resolve([{ type: 'group', matches: 'engineering', policy: 'user', parentQueue: 'root.team' }]).path).toBe('root.team.user03');
    expect(resolve([{ type: 'application', matches: 'report', policy: 'primaryGroup', parentQueue: 'root.team' }],
      { groups: ['analytics'] }).path).toBe('root.team.analytics');
    expect(resolve([rule('custom', { customPlacement: 'root.missing', create: false, fallbackResult: 'placeDefault' })]).path).toBe('root.default');
    expect(() => resolve([rule('reject')])).toThrow();
    expect(() => resolve([rule('custom', { customPlacement: 'root.missing', create: false, fallbackResult: 'reject' })])).toThrow();
    expect(resolve([rule('custom', { customPlacement: 'root.missing', create: false })])).toBeUndefined();
    const rulesFile = join(root, 'rules.json');
    await writeFile(rulesFile, JSON.stringify({ rules: [rule('custom', { customPlacement: 'root.team.%user' })] }));
    config.set('yarn.scheduler.capacity.mapping-rule-format', 'json');
    config.set('yarn.scheduler.capacity.mapping-rule-json-file', rulesFile);
    const mappings = new CapacitySchedulerQueueMappings(config, queues, { getGroups: async () => context.groups });
    expect((await mappings.resolve(undefined, 'user03', 'report', 1000)).path).toBe('root.team.user03');
    expect((await mappings.resolve('root.default', 'user03', 'report')).path).toBe('root.default');
    queues.registerApplication('root.team.user03', 'app1', 1000n);
    queues.removeExpiredDynamicQueues(3000);
    expect(queues.getConfiguredQueue('root.team.user03')).toBeDefined();
    queues.unregisterApplication('app1');
    queues.removeExpiredDynamicQueues(3000);
    expect(queues.getConfiguredQueue('root.team.user03')).toBeUndefined();
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('applies legacy mappings and recalculates active leaf capacities', async () => {
  const config = configuration();
  config.set('yarn.scheduler.capacity.queue-mappings', 'u:%user:root.legacy.%user,g:engineering:root.team.batch');
  config.set('yarn.scheduler.queue-placement-rules.app-name', 'report:root.default');
  config.set('yarn.scheduler.capacity.queue-mappings-override.enable', 'true');
  const queues = new CapacitySchedulerQueues(config);
  const mappings = new CapacitySchedulerQueueMappings(config, queues, { getGroups: async () => ['engineering'] });
  const user03 = await mappings.resolve('root.default', 'user03', 'report', 1000);
  const user06 = await mappings.resolve('default', 'user06', 'report', 1001);
  expect(user03.path).toBe('root.legacy.user03');
  expect(user06.path).toBe('root.legacy.user06');
  queues.registerApplication(user03.path, 'a', 1000n);
  queues.registerApplication(user06.path, 'b', 1001n);
  expect(user03.capacity).toBe(25);
  expect(user06.capacity).toBe(25);
  const restored = queues.reconfigured(config, [{ queuePath: user03.path, applicationKey: 'a', submitTime: 1000n }]);
  expect(restored.getConfiguredQueue(user03.path).capacity).toBe(25);
  queues.unregisterApplication('a'); queues.unregisterApplication('b');
  expect(user03.capacity).toBe(0);
});

it('reports invalid mapping configuration and handles unavailable groups', async () => {
  const config = configuration(), queues = new CapacitySchedulerQueues(config);
  for (const json of ['{', '{}', '{"rules":[null]}',
    '{"rules":[{"type":"group","matches":"*","policy":"user"}]}',
    '{"rules":[{"type":"user","matches":"*","policy":"custom"}]}',
    '{"rules":[{"type":"user","matches":"*","policy":"setDefaultQueue"}]}']) {
    expect(() => new CapacitySchedulerJsonMappingRules(json, '', queues)).toThrow();
  }
  config.set('yarn.scheduler.capacity.queue-mappings', 'g:engineering:root.default');
  const mappings = new CapacitySchedulerQueueMappings(config, queues, { getGroups: async () => { throw new Error('unavailable'); } });
  expect((await mappings.resolve('default', 'user03', 'report')).path).toBe('root.default');
});

it('creates nested flexible queues with parent and leaf templates and enforces limits', () => {
  const config = configuration();
  for (const [key, value] of Object.entries({
    'yarn.scheduler.capacity.root.team.auto-queue-creation-v2.max-queues': '2',
    'yarn.scheduler.capacity.root.team.auto-queue-creation-v2.parent-template.capacity': '2w',
    'yarn.scheduler.capacity.root.team.auto-queue-creation-v2.leaf-template.capacity': '3w',
    'yarn.scheduler.capacity.root.team.*.*.auto-queue-creation-v2.leaf-template.capacity': '4w',
  })) config.set(key, value);
  const queues = new CapacitySchedulerQueues(config);
  expect(queues.createAutoCreatedQueuePath('root.team.org.service.user', true, 1000).configuredCapacity).toBe(4);
  expect(queues.getConfiguredQueue('root.team.org').configuredCapacity).toBe(2);
  expect(queues.getConfiguredQueue('root.team.org.service').isParent).toBe(true);
  expect(queues.createAutoCreatedQueuePath('root.team.other', true, 1000).configuredCapacity).toBe(3);
  expect(queues.createAutoCreatedQueuePath('root.team.overflow', true, 1000)).toBeUndefined();
  expect(queues.createAutoCreatedQueuePath('root.team.org.service.user.extra', true, 1000)).toBeUndefined();
  expect(queues.createAutoCreatedQueuePath('root.default.child', true, 1000)).toBeUndefined();
  expect(queues.createAutoCreatedQueuePath('root.team.missing', false, 1000)).toBeUndefined();
  const restored = queues.reconfigured(config, [{ queuePath: 'root.team.org.service.user', applicationKey: 'app', submitTime: 1000n }]);
  expect(restored.getConfiguredQueue('root.team.org.service.user').configuredCapacity).toBe(4);
  restored.removeExpiredDynamicQueues(3000);
  expect(restored.getConfiguredQueue('root.team.org.service.user')).toBeDefined();
  restored.unregisterApplication('app');
  restored.removeExpiredDynamicQueues(5000);
  expect(restored.getConfiguredQueue('root.team.org')).toBeUndefined();
});
