import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setImmediate as tick } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnNodesList } from '../src/yarn/server/nodes-list.js';
import { createYarnNodeAttributesProvider, distributedNodeAttributePrefix, normalizeYarnDistributedNodeAttributes,
  YarnNodeAttributesReporter } from '../src/yarn/server/node-attributes-provider.js';

it('reads include and decommission files and resolves node addresses', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-nodes-'));
  const conf = new YarnConfiguration();
  try {
    const include = join(root, 'include'), exclude = join(root, 'exclude.xml');
    await writeFile(include, '# cluster\nlocalhost 127.0.0.1\nnode-a # comment\n');
    await writeFile(exclude, '<hosts><host><name>node-a, node-b</name><timeout>25</timeout></host><host><name>node-c</name></host></hosts>');
    conf.set('yarn.resourcemanager.nodes.include-path', include);
    conf.set('yarn.resourcemanager.nodes.exclude-path', exclude);
    conf.set('yarn.resourcemanager.node-ip-cache.expiry-interval-secs', '10');
    const nodes = new YarnNodesList(conf);
    expect(nodes.isValid('localhost', '127.0.0.1')).toBe(true);
    expect(nodes.isValid('node-a', '127.0.0.1')).toBe(false);
    expect(nodes.isValid('other', '192.0.2.1')).toBe(false);
    expect(nodes.timeoutFor('node-b', 10)).toBe(25);
    expect(nodes.timeoutFor('node-c', 10)).toBe(10);
    expect(await nodes.resolve('localhost')).toBeDefined();
    expect(await nodes.resolve('localhost')).toBe(await nodes.resolve('localhost'));
    expect(await nodes.resolve('127.0.0.1')).toBe('127.0.0.1');
    await writeFile(exclude, '<hosts><host><name>node-a</name><timeout>bad</timeout></host></hosts>');
    expect(() => new YarnNodesList(conf)).toThrow();
    const plain = join(root, 'exclude.txt'); await writeFile(plain, 'node-d\n');
    conf.set('yarn.resourcemanager.nodes.exclude-path', plain);
    expect(new YarnNodesList(conf).isValid('node-d', '192.0.2.1')).toBe(false);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('refreshes, acknowledges and resynchronizes distributed node attributes', async () => {
  const conf = new YarnConfiguration();
  const key = 'yarn.nodemanager.node-attributes.provider';
  conf.set(key, 'config');
  conf.set(key + '.configured-node-attributes', 'gpu,STRING,a100:zone,STRING,west');
  conf.set(key + '.fetch-interval-ms', '0');
  conf.set('yarn.nodemanager.node-attributes.resync-interval-ms', '100');
  const configured = createYarnNodeAttributesProvider(conf);
  expect(await configured.getNodeAttributes()).toHaveLength(2);
  expect(() => normalizeYarnDistributedNodeAttributes([{ prefix: 'other', name: 'x', value: 'y' }])).toThrow();
  const attr = (name, value) => ({ prefix: distributedNodeAttributePrefix, name, value });
  expect(() => normalizeYarnDistributedNodeAttributes([attr('same', 'a'), attr('same', 'b')])).toThrow();
  let now = 0, current = [attr('zone', 'west')], failure;
  const reporter = new YarnNodeAttributesReporter(conf, { getNodeAttributes: () => {
    if (failure) throw failure; return current;
  } }, () => now);
  try {
    const initial = await reporter.forRegistration();
    expect(initial).toEqual(current);
    expect(reporter.forHeartbeat(now)).toEqual(initial);
    reporter.markSent(initial, now, true); reporter.acknowledgeHeartbeat();
    expect(reporter.forHeartbeat(now)).toBeUndefined(); reporter.acknowledgeHeartbeat();
    now = 101;
    expect(reporter.forHeartbeat(now)).toEqual(initial); reporter.acknowledgeHeartbeat();
    current = [attr('gpu', 'a100')]; await tick();
    await reporter.forRegistration();
    expect(reporter.forHeartbeat(now)).toEqual(current); reporter.acknowledgeHeartbeat();
    reporter.markSent(current, now, false, 'rejected');
    expect(reporter.error.message).toBe('rejected');
    failure = new Error('unavailable'); await reporter.forRegistration();
    expect(reporter.error).toBe(failure);
  } finally { reporter.close(); }
  conf.set(key, 'unsupported'); expect(() => createYarnNodeAttributesProvider(conf)).toThrow();
  conf.set(key, 'script'); expect(() => createYarnNodeAttributesProvider(conf)).toThrow();
});

it('reads attributes from a configured script', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-attributes-'));
  const conf = new YarnConfiguration(), key = 'yarn.nodemanager.node-attributes.provider';
  try {
    const script = join(root, 'attributes.mjs');
    await writeFile(script, "process.stdout.write('ignored\\nNODE_ATTRIBUTE:gpu,STRING,a100\\nNODE_ATTRIBUTE:zone,STRING,west\\n')");
    conf.set(key, 'script'); conf.set(key + '.script.path', process.execPath); conf.set(key + '.script.opts', script);
    const attributes = await createYarnNodeAttributesProvider(conf).getNodeAttributes();
    expect(attributes.map(a => [a.name, a.value])).toEqual([['gpu', 'a100'], ['zone', 'west']]);
  } finally { await rm(root, { recursive: true, force: true }); }
});
