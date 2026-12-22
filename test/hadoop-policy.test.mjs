import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopGroups } from '../src/common/security/groups.js';
import { createHadoopRpcProxyUserAuthorizer, HadoopRpcHostList } from '../src/common/ipc/rpc-proxy-user.js';
import { createHadoopRpcConnectionAuthorizer } from '../src/common/ipc/rpc-service-authorization.js';
import { HdfsRackResolver } from '../src/hdfs/server/rack-resolver.js';

const config = values => {
  const conf = new HdfsConfiguration();
  for (const [key, value] of Object.entries(values)) conf.set(key, value);
  return conf;
};

it('matches configured host names, addresses and subnet ranges', async () => {
  const hosts = new HadoopRpcHostList();
  expect(await hosts.includes('*', '127.0.0.1')).toBe(true);
  expect(await hosts.includes('*', 'not-an-address')).toBe(false);
  expect(await hosts.includes('', '127.0.0.1')).toBe(false);
  expect(await hosts.includes('127.0.0.0/8, ::1/128', '127.4.3.2')).toBe(true);
  expect(await hosts.includes('127.0.0.0/8, ::1/128', '::1%lo')).toBe(true);
  expect(await hosts.includes('127.0.0.1', '127.0.0.2')).toBe(false);
  expect(await hosts.includes('localhost', '127.0.0.1')).toBe(true);
  for (const value of ['127.0.0.0/33', '::1/129', 'bad/8', '127.0.0.0/-1']) {
    await expect(hosts.includes(value, '127.0.0.1')).rejects.toThrow(RangeError);
  }
});

it('applies proxy-user host, user and group rules', async () => {
  const groups = new HadoopGroups(config({}), user => user === 'user03' ? ['staff'] : ['other']);
  const conf = config({ 'hadoop.proxyuser.gateway.hosts': '127.0.0.0/8', 'hadoop.proxyuser.gateway.groups': 'staff' });
  const authorize = createHadoopRpcProxyUserAuthorizer(conf, groups);
  expect(await authorize('gateway/host@REALM', 'user03@REALM', '127.0.0.1')).toBe(true);
  expect(await authorize('gateway', 'user06', '127.0.0.1')).toBe(false);
  expect(await authorize('gateway', 'user03', '10.0.0.1')).toBe(false);
  expect(await authorize('gateway', 'user03', undefined)).toBe(false);
  expect(await authorize('', 'user03', '127.0.0.1')).toBe(false);
  expect(await authorize('other', 'user03', '127.0.0.1')).toBe(false);
  conf.set('hadoop.proxyuser.gateway.users', '~gateway,user03');
  expect(await authorize('gateway', 'gateway', '127.0.0.1')).toBe(true);
  conf.set('hadoop.proxyuser.gateway.users', '*');
  expect(await authorize('gateway', 'user06', '127.0.0.1')).toBe(true);
});

it('applies service ACLs, blocked users and blocked hosts', async () => {
  const protocol = 'org.apache.hadoop.hdfs.protocol.ClientProtocol';
  const conf = config({ 'hadoop.security.authorization': 'true', 'security.client.protocol.acl': 'user03,~gateway staff',
    'security.client.protocol.acl.blocked': 'blocked', 'security.client.protocol.hosts': '127.0.0.0/8',
    'security.client.protocol.hosts.blocked': '127.0.0.2' });
  const groups = new HadoopGroups(conf, user => user === 'user06' ? ['staff'] : []);
  const authorize = createHadoopRpcConnectionAuthorizer(conf, user => user.split('@')[0], groups);
  expect(await authorize(protocol, 'user03@REALM', undefined, '127.0.0.1')).toBe(true);
  expect(await authorize(protocol, 'user06', undefined, '127.0.0.1')).toBe(true);
  expect(await authorize(protocol, 'guest', 'gateway', '127.0.0.1')).toBe(true);
  expect(await authorize(protocol, 'blocked', 'gateway', '127.0.0.1')).toBe(false);
  expect(await authorize(protocol, 'user03', undefined, '127.0.0.2')).toBe(false);
  expect(await authorize(protocol, 'user03', undefined, '10.0.0.1')).toBe(false);
  expect(await authorize('unknown', 'user03', undefined, '127.0.0.1')).toBe(false);
  expect(await authorize(protocol, undefined, undefined, '127.0.0.1')).toBe(false);
  expect(createHadoopRpcConnectionAuthorizer(config({}), user => user)).toBeUndefined();
});

it('caches group lookups and refreshes them after changes', async () => {
  const conf = config({ 'hadoop.user.group.static.mapping.overrides': 'static=alpha,beta;empty=',
    'hadoop.security.groups.cache.secs': '60', 'hadoop.security.groups.negative-cache.secs': '10' });
  let calls = 0, refreshes = 0;
  const resolver = Object.assign(async user => { calls++; return user === 'user03' ? ['staff', 'staff', ' ops '] : []; },
    { refresh: async () => { refreshes++; } });
  const groups = new HadoopGroups(conf, resolver);
  expect(await groups.getGroups('static')).toEqual(['alpha', 'beta']);
  expect(await groups.getGroups('empty')).toEqual([]);
  const both = await Promise.all([groups.getGroups('user03'), groups.getGroups('user03')]);
  expect(both).toEqual([['staff', 'ops'], ['staff', 'ops']]);
  await groups.getGroups('user03'); await groups.getGroups('missing'); await groups.getGroups('missing');
  expect(calls).toBe(2);
  await groups.refresh();
  expect(refreshes).toBe(1);
  await groups.getGroups('user03');
  expect(calls).toBe(3);
  await expect(groups.getGroups('')).rejects.toThrow();
  expect(await new HadoopGroups(config({})).getGroups(userInfo().username)).toBeTruthy();
  expect(() => new HadoopGroups(config({ 'hadoop.user.group.static.mapping.overrides': 'invalid' }))).toThrow();
});

it('resolves racks from tables and scripts with configured overrides', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-racks-'));
  const table = join(root, 'table'), script = join(root, 'mapping');
  const nodes = ['10.0.0.1', '10.0.0.2', '10.0.0.3'].map((ip, i) => ({ ipAddress: ip,
    hostName: 'node' + i, datanodeUuid: 'id' + i, xferPort: 1, infoPort: 2, ipcPort: 3 }));
  try {
    await writeFile(table, '# rack table\n10.0.0.1 /rack-a\nnode1 /rack-b\ninvalid row extra\n');
    const fromTable = new HdfsRackResolver(config({ 'net.topology.node.switch.mapping.impl': 'org.apache.hadoop.net.TableMapping',
      'net.topology.table.file.name': table, 'net.topology.configured.node.mapping': 'node2=/override' }));
    expect([...await fromTable.resolve(nodes)]).toEqual([['id0', '/rack-a'], ['id1', '/rack-b'], ['id2', '/override']]);
    await writeFile(script, '#!/bin/sh\nfor value in "$@"; do printf "/rack-%s " "$value"; done\n', { mode: 0o700 });
    const fromScript = new HdfsRackResolver(config({ 'net.topology.script.file.name': script, 'net.topology.script.number.args': '2' }));
    expect((await fromScript.resolve(nodes)).get('id2')).toBe('/rack-10.0.0.3');
    expect((await fromScript.resolve(nodes)).get('id0')).toBe('/rack-10.0.0.1');
    const warning = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      const broken = new HdfsRackResolver(config({ 'net.topology.script.file.name': join(root, 'missing') }));
      expect((await broken.resolve(nodes)).get('id0')).toBe('/default-rack');
      expect(warning).toHaveBeenCalled();
    } finally { warning.mockRestore(); }
    expect(() => new HdfsRackResolver(config({ 'net.topology.configured.node.mapping': 'broken' }))).toThrow();
    expect(() => new HdfsRackResolver(config({ 'net.topology.node.switch.mapping.impl': 'unknown' }))).toThrow();
  } finally { await rm(root, { recursive: true, force: true }); }
});
