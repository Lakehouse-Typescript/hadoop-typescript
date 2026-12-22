import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';

const hosts = ['127.0.0.1', '127.0.0.2', '127.0.0.3', '127.0.0.4'];

it.each([
  ['BlockPlacementPolicyDefault', 'default'],
  ['BlockPlacementPolicyRackFaultTolerant', 'racks'],
  ['AvailableSpaceBlockPlacementPolicy', 'default'],
  ['AvailableSpaceRackFaultTolerantBlockPlacementPolicy', 'racks'],
  ['BlockPlacementPolicyWithUpgradeDomain', 'domains'],
  ['BlockPlacementPolicyWithNodeGroup', 'groups'],
])('places replicas with %s', async (policy, expected) => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-placement-'));
  const hostFile = join(root, 'hosts.json');
  const config = new HdfsConfiguration();
  const locations = expected === 'groups' ? ['/rack1/group1', '/rack1/group2', '/rack2/group1', '/rack3/group1']
    : ['/rack1', '/rack1', '/rack2', '/rack3'];
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '3',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.block.replicator.classname': policy, 'net.topology.configured.node.mapping': hosts.map((h, i) => h + '=' + locations[i]).join(','),
    ...(expected === 'groups' ? { 'dfs.net.topology.impl': 'NetworkTopologyWithNodeGroup' } : {}),
    ...(expected === 'domains' ? { 'dfs.namenode.hosts.provider.classname': 'CombinedHostFileManager', 'dfs.hosts': hostFile } : {}),
  })) config.set(key, value);
  if (expected === 'domains') await writeFile(hostFile, JSON.stringify(hosts.map((hostName, i) => ({ hostName, upgradeDomain: 'ud' + (i === 1 ? 0 : i) }))));
  const server = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-placement',
    host: '127.0.0.1', port: 0, configuration: config });
  const nodes = []; let client;
  try {
    await server.listen();
    const port = server.getAddress().port;
    for (const host of hosts) {
      const node = new HdfsDataNodeServer({ dataDirectory: join(root, host), blockPoolId: 'BP-placement',
        host, configuration: config, nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
      nodes.push(node); await node.listen();
    }
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration: config });
    let reports = [];
    for (let i = 0; i < 100 && reports.length < hosts.length; i++) {
      reports = await client.getDatanodeStorageReport();
      if (reports.length < hosts.length) await sleep(50);
    }
    expect(reports).toHaveLength(4);
    const out = await client.createOutputStream('/file', { replication: 3, blockSize: 1024 });
    try { await out.write('rack placement'); } finally { await out.close(); }
    const block = (await client.getBlockLocations('/file', 0n, 100n)).blocks[0];
    expect(block.locations).toHaveLength(3);
    const selected = block.locations.map(info => hosts.indexOf(info.ipAddress));
    expect(selected.every(i => i >= 0)).toBe(true);
    const racks = new Set(selected.map(i => locations[i].split('/')[1]));
    expect(racks.size).toBeGreaterThanOrEqual(expected === 'racks' ? 3 : 2);
    if (expected === 'groups') expect(new Set(selected.map(i => locations[i])).size).toBe(3);
    if (expected === 'domains') expect(new Set(block.locations.map(n => n.upgradeDomain)).size).toBe(3);
    expect((await client.readRange('/file')).toString()).toBe('rack placement');
  } finally {
    client?.close(); await Promise.allSettled(nodes.map(node => node.close())); await server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);

it.each([
  [undefined, /Could not read HDFS DataNode host configuration/],
  ['{', /not valid JSON/], ['{}', /must be a JSON array/], ['[null]', /must be an object/],
  ['[{}]', /missing hostName/], ['[{"hostName":"localhost","port":70000}]', /invalid port/],
  ['[{"hostName":"localhost","upgradeDomain":2}]', /invalid upgradeDomain/],
])('validates combined host configuration %s', async (contents, message) => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-hosts-'));
  const config = new HdfsConfiguration();
  const hostsFile = join(root, 'hosts');
  config.set('dfs.namenode.hosts.provider.classname', 'CombinedHostFileManager');
  config.set('dfs.hosts', hostsFile);
  const server = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-hosts',
    host: '127.0.0.1', port: 0, configuration: config });
  try {
    if (contents !== undefined) await writeFile(hostsFile, contents);
    await expect(server.listen()).rejects.toThrow(message);
  } finally { await server.close(); await rm(root, { recursive: true, force: true }); }
});
