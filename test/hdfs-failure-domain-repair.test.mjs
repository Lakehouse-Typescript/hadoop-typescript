import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';

it.each(['node-group', 'upgrade-domain'])('repairs replicas when a new %s becomes available', async policy => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-domain-repair-'));
  const hosts = ['127.0.0.1', '127.0.0.2', '127.0.0.3'];
  const config = new HdfsConfiguration();
  const hostsFile = join(root, 'hosts.json');
  const groups = ['/rack1/group1', '/rack1/group1', '/rack1/group2'];
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '2',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.namenode.redundancy.interval.seconds': '1',
    'dfs.block.replicator.classname': policy === 'node-group' ? 'BlockPlacementPolicyWithNodeGroup' : 'BlockPlacementPolicyWithUpgradeDomain',
    'net.topology.configured.node.mapping': hosts.map((host, index) => host + '=' + groups[index]).join(','),
    ...(policy === 'node-group' ? { 'dfs.net.topology.impl': 'NetworkTopologyWithNodeGroup' } : {
      'dfs.namenode.hosts.provider.classname': 'CombinedHostFileManager', 'dfs.hosts': hostsFile,
    }),
  })) config.set(key, value);
  if (policy === 'upgrade-domain') {
    await writeFile(hostsFile, JSON.stringify(hosts.map((hostName, index) => ({ hostName, upgradeDomain: index < 2 ? 'a' : 'b' }))));
  }
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-domain-repair',
    host: '127.0.0.1', port: 0, configuration: config });
  const nodes = [];
  let client;
  async function startNode(host) {
    const node = new HdfsDataNodeServer({ dataDirectory: join(root, host), blockPoolId: 'BP-domain-repair', host,
      configuration: config, nameNode: { host: '127.0.0.1', port: nn.getAddress().port, heartbeatIntervalMs: 100 } });
    nodes.push(node);
    await node.listen();
    return node;
  }
  try {
    await nn.listen();
    await startNode(hosts[0]);
    await startNode(hosts[1]);
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: nn.getAddress().port, configuration: config });
    for (let i = 0; i < 100 && (await client.getDatanodeStorageReport()).length < 2; i++) await sleep(50);
    const output = await client.createOutputStream('/file', { replication: 2, blockSize: 4096 });
    try { await output.write('domain repair'); } finally { await output.close(); }
    const block = (await client.getBlockLocations('/file', 0n, 100n)).blocks[0];
    const newNode = await startNode(hosts[2]);
    let repaired = false;
    for (let i = 0; i < 150 && !repaired; i++) {
      const locations = (await client.getBlockLocations('/file', 0n, 100n)).blocks[0].locations;
      repaired = locations.length === 2 && !!await newNode.getStoredBlock(block.blockId);
      if (!repaired) await sleep(100);
    }
    expect(repaired).toBe(true);
    expect((await client.readRange('/file')).toString()).toBe('domain repair');
  } finally {
    client?.close(); await Promise.allSettled(nodes.map(node => node.close())); await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 40_000);
