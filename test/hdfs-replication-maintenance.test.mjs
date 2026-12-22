import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { ChecksumException } from '../src/common/io/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';

async function waitFor(check) {
  for (let i = 0; i < 150; i++) {
    const result = await check();
    if (result) return result;
    await sleep(100);
  }
  throw new Error('Replication did not converge');
}

it('creates and removes local replicas as the requested replication changes', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-replication-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.namenode.redundancy.interval.seconds': '1',
  })) configuration.set(key, value);
  const nodes = [0, 1, 2].map(i => new HdfsDataNodeServer({ dataDirectory: join(root, 'dn' + i),
    blockPoolId: 'BP-maintenance', configuration }));
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-maintenance',
    dataNodes: nodes, host: '127.0.0.1', port: 0, configuration });
  let client;
  try {
    await nn.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: nn.getAddress().port, configuration });
    const output = await client.createOutputStream('/file', { replication: 1, blockSize: 4096 });
    try { await output.write('replication maintenance'); } finally { await output.close(); }
    const initial = (await client.getBlockLocations('/file', 0n, 100n)).blocks[0];
    expect(initial.locations).toHaveLength(1);
    expect(await client.setReplication('/file', 3)).toBe(true);
    await waitFor(async () => {
      const stored = await Promise.all(nodes.map(node => node.getStoredBlock(initial.blockId)));
      return stored.filter(Boolean).length === 3;
    });
    expect((await client.getBlockLocations('/file', 0n, 100n)).blocks[0].locations).toHaveLength(3);
    expect(await client.setReplication('/file', 1)).toBe(true);
    await waitFor(async () => {
      const stored = await Promise.all(nodes.map(node => node.getStoredBlock(initial.blockId)));
      return stored.filter(Boolean).length === 1;
    });
    expect((await client.readRange('/file')).toString()).toBe('replication maintenance');
    expect(await client.setReplication('/missing', 2)).toBe(false);
    await expect(client.setReplication('/file', 0)).rejects.toThrow();
  } finally {
    client?.close(); await nn.close(); await rm(root, { recursive: true, force: true });
  }
}, 30_000);

it('repairs rack placement when a new rack becomes available', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-rack-repair-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username, 'dfs.replication': '2',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.namenode.redundancy.interval.seconds': '1',
    'net.topology.configured.node.mapping': '127.0.0.1=/rack1,127.0.0.2=/rack1,127.0.0.3=/rack2',
  })) configuration.set(key, value);
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-rack-repair',
    host: '127.0.0.1', port: 0, configuration });
  const nodes = [];
  let client;
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    const startNode = async host => {
      const node = new HdfsDataNodeServer({ dataDirectory: join(root, host), blockPoolId: 'BP-rack-repair',
        host, configuration, nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
      nodes.push(node);
      await node.listen();
      return node;
    };
    await startNode('127.0.0.1');
    await startNode('127.0.0.2');
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    await waitFor(async () => (await client.getDatanodeStorageReport()).length === 2);
    const output = await client.createOutputStream('/file', { replication: 2, blockSize: 4096 });
    try { await output.write('rack repair'); } finally { await output.close(); }
    const block = (await client.getBlockLocations('/file', 0n, 100n)).blocks[0];
    const newNode = await startNode('127.0.0.3');
    await waitFor(async () => {
      const locations = (await client.getBlockLocations('/file', 0n, 100n)).blocks[0].locations;
      return locations.length === 2 && locations.some(node => node.networkLocation === '/rack2')
        && await newNode.getStoredBlock(block.blockId);
    });
    expect((await client.readRange('/file')).toString()).toBe('rack repair');
  } finally {
    client?.close(); await Promise.allSettled(nodes.map(node => node.close())); await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 40_000);

it('retries failed local transfers and replaces a damaged source replica', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-transfer-retry-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '2',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.namenode.redundancy.interval.seconds': '1' })) configuration.set(key, value);
  const nodes = [0, 1, 2, 3].map(i => new HdfsDataNodeServer({ dataDirectory: join(root, 'dn' + i),
    blockPoolId: 'BP-transfer-retry', configuration }));
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-transfer-retry',
    dataNodes: nodes, host: '127.0.0.1', port: 0, configuration });
  let client, warnings;
  const failures = [new ChecksumException('Damaged source replica', 0n), new Error('Transfer interrupted')];
  try {
    await nn.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: nn.getAddress().port, configuration });
    const output = await client.createOutputStream('/file', { replication: 2, blockSize: 4096 });
    try { await output.write('replica recovery'); } finally { await output.close(); }
    const block = (await client.getBlockLocations('/file', 0n, 100n)).blocks[0];
    for (const node of nodes) {
      const transfer = node.transferBlock.bind(node);
      vi.spyOn(node, 'transferBlock').mockImplementation(async (...args) => {
        const failure = failures.shift();
        if (failure !== undefined) throw failure;
        return transfer(...args);
      });
    }
    warnings = vi.spyOn(console, 'warn').mockImplementation(() => {});
    expect(await client.setReplication('/file', 3)).toBe(true);
    await waitFor(async () => {
      const locations = (await client.getBlockLocations('/file', 0n, 100n)).blocks[0].locations;
      return failures.length === 0 && locations.length === 3;
    });
    expect(warnings.mock.calls.filter(([message]) => message.includes('local replica transfer failed'))).toHaveLength(2);
    expect((await client.readRange('/file')).toString()).toBe('replica recovery');
    expect((await Promise.all(nodes.map(node => node.getStoredBlock(block.blockId)))).filter(Boolean).length).toBeGreaterThanOrEqual(3);
  } finally {
    client?.close(); await nn.close(); vi.restoreAllMocks();
    await rm(root, { recursive: true, force: true });
  }
}, 40_000);

it('backs off failed transfers on a remote DataNode before replicating', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-remote-transfer-retry-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.namenode.redundancy.interval.seconds': '1',
    'dfs.namenode.reconstruction.pending.timeout-sec': '1' })) configuration.set(key, value);
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-remote-retry',
    host: '127.0.0.1', port: 0, configuration });
  const nodes = [];
  let client, warnings;
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    for (let i = 0; i < 2; i++) {
      const node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn' + i), blockPoolId: 'BP-remote-retry',
        host: '127.0.0.1', configuration, nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
      nodes.push(node);
      await node.listen();
    }
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    await waitFor(async () => (await client.getDatanodeStorageReport()).length === 2);
    const output = await client.createOutputStream('/file', { replication: 1, blockSize: 4096 });
    try { await output.write('remote retry'); } finally { await output.close(); }
    const block = (await client.getBlockLocations('/file', 0n, 100n)).blocks[0];
    const source = nodes.find(node => node.getInfo().datanodeUuid === block.locations[0].datanodeUuid);
    const transfer = source.transferBlock.bind(source);
    const attempts = [];
    vi.spyOn(source, 'transferBlock').mockImplementation(async (...args) => {
      attempts.push(performance.now());
      if (attempts.length <= 2) throw new Error('Transfer interrupted');
      return transfer(...args);
    });
    warnings = vi.spyOn(console, 'warn').mockImplementation(() => {});
    expect(await client.setReplication('/file', 2)).toBe(true);
    await waitFor(async () => (await client.getBlockLocations('/file', 0n, 100n)).blocks[0].locations.length === 2);
    expect(attempts).toHaveLength(3);
    expect(attempts[1] - attempts[0]).toBeGreaterThanOrEqual(900);
    expect(attempts[2] - attempts[1]).toBeGreaterThanOrEqual(1900);
    expect(warnings.mock.calls.filter(([message]) => message.includes('DataNode block transfer failed'))).toHaveLength(2);
    expect((await client.readRange('/file')).toString()).toBe('remote retry');
  } finally {
    client?.close(); await Promise.allSettled(nodes.map(node => node.close())); await nn.close();
    vi.restoreAllMocks(); await rm(root, { recursive: true, force: true });
  }
}, 40_000);
