import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsFileSystem, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { getHdfsCacheCommands, planHdfsCachePlacement } from '../src/hdfs/server/cache-placement.js';
import { HdfsDataNodeReplicaState } from '../src/hdfs/protocol/data-node-protocol.js';

it('places cached replicas within capacity and retries pending commands', () => {
  const block = { blockId: 1n, generationStamp: 5n, numBytes: 10n };
  const second = { ...block, blockId: 2n };
  const requirements = new Map([[1n, { ...block, replication: 2 }], [2n, { ...second, replication: 1 }]]);
  const nodes = [
    { uuid: 'a', capacity: 10n, used: 10n, blocks: [block, second] },
    { uuid: 'b', capacity: 20n, used: 0n, blocks: [block, second] },
    { uuid: 'c', capacity: 20n, used: 0n, blocks: [{ ...block, generationStamp: 4n }, { ...second, state: HdfsDataNodeReplicaState.RBW }] },
  ];
  const reports = new Map([['a', new Set([1n])]]);
  const pending = new Map([['b', new Map([[1n, { action: 'CACHE', sentAt: 10 }]])]]);
  const placement = planHdfsCachePlacement(requirements, nodes, reports, pending);
  expect([...placement.get('a')]).toEqual([1n]);
  expect([...placement.get('b')]).toEqual([1n, 2n]);
  expect([...placement.get('c')]).toEqual([]);
  const commands = new Map([[1n, { action: 'CACHE', sentAt: 90 }], [3n, { action: 'CACHE', sentAt: 20 }],
    [4n, { action: 'UNCACHE', sentAt: 20 }]]);
  expect(getHdfsCacheCommands('BP', new Set([1n, 2n]), new Set([4n]), commands, 100, 50, 1))
    .toEqual([{ action: 'CACHE', blockPoolId: 'BP', blockIds: [2n] }, { action: 'UNCACHE', blockPoolId: 'BP', blockIds: [4n] }]);
  expect(getHdfsCacheCommands('BP', new Set([1n]), new Set(), commands, 150, 50, 10)[0].blockIds).toEqual([1n]);
});

it('caches and uncaches real block replicas through DataNode heartbeats', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-cache-'));
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '2',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.datanode.max.locked.memory': '8192', 'dfs.cachereport.intervalMsec': '100',
  })) config.set(key, value);
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-cache',
    host: '127.0.0.1', port: 0, configuration: config });
  const nodes = []; let fs, client;
  const waitFor = async predicate => {
    for (let i = 0; i < 150; i++) { if (await predicate()) return; await sleep(100); }
    throw new Error('Cache state did not converge');
  };
  try {
    await nn.listen(); const port = nn.getAddress().port;
    for (let i = 0; i < 2; i++) {
      const node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn' + i), blockPoolId: 'BP-cache',
        configuration: config, nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 },
        lockedMemoryProvider: { pageSize: 1, allocate: length => ({ buffer: Buffer.alloc(length) }), release: () => {} } });
      nodes.push(node); await node.listen();
    }
    fs = new HdfsFileSystem(config, new HadoopUri('hdfs', '127.0.0.1:' + port, '/'));
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration: config });
    const file = new Path('/cache-file'), bytes = Buffer.from('cached content '.repeat(60));
    const output = await fs.create(file, { replication: 2, blockSize: 4096n });
    try { await output.write(bytes); } finally { await output.close(); }
    await client.addCachePool({ poolName: 'pool', limit: 10000n });
    const id = await client.addCacheDirective({ path: file.toString(), pool: 'pool', replication: 2 });
    await waitFor(async () => (await client.listCacheDirectives({ id })).entries[0]?.stats.bytesCached === BigInt(bytes.length * 2));
    expect(nodes.map(node => node.getCacheState().blockIds.length)).toEqual([1, 1]);
    const input = await fs.open(file);
    try { const data = Buffer.alloc(bytes.length); await input.readFully(data); expect(data).toEqual(bytes); }
    finally { await input.close(); }
    await client.removeCacheDirective(id);
    await waitFor(() => nodes.every(node => node.getCacheState().blockIds.length === 0));
    await client.removeCachePool('pool');
  } finally {
    await fs?.close(); client?.close(); await Promise.allSettled(nodes.map(node => node.close()));
    await nn.close(); await rm(root, { recursive: true, force: true });
  }
}, 40_000);

it('caches direct children on locally managed DataNodes', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-local-cache-'));
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username, 'dfs.replication': '2', 'dfs.datanode.max.locked.memory': '8192',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
  })) config.set(key, value);
  const nodes = [0, 1].map(i => new HdfsDataNodeServer({
    dataDirectory: join(root, 'dn' + i), blockPoolId: 'BP-local-cache', configuration: config,
    lockedMemoryProvider: { pageSize: 1, allocate: length => ({ buffer: Buffer.alloc(length) }), release() {} },
  }));
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-local-cache',
    host: '127.0.0.1', port: 0, configuration: config, dataNodes: nodes });
  let client;
  const waitFor = async predicate => {
    for (let i = 0; i < 150; i++) { if (await predicate()) return; await sleep(100); }
    throw new Error('Local cache state did not converge');
  };
  try {
    await nn.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: nn.getAddress().port, configuration: config });
    for (const [path, bytes] of [['/dir/file', 'first'], ['/dir/other', 'second']]) {
      const output = await client.createOutputStream(path, { replication: 2, blockSize: 4096 });
      try { await output.write(bytes); } finally { await output.close(); }
    }
    await client.addCachePool({ poolName: 'pool', limit: 10000n });
    const id = await client.addCacheDirective({ path: '/dir', pool: 'pool', replication: 2 });
    await waitFor(async () => (await client.listCacheDirectives({ id })).entries[0]?.stats.bytesCached === 22n);
    expect(nodes.map(node => node.getCacheState().blockIds.length)).toEqual([2, 2]);
    expect((await client.readRange('/dir/file')).toString()).toBe('first');
    await client.removeCacheDirective(id);
    await waitFor(() => nodes.every(node => node.getCacheState().blockIds.length === 0));
    await client.removeCachePool('pool');
  } finally {
    client?.close(); await nn.close(); await rm(root, { recursive: true, force: true });
  }
}, 40_000);
