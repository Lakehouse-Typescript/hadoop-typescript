import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsPermission } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer, SafeModeAction } from '../src/hdfs/index.js';

it('waits for enough striped cells during startup with local and reported DataNodes', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-striped-safe-mode-'));
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username, 'dfs.namenode.safemode.threshold-pct': '0',
    'dfs.namenode.safemode.extension': '0', 'dfs.namenode.safemode.recheck.interval': '50',
    'dfs.namenode.redundancy.interval.seconds': '60', 'dfs.client.socket-timeout': '2000',
  })) config.set(key, value);
  const pool = 'BP-striped-safe';
  const makeNode = (index, address) => new HdfsDataNodeServer({
    dataDirectory: join(root, 'dn' + index), blockPoolId: pool, configuration: config,
    ...(address === undefined ? {} : { nameNode: { ...address, heartbeatIntervalMs: 100 } }),
  });
  const makeNameNode = dataNodes => new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'),
    blockPoolId: pool, host: '127.0.0.1', port: 0, configuration: config, dataNodes });
  let nn, client;
  const nodes = [];
  try {
    const initial = Array.from({ length: 5 }, (_, i) => makeNode(i));
    nodes.push(...initial);
    nn = makeNameNode(initial);
    await nn.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: nn.getAddress().port, configuration: config });
    await client.mkdirs('/ec', FsPermission.getDirDefault());
    const [policy] = await client.addErasureCodingPolicies([{ schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2 }, cellSize: 1024 }]);
    await client.enableErasureCodingPolicy(policy.policy.name);
    await client.setErasureCodingPolicy('/ec', policy.policy.name);
    const data = Buffer.alloc(5000, 42);
    const out = await client.createOutputStream('/ec/file', { blockSize: 2048 });
    try { await out.write(data); } finally { await out.close(); }
    expect((await client.getStatus()).getUsed()).toBeGreaterThan(0n);
    await client.setSafeMode(SafeModeAction.SAFEMODE_ENTER);
    expect(await client.saveNamespace()).toBe(true);
    client.close(); client = undefined;
    await nn.close(); nn = undefined;
    await Promise.all(nodes.splice(0).map(node => node.close()));

    config.set('dfs.namenode.safemode.threshold-pct', '1');
    const local = [makeNode(0), makeNode(1)];
    nodes.push(...local);
    nn = makeNameNode(local);
    await nn.listen();
    const address = { host: '127.0.0.1', port: nn.getAddress().port };
    client = await HdfsNameNodeClient.connect({ ...address, configuration: config });
    const safe = () => client.setSafeMode(SafeModeAction.SAFEMODE_GET);
    expect(await safe()).toBe(true);
    const remote = makeNode(2, address);
    nodes.push(remote);
    await remote.listen();
    for (let i = 0; i < 100 && await safe(); i++) await sleep(50);
    expect(await safe()).toBe(false);
    expect(await client.readRange('/ec/file')).toEqual(data);
    expect((await client.getStatus()).getUsed()).toBeGreaterThan(0n);
  } finally {
    client?.close(); await nn?.close();
    await Promise.allSettled(nodes.map(node => node.close()));
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
