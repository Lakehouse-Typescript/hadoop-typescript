import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsPermission } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer, SafeModeAction } from '../src/hdfs/index.js';

it('waits for reported blocks, live nodes and the startup extension after restart', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-safe-mode-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.namenode.safemode.recheck.interval': '50',
  })) configuration.set(key, value);
  const blockPoolId = 'BP-safe-mode';
  let nn, client;
  const nodes = [];
  const startNameNode = async () => {
    nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId,
      host: '127.0.0.1', port: 0, configuration });
    await nn.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: nn.getAddress().port, configuration });
  };
  const startDataNode = async index => {
    const node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn' + index), blockPoolId, configuration,
      nameNode: { host: '127.0.0.1', port: nn.getAddress().port, heartbeatIntervalMs: 100 } });
    nodes.push(node);
    await node.listen();
  };
  const stop = async () => {
    client?.close();
    await Promise.allSettled(nodes.splice(0).map(node => node.close()));
    await nn?.close();
    nn = undefined; client = undefined;
  };
  const safe = () => client.setSafeMode(SafeModeAction.SAFEMODE_GET);
  try {
    await startNameNode();
    await startDataNode(0);
    const output = await client.createOutputStream('/file', { replication: 1, blockSize: 4096 });
    try { await output.write('persisted'); } finally { await output.close(); }
    await stop();
    configuration.set('dfs.namenode.safemode.threshold-pct', '1');
    configuration.set('dfs.namenode.safemode.min.datanodes', '2');
    configuration.set('dfs.namenode.safemode.extension', '300');
    await startNameNode();
    expect(await safe()).toBe(true);
    await expect(client.mkdirs('/blocked', FsPermission.getDirDefault()))
      .rejects.toThrow(/safe mode/i);
    await startDataNode(0);
    expect(await safe()).toBe(true);
    await startDataNode(1);
    for (let i = 0; i < 100 && await safe(); i++) await sleep(50);
    expect(await safe()).toBe(false);
    expect((await client.readRange('/file')).toString()).toBe('persisted');
    expect(await client.setSafeMode(SafeModeAction.SAFEMODE_ENTER)).toBe(true);
    expect(await client.setSafeMode(SafeModeAction.SAFEMODE_FORCE_EXIT)).toBe(false);
  } finally {
    await stop();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
