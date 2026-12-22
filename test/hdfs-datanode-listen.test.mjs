import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsDataNodeServer } from '../src/hdfs/index.js';

it('releases the transfer listener when the RPC listener cannot start', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-listen-'));
  const occupied = createServer();
  occupied.listen(0, '127.0.0.1');
  await once(occupied, 'listening');
  const port = occupied.address().port;
  const transfer = new HdfsDataNodeServer({ dataDirectory: join(root, 'transfer'), blockPoolId: 'BP-listen', port });
  const rpc = new HdfsDataNodeServer({ dataDirectory: join(root, 'rpc'), blockPoolId: 'BP-listen', ipcPort: port });
  try {
    expect(() => transfer.getStorageUuid()).toThrow(/not initialized/);
    expect(() => transfer.getStorageVolumes()).toThrow(/not initialized/);
    await expect(transfer.listen()).rejects.toThrow(/Could not start HDFS DataNode server/);
    await expect(rpc.listen()).rejects.toThrow(/Could not start Hadoop RPC server/);
    expect(() => rpc.getAddress()).toThrow(/not listening/);
  } finally {
    await Promise.allSettled([transfer.close(), rpc.close()]);
    occupied.close(); await once(occupied, 'close');
    await rm(root, { recursive: true, force: true });
  }
});

it('allows repeated listen calls and rejects starts after closing', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-listen-repeat-'));
  const node = new HdfsDataNodeServer({ dataDirectory: root, blockPoolId: 'BP-listen' });
  try {
    await node.listen();
    const address = node.getAddress();
    await node.listen();
    expect(node.getAddress()).toEqual(address);
    await node.close();
    await expect(node.listen()).rejects.toThrow(/closed/);
  } finally { await node.close(); await rm(root, { recursive: true, force: true }); }
});
