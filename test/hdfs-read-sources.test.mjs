import { createHash } from 'node:crypto';
import { mkdtemp, open, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsFileSystem, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';

it('reads visible replicas during a write, switches sources and reports checksum failures', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-read-sources-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '2',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.namenode.redundancy.interval.seconds': '60' })) configuration.set(key, value);
  const blockPoolId = 'BP-read-sources';
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId,
    host: '127.0.0.1', port: 0, configuration });
  const nodes = [];
  let client, fs, output, input;
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    for (let i = 0; i < 2; i++) {
      const node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn-' + i), blockPoolId, configuration,
        nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
      nodes.push(node); await node.listen();
    }
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    fs = new HdfsFileSystem(configuration, new HadoopUri('hdfs', '127.0.0.1:' + port, '/'));
    const data = Buffer.from(Array.from({ length: 1800 }, (_, i) => i % 251));
    output = await client.createOutputStream('/file', { replication: 2, blockSize: 4096 });
    await output.write(data); await output.hflush();
    expect(await client.getVisibleFileLength('/file')).toBe(BigInt(data.length));
    input = await fs.open(new Path('/file'));
    const first = Buffer.alloc(16); await input.readFully(first);
    expect(first).toEqual(data.subarray(0, 16));
    expect(await input.seekToNewSource(512)).toBe(true);
    const next = Buffer.alloc(100); await input.readFully(next);
    expect(next).toEqual(data.subarray(512, 612));
    await expect(input.seekToNewSource(data.length)).rejects.toThrow(/end of file/);
    await input.close(); input = undefined;
    await output.close(); output = undefined;

    const block = (await client.getBlockLocations('/file', 0n, BigInt(data.length))).blocks[0];
    expect(block.locations).toHaveLength(2);
    const badUuid = block.locations[0].datanodeUuid;
    const nodeIndex = nodes.findIndex(node => node.getInfo().datanodeUuid === badUuid);
    const filename = createHash('sha256').update(blockPoolId).update('\0').update(block.blockId.toString()).digest('hex');
    const file = await open(join(root, 'dn-' + nodeIndex, filename + '.data'), 'r+');
    try { await file.write(Buffer.from([255]), 0, 1, 0); } finally { await file.close(); }
    expect(await client.readRange('/file')).toEqual(data);
    const remaining = (await client.getBlockLocations('/file', 0n, BigInt(data.length))).blocks[0];
    expect(remaining.locations.some(location => location.datanodeUuid === badUuid)).toBe(false);
    expect(await client.readRange('/file', 20n, 0n)).toEqual(Buffer.alloc(0));
    expect(await client.readRange('/file', BigInt(data.length))).toEqual(Buffer.alloc(0));
    await expect(client.readRange('/missing')).rejects.toThrow();
    await expect(client.readRange('/')).rejects.toThrow(/directory/);
    await expect(client.readRange('/file', -1)).rejects.toThrow();
  } finally {
    await input?.close(); await output?.abort(); await fs?.close(); client?.close();
    await Promise.allSettled(nodes.map(node => node.close())); await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 40_000);
