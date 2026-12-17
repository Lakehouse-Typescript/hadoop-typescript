import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeServer, HdfsFileSystem, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { HdfsDataNodeBlockWriter } from '../src/hdfs/client/data-node-writer.js';

it('recovers a replicated file after its writer disconnects', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-lease-'));
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '2',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.namenode.lease-recheck-interval-ms': '100',
  })) config.set(key, value);
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-lease',
    host: '127.0.0.1', port: 0, configuration: config });
  const nodes = [];
  let client, fs;
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    for (let i = 0; i < 2; i++) {
      const node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn' + i), blockPoolId: 'BP-lease',
        configuration: config, nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
      nodes.push(node); await node.listen();
    }
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration: config });
    fs = new HdfsFileSystem(config, new HadoopUri('hdfs', '127.0.0.1:' + port, '/'));
    const file = new Path('/interrupted');
    const status = await client.create(file, { blockSize: 4096n, replication: 2 }) ?? await client.getFileInfo(file);
    const block = await client.addBlock(file, { fileId: status.getFileId() });
    const writer = await HdfsDataNodeBlockWriter.connect(block, { clientName: 'interrupted-writer', blockSize: 4096n,
      checksum: new DataChecksum(ChecksumType.CRC32C, 512), packetSize: 65536 });
    const data = Buffer.from('recovered data '.repeat(120));
    try { await writer.write(data); await writer.sync(); } finally { writer.close(); }
    await client.fsync(file, { fileId: status.getFileId(), lastBlockLength: BigInt(data.length) });
    expect(await client.isFileClosed(file)).toBe(false);
    await client.recoverLease(file);
    for (let i = 0; i < 150 && !await client.isFileClosed(file); i++) await sleep(100);
    expect(await client.isFileClosed(file)).toBe(true);
    const input = await fs.open(file);
    try { const actual = Buffer.alloc(data.length); await input.readFully(actual); expect(actual).toEqual(data); }
    finally { await input.close(); }
  } finally {
    await fs?.close(); client?.close();
    await Promise.allSettled(nodes.map(node => node.close())); await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 40_000);
