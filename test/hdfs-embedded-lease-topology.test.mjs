import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeBlockWriter } from '../src/hdfs/client/data-node-writer.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';

it.each([['/default-rack', true], ['/rack-only', false]])(
  'handles node-group placement for %s', async (location, valid) => {
    const root = await mkdtemp(join(tmpdir(), 'hdfs-embedded-topology-'));
    const configuration = new HdfsConfiguration();
    for (const [key, value] of Object.entries({
      'user.name': userInfo().username, 'dfs.replication': '1',
      'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
      'dfs.net.topology.impl': 'NetworkTopologyWithNodeGroup',
      'dfs.block.replicator.classname': 'BlockPlacementPolicyWithNodeGroup',
      'net.topology.configured.node.mapping': '127.0.0.1=' + location,
    })) configuration.set(key, value);
    const pool = 'BP-embedded-topology';
    const node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId: pool, configuration });
    const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: pool,
      host: '127.0.0.1', port: 0, dataNode: node, configuration });
    let client, writer;
    try {
      await nn.listen();
      client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: nn.getAddress().port, configuration });
      const status = await client.create('/file', { blockSize: 4096n, replication: 1 })
        ?? await client.getFileInfo('/file');
      const allocation = client.addBlock('/file', { fileId: status.getFileId() });
      if (!valid) {
        await expect(allocation).rejects.toThrow(/rack and node group/);
        return;
      }
      const block = await allocation;
      const data = Buffer.from('finished before the NameNode was notified');
      writer = await HdfsDataNodeBlockWriter.connect(block, { clientName: 'writer', blockSize: 4096n,
        checksum: new DataChecksum(ChecksumType.CRC32C, 512), packetSize: 65536 });
      await writer.write(data);
      await writer.finish();
      expect(await client.isFileClosed('/file')).toBe(false);
      expect(await client.recoverLease('/file')).toBe(true);
      expect(await client.isFileClosed('/file')).toBe(true);
      expect(await client.readRange('/file')).toEqual(data);
    } finally {
      writer?.close(); client?.close(); await nn.close(); await rm(root, { recursive: true, force: true });
    }
  }, 40_000,
);
