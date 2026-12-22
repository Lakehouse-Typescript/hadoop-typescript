import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import {
  HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer, HdfsNameNodeServerProtocolClient, HdfsStorageType,
} from '../src/hdfs/index.js';
import { moveHdfsBlock } from '../src/hdfs/client/block-mover.js';
import { HdfsBlockAccessMode, HdfsBlockTokenManager } from '../src/hdfs/protocol/block-token.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';

it('moves a protected replica between local volumes and accepts a repeated move', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-local-move-'));
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username, 'dfs.replication': '1', 'dfs.block.access.token.enable': 'true',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
  })) config.set(key, value);
  const pool = 'BP-local-move', disk = join(root, 'disk'), ssd = join(root, 'ssd');
  const node = new HdfsDataNodeServer({
    dataDirectory: disk, blockPoolId: pool, configuration: config,
    additionalStorageVolumes: [{ directory: ssd, storageType: HdfsStorageType.SSD }],
  });
  const namenode = new HdfsNameNodeServer({
    namespaceDirectory: join(root, 'nn'), blockPoolId: pool, dataNode: node, host: '127.0.0.1', port: 0, configuration: config,
  });
  let client, server;
  try {
    await namenode.listen();
    const options = { host: '127.0.0.1', port: namenode.getAddress().port, configuration: config };
    client = await HdfsNameNodeClient.connect(options);
    server = await HdfsNameNodeServerProtocolClient.connect(options);
    const bytes = Buffer.alloc(1_100_001);
    for (let i = 0; i < bytes.length; i++) bytes[i] = i % 251;
    const output = await client.createOutputStream('/file', { replication: 1, blockSize: 4 * 1024 * 1024 });
    try { await output.write(bytes); } finally { await output.close(); }
    const block = (await client.getBlockLocations('/file', 0n, BigInt(bytes.length))).blocks[0];
    const source = block.locations[0];
    const volume = node.getStorageVolumes().find(v => v.storageType === HdfsStorageType.SSD);
    const tokens = new HdfsBlockTokenManager(config, pool, false);
    tokens.importKeys(await server.getBlockKeys());
    const blockToken = tokens.issueToken(block.blockId, [HdfsBlockAccessMode.REPLACE, HdfsBlockAccessMode.COPY],
      undefined, [HdfsStorageType.SSD], [volume.storageUuid]);
    const request = { ...block, blockToken };
    await moveHdfsBlock(request, source, source, HdfsStorageType.SSD, volume.storageUuid);
    await moveHdfsBlock(request, source, source, HdfsStorageType.SSD, volume.storageUuid);
    const target = new HdfsDataNodeBlockStore(ssd, 4 * 1024 * 1024);
    const replica = await target.openBlock(pool, block.blockId, block.generationStamp);
    try { expect((await replica.file.readFile()).equals(bytes)).toBe(true); }
    finally { await replica.file.close(); await replica.metadata.close(); }
    await expect(moveHdfsBlock(request, source, source, HdfsStorageType.DISK, volume.storageUuid))
      .rejects.toThrow(/storage/);
  } finally {
    server?.close(); client?.close(); await namenode.close();
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
