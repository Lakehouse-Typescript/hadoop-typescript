import assert from 'node:assert/strict';
import { mkdtemp, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeServer, HdfsStorageType } from '../src/hdfs/index.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';

test('Local storage moves recover interrupted and finalized replicas', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-move-recovery-'));
  const disk = join(root, 'disk');
  const ssd = join(root, 'ssd');
  const pool = 'BP-recovery-smoke';
  const options = {
    dataDirectory: disk,
    blockPoolId: pool,
    storageType: HdfsStorageType.DISK,
    additionalStorageVolumes: [{ directory: ssd, storageType: HdfsStorageType.SSD }],
  };
  let node = new HdfsDataNodeServer(options);
  try {
    await node.listen();
    const [source, target] = node.getStorageVolumes();
    await node.close();
    const diskStore = new HdfsDataNodeBlockStore(disk, 1024 * 1024);
    const ssdStore = new HdfsDataNodeBlockStore(ssd, 1024 * 1024);
    const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
    const data = Buffer.alloc(8192, 0x6b);
    for (const [id, finalized] of [[101n, false], [102n, true]]) {
      const block = { blockPoolId: pool, blockId: id, generationStamp: 1000n };
      const original = await diskStore.beginWrite(block, checksum);
      await original.write(data, 0n, true);
      await original.finish();
      const copy = await ssdStore.beginWrite(block, checksum);
      await copy.write(finalized ? data : data.subarray(0, 4096), 0n, true);
      if (finalized) await copy.finish();
      else await copy.suspend();
      await writeFile(join(disk, '.hdfs-move-' + id + '.journal'), JSON.stringify({
        formatVersion: 1,
        blockPoolId: pool,
        blockId: String(id),
        generationStamp: '1000',
        numBytes: String(data.length),
        sourceStorageId: source.storageUuid,
        targetStorageId: target.storageUuid,
      }));
    }
    node = new HdfsDataNodeServer(options);
    await node.listen();
    assert.equal((await node.getStorageVolumeForBlock(101n)).storageType, HdfsStorageType.DISK);
    assert.equal((await node.getStorageVolumeForBlock(102n)).storageType, HdfsStorageType.SSD);
    for (const id of [101n, 102n]) {
      await assert.rejects(stat(join(disk, '.hdfs-move-' + id + '.journal')), { code: 'ENOENT' });
    }
  } finally {
    await node.close();
    await rm(root, { recursive: true, force: true });
  }
});
