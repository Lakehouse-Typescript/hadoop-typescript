import { mkdir, mkdtemp, readdir, readFile, rename, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeReplicaState as State } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';

const block = { blockPoolId: 'BP-rollback', blockId: 42n, generationStamp: 100n };
const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
const data = Buffer.from(Array.from({ length: 1000 }, (_, i) => i & 255));

async function withUnavailableManifest(root, run) {
  const manifest = join(root, (await readdir(root)).find(name => name.endsWith('.json')));
  const saved = join(root, '.saved-manifest');
  await rename(manifest, saved);
  await mkdir(manifest);
  try { await run(); }
  finally { await rm(manifest, { recursive: true, force: true }); await rename(saved, manifest); }
}

it('rolls back write progress when the replica manifest cannot be replaced', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-write-rollback-'));
  try {
    const store = new HdfsDataNodeBlockStore(root, 4096n);
    const writer = await store.beginWrite(block, checksum);
    await writer.write(data.subarray(0, 600), 0n, true);
    await withUnavailableManifest(root, async () => {
      await expect(writer.write(data.subarray(600), 600n, true)).rejects.toThrow();
      expect(writer.numBytes).toBe(600n);
      expect(await store.getBlock(block.blockPoolId, block.blockId)).toMatchObject({ numBytes: 600n, state: State.RBW });
      const dataFile = (await readdir(root)).find(name => name.endsWith('.data'));
      expect(await readFile(join(root, dataFile))).toEqual(data.subarray(0, 600));
    });
    await writer.write(data.subarray(600), 600n, true);
    expect(await writer.finish()).toMatchObject({ numBytes: 1000n, state: State.FINALIZED });
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('restores replica state after append, recovery and finalization persistence failures', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-state-rollback-'));
  try {
    const store = new HdfsDataNodeBlockStore(root, 4096n);
    const writer = await store.beginWrite(block, checksum);
    await writer.write(data, 0n, true);
    await writer.finish();
    await withUnavailableManifest(root, async () => {
      await expect(store.beginAppend(block, 101n, 1000n, checksum)).rejects.toThrow();
      expect(await store.getBlock(block.blockPoolId, block.blockId))
        .toMatchObject({ generationStamp: 100n, state: State.FINALIZED });
      await expect(store.initReplicaRecovery(block.blockPoolId, block.blockId, 100n, 101n)).rejects.toThrow();
      expect(await store.getBlock(block.blockPoolId, block.blockId))
        .toMatchObject({ generationStamp: 100n, state: State.FINALIZED });
    });
    const append = await store.beginAppend(block, 101n, 1000n, checksum);
    await withUnavailableManifest(root, async () => {
      await expect(append.finish()).rejects.toThrow(/Could not finalize/);
      expect(await store.getBlock(block.blockPoolId, block.blockId))
        .toMatchObject({ generationStamp: 101n, numBytes: 1000n, state: State.RBW });
    });
    await store.initReplicaRecovery(block.blockPoolId, block.blockId, 101n, 102n);
    await withUnavailableManifest(root, async () => {
      await expect(store.updateReplicaUnderRecovery(block.blockPoolId, block.blockId, 101n, 102n, 1000n, 800n))
        .rejects.toThrow();
      expect(await store.getBlock(block.blockPoolId, block.blockId))
        .toMatchObject({ generationStamp: 101n, numBytes: 1000n, state: State.RUR });
    });
    expect(await store.updateReplicaUnderRecovery(block.blockPoolId, block.blockId, 101n, 102n, 1000n, 725n))
      .toMatchObject({ generationStamp: 102n, numBytes: 725n, state: State.FINALIZED });
  } finally { await rm(root, { recursive: true, force: true }); }
});
