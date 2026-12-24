import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const dir = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...dir, permission: 0o644, overwrite: false, replication: 2, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };

async function withNamespace(run, configuration) {
  const root = await mkdtemp(join(tmpdir(), 'namespace-recovery-'));
  try {
    const ns = new HdfsNamespace(root, { configuration });
    await ns.initialize();
    await ns.mkdirs('/data', dir, user);
    await run(ns, root);
  } finally { await rm(root, { recursive: true, force: true }); }
}

async function makeFile(ns, path, lengths, options = file) {
  await ns.createFile(path, options, user);
  const blocks = [];
  for (const length of lengths) {
    const previous = blocks.at(-1);
    const { block } = await ns.addBlock(path, 'writer', previous, user);
    blocks.push({ ...block, numBytes: BigInt(length) });
  }
  const completed = await ns.complete(path, 'writer', blocks.at(-1), user);
  expect(completed.result).toBe(true);
  return blocks;
}

it('keeps snapshot blocks and their higher replication until the snapshot is removed', async () => {
  await withNamespace(async ns => {
    const [block] = await makeFile(ns, '/data/file', [700]);
    await ns.allowSnapshot('/data', user);
    await ns.createSnapshot('/data', 'before', user);
    await ns.setReplication('/data/file', 1, user, 1, 5);
    const requirements = await ns.getBlockReplicationRequirements();
    expect(requirements.find(entry => entry.block.blockId === block.blockId)?.replication).toBe(2);
    await ns.delete('/data/file', false, user);
    expect((await ns.getAllBlocks()).map(entry => entry.blockId)).toContain(block.blockId);
    await ns.deleteSnapshot('/data', 'before', user);
    expect(await ns.getAllBlocks()).toEqual([]);
  });
});

it('recovers partial truncation with and without a snapshot', async () => {
  await withNamespace(async ns => {
    const blocks = await makeFile(ns, '/data/file', [1024, 700]);
    await ns.allowSnapshot('/data', user);
    await ns.createSnapshot('/data', 'before', user);
    const result = await ns.truncate('/data/file', 1300n, 'truncate', 'localhost', user);
    expect(result.result).toBe(false);
    expect(await ns.truncate('/data/file', 1300n, 'truncate', 'localhost', user)).toMatchObject({ result: false });
    await expect(ns.truncate('/data/file', 1200n, 'truncate', 'localhost', user)).rejects.toThrow(/already being truncated/);
    const recovery = await ns.beginBlockRecovery('/data/file');
    expect(recovery.block.blockId).toBe(blocks[1].blockId);
    expect(recovery.truncateBlock.blockId).not.toBe(blocks[1].blockId);
    await expect(ns.commitBlockSynchronization(recovery.block.blockId, recovery.block.generationStamp,
      recovery.recoveryId, 275n, true, false)).rejects.toThrow(/expected/);
    const commit = () => ns.commitBlockSynchronization(recovery.block.blockId, recovery.block.generationStamp,
      recovery.recoveryId, 276n, true, false);
    expect(await commit()).toMatchObject({ result: true, copyOnTruncate: true });
    expect(await commit()).toMatchObject({ result: true, copyOnTruncate: true });
    expect((await ns.getEntryWithSymlinkResolution('/data/file', user)).entry.length).toBe(1300n);
    expect((await ns.getEntryWithSymlinkResolution('/data/.snapshot/before/file', user)).entry.length).toBe(1724n);
    await ns.deleteSnapshot('/data', 'before', user);
    const second = await ns.truncate('/data/file', 1100n, 'truncate', 'localhost', user);
    expect(second.result).toBe(false);
    const inplace = await ns.beginBlockRecovery('/data/file');
    expect(inplace.truncateBlock.blockId).toBe(inplace.block.blockId);
    expect(await ns.commitBlockSynchronization(inplace.block.blockId, inplace.block.generationStamp,
      inplace.recoveryId, 76n, true, false)).toMatchObject({ result: true, copyOnTruncate: false });
    const boundary = await ns.truncate('/data/file', 1024n, 'truncate', 'localhost', user);
    expect(boundary).toMatchObject({ result: true });
    expect(boundary.removedBlocks).toHaveLength(1);
    expect((await ns.truncate('/data/file', 1024n, 'truncate', 'localhost', user)).result).toBe(true);
    await expect(ns.truncate('/data/file', 1025n, 'truncate', 'localhost', user)).rejects.toThrow(/larger/);
  });
});

it('finishes truncations captured by a snapshot and restores them from the edit log', async () => {
  await withNamespace(async (ns, root) => {
    await ns.allowSnapshot('/data', user);
    for (const deleteBlock of [false, true]) {
      const path = `/data/file-${deleteBlock}`;
      const snapshot = `during-${deleteBlock}`;
      await makeFile(ns, path, [1024, 700]);
      expect((await ns.truncate(path, 1300n, 'truncate', 'localhost', user)).result).toBe(false);
      await ns.createSnapshot('/data', snapshot, user);
      const recovery = await ns.beginBlockRecovery(path);
      await ns.commitBlockSynchronization(recovery.block.blockId, recovery.block.generationStamp,
        recovery.recoveryId, 276n, true, deleteBlock);
      const historical = (await ns.getEntryWithSymlinkResolution(`/data/.snapshot/${snapshot}/file-${deleteBlock}`, user)).entry;
      expect(historical).toMatchObject({ length: deleteBlock ? 1024n : 1300n, underConstruction: false });
    }
    const restored = new HdfsNamespace(root);
    await restored.initialize();
    for (const deleteBlock of [false, true]) {
      const historical = (await restored.getEntryWithSymlinkResolution(
        `/data/.snapshot/during-${deleteBlock}/file-${deleteBlock}`, user)).entry;
      expect(historical).toMatchObject({ length: deleteBlock ? 1024n : 1300n, underConstruction: false });
    }
  });
});

it('follows open files in snapshots until a file closes or changes identity', async () => {
  await withNamespace(async ns => {
    await ns.createFile('/data/open', file, user);
    const { block } = await ns.addBlock('/data/open', 'writer', undefined, user);
    await ns.allowSnapshot('/data', user);
    await ns.createSnapshot('/data', 'early', user);
    await ns.fsync('/data/open', 'writer', 400n, user);
    expect((await ns.getEntryWithSymlinkResolution('/data/.snapshot/early/open', user)).entry.length).toBe(400n);
    await ns.complete('/data/open', 'writer', { ...block, numBytes: 600n }, user);
    await ns.append('/data/open', 'writer', user, 'localhost');
    await ns.fsync('/data/open', 'writer', 700n, user);
    expect((await ns.getEntryWithSymlinkResolution('/data/.snapshot/early/open', user)).entry.length).toBe(600n);
    await ns.complete('/data/open', 'writer', { ...block, numBytes: 700n }, user);
    await ns.createSnapshot('/data', 'late', user);
    expect((await ns.getEntryWithSymlinkResolution('/data/.snapshot/late/open', user)).entry.length).toBe(700n);
  });
});

it('captures open files immediately when configured', async () => {
  const config = new HdfsConfiguration();
  config.set('dfs.namenode.snapshot.capture.openfiles', 'true');
  await withNamespace(async ns => {
    await ns.createFile('/data/open', file, user);
    const { block } = await ns.addBlock('/data/open', 'writer', undefined, user);
    await ns.allowSnapshot('/data', user);
    await ns.createSnapshot('/data', 'early', user);
    await ns.fsync('/data/open', 'writer', 500n, user);
    await ns.complete('/data/open', 'writer', { ...block, numBytes: 500n }, user);
    expect((await ns.getEntryWithSymlinkResolution('/data/.snapshot/early/open', user)).entry.length).toBe(0n);
  }, config);
});

it('stops following open snapshot files when their attributes or capture settings change', async () => {
  const config = new HdfsConfiguration();
  await withNamespace(async (ns, root) => {
    await ns.createFile('/data/open', file, user);
    const { block } = await ns.addBlock('/data/open', 'writer', undefined, user);
    await ns.allowSnapshot('/data', user);
    await ns.createSnapshot('/data', 'original', user);
    await ns.fsync('/data/open', 'writer', 100n, user);
    await ns.setPermission('/data/open', 0o600, user);
    await ns.fsync('/data/open', 'writer', 200n, user);
    await ns.createSnapshot('/data', 'following', user);
    config.set('dfs.namenode.snapshot.capture.openfiles', 'true');
    await ns.createSnapshot('/data', 'captured', user);
    await ns.fsync('/data/open', 'writer', 300n, user);
    await ns.complete('/data/open', 'writer', { ...block, numBytes: 400n }, user);
    const verify = async namespace => {
      for (const [snapshot, length, permission] of [
        ['original', 100n, 0o644], ['following', 200n, 0o600], ['captured', 200n, 0o600],
      ]) {
        const { entry } = await namespace.getEntryWithSymlinkResolution(`/data/.snapshot/${snapshot}/open`, user);
        expect(entry).toMatchObject({ length, permission });
      }
    };
    await verify(ns);
    ns.setInSafeMode(true);
    await ns.saveNamespace(0n, 0n);
    const restored = new HdfsNamespace(root, { configuration: config });
    await restored.initialize();
    await verify(restored);
  }, config);
});

it('concatenates block lists and enforces rename and snapshot boundaries', async () => {
  await withNamespace(async ns => {
    await makeFile(ns, '/data/target', [1024]);
    await makeFile(ns, '/data/one', [1024, 300]);
    await makeFile(ns, '/data/two', [200]);
    await ns.allowSnapshot('/data', user);
    await ns.createSnapshot('/data', 'before', user);
    await expect(ns.concat('/data/target', ['/data/one'], user)).rejects.toThrow(/snapshot/);
    await ns.deleteSnapshot('/data', 'before', user);
    await expect(ns.concat('/data/target', ['/data/one', '/data/one'], user)).rejects.toThrow(/are the same/);
    await ns.concat('/data/target', ['/data/one', '/data/two'], user);
    const target = (await ns.getEntryWithSymlinkResolution('/data/target', user)).entry;
    expect(target.length).toBe(2548n);
    expect(target.blocks.map(block => block.fileOffset)).toEqual([0n, 1024n, 2048n, 2348n]);
    expect(await ns.getEntryWithSymlinkResolution('/data/one', user)).toEqual({});
    await makeFile(ns, '/data/replace', [100]);
    await expect(ns.renameWithOptions('/data/target', '/data/replace', user, false)).rejects.toThrow(/already exists/);
    const removed = await ns.renameWithOptions('/data/target', '/data/replace', user, true);
    expect(removed).toHaveLength(1);
    expect((await ns.getEntryWithSymlinkResolution('/data/replace', user)).entry.length).toBe(2548n);
    expect(await ns.rename('/data', '/data/sub', user)).toBe(false);
  });
});

it('leaves files unchanged when concat sources cannot be combined', async () => {
  await withNamespace(async ns => {
    await makeFile(ns, '/data/target', [500]);
    await makeFile(ns, '/data/empty', []);
    await makeFile(ns, '/data/large', [100], { ...file, blockSize: 2048n });
    await ns.createFile('/data/open', file, user);
    await ns.mkdirs('/other', dir, user);
    await makeFile(ns, '/other/file', [100]);
    for (const [sources, message] of [
      [[], /source count/], [['/data/target'], /same with the target/], [['/other/file'], /not in the same directory/],
      [['/data/empty'], /empty/], [['/data/open'], /underConstruction/], [['/data/large'], /block size/],
    ]) await expect(ns.concat('/data/target', sources, user)).rejects.toThrow(message);
    expect((await ns.getEntryWithSymlinkResolution('/data/target', user)).entry.length).toBe(500n);
    expect((await ns.getEntryWithSymlinkResolution('/data/large', user)).entry.length).toBe(100n);
  });
});

it('recovers empty leases, transfers an active lease and closes finalized blocks', async () => {
  await withNamespace(async ns => {
    await ns.createFile('/data/empty', file, user);
    expect(await ns.recoverLease('/data/empty', user)).toEqual({ result: true });

    await ns.createFile('/data/active', file, user);
    const { block } = await ns.addBlock('/data/active', 'writer', undefined, user);
    expect(await ns.recoverLease('/data/active', user, undefined, 2, 'recovery')).toEqual({ result: false });
    const finalized = { ...block, numBytes: 200n, replicaCount: 2 };
    expect(await ns.recoverLease('/data/active', user, finalized, 2, 'recovery')).toEqual({ result: true });
    const entry = (await ns.getEntryWithSymlinkResolution('/data/active', user)).entry;
    expect(entry).toMatchObject({ length: 200n, underConstruction: false });
    expect(entry.blocks[0]).toMatchObject({ numBytes: 200n, complete: true });
    await expect(ns.recoverLease('/data/active', user, undefined, 0)).rejects.toThrow(/minimum replication/);
  });
});

it('synchronizes an open block before closing or discarding it', async () => {
  await withNamespace(async ns => {
    await ns.createFile('/data/sync', file, user);
    const { block } = await ns.addBlock('/data/sync', 'writer', undefined, user);
    const recovery = await ns.beginBlockRecovery('/data/sync');
    const first = await ns.commitBlockSynchronization(block.blockId, block.generationStamp,
      recovery.recoveryId, 100n, false, false);
    expect(first).toMatchObject({ result: true, block: { numBytes: 100n, complete: false } });
    const closed = await ns.commitBlockSynchronization(block.blockId, recovery.recoveryId,
      recovery.recoveryId + 1n, 100n, true, false);
    expect(closed).toMatchObject({ result: true, block: { numBytes: 100n, complete: true } });
    expect((await ns.getEntryWithSymlinkResolution('/data/sync', user)).entry.length).toBe(100n);

    await ns.createFile('/data/discard', file, user);
    const discarded = await ns.addBlock('/data/discard', 'writer', undefined, user);
    const discardRecovery = await ns.beginBlockRecovery('/data/discard');
    expect(await ns.commitBlockSynchronization(discarded.block.blockId, discarded.block.generationStamp,
      discardRecovery.recoveryId, 0n, true, true)).toMatchObject({ result: true });
    expect((await ns.getEntryWithSymlinkResolution('/data/discard', user)).entry)
      .toMatchObject({ length: 0n, blocks: [], underConstruction: false });
    expect(await ns.commitBlockSynchronization(123n, 1n, 2n, 0n, true, false)).toEqual({ result: false });
    await expect(ns.commitBlockSynchronization(123n, 2n, 1n, 0n, true, false)).rejects.toThrow(/generation stamp/);
  });
});

it('validates block transitions while a file is being written or appended', async () => {
  await withNamespace(async ns => {
    const path = '/data/file';
    const created = await ns.createFile(path, file, user);
    await expect(ns.addBlock(path, 'other', undefined, user)).rejects.toThrow(/not leased/);
    await expect(ns.addBlock(path, 'writer', undefined, user, created.entry.fileId + 1n)).rejects.toThrow(/file ID/);
    await expect(ns.addBlock(path, 'writer', { blockId: 1n, generationStamp: 1n, numBytes: 0n }, user))
      .rejects.toThrow(/does not have a previous block/);
    await expect(ns.fsync(path, 'writer', -2n, user)).rejects.toThrow(/synchronized block length/);
    await expect(ns.fsync(path, 'writer', 1n, user)).rejects.toThrow(/last HDFS block/);
    const { block } = await ns.addBlock(path, 'writer', undefined, user);
    const wrong = { ...block, blockId: block.blockId + 1n };
    await expect(ns.addBlock(path, 'writer', wrong, user)).rejects.toThrow(/does not match/);
    expect((await ns.complete(path, 'writer', wrong, user)).result).toBe(false);
    expect(await ns.abandonBlock(path, 'writer', wrong.blockId, wrong.generationStamp, user)).toBe(false);
    await expect(ns.complete(path, 'writer', { ...block, numBytes: 1025n }, user)).rejects.toThrow(/block group size/);
    await expect(ns.updatePipeline(block, { ...block, generationStamp: block.generationStamp }, 'writer'))
      .rejects.toThrow(/Invalid HDFS pipeline update/);
    await ns.fsync(path, 'writer', 512n, user);
    await ns.complete(path, 'writer', { ...block, numBytes: 512n }, user);
    await ns.append(path, 'writer', user, 'localhost', true);
    const previous = { ...block, numBytes: 512n };
    await expect(ns.addBlock(path, 'writer', { ...previous, numBytes: 511n }, user)).rejects.toThrow(/length/);
    expect((await ns.complete(path, 'writer', { ...previous, numBytes: 511n }, user)).result).toBe(false);
    const next = await ns.addBlock(path, 'writer', previous, user);
    expect(await ns.abandonBlock(path, 'writer', next.block.blockId, next.block.generationStamp, user)).toBe(true);
    expect((await ns.complete(path, 'writer', previous, user)).result).toBe(true);
    expect((await ns.getEntryWithSymlinkResolution(path, user)).entry.length).toBe(512n);
  });
});
