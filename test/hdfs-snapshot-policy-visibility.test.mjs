import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsAction } from '../src/common/fs/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const rootUser = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const reader = { name: 'reader', groups: ['staff'], isSuperuser: false, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };

it('resolves snapshot storage policies and checks permissions for scoped diffs', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-snapshot-policy-'));
  const configuration = new HdfsConfiguration();
  const ns = new HdfsNamespace(root, { configuration });
  try {
    await ns.initialize();
    await ns.mkdirs('/data/visible', directory, rootUser);
    await ns.mkdirs('/data/private', { ...directory, permission: 0o700 }, rootUser);
    await ns.createFile('/data/visible/file', file, rootUser);
    await ns.complete('/data/visible/file', 'writer', undefined, rootUser);
    await ns.setStoragePolicy('/data', 2, rootUser);
    await ns.allowSnapshot('/data', rootUser);
    await ns.createSnapshot('/data', 's0', rootUser);
    await ns.setStoragePolicy('/data', 7, rootUser);
    expect((await ns.getStoragePolicy('/data/visible/file', rootUser)).name).toBe('HOT');
    expect((await ns.getStoragePolicy('/data/.snapshot/s0/visible/file', rootUser)).name).toBe('COLD');
    await expect(ns.getStoragePolicy('/data/.snapshot', rootUser)).rejects.toThrow(/does not exist/);
    await expect(ns.setStoragePolicy('/data/visible/file', 15, rootUser)).rejects.toThrow(/LAZY_PERSIST/);
    await ns.createFile('/data/visible/lazy', { ...file, storagePolicy: 'LAZY_PERSIST' }, rootUser);
    await ns.complete('/data/visible/lazy', 'writer', undefined, rootUser);
    await expect(ns.setStoragePolicy('/data/visible/lazy', 7, rootUser)).rejects.toThrow(/LAZY_PERSIST/);
    for (let i = 1; i <= 5; i++) {
      await ns.setPermission('/data/visible/file', 0o600 + i, rootUser);
      await ns.createSnapshot('/data', 's' + i, rootUser);
    }
    await expect(ns.getSnapshotDiffReport('/data', 's0', 's1', reader)).rejects.toThrow(/Permission denied/);
    const diff = await ns.getSnapshotDiffReport('/data/visible', 's0', 's1', reader);
    expect(diff.entries.length).toBeGreaterThan(0);
    for (let i = 1; i <= 5; i++) {
      expect((await ns.getSnapshotDiffReport('/data', 's0', 's' + i, rootUser)).entries.length).toBeGreaterThan(0);
    }
    configuration.set('dfs.namenode.snapshotdiff.allow.snap-root-descendant', 'false');
    await expect(ns.getSnapshotDiffReport('/data/visible', 's0', 's1', rootUser)).rejects.toThrow(/snapshot root/);
    await ns.createSymlink('/data/alias', 'visible', directory, rootUser);
    await expect(ns.checkAccess('/data/alias/file', FsAction.READ, reader)).resolves.toBeUndefined();
    await expect(ns.getBlockLocations('/data/alias/file', 0n, 1n, rootUser)).rejects.toThrow(/\/data\/visible\/file/);
    await ns.createSymlink('/data/loop1', 'loop2', directory, rootUser);
    await ns.createSymlink('/data/loop2', 'loop1', directory, rootUser);
    await expect(ns.checkAccess('/data/loop1', FsAction.READ, reader)).rejects.toThrow(/Too many symbolic links/);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('exposes the source block while a snapshotted file is being truncated', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-truncate-locations-'));
  const ns = new HdfsNamespace(root);
  try {
    await ns.initialize();
    await ns.mkdirs('/data', directory, rootUser);
    await ns.createFile('/data/file', file, rootUser);
    const first = (await ns.addBlock('/data/file', 'writer', undefined, rootUser)).block;
    const second = (await ns.addBlock('/data/file', 'writer', { ...first, numBytes: 1024n }, rootUser)).block;
    await ns.complete('/data/file', 'writer', { ...second, numBytes: 600n }, rootUser);
    await ns.allowSnapshot('/data', rootUser);
    await ns.createSnapshot('/data', 'before', rootUser);
    expect((await ns.truncate('/data/file', 1400n, 'truncate', 'localhost', rootUser)).result).toBe(false);
    const locations = await ns.getBlockLocations('/data/file', 0n, 1400n, rootUser);
    expect(locations.blocks).toHaveLength(1);
    expect(locations.entry.blocks.at(-1)).toMatchObject({ blockId: second.blockId,
      generationStamp: second.generationStamp, numBytes: 376n, complete: false });
    await expect(ns.getBlockLocations('/data/file', -1n, 1n, rootUser)).rejects.toThrow(/negative/);
    await expect(ns.getBlockLocations('/data', 0n, 1n, rootUser)).rejects.toThrow(/regular file/);
    await expect(ns.getBlockLocations('/data/missing', 0n, 1n, rootUser)).rejects.toThrow(/does not exist/);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('keeps inherited erasure coding policies in snapshot directories and files', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-snapshot-ec-'));
  const ns = new HdfsNamespace(root);
  try {
    await ns.initialize();
    await ns.mkdirs('/data/sub', directory, rootUser);
    await ns.updateErasureCodingPolicy('RS-3-2-1024k', 'enable');
    await ns.setErasureCodingPolicy('/data', 'RS-3-2-1024k', rootUser);
    await ns.createFile('/data/sub/file', file, rootUser);
    await ns.complete('/data/sub/file', 'writer', undefined, rootUser);
    await ns.allowSnapshot('/data', rootUser);
    await ns.createSnapshot('/data', 'before', rootUser);
    await ns.setErasureCodingPolicy('/data', 'replication', rootUser);
    expect(await ns.getErasureCodingPolicy('/data/sub', rootUser)).toBeUndefined();
    expect((await ns.getErasureCodingPolicy('/data/.snapshot/before/sub', rootUser)).name).toBe('RS-3-2-1024k');
    expect((await ns.getErasureCodingPolicy('/data/.snapshot/before/sub/file', rootUser)).name).toBe('RS-3-2-1024k');
    expect((await ns.getErasureCodingPolicy('/data/sub/file', rootUser)).name).toBe('RS-3-2-1024k');
    await expect(ns.getErasureCodingPolicy('/data/.snapshot', rootUser)).rejects.toThrow(/does not exist/);
  } finally { await rm(root, { recursive: true, force: true }); }
});
