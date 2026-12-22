import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';

const rootUser = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const reader = { name: 'reader', groups: ['users'], isSuperuser: false, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 2, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };

it('accounts for live, snapshot-only and in-progress blocks across renamed directories', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-summary-'));
  const ns = new HdfsNamespace(root);
  const create = async (path, length) => {
    await ns.createFile(path, file, rootUser);
    const { block } = await ns.addBlock(path, 'writer', undefined, rootUser);
    await ns.complete(path, 'writer', { ...block, numBytes: BigInt(length) }, rootUser);
  };
  try {
    await ns.initialize();
    await ns.mkdirs('/data/sub', directory, rootUser);
    await create('/data/kept', 100);
    await create('/data/sub/deleted', 200);
    await ns.setQuota('/data', 100n, 10000n, rootUser);
    await ns.allowSnapshot('/data', rootUser);
    await ns.createSnapshot('/data', 'first', rootUser);
    await ns.setReplication('/data/kept', 3, rootUser, 1, 5);
    await ns.delete('/data/sub/deleted', false, rootUser);
    await create('/data/new', 50);
    await ns.createSnapshot('/data', 'second', rootUser);
    await ns.rename('/data/sub', '/data/renamed', rootUser);
    const summary = await ns.getContentSummary('/data', rootUser);
    expect([summary.getLength(), summary.getFileCount(), summary.getDirectoryCount()]).toEqual([350n, 3n, 2n]);
    expect([summary.getSnapshotLength(), summary.getSnapshotFileCount(), summary.getSnapshotSpaceConsumed()])
      .toEqual([200n, 1n, 400n]);
    expect(summary.getSpaceConsumed()).toBe(800n);
    expect(summary.getTypeConsumed(HdfsStorageType.DISK)).toBe(800n);
    expect(summary.getQuota()).toBe(100n);
    const historical = await ns.getContentSummary('/data/.snapshot/first', rootUser);
    expect([historical.getLength(), historical.getSpaceConsumed()]).toEqual([300n, 600n]);
    expect((await ns.getContentSummary('/data/.snapshot', rootUser)).getFileCount()).toBe(4n);
    expect((await ns.getContentSummary('/data/renamed', rootUser)).getSnapshotFileCount()).toBe(1n);

    await ns.createFile('/data/open', file, rootUser);
    const { block } = await ns.addBlock('/data/open', 'writer', undefined, rootUser);
    await ns.fsync('/data/open', 'writer', 10n, rootUser);
    expect((await ns.getContentSummary('/data/open', rootUser)).getSpaceConsumed()).toBe(2048n);
    await ns.complete('/data/open', 'writer', { ...block, numBytes: 10n }, rootUser);
    expect((await ns.getContentSummary('/data/open', rootUser)).getSpaceConsumed()).toBe(20n);
  } finally { await rm(root, { recursive: true, force: true }); }
}, 30_000);

it('checks access to live and snapshot summary trees', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-summary-access-'));
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.permissions.ContentSummary.subAccess', 'true');
  const ns = new HdfsNamespace(root, { configuration });
  try {
    await ns.initialize();
    await ns.mkdirs('/data/private', directory, rootUser);
    await ns.setPermission('/data/private', 0o700, rootUser);
    await ns.allowSnapshot('/data', rootUser);
    await ns.createSnapshot('/data', 'private', rootUser);
    await expect(ns.getContentSummary('/data', reader)).rejects.toThrow();
    await expect(ns.getContentSummary('/data/.snapshot', reader)).rejects.toThrow();
    await expect(ns.getContentSummary('/data/.snapshot/private', reader)).rejects.toThrow();
    await expect(ns.getContentSummary('/data/.snapshot/missing', rootUser)).rejects.toThrow();
    await ns.setPermission('/data/private', 0o755, rootUser);
    await expect(ns.getContentSummary('/data', reader)).rejects.toThrow();
    expect((await ns.getContentSummary('/data', rootUser)).getDirectoryCount()).toBe(2n);
  } finally { await rm(root, { recursive: true, force: true }); }
});
