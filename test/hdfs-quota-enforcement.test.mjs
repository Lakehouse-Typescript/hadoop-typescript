import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { QuotaExceededException, XAttrNamespace } from '../src/common/fs/index.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import { HDFS_QUOTA_DONT_SET, HDFS_QUOTA_RESET } from '../src/hdfs/protocol/quota-constants.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const root = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 64n,
  clientName: 'writer', clientMachine: 'localhost' };

async function withNamespace(run, configuration) {
  const path = await mkdtemp(join(tmpdir(), 'hdfs-quota-'));
  try {
    const ns = new HdfsNamespace(path, { configuration });
    await ns.initialize();
    await run(ns, path);
  } finally { await rm(path, { recursive: true, force: true }); }
}

it('rolls back mutations that exceed namespace and space quotas', () => withNamespace(async ns => {
  await ns.mkdirs('/data', directory, root);
  await ns.setQuota('/data', 2n, 100n, root);
  await ns.createFile('/data/file', file, root);
  const { block } = await ns.addBlock('/data/file', 'writer', undefined, root);
  expect((await ns.complete('/data/file', 'writer', { ...block, numBytes: 40n }, root)).result).toBe(true);
  await expect(ns.mkdirs('/data/extra', directory, root)).rejects.toThrow(QuotaExceededException);
  expect(await ns.getEntryWithSymlinkResolution('/data/extra', root)).toEqual({});
  await ns.setQuota('/data', 4n, HDFS_QUOTA_DONT_SET, root);
  await ns.createFile('/data/second', file, root);
  await expect(ns.addBlock('/data/second', 'writer', undefined, root)).rejects.toThrow(/Space quota/);
  const second = (await ns.getEntryWithSymlinkResolution('/data/second', root)).entry;
  expect(second.blocks).toEqual([]);
  await ns.setQuota('/data', HDFS_QUOTA_DONT_SET, 128n, root);
  const next = await ns.addBlock('/data/second', 'writer', undefined, root);
  await ns.complete('/data/second', 'writer', { ...next.block, numBytes: 20n }, root);
  expect((await ns.getQuotaUsage('/data', root)).getSpaceConsumed()).toBe(60n);
  await ns.delete('/data/file', false, root);
  expect((await ns.getQuotaUsage('/data', root)).getSpaceConsumed()).toBe(20n);
}));

it('enforces storage-type quotas and releases them on policy changes', () => withNamespace(async ns => {
  await ns.mkdirs('/data', directory, root);
  await ns.setStoragePolicy('/data', 12, root);
  await ns.setQuota('/data', HDFS_QUOTA_DONT_SET, 32n, root, HdfsStorageType.SSD);
  await ns.createFile('/data/file', file, root);
  await expect(ns.addBlock('/data/file', 'writer', undefined, root)).rejects.toThrow(/Storage type quota/);
  expect((await ns.getEntryWithSymlinkResolution('/data/file', root)).entry.blocks).toEqual([]);
  await ns.setStoragePolicy('/data/file', 7, root);
  const { block } = await ns.addBlock('/data/file', 'writer', undefined, root);
  await ns.complete('/data/file', 'writer', { ...block, numBytes: 24n }, root);
  expect((await ns.getStoragePolicyForBlockAllocation('/data/file', root)).name).toBe('HOT');
  expect((await ns.getQuotaUsage('/data', root)).getStorageTypeQuotaInfos()
    .find(info => info.type === HdfsStorageType.SSD).consumed).toBe(0n);
  await ns.setQuota('/data', HDFS_QUOTA_DONT_SET, HDFS_QUOTA_RESET, root, HdfsStorageType.SSD);
  await ns.setStoragePolicy('/data/file', 0, root);
  expect((await ns.getStoragePolicy('/data/file', root)).name).toBe('ALL_SSD');
}));

it('accounts for inherited and snapshot storage policies by replica type', () => withNamespace(async ns => {
  await ns.mkdirs('/data/sub', directory, root);
  await ns.setStoragePolicy('/data', 10, root);
  await ns.createFile('/data/sub/file', { ...file, replication: 3 }, root);
  const { block } = await ns.addBlock('/data/sub/file', 'writer', undefined, root);
  await ns.complete('/data/sub/file', 'writer', { ...block, numBytes: 30n }, root);
  const usage = async path => {
    const summary = await ns.getContentSummary(path, root);
    return [HdfsStorageType.DISK, HdfsStorageType.SSD, HdfsStorageType.ARCHIVE].map(type => summary.getTypeConsumed(type));
  };
  expect(await usage('/data/sub')).toEqual([60n, 30n, 0n]);
  await ns.allowSnapshot('/data', root);
  await ns.createSnapshot('/data', 'before', root);
  await ns.setStoragePolicy('/data', 2, root);
  expect(await usage('/data/sub')).toEqual([0n, 0n, 90n]);
  expect(await usage('/data/.snapshot/before/sub')).toEqual([60n, 30n, 0n]);
  await ns.delete('/data/sub/file', false, root);
  expect(await usage('/data')).toEqual([60n, 30n, 0n]);
  await ns.deleteSnapshot('/data', 'before', root);
  expect(await usage('/data')).toEqual([0n, 0n, 0n]);
}));

it('rejects policy changes that would exceed a storage-type quota', () => withNamespace(async ns => {
  await ns.mkdirs('/data', directory, root);
  await ns.createFile('/data/file', file, root);
  const { block } = await ns.addBlock('/data/file', 'writer', undefined, root);
  await ns.complete('/data/file', 'writer', { ...block, numBytes: 30n }, root);
  await ns.setQuota('/data', HDFS_QUOTA_DONT_SET, 20n, root, HdfsStorageType.SSD);
  await expect(ns.setStoragePolicy('/data', 12, root)).rejects.toThrow(/Storage type quota/);
  expect((await ns.getStoragePolicy('/data/file', root)).name).toBe('HOT');
  expect((await ns.getQuotaUsage('/data', root)).getTypeConsumed(HdfsStorageType.DISK)).toBe(0n);
  await ns.setStoragePolicy('/data', 7, root);
  expect((await ns.getQuotaUsage('/data', root)).getTypeConsumed(HdfsStorageType.DISK)).toBe(30n);
}));

it('keeps storage policies separate for snapshots with reused paths', () => withNamespace(async ns => {
  await ns.mkdirs('/data', directory, root);
  await ns.setStoragePolicy('/data', 10, root);
  await ns.allowSnapshot('/data', root);
  const create = async (length, replication) => {
    await ns.createFile('/data/file', { ...file, replication }, root);
    const { block } = await ns.addBlock('/data/file', 'writer', undefined, root);
    await ns.complete('/data/file', 'writer', { ...block, numBytes: length }, root);
  };
  await create(30n, 3);
  await ns.createSnapshot('/data', 'first', root);
  await ns.delete('/data/file', false, root);
  await ns.setStoragePolicy('/data', 2, root);
  await create(20n, 1);
  await ns.createSnapshot('/data', 'second', root);
  const summary = await ns.getContentSummary('/data', root);
  expect([HdfsStorageType.DISK, HdfsStorageType.SSD, HdfsStorageType.ARCHIVE]
    .map(type => summary.getTypeConsumed(type))).toEqual([60n, 30n, 20n]);
}));

it('recovers pending storage-policy requests and skips removed entries', async () => {
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.storage.policy.satisfier.mode', 'external');
  configuration.set('dfs.storage.policy.satisfier.max.outstanding.paths', '2');
  await withNamespace(async (ns, path) => {
    await ns.mkdirs('/data/first', directory, root);
    await ns.mkdirs('/data/second', directory, root);
    await ns.satisfyStoragePolicy('/data/first', root);
    await ns.satisfyStoragePolicy('/data/first', root);
    await ns.satisfyStoragePolicy('/data/second', root);
    await expect(ns.satisfyStoragePolicy('/data', root)).rejects.toThrow(/queue limit/);
    await ns.removeXAttr('/data/first', { namespace: XAttrNamespace.USER, name: 'hdfs.sps' }, root);
    const secondId = (await ns.getEntryWithSymlinkResolution('/data/second', root)).entry.fileId;
    expect(await ns.getNextSPSPath(root)).toBe(secondId);
    expect(await ns.getNextSPSPath(root)).toBeUndefined();
    const restored = new HdfsNamespace(path, { configuration });
    await restored.initialize();
    expect(await restored.getNextSPSPath(root)).toBe(secondId);
    await restored.removeXAttr('/data/second', { namespace: XAttrNamespace.USER, name: 'hdfs.sps' }, root);
    expect(await restored.getNextSPSPath(root)).toBeUndefined();
  }, configuration);
});
