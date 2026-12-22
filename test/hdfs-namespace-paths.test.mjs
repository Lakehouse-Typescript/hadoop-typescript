import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import { HDFS_QUOTA_DONT_SET, HDFS_QUOTA_RESET } from '../src/hdfs/protocol/quota-constants.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const rootUser = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const user03 = { name: 'user03', groups: ['staff'], isSuperuser: false, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };
const names = page => page.entries.map(entry => entry.path.split('/').at(-1));

async function withNamespace(configuration, run) {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-paths-'));
  try {
    const ns = new HdfsNamespace(root, { configuration });
    await ns.initialize();
    await run(ns);
  } finally { await rm(root, { recursive: true, force: true }); }
}

async function makeFile(ns, path) {
  await ns.createFile(path, file, rootUser);
  expect((await ns.complete(path, 'writer', undefined, rootUser)).result).toBe(true);
}

it('resolves inode paths after renames and generates snapshot names', async () => {
  await withNamespace(undefined, async ns => {
    await ns.mkdirs('/data/sub', directory, rootUser);
    await ns.mkdirs('/other', directory, rootUser);
    await makeFile(ns, '/data/sub/file');
    const dirId = (await ns.get('/data/sub', rootUser)).fileId;
    const fileId = (await ns.get('/data/sub/file', rootUser)).fileId;
    const inode = id => `/.reserved/.inodes/${id}`;
    expect((await ns.get(`${inode(dirId)}/file`, rootUser)).fileId).toBe(fileId);
    await ns.rename('/data/sub', '/data/renamed', rootUser);
    expect((await ns.get(inode(fileId), rootUser)).path).toBe('/data/renamed/file');
    await ns.setPermission(`${inode(dirId)}/file`, 0o600, rootUser);
    expect((await ns.get('/data/renamed/file', rootUser)).permission).toBe(0o600);
    await expect(ns.get(inode('invalid'), rootUser)).rejects.toThrow(/Invalid inode path/);
    await expect(ns.get(inode('9223372036854775808'), rootUser)).rejects.toThrow(/Invalid inode path/);

    await ns.allowSnapshot('/data', rootUser);
    await ns.allowSnapshot('/other', rootUser);
    const snapshot = await ns.createSnapshot('/data', undefined, rootUser);
    expect(snapshot).toMatch(/^\/data\/\.snapshot\/s\d{8}-\d{6}\.\d{3}$/);
    expect((await ns.get(`${snapshot}/renamed/file`, rootUser)).fileId).toBe(fileId);
    await ns.delete('/data/renamed/file', false, rootUser);
    await expect(ns.get(inode(fileId), rootUser)).rejects.toThrow(/does not exist/);
    expect((await ns.get(`${snapshot}/renamed/file`, rootUser)).fileId).toBe(fileId);
  });
});

it('lists and resolves snapshot paths independently of subsequent live changes', async () => {
  await withNamespace(undefined, async ns => {
    await ns.mkdirs('/data/sub', directory, rootUser);
    await makeFile(ns, '/data/alpha');
    await makeFile(ns, '/data/sub/file');
    await ns.createSymlink('/data/link', '/data/sub', directory, rootUser);
    await ns.allowSnapshot('/data', rootUser);
    await ns.createSnapshot('/data', 'z-last', rootUser);
    await ns.createSnapshot('/data', 'a-first', rootUser);
    await ns.rename('/data/alpha', '/data/renamed', rootUser);
    await ns.delete('/data/link', false, rootUser);

    const list = (path, cursor = '', limit = 100) => ns.listChildren(path, Buffer.from(cursor), limit, rootUser);
    const first = await list('/data/.snapshot', '', 1);
    expect(names(first)).toEqual(['a-first']);
    expect(first.remainingEntries).toBe(1);
    expect(names(await list('/data/.snapshot', 'a-first', 1))).toEqual(['z-last']);
    const page = await list('/data/.snapshot/a-first', 'alpha', 1);
    expect(names(page)).toEqual(['link']);
    expect(page.remainingEntries).toBe(1);
    expect((await list('/data/.snapshot/a-first/alpha')).targetIsFile).toBe(true);
    expect(await list('/data/.snapshot/missing')).toBeUndefined();
    expect(names(await list('/data'))).toEqual(['renamed', 'sub']);

    const snapshotLink = '/data/.snapshot/a-first/link';
    expect(await ns.getLinkTarget(snapshotLink, rootUser)).toBe('/data/sub');
    expect((await ns.getEntryWithSymlinkResolution(snapshotLink, rootUser, true)).entry.symlink).toBe('/data/sub');
    expect((await ns.getEntryWithSymlinkResolution(snapshotLink + '/file', rootUser)).symlink)
      .toEqual({ path: snapshotLink, target: '/data/sub', remainingPath: 'file' });
    expect((await ns.getEntryWithSymlinkResolution('/data/.snapshot/a-first/sub/file', rootUser)).entry.path)
      .toBe('/data/.snapshot/a-first/sub/file');
    expect(await ns.getEntryWithSymlinkResolution('/data/.snapshot/a-first/alpha/child', rootUser)).toEqual({});
    await expect(ns.getEntryWithSymlinkResolution('/data/.snapshot/a-first/alpha/child', rootUser, false, true))
      .rejects.toThrow(/not a directory/);
    await expect(ns.getLinkTarget('/data/.snapshot/a-first/alpha', rootUser)).rejects.toThrow(/not a symbolic link/);
    await ns.renameSnapshot('/data', 'a-first', 'b-renamed', rootUser);
    await ns.deleteSnapshot('/data', 'z-last', rootUser);
    expect(names(await list('/data/.snapshot'))).toEqual(['b-renamed']);
    await expect(ns.disallowSnapshot('/data', rootUser)).rejects.toThrow(/has snapshots/);
    await ns.deleteSnapshot('/data', 'b-renamed', rootUser);
    await ns.disallowSnapshot('/data', rootUser);
  });
});

it('applies ownership, replication and traversal rules to live paths and links', async () => {
  await withNamespace(undefined, async ns => {
    await ns.mkdirs('/data/sub', directory, rootUser);
    await makeFile(ns, '/data/sub/file');
    await ns.createSymlink('/data/link', '/data/sub', directory, rootUser);
    expect((await ns.getEntryWithSymlinkResolution('/data/link/file', rootUser)).symlink)
      .toEqual({ path: '/data/link', target: '/data/sub', remainingPath: 'file' });
    expect((await ns.getEntryWithSymlinkResolution('/data/link', rootUser, true)).entry.symlink).toBe('/data/sub');
    expect(await ns.getLinkTarget('/data/link', rootUser)).toBe('/data/sub');
    expect(await ns.setReplication('/data/link/file', 2, rootUser, 1, 5)).toEqual({
      result: false, symlink: { path: '/data/link', target: '/data/sub', remainingPath: 'file' },
    });
    expect(await ns.setReplication('/data/sub/file', 2, rootUser, 1, 5)).toEqual({ result: true });
    expect(await ns.setReplication('/data/missing', 2, rootUser, 1, 5)).toEqual({ result: false });
    expect(await ns.setReplication('/data/sub', 2, rootUser, 1, 5)).toEqual({ result: false });
    await expect(ns.setReplication('/data/sub/file', 0, rootUser, 1, 5)).rejects.toThrow(/minimum/);
    await expect(ns.setReplication('/data/sub/file', 6, rootUser, 1, 5)).rejects.toThrow(/maximum/);
    await expect(ns.setReplication('/data/sub/file', 1, rootUser, 3, 2)).rejects.toThrow(/limits/);
    await expect(ns.setOwner('/data/sub/file', 'user03', undefined, user03)).rejects.toThrow();
    await ns.setOwner('/data/sub/file', 'user03', 'staff', rootUser);
    await ns.setOwner('/data/sub/file', undefined, 'staff', user03);
    await expect(ns.setOwner('/data/sub/file', 'user06', undefined, user03)).rejects.toThrow();
    await expect(ns.setOwner('/data/sub/file', undefined, 'other', user03)).rejects.toThrow();
    await expect(ns.setOwner('/data/sub/file', '', undefined, rootUser)).rejects.toThrow(/empty/);
    await ns.setPermission('/data/sub', 0o700, rootUser);
    await expect(ns.getEntryWithSymlinkResolution('/data/sub/file', user03)).rejects.toThrow();
    await expect(ns.listChildren('/data/sub', Buffer.alloc(0), 10, user03)).rejects.toThrow();
    await expect(ns.createSymlink('/data/bad', '/.reserved/x', directory, rootUser)).rejects.toThrow(/Invalid/);
    await expect(ns.createSymlink('/data/bad', '', directory, rootUser)).rejects.toThrow(/Invalid/);
  });
});

it('updates, preserves and resets namespace and storage quotas with permission checks', async () => {
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.permissions.allow.owner.set.quota', 'true');
  await withNamespace(configuration, async ns => {
    await ns.mkdirs('/data/sub', directory, rootUser);
    await ns.setOwner('/data', 'user03', 'staff', rootUser);
    await ns.setQuota('/data/sub', 30n, 4096n, user03);
    await ns.setQuota('/data/sub', HDFS_QUOTA_DONT_SET, 2048n, rootUser, HdfsStorageType.SSD);
    await ns.setQuota('/data/sub', HDFS_QUOTA_DONT_SET, HDFS_QUOTA_DONT_SET, rootUser, HdfsStorageType.SSD);
    const usage = await ns.getQuotaUsage('/data/sub', rootUser);
    expect(usage.getQuota()).toBe(30n);
    expect(usage.getSpaceQuota()).toBe(4096n);
    expect(usage.getStorageTypeQuotaInfos().find(info => info.type === HdfsStorageType.SSD).quota).toBe(2048n);
    await expect(ns.setQuota('/data/sub', 10n, 100n, rootUser, HdfsStorageType.SSD)).rejects.toThrow(/namespace quota/);
    await expect(ns.setQuota('/data/sub', HDFS_QUOTA_DONT_SET, 100n, rootUser, HdfsStorageType.RAM_DISK))
      .rejects.toThrow(/does not support quotas/);
    await expect(ns.setQuota('/data/sub', -2n, 0n, rootUser)).rejects.toThrow(/Invalid/);
    await expect(ns.setQuota('/data/sub', 1n, 1n, { ...user03, name: 'user06' })).rejects.toThrow();
    await ns.setQuota('/data/sub', HDFS_QUOTA_DONT_SET, HDFS_QUOTA_RESET, rootUser, HdfsStorageType.SSD);
    await ns.setQuota('/data/sub', HDFS_QUOTA_RESET, HDFS_QUOTA_RESET, rootUser);
    expect((await ns.getQuotaUsage('/data/sub', rootUser)).getQuota()).toBe(-1n);
  });
});

it('rejects storage quotas when the feature is disabled', async () => {
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.quota.by.storagetype.enabled', 'false');
  await withNamespace(configuration, async ns => {
    await ns.mkdirs('/data', directory, rootUser);
    await expect(ns.setQuota('/data', HDFS_QUOTA_DONT_SET, 100n, rootUser, HdfsStorageType.DISK))
      .rejects.toThrow(/disabled/);
  });
});
