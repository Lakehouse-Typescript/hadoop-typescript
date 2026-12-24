import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { parseAclSpec, XAttrNamespace, XAttrSetFlag } from '../src/common/fs/index.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import { getHdfsBlockStoragePolicyByName } from '../src/hdfs/protocol/storage-policy.js';
import { HDFS_QUOTA_DONT_SET } from '../src/hdfs/protocol/quota-constants.js';
import { formatHdfsFsImageFileName } from '../src/hdfs/server/fsimage.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };

it('restores compressed FSImages and replays later edits without a JSON checkpoint', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-image-restore-'));
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.image.compress', 'true');
  try {
    const ns = new HdfsNamespace(root, { configuration });
    await ns.initialize();
    await ns.mkdirs('/data/sub', directory, user);
    await ns.createFile('/data/file', file, user);
    await ns.complete('/data/file', 'writer', undefined, user);
    await ns.createSymlink('/data/link', '/data/file', directory, user);
    await ns.modifyAclEntries('/data/file', parseAclSpec('user:user03:r--'), user);
    await ns.setXAttr('/data/file', { namespace: XAttrNamespace.USER, name: 'tag', value: Buffer.from('saved') },
      [XAttrSetFlag.CREATE], user);
    await ns.setQuota('/data', 100n, 100000n, user);
    await ns.setQuota('/data', HDFS_QUOTA_DONT_SET, 5000n, user, HdfsStorageType.SSD);
    await ns.allowSnapshot('/data', user);
    await ns.createSnapshot('/data', 'before', user);
    ns.setInSafeMode(true);
    expect(await ns.saveNamespace(0n, 0n)).toBe(true);
    ns.setInSafeMode(false);
    await ns.rename('/data/file', '/data/renamed', user);
    await rm(join(root, 'namespace.snapshot.json'));

    const restored = new HdfsNamespace(root, { configuration });
    await restored.initialize();
    expect((await restored.getStatus('/data/renamed', user, true)).owner).toBe('root');
    expect((await restored.getStatus('/data/.snapshot/before/file', user, true)).permission).toBe(0o644);
    expect(await restored.getLinkTarget('/data/.snapshot/before/link', user)).toBe('/data/file');
    expect((await restored.getAclStatus('/data/renamed', user)).entries.some(entry => entry.name === 'user03')).toBe(true);
    expect((await restored.getXAttrs('/data/renamed', undefined, user))[0].value.toString()).toBe('saved');
    const quota = await restored.getQuotaUsage('/data', user);
    expect(quota.getQuota()).toBe(100n);
    expect(quota.getStorageTypeQuotaInfos().find(info => info.type === HdfsStorageType.SSD).quota).toBe(5000n);
    expect((await restored.getSnapshotListing('/data', user)).map(snapshot => snapshot.name)).toEqual(['before']);

    const imageDir = join(root, 'fsimage-checkpoints');
    const marker = join(imageDir, 'CURRENT');
    const transaction = await readFile(marker, 'utf8');
    await writeFile(marker, 'invalid');
    await expect(new HdfsNamespace(root, { configuration }).initialize()).rejects.toThrow(/FSImage checkpoint/);
    await writeFile(marker, transaction);
    const image = join(imageDir, formatHdfsFsImageFileName(BigInt(transaction.trim())));
    await writeFile(image, Buffer.from('corrupt'));
    await expect(new HdfsNamespace(root, { configuration }).initialize()).rejects.toThrow(/FSImage checkpoint/);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('restores renamed and deleted snapshot inodes from an FSImage', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-image-history-'));
  const ns = new HdfsNamespace(root);
  const makeFile = async path => {
    await ns.createFile(path, file, user);
    await ns.complete(path, 'writer', undefined, user);
  };
  try {
    await ns.initialize();
    await ns.mkdirs('/data/sub', directory, user);
    for (const path of ['/data/old', '/data/deleted', '/data/changed']) await makeFile(path);
    await ns.setStoragePolicy('/data/changed', getHdfsBlockStoragePolicyByName('ALL_SSD').id, user);
    await ns.modifyAclEntries('/data/changed', parseAclSpec('user:user03:r--'), user);
    await ns.updateErasureCodingPolicy('RS-3-2-1024k', 'enable');
    await ns.createFile('/data/striped', { ...file, erasureCodingPolicy: 'RS-3-2-1024k' }, user);
    await ns.complete('/data/striped', 'writer', undefined, user);
    await ns.allowSnapshot('/data', user);
    await ns.createSnapshot('/data', 'before', user);
    await ns.rename('/data/old', '/data/sub/moved', user);
    await ns.delete('/data/deleted', false, user);
    await ns.setPermission('/data/changed', 0o600, user);
    await ns.setStoragePolicy('/data/changed', getHdfsBlockStoragePolicyByName('COLD').id, user);
    await ns.modifyAclEntries('/data/changed', parseAclSpec('user:user06:r--'), user);
    await ns.setPermission('/data/striped', 0o600, user);
    await ns.setXAttr('/data/changed', { namespace: XAttrNamespace.USER, name: 'tag', value: Buffer.from('updated') },
      [XAttrSetFlag.CREATE], user);
    await makeFile('/data/new');
    await ns.createSnapshot('/data', 'after', user);
    await ns.rename('/data/sub', '/data/renamed-sub', user);
    const expected = await ns.getSnapshotDiffReport('/data', 'before', 'after', user);
    ns.setInSafeMode(true);
    await ns.saveNamespace(0n, 0n);
    await rm(join(root, 'namespace.snapshot.json'));

    const restored = new HdfsNamespace(root);
    await restored.initialize();
    expect(await restored.getSnapshotDiffReport('/data', 'before', 'after', user)).toEqual(expected);
    expect((await restored.getStatus('/data/.snapshot/before/changed', user, true)).permission).toBe(0o644);
    expect((await restored.getStatus('/data/.snapshot/after/changed', user, true)).permission).toBe(0o640);
    expect((await restored.getStoragePolicy('/data/.snapshot/before/changed', user)).name).toBe('ALL_SSD');
    expect((await restored.getStoragePolicy('/data/.snapshot/after/changed', user)).name).toBe('COLD');
    expect((await restored.getAclStatus('/data/.snapshot/before/changed', user)).entries.some(entry => entry.name === 'user03')).toBe(true);
    expect((await restored.getAclStatus('/data/.snapshot/after/changed', user)).entries.some(entry => entry.name === 'user06')).toBe(true);
    expect((await restored.getErasureCodingPolicy('/data/.snapshot/before/striped', user)).name).toBe('RS-3-2-1024k');
    expect((await restored.getErasureCodingPolicy('/data/.snapshot/after/striped', user)).name).toBe('RS-3-2-1024k');
    expect((await restored.getXAttrs('/data/.snapshot/after/changed', undefined, user))[0].value.toString()).toBe('updated');
    expect((await restored.getStatus('/data/.snapshot/before/deleted', user, true)).directory).toBe(false);
    expect((await restored.getStatus('/data/.snapshot/after/sub/moved', user, true)).directory).toBe(false);
    expect((await restored.getStatus('/data/renamed-sub/moved', user, true)).directory).toBe(false);
  } finally { await rm(root, { recursive: true, force: true }); }
}, 60_000);
