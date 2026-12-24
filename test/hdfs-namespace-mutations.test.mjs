import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { XAttrNamespace as Namespace, XAttrSetFlag as Flag, defaultXAttrSetFlags } from '../src/common/fs/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const root = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const user = { name: 'user03', groups: [], isSuperuser: false, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };

async function withNamespace(run, options = {}) {
  const path = await mkdtemp(join(tmpdir(), 'namespace-mutations-'));
  try {
    const ns = new HdfsNamespace(path, { maximumXAttrsPerInode: 2, ...options });
    await ns.initialize();
    await ns.mkdirs('/data', directory, root);
    await run(ns);
  } finally { await rm(path, { recursive: true, force: true }); }
}

it('validates policy changes and striped file operations', () => withNamespace(async ns => {
  await createFile(ns, '/data/file');
  await ns.createSymlink('/data/link', '/data/file', directory, root);
  await expect(ns.setStoragePolicy('/data/link', 7, root)).rejects.toThrow('/data/file');
  await expect(ns.setStoragePolicy('/data/file', 99, root)).rejects.toThrow(/Unknown HDFS storage policy/);
  await expect(ns.unsetErasureCodingPolicy('/data', root)).rejects.toThrow(/explicitly set/);
  await expect(ns.setErasureCodingPolicy('/data', 'unknown', root)).rejects.toThrow(/not enabled/);
  await expect(ns.updateErasureCodingPolicy('RS-3-2-1024k', 'remove')).rejects.toThrow(/System/);
  await expect(ns.updateErasureCodingPolicy('unknown', 'enable')).rejects.toThrow(/does not exist/);
  await ns.updateErasureCodingPolicy('RS-3-2-1024k', 'enable');
  await ns.updateErasureCodingPolicy('RS-3-2-1024k', 'enable');
  await expect(ns.setErasureCodingPolicy('/data/file', 'RS-3-2-1024k', root)).rejects.toThrow(/director/);
  await ns.setErasureCodingPolicy('/data', 'RS-3-2-1024k', root);
  await ns.setErasureCodingPolicy('/data', 'RS-3-2-1024k', root);
  await createFile(ns, '/data/striped');
  await expect(ns.append('/data/striped', 'writer', root)).rejects.toThrow(/new block group/);
  await ns.append('/data/striped', 'writer', root, 'localhost', true);
  await ns.complete('/data/striped', 'writer', undefined, root);
  await expect(ns.truncate('/data/striped', 0n, 'writer', 'localhost', root)).rejects.toThrow(/Striped block/);
  await expect(ns.truncate('/data/file', -1n, 'writer', 'localhost', root)).rejects.toThrow(/Invalid HDFS truncate length/);
  await expect(ns.truncate('/data/file', 1n, 'writer', 'localhost', root)).rejects.toThrow(/larger/);
  await ns.unsetErasureCodingPolicy('/data', root);
  await ns.updateErasureCodingPolicy('RS-3-2-1024k', 'disable');
}));

it('enforces storage satisfier permissions and queue limits', () => {
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.storage.policy.satisfier.mode', 'external')
    .set('dfs.storage.policy.satisfier.max.outstanding.paths', '1')
    .set('dfs.storage.policy.permissions.superuser-only', 'true');
  return withNamespace(async ns => {
    await expect(ns.setStoragePolicy('/data', 7, user)).rejects.toThrow(/Superuser privilege is required/);
    await expect(ns.getNextSPSPath(user)).rejects.toThrow(/Superuser privilege is required/);
    await createFile(ns, '/data/empty');
    await ns.satisfyStoragePolicy('/data/empty', root);
    expect(await ns.getNextSPSPath(root)).toBeUndefined();
    await ns.createFile('/data/file', file, root);
    const { block } = await ns.addBlock('/data/file', 'writer', undefined, root);
    await ns.complete('/data/file', 'writer', { ...block, numBytes: 100n }, root);
    await ns.satisfyStoragePolicy('/data/file', root);
    await expect(ns.satisfyStoragePolicy('/data', root)).rejects.toThrow(/queue limit/);
    expect(await ns.getNextSPSPath(root)).toBeDefined();
    expect(await ns.getNextSPSPath(root)).toBeUndefined();
  }, { configuration });
});

async function createFile(ns, path, encryption) {
  await ns.createFile(path, encryption === undefined ? file : { ...file, encryption }, root);
  await ns.complete(path, 'writer', undefined, root);
}

it('validates file creation before replacing an existing entry', () => withNamespace(async ns => {
  await createFile(ns, '/data/file');
  const original = (await ns.getEntryWithSymlinkResolution('/data/file', root)).entry;
  const create = options => ns.createFile('/data/file', { ...file, overwrite: true, ...options }, root);
  await expect(create({ storagePolicy: 'unknown' })).rejects.toThrow(/block policy/);
  await expect(create({ erasureCodingPolicy: 'unknown' })).rejects.toThrow(/not enabled/);
  await expect(create({ replication: 0 })).rejects.toThrow(/replication factor/);
  await expect(create({ blockSize: 0n })).rejects.toThrow(/block size/);
  await expect(create({ clientName: '' })).rejects.toThrow(/client name/);
  await expect(ns.createFile('/data/file', file, root)).rejects.toThrow(/already exists/);
  await expect(ns.createFile('/data', { ...file, overwrite: true }, root)).rejects.toThrow(/already exists as a directory/);
  expect((await ns.getEntryWithSymlinkResolution('/data/file', root)).entry.fileId).toBe(original.fileId);
  const replacement = await create({});
  expect(replacement.overwritten.fileId).toBe(original.fileId);
  expect(replacement.entry.fileId).not.toBe(original.fileId);
  await expect(create({ overwrite: false })).rejects.toThrow(/already being written/);
  const again = await create({});
  expect(again.overwritten).toMatchObject({ fileId: replacement.entry.fileId, underConstruction: true });
  await ns.complete('/data/file', 'writer', undefined, root);
}));

it('enforces attribute creation, replacement, limits, and protected names', () => withNamespace(async ns => {
  await createFile(ns, '/data/file');
  const attr = name => ({ namespace: Namespace.USER, name, value: Buffer.from('value') });
  await expect(ns.setXAttr('/data/missing', attr('a'), defaultXAttrSetFlags, root)).rejects.toThrow(/does not exist/);
  await expect(ns.setXAttr('/data/file', attr('a'), [Flag.REPLACE], root)).rejects.toThrow(/does not exist/);
  await ns.setXAttr('/data/file', attr('a'), [Flag.CREATE], root);
  await expect(ns.setXAttr('/data/file', attr('a'), [Flag.CREATE], root)).rejects.toThrow(/already exists/);
  await ns.setXAttr('/data/file', { ...attr('a'), value: Buffer.from('updated') }, [Flag.REPLACE], root);
  await ns.setXAttr('/data/file', attr('b'), [Flag.CREATE], root);
  await expect(ns.setXAttr('/data/file', attr('c'), [Flag.CREATE], root)).rejects.toThrow(/exceed limit/);
  expect((await ns.getXAttrs('/data/file', [attr('a')], root))[0].value.toString()).toBe('updated');
  await ns.removeXAttr('/data/file', attr('b'), root);
  await expect(ns.removeXAttr('/data/file', attr('b'), root)).rejects.toThrow(/No matching/);
  expect(await ns.getXAttrs('/.reserved/raw/data/file', undefined, user)).toEqual([{ ...attr('a'), value: Buffer.from('updated') }]);
  await expect(ns.setXAttr('/data/file', { namespace: Namespace.TRUSTED, name: 'tag' }, defaultXAttrSetFlags, user))
    .rejects.toThrow(/permission/);
  const unreadable = { namespace: Namespace.SECURITY, name: 'hdfs.unreadable.by.superuser' };
  await expect(ns.setXAttr('/data/file', { ...unreadable, value: Buffer.from('x') }, defaultXAttrSetFlags, root))
    .rejects.toThrow(/cannot have a value/);
  await expect(ns.setXAttr('/data', unreadable, defaultXAttrSetFlags, root)).rejects.toThrow(/on a file/);
  await ns.setXAttr('/data/file', unreadable, defaultXAttrSetFlags, root);
  await expect(ns.removeXAttr('/data/file', unreadable, root)).rejects.toThrow(/cannot be removed/);
}));

it('preserves namespace entries when a rename is rejected', () => withNamespace(async ns => {
  await createFile(ns, '/data/file');
  await createFile(ns, '/data/notdir');
  await ns.mkdirs('/data/source', directory, root);
  await ns.mkdirs('/data/target/file', directory, root);
  const rename = (from, to, overwrite = false) => ns.renameWithOptions(from, to, root, overwrite);
  expect(await ns.rename('/', '/data/elsewhere', root)).toBe(false);
  expect(await ns.rename('/data/file', '/', root)).toBe(true);
  expect(await ns.rename('/file', '/data', root)).toBe(true);
  expect(await ns.rename('/data/missing', '/data/elsewhere', root)).toBe(false);
  expect(await ns.rename('/data/file', '/data/file', root)).toBe(true);
  await expect(rename('/data/file', '/data/file')).rejects.toThrow(/are the same/);
  await expect(rename('/data/source', '/data/source/child')).rejects.toThrow(/under itself/);
  await expect(rename('/data/file', '/data/missing/child')).rejects.toThrow(/parent does not exist/);
  await expect(rename('/data/file', '/data/notdir/child')).rejects.toThrow(/not a directory/);
  await expect(rename('/data/file', '/data/target', true)).rejects.toThrow(/both be directories or both be files/);
  await ns.mkdirs('/data/target/source/child', directory, root);
  await expect(rename('/data/source', '/data/target', true)).rejects.toThrow(/not empty/);
  await ns.delete('/data/target/source/child', false, root);
  await ns.allowSnapshot('/data/target/source', root);
  await ns.createSnapshot('/data/target/source', 'saved', root);
  await expect(rename('/data/source', '/data/target/source', true)).rejects.toThrow(/has snapshots/);
  await ns.createFile('/data/open', file, root);
  await rename('/data/open', '/data/moved');
  await ns.complete('/data/moved', 'writer', undefined, root);
  expect((await ns.getEntryWithSymlinkResolution('/data/file', root)).entry.path).toBe('/data/file');
}));

it('checks every directory and sticky child before moving a tree to trash', () => withNamespace(async ns => {
  await ns.mkdirs('/shared/tree', directory, root);
  await ns.mkdirs('/trash', { ...directory, permission: 0o777 }, root);
  await ns.setPermission('/shared', 0o777, root);
  await createFile(ns, '/shared/tree/file');
  await ns.setOwner('/shared/tree/file', 'user06', undefined, root);
  const move = () => ns.renameWithOptions('/shared/tree', '/trash/tree', user, false, true);
  await expect(move()).rejects.toThrow(/Permission denied for rename to trash/);
  await ns.setPermission('/shared/tree', 0o1777, root);
  await expect(move()).rejects.toThrow(/sticky bit/);
  expect((await ns.getEntryWithSymlinkResolution('/shared/tree/file', root)).entry.owner).toBe('user06');
  await ns.setPermission('/shared/tree', 0o777, root);
  await move();
  expect((await ns.getEntryWithSymlinkResolution('/trash/tree/file', root)).entry.owner).toBe('user06');
  await ns.mkdirs('/shared/empty', directory, root);
  await ns.renameWithOptions('/shared/empty', '/trash/empty', user, false, true);
  expect((await ns.getEntryWithSymlinkResolution('/trash/empty', root)).entry.directory).toBe(true);
}));

it('protects encryption zones during active re-encryption and across boundaries', () => withNamespace(async ns => {
  await ns.mkdirs('/data/zone', directory, root);
  await ns.createEncryptionZone('/data/zone', 'key', 2, root);
  const zone = await ns.getReencryptionZone('/data/zone', root);
  const info = { cipherSuite: 2, cryptoProtocolVersion: 2, keyName: 'key', ezKeyVersionName: 'key@0',
    encryptedDataEncryptionKey: Buffer.alloc(16, 1), iv: Buffer.alloc(16, 2) };
  await createFile(ns, '/data/zone/file', { zone, info });
  await createFile(ns, '/data/plain');
  await expect(ns.renameWithOptions('/data/plain', '/data/zone/plain', root, false)).rejects.toThrow(/zone boundaries/);
  await expect(ns.renameWithOptions('/data/zone/file', '/data/file', root, false)).rejects.toThrow(/zone boundaries/);
  await ns.startZoneReencryption('/data/zone', 'key@1', zone, root);
  await expect(ns.renameWithOptions('/data/zone', '/data/moved', root, false)).rejects.toThrow(/active encryption zone/);
  await expect(ns.renameWithOptions('/data/zone/file', '/data/zone/renamed', root, false)).rejects.toThrow(/active encryption zone/);
  await ns.cancelZoneReencryption('/data/zone', root);
  await ns.renameWithOptions('/data/zone/file', '/data/zone/renamed', root, false);
  expect((await ns.getEntryWithSymlinkResolution('/data/zone/renamed', root)).entry.path).toBe('/data/zone/renamed');
}));

it('keeps open files and encryption metadata consistent during mutations', () => withNamespace(async ns => {
  await ns.createFile('/data/open', file, root);
  await expect(ns.setPermission('/data/open', 0o600, user)).rejects.toThrow(/Permission denied/);
  expect((await ns.delete('/data/open', false, root)).result).toBe(true);
  await expect(ns.complete('/data/open', 'writer', undefined, root)).rejects.toThrow(/does not exist/);

  await ns.mkdirs('/data/zone', directory, root);
  await ns.createEncryptionZone('/data/zone', 'key', 2, root);
  const zone = await ns.getReencryptionZone('/data/zone', root);
  const info = { cipherSuite: 2, cryptoProtocolVersion: 2, keyName: 'key', ezKeyVersionName: 'key@0',
    encryptedDataEncryptionKey: Buffer.alloc(16, 1), iv: Buffer.alloc(16, 2) };
  const create = options => ns.createFile('/data/zone/file', { ...file, ...options }, root);
  const raw = '/.reserved/raw/data/zone/file';
  await expect(ns.createFile(raw, file, user)).rejects.toThrow(/Superuser/);
  await expect(ns.createFile(raw, { ...file, encryption: { zone, info } }, root)).rejects.toThrow(/Raw HDFS files/);
  await expect(create({})).rejects.toThrow(/encryption zone changed/);
  await expect(create({ encryption: { zone, info: { ...info, keyName: 'other' } } }))
    .rejects.toThrow(/encryption zone changed/);
  await create({ encryption: { zone, info } });
  await ns.complete('/data/zone/file', 'writer', undefined, root);
  expect((await ns.getFileEncryptionInfo('/data/zone/file')).keyName).toBe('key');
}));

it('measures attribute limits in UTF-8 bytes before applying changes', () => withNamespace(async ns => {
  await createFile(ns, '/data/file');
  const attr = { namespace: Namespace.USER, name: 'é', value: Buffer.from('123456') };
  await ns.setXAttr('/data/file', attr, [Flag.CREATE], root);
  await expect(ns.setXAttr('/data/file', { ...attr, value: Buffer.from('1234567') }, [Flag.REPLACE], root))
    .rejects.toThrow(/too big/);
  expect((await ns.getXAttrs('/data/file', [attr], root))[0].value).toEqual(attr.value);
}, { maximumXAttrSize: 8 }));

it('uses the exact destination for rename2 and keeps legacy directory moves', () => withNamespace(async ns => {
  await ns.mkdirs('/data/draft', directory, root);
  await ns.mkdirs('/data/output', directory, root);
  await expect(ns.renameWithOptions('/data/draft', '/data/output', root, false)).rejects.toThrow(/already exists/);
  expect(await ns.rename('/data/draft', '/data/output', root)).toBe(true);
  const moved = await ns.getEntryWithSymlinkResolution('/data/output/draft', root);
  expect(moved.entry.path).toBe('/data/output/draft');
  await ns.mkdirs('/data/empty', directory, root);
  await ns.renameWithOptions('/data/output', '/data/empty', root, true);
  expect((await ns.getEntryWithSymlinkResolution('/data/empty/draft', root)).entry.path).toBe('/data/empty/draft');
}));
