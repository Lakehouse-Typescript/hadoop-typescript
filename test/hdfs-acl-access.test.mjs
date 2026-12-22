import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsAction, parseAclSpec, XAttrNamespace, XAttrSetFlag } from '../src/common/fs/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const root = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const user = (name, ...groups) => ({ name, groups, isSuperuser: false, permissionsEnabled: true });
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };

it('applies ACL masks, named groups and mode changes to access checks', async () => {
  const path = await mkdtemp(join(tmpdir(), 'hdfs-acl-access-'));
  const ns = new HdfsNamespace(path);
  try {
    await ns.initialize();
    await ns.mkdirs('/data', directory, root);
    await ns.createFile('/data/file', file, root);
    await ns.complete('/data/file', 'writer', undefined, root);
    await ns.setOwner('/data/file', 'owner', 'staff', root);
    await ns.setAcl('/data/file', parseAclSpec(
      'user::rwx,user:user03:rw-,group::r--,group:editors:-w-,mask::r--,other::---',
    ), root);
    const check = (name, action, ...groups) => ns.checkAccess('/data/file', action, user(name, ...groups));
    await expect(check('owner', FsAction.ALL)).resolves.toBeUndefined();
    await expect(check('user03', FsAction.READ)).resolves.toBeUndefined();
    await expect(check('user03', FsAction.WRITE)).rejects.toThrow(/Permission denied/);
    await expect(check('member', FsAction.READ, 'staff', 'editors')).resolves.toBeUndefined();
    await expect(check('member', FsAction.WRITE, 'staff', 'editors')).rejects.toThrow(/Permission denied/);
    await expect(check('other', FsAction.READ)).rejects.toThrow(/Permission denied/);
    await ns.setPermission('/data/file', 0o760, root);
    await expect(check('user03', FsAction.WRITE)).resolves.toBeUndefined();
    await expect(check('member', FsAction.WRITE, 'editors')).resolves.toBeUndefined();
    await ns.removeAcl('/data/file', root);
    await expect(check('user03', FsAction.READ)).rejects.toThrow(/Permission denied/);
    await expect(check('member', FsAction.READ, 'staff')).resolves.toBeUndefined();
    await expect(ns.checkAccess('/data/file', 8, root)).rejects.toThrow(/Invalid HDFS access action/);
  } finally { await rm(path, { recursive: true, force: true }); }
});

it('honors ACL and attribute feature settings', async () => {
  const path = await mkdtemp(join(tmpdir(), 'hdfs-features-'));
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.namenode.acls.enabled', 'false');
  configuration.set('dfs.namenode.xattrs.enabled', 'false');
  const ns = new HdfsNamespace(path, { configuration, aclsEnabled: false });
  try {
    await ns.initialize();
    await ns.mkdirs('/data', directory, root);
    await expect(ns.getAclStatus('/data', root)).rejects.toThrow(/ACL operation/);
    await expect(ns.modifyAclEntries('/data', parseAclSpec('user:user03:r-x'), root)).rejects.toThrow(/ACL operation/);
    const attr = { namespace: XAttrNamespace.USER, name: 'tag', value: Buffer.from('value') };
    await expect(ns.setXAttr('/data', attr, [XAttrSetFlag.CREATE], root)).rejects.toThrow(/XAttr operation/);
    await expect(ns.getXAttrs('/data', undefined, root)).rejects.toThrow(/XAttr operation/);
  } finally { await rm(path, { recursive: true, force: true }); }
});

it('inherits minimal and extended default ACLs with the requested mode', async () => {
  const path = await mkdtemp(join(tmpdir(), 'hdfs-acl-inheritance-'));
  const ns = new HdfsNamespace(path);
  try {
    await ns.initialize();
    await ns.mkdirs('/minimal', directory, root);
    await ns.modifyAclEntries('/minimal', parseAclSpec(
      'default:user::rwx,default:group::rwx,default:other::rwx'), root);
    const minimal = await ns.createFile('/minimal/file', { ...file, permission: 0o640 }, root);
    expect(minimal.entry.permission).toBe(0o640);
    await ns.complete('/minimal/file', 'writer', undefined, root);
    await ns.mkdirs('/minimal/child', { ...directory, permission: 0o750 }, root);
    expect((await ns.getEntryWithSymlinkResolution('/minimal/child', root)).entry.permission).toBe(0o750);

    await ns.mkdirs('/extended', directory, root);
    await ns.modifyAclEntries('/extended', parseAclSpec(
      'default:user::rwx,default:user:user03:rwx,default:group::r-x,default:mask::rwx,default:other::---'), root);
    const inherited = await ns.createFile('/extended/file', { ...file, permission: 0o640 }, root);
    expect(inherited.entry.permission).toBe(0o640);
    await ns.complete('/extended/file', 'writer', undefined, root);
    await expect(ns.checkAccess('/extended/file', FsAction.READ, user('user03'))).resolves.toBeUndefined();
    await expect(ns.checkAccess('/extended/file', FsAction.WRITE, user('user03'))).rejects.toThrow(/Permission denied/);
    await ns.mkdirs('/extended/child', { ...directory, permission: 0o750 }, root);
    await ns.createFile('/extended/child/file', { ...file, permission: 0o660 }, root);
    await ns.complete('/extended/child/file', 'writer', undefined, root);
    await expect(ns.checkAccess('/extended/child/file', FsAction.WRITE, user('user03'))).resolves.toBeUndefined();
  } finally { await rm(path, { recursive: true, force: true }); }
});
