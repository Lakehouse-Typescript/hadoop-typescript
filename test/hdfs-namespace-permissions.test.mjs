import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsAction, parseAclSpec } from '../src/common/fs/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const root = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const user = (name, ...groups) => ({ name, groups, isSuperuser: false, permissionsEnabled: true });
const mallory = user('mallory', 'users');
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };

async function withNamespace(run, settings = {}) {
  const path = await mkdtemp(join(tmpdir(), 'namespace-permissions-'));
  const configuration = new HdfsConfiguration();
  for (const [name, value] of Object.entries(settings)) configuration.set(name, value);
  try {
    const ns = new HdfsNamespace(path, { configuration });
    await ns.initialize();
    await run(ns);
  } finally { await rm(path, { recursive: true, force: true }); }
}

const exists = async (ns, path) => (await ns.getEntryWithSymlinkResolution(path, root)).entry !== undefined;

async function createFile(ns, path, options = {}) {
  await ns.createFile(path, { ...file, ...options }, root);
  await ns.complete(path, 'writer', undefined, root);
}

it('needs write access to a file before replacing it', () => withNamespace(async ns => {
  await ns.mkdirs('/shared', { ...directory, permission: 0o777 }, root);
  await createFile(ns, '/shared/file', { owner: 'alice' });
  const replace = { ...file, owner: 'mallory', overwrite: true };
  await expect(ns.createFile('/shared/file', replace, mallory)).rejects.toThrow(/Permission denied/);
  await expect(ns.createFile('/shared/file', { ...replace, overwrite: false }, mallory)).rejects.toThrow(/already exists/);
  expect((await ns.getEntryWithSymlinkResolution('/shared/file', root)).entry.owner).toBe('alice');
  await ns.setPermission('/shared/file', 0o666, root);
  expect((await ns.createFile('/shared/file', replace, mallory)).entry.owner).toBe('mallory');
}));

it('needs full access to every directory that is not empty before deleting a tree', () => withNamespace(async ns => {
  await ns.mkdirs('/shared', { ...directory, permission: 0o777 }, root);
  await ns.mkdirs('/shared/tree/private', directory, root);
  await createFile(ns, '/shared/tree/private/file', { owner: 'alice' });
  await ns.setPermission('/shared/tree', 0o777, root);
  const remove = () => ns.delete('/shared/tree', true, mallory);
  await expect(remove()).rejects.toThrow(/Permission denied for delete: \/shared\/tree\/private/);
  await ns.setPermission('/shared/tree/private', 0o1777, root);
  await expect(remove()).rejects.toThrow(/sticky bit/);
  expect(await exists(ns, '/shared/tree/private/file')).toBe(true);
  await ns.setPermission('/shared/tree/private', 0o777, root);
  expect((await remove()).result).toBe(true);
  // An empty directory needs only access to its parent.
  await ns.mkdirs('/shared/empty', { ...directory, permission: 0o700 }, root);
  expect((await ns.delete('/shared/empty', true, mallory)).result).toBe(true);
}));

it('needs read access to every directory in a content summary', () => withNamespace(async ns => {
  await ns.mkdirs('/data/private/deep', directory, root);
  await createFile(ns, '/data/private/file');
  await ns.setPermission('/data/private', 0o700, root);
  await ns.allowSnapshot('/data', root);
  await ns.createSnapshot('/data', 's1', root);
  for (const path of ['/', '/data', '/data/.snapshot/s1', '/data/.snapshot/s1/private']) {
    await expect(ns.getContentSummary(path, mallory)).rejects.toThrow(/Permission denied/);
    await expect(ns.getQuotaUsage(path, mallory)).rejects.toThrow(/Permission denied/);
    expect((await ns.getContentSummary(path, root)).getFileCount()).toBeGreaterThan(0n);
  }
  // Directories that remain only in a snapshot are counted, but Hadoop does not check them again.
  await ns.delete('/data/private', true, root);
  expect((await ns.getContentSummary('/data', mallory)).getDirectoryCount()).toBeGreaterThan(0n);
}));

it('grants access only when one matching group entry covers all of it', () => withNamespace(async ns => {
  await ns.mkdirs('/data', directory, root);
  await createFile(ns, '/data/file');
  await ns.setOwner('/data/file', undefined, 'readers', root);
  await ns.setAcl('/data/file', parseAclSpec('user::rw-,group::r--,group:writers:-w-,group:both:rw-,mask::rw-,other::---'), root);
  const check = (action, ...groups) => ns.checkAccess('/data/file', action, user('member', ...groups));
  await check(FsAction.READ, 'readers', 'writers');
  await check(FsAction.WRITE, 'readers', 'writers');
  await expect(check(FsAction.READ_WRITE, 'readers', 'writers')).rejects.toThrow(/Permission denied/);
  await check(FsAction.READ_WRITE, 'readers', 'both');
  await ns.setPermission('/data/file', 0o640, root);
  await expect(check(FsAction.READ_WRITE, 'both')).rejects.toThrow(/Permission denied/);
}));
