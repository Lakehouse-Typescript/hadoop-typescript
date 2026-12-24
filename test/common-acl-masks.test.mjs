import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path, parseAclEntry, parseAclSpec } from '../src/common/fs/index.js';
import { formatAclEntry, modifyAclEntries, removeAclEntries, replaceAclEntries } from '../src/common/fs/acl.js';
import { HdfsNameNodeServer, WebHdfsFileSystem } from '../src/hdfs/index.js';

const format = entries => entries.map(formatAclEntry).join(',');
const access = 'user::rwx,user:bob:rwx,group::r-x,mask::r--,other::---';
const both = access + ',default:user::rwx,default:user:bob:rwx,default:group::r-x,default:mask::r--,default:other::---';

it('keeps the mask of a scope that a change does not touch', () => {
  const existing = parseAclSpec(both);
  expect(format(modifyAclEntries(parseAclSpec(access), parseAclSpec('default:user:alice:rwx')))).toBe(access
    + ',default:user::rwx,default:user:alice:rwx,default:group::r-x,default:mask::rwx,default:other::---');
  expect(format(modifyAclEntries(existing, parseAclSpec('user:alice:-w-')))).toBe(both
    .replace('user::rwx,user:bob', 'user::rwx,user:alice:-w-,user:bob').replace('mask::r--', 'mask::rwx'));
  expect(format(modifyAclEntries(existing, parseAclSpec('default:other::r-x'))))
    .toBe(both.replace('default:mask::r--', 'default:mask::rwx').replace('default:other::---', 'default:other::r-x'));
  expect(format(removeAclEntries(existing, parseAclSpec('default:user:bob', false))))
    .toBe(both.replace('default:user:bob:rwx,', '').replace('default:mask::r--', 'default:mask::r-x'));
  expect(format(removeAclEntries(existing, parseAclSpec('user:bob', false))))
    .toBe(both.replace('user:bob:rwx,', '').replace('mask::r--', 'mask::r-x'));
});

it('changes nothing when the entries to remove do not exist', () => {
  const existing = parseAclSpec(both);
  for (const spec of ['user:nobody', 'default:user:nobody', 'user:nobody,default:group:nobody']) {
    expect(format(removeAclEntries(existing, parseAclSpec(spec, false)))).toBe(both);
  }
});

it('uses a mask from the change and recalculates a missing or stale one', () => {
  const existing = parseAclSpec(access);
  expect(format(modifyAclEntries(existing, parseAclSpec('user:alice:rwx,mask::-w-'))))
    .toBe('user::rwx,user:alice:rwx,user:bob:rwx,group::r-x,mask::-w-,other::---');
  expect(format(replaceAclEntries(existing, parseAclSpec('user::rwx,user:bob:-w-,group::r--,other::---'))))
    .toBe('user::rwx,user:bob:-w-,group::r--,mask::rw-,other::---');
  expect(format(replaceAclEntries(existing, parseAclSpec('user::rwx,user:bob:-w-,group::r--,mask::r--,other::---'))))
    .toBe('user::rwx,user:bob:-w-,group::r--,mask::r--,other::---');
  // Replacing only the default entries keeps the access entries and their mask.
  expect(format(replaceAclEntries(existing, parseAclSpec('default:user:alice:r--')))).toBe(access
    + ',default:user::rwx,default:user:alice:r--,default:group::r-x,default:mask::r-x,default:other::---');
});

it('only removes a mask that no entry needs', () => {
  expect(() => removeAclEntries(parseAclSpec(access), parseAclSpec('mask', false))).toThrow(/mask is required/);
  expect(() => removeAclEntries(parseAclSpec(both), parseAclSpec('default:mask', false))).toThrow(/mask is required/);
  expect(format(removeAclEntries(parseAclSpec(access), parseAclSpec('user:bob,mask', false))))
    .toBe('user::rwx,group::r-x,other::---');
});

it('accepts trailing empty parts where permissions are not required, as Java does', () => {
  for (const [spec, expected] of [['user:alice:', ['ACCESS', 'USER', 'alice']], ['user:alice', ['ACCESS', 'USER', 'alice']],
    ['user:alice::', ['ACCESS', 'USER', 'alice']], ['group:ops:', ['ACCESS', 'GROUP', 'ops']],
    ['default:user:alice:', ['DEFAULT', 'USER', 'alice']], ['user::', ['ACCESS', 'USER', undefined]],
    ['user', ['ACCESS', 'USER', undefined]], ['mask::', ['ACCESS', 'MASK', undefined]],
    ['default:mask::', ['DEFAULT', 'MASK', undefined]]]) {
    const entry = parseAclEntry(spec, false);
    expect([entry.scope, entry.type, entry.name]).toEqual(expected);
    expect(entry.permission).toBeUndefined();
    expect(() => parseAclEntry(spec)).toThrow();
  }
  for (const spec of ['user:bob:rwx', 'user:bob:r--:x', 'default', '', ':']) {
    expect(() => parseAclEntry(spec, false)).toThrow();
  }
});

it('removes entries that a Java client names over WebHDFS', async () => {
  const root = await mkdtemp(join(tmpdir(), 'webhdfs-acl-'));
  const configuration = new HdfsConfiguration();
  const user = userInfo().username;
  for (const [key, value] of Object.entries({ 'user.name': user, 'dfs.namenode.acls.enabled': 'true',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0' })) configuration.set(key, value);
  const namenode = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-acl', configuration,
    host: '127.0.0.1', port: 0, web: { httpAddress: { host: '127.0.0.1', port: 0 }, advertisedHost: '127.0.0.1' } });
  let fs;
  try {
    await namenode.listen();
    const { port } = namenode.getWebAddresses().http;
    fs = new WebHdfsFileSystem(configuration, new HadoopUri('webhdfs', `127.0.0.1:${port}`, '/'));
    const directory = new Path('/data');
    await fs.mkdirs(directory);
    await fs.setAcl(directory, parseAclSpec('user::rwx,user:alice:r-x,user:bob:r--,group::r-x,other::---'));
    const url = new URL(`http://127.0.0.1:${port}/webhdfs/v1/data`);
    for (const [key, value] of [['op', 'REMOVEACLENTRIES'], ['user.name', user], ['aclspec', 'user:alice:']]) {
      url.searchParams.set(key, value);
    }
    expect((await fetch(url, { method: 'PUT' })).status).toBe(200);
    const names = (await fs.getAclStatus(directory)).entries.map(entry => entry.name).filter(name => name !== undefined);
    expect(names).toEqual(['bob']);
  } finally {
    await fs?.close();
    await namenode.close();
    await rm(root, { recursive: true, force: true });
  }
});
