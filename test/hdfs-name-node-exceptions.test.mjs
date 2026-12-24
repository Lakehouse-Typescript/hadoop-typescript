import { expect, it } from 'vitest';
import { FsPermission, parseAclSpec } from '../src/common/fs/index.js';
import { withHdfsCluster } from './helpers/hdfs-test-cluster.mjs';

const permission = new FsPermission(0o755);
const missing = 'java.io.FileNotFoundException';
const exists = 'org.apache.hadoop.fs.FileAlreadyExistsException';
const parentIsFile = 'org.apache.hadoop.fs.ParentNotDirectoryException';
const denied = 'org.apache.hadoop.security.AccessControlException';

const exceptionOf = request => request().then(() => undefined, error => error.remoteClassName ?? error);

it('reports the exception classes that Java clients turn into their own', () => withHdfsCluster(async (cluster, client) => {
  await client.mkdirs('/dir', permission);
  await cluster.write(client, '/dir/file', Buffer.from('data'));
  const cases = [
    ['append to a missing file', missing, () => client.append('/none')],
    ['append to a directory', exists, () => client.append('/dir')],
    ['set the permission of a missing file', missing, () => client.setPermission('/none', permission)],
    ['set the owner of a missing file', missing, () => client.setOwner('/none', 'alice', 'users')],
    ['set the times of a missing file', missing, () => client.setTimes('/none', 1n, 1n)],
    ['read the ACL of a missing file', missing, () => client.getAclStatus('/none')],
    ['change the ACL of a missing file', missing, () => client.modifyAclEntries('/none', parseAclSpec('user:alice:r--', true))],
    ['open a directory', missing, () => client.getBlockLocations('/dir', 0n, 1n)],
    ['truncate a directory', missing, () => client.truncate('/dir', 0n)],
    ['truncate to a larger size', 'org.apache.hadoop.HadoopIllegalArgumentException', () => client.truncate('/dir/file', 5n)],
    ['create over a file', exists, () => client.create('/dir/file', { overwrite: false })],
    ['create over a directory', exists, () => client.create('/dir', { overwrite: true })],
    ['create below a file', parentIsFile, () => client.create('/dir/file/child')],
    ['create a directory over a file', exists, () => client.mkdirs('/dir/file', permission)],
    ['create a directory below a file', parentIsFile, () => client.mkdirs('/dir/file/child', permission)],
    ['create a directory without its parent', missing, () => client.mkdirs('/none/child', permission, false)],
    ['delete a directory that is not empty', 'org.apache.hadoop.fs.PathIsNotEmptyDirectoryException', () => client.delete('/dir', false)],
    ['read the status of a path below a file', undefined, () => client.getFileInfo('/dir/file/child')],
    ['list a path below a file', denied, () => client.getListing('/dir/file/child')],
  ];
  const results = [];
  for (const [name, , request] of cases) results.push([name, await exceptionOf(request)]);
  expect(results).toEqual(cases.map(([name, expected]) => [name, expected]));
  expect(await client.delete('/none', false)).toBe(false);
  expect(await client.mkdirs('/dir', permission)).toBe(true);
}), 30_000);

it('tells which kind of quota was exceeded', () => withHdfsCluster(async (cluster, client) => {
  const protocol = 'org.apache.hadoop.hdfs.protocol.';
  await client.mkdirs('/names', permission);
  await client.setQuota('/names', 1n, -1n);
  expect(await exceptionOf(() => client.create('/names/file'))).toBe(`${protocol}NSQuotaExceededException`);
  await client.mkdirs('/space', permission);
  await client.setQuota('/space', -1n, 10n);
  expect(await exceptionOf(() => cluster.write(client, '/space/file', Buffer.alloc(100))))
    .toBe(`${protocol}DSQuotaExceededException`);
}), 30_000);
