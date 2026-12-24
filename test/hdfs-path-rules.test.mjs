import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsAction, FsPermission, HadoopUri, Path, XAttrNamespace } from '../src/common/fs/index.js';
import { ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { HdfsFileSystem, HdfsNameNodeClient } from '../src/hdfs/index.js';
import { DATA_NODE_PROTOCOL_VERSION } from '../src/hdfs/protocol/data-node-protocol.js';
import { INTER_DATANODE_PROTOCOL_VERSION } from '../src/hdfs/protocol/inter-datanode-protocol.js';
import { withHdfsCluster } from './helpers/hdfs-test-cluster.mjs';

const permission = new FsPermission(0o755);
const denied = 'org.apache.hadoop.security.AccessControlException';
const missing = 'java.io.FileNotFoundException';
const invalidPath = 'org.apache.hadoop.fs.InvalidPathException';
const illegalArgument = 'org.apache.hadoop.HadoopIllegalArgumentException';
const parentIsFile = 'org.apache.hadoop.fs.ParentNotDirectoryException';
const notDirectory = 'org.apache.hadoop.fs.PathIsNotDirectoryException';
const readOnlySnapshot = 'org.apache.hadoop.hdfs.protocol.SnapshotAccessControlException';
const snapshotError = 'org.apache.hadoop.hdfs.protocol.SnapshotException';
const link = 'org.apache.hadoop.hdfs.protocol.UnresolvedPathException';

const outcome = request => request().then(value => value ?? undefined, error => error.remoteClassName ?? error);

/** Reads the fields of a message as numbers, byte strings and, for repeated fields, lists. */
function fieldsOf(payload) {
  const fields = {};
  const reader = new ProtobufReader(payload);
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    const value = tag.wireType === 2 ? reader.readBytes(tag) : reader.readUInt64(tag);
    (fields[tag.fieldNumber] ??= []).push(value);
  }
  return fields;
}

async function makeTree(cluster, client) {
  await client.mkdirs('/dir/sub', permission);
  await client.mkdirs('/private', new FsPermission(0o700));
  await client.mkdirs('/snap', permission);
  await cluster.write(client, '/dir/file', Buffer.from('data'));
  await cluster.write(client, '/snap/file', Buffer.from('data'));
  await cluster.write(client, '/private/file', Buffer.from('data'));
  await client.createSymlink('/dir', '/link', permission, true);
  await client.allowSnapshot('/snap');
  await client.createSnapshot('/snap', 's1');
}

it('answers for special and unreachable paths as a Java NameNode does', () => withHdfsCluster(async (cluster, client) => {
  await makeTree(cluster, client);
  const alice = await cluster.connect('alice');
  const raw = path => `/.reserved/raw${path}`;
  const cases = [
    // A file in the middle of a path.
    ['status, superuser', undefined, () => client.getFileInfo('/dir/file/x')],
    ['status', denied, () => alice.getFileInfo('/dir/file/x')],
    ['link target, superuser', missing, () => client.getLinkTarget('/dir/file/x')],
    ['delete', denied, () => client.delete('/dir/file/x', false)],
    ['mkdirs', parentIsFile, () => client.mkdirs('/dir/file/x', permission)],
    ['allow snapshots', parentIsFile, () => client.allowSnapshot('/dir/file/x')],
    ['allow snapshots on a file', notDirectory, () => client.allowSnapshot('/dir/file')],
    // Directories that a user may not enter.
    ['status in a private directory', denied, () => alice.getFileInfo('/private/none')],
    ['access in a private directory', denied, () => alice.access('/private/file', FsAction.READ)],
    // Links, which clients follow.
    ['access through a link', link, () => alice.access('/link/file', FsAction.READ)],
    ['permission through a link', link, () => client.setPermission('/link/file', permission)],
    ['replication through a link', link, () => client.setReplication('/link/file', 2)],
    // Snapshots are read-only.
    ['permission in a snapshot', readOnlySnapshot, () => client.setPermission('/snap/.snapshot/s1/file', permission)],
    ['delete in a snapshot', readOnlySnapshot, () => client.delete('/snap/.snapshot/s1/file', false)],
    ['list snapshots of another directory', snapshotError, () => client.getListing('/dir/.snapshot')],
    ['snapshot of a missing directory', missing, () => client.createSnapshot('/none', '.snapshot')],
    ['snapshot with a bad name', invalidPath, () => client.createSnapshot('/snap', '.snapshot')],
    // Reserved names, and names that HDFS does not allow.
    ['permission of a raw path', denied, () => alice.setPermission(raw('/dir'), permission)],
    ['permission of /.reserved', invalidPath, () => client.setPermission('/.reserved', permission)],
    ['delete /.reserved', invalidPath, () => client.delete('/.reserved', true)],
    ['mkdirs in /.reserved', illegalArgument, () => client.mkdirs('/.reserved/x', permission)],
    ['mkdirs of a snapshot name', illegalArgument, () => client.mkdirs('/dir/.snapshot', permission)],
    ['mkdirs with a colon', invalidPath, () => cluster.call('mkdirs', new ProtobufWriter().writeString(1, '/dir/a:b')
      .writeMessage(2, new ProtobufWriter().writeUInt32(1, 0o755)).writeBool(3, true).toBuffer())],
    ['mkdirs with dots', invalidPath, () => cluster.call('mkdirs', new ProtobufWriter().writeString(1, '/dir/../x')
      .writeMessage(2, new ProtobufWriter().writeUInt32(1, 0o755)).writeBool(3, true).toBuffer())],
    ['concat of a raw path', 'java.io.IOException', () => client.concat('/dir/file', [raw('/dir/file')])],
    ['cache a path in a missing pool', 'org.apache.hadoop.fs.InvalidRequestException',
      () => client.addCacheDirective({ path: '/dir', pool: 'none' })],
    ['unknown storage policy', illegalArgument, () => client.setStoragePolicy('/dir', 'NONE')],
  ];
  const results = [];
  for (const [name, , request] of cases) results.push([name, await outcome(request)]);
  expect(results).toEqual(cases.map(([name, expected]) => [name, expected]));

  expect((await alice.getFileInfo(raw('/dir/file'))).getLen()).toBe(4n);
  await client.setXAttr('/dir/file', { namespace: XAttrNamespace.USER, name: 'tag', value: Buffer.from('1') });
  expect((await alice.getXAttrs(raw('/dir/file'))).map(({ name }) => name)).toEqual(['tag']);
  expect((await client.getListing('/.reserved')).partialListing.map(entry => entry.getPath().getName())).toEqual(['.inodes', 'raw']);
  expect((await client.getLinkTarget('/link/file')).toString()).toBe('/dir/file');
}), 30_000);

it('gives new entries the group of their directory and directories no access time', () => withHdfsCluster(async (cluster, client) => {
  await client.mkdirs('/shared', new FsPermission(0o777));
  await client.setPermission('/shared', new FsPermission(0o777));
  await client.setOwner('/shared', undefined, 'staff');
  const alice = await cluster.connect('alice');
  await alice.mkdirs('/shared/new/deep', permission);
  await cluster.write(alice, '/shared/new/deep/file', Buffer.from('x'));
  const check = async () => {
    for (const path of ['/shared/new', '/shared/new/deep', '/shared/new/deep/file']) {
      const status = await client.getFileInfo(path);
      expect([path, status.getOwner(), status.getGroup()]).toEqual([path, 'alice', 'staff']);
    }
    expect((await client.getFileInfo('/shared/new')).getAccessTime()).toBe(0n);
    expect((await client.getFileInfo('/shared/new/deep/file')).getAccessTime()).toBeGreaterThan(0n);
  };
  await check();
  await cluster.stopNameNode();
  await cluster.startNameNode();
  client = await cluster.connect();
  await check();
}), 30_000);

it('fills in the status and location fields that Java clients read', () => withHdfsCluster(async (cluster, client) => {
  await makeTree(cluster, client);
  await cluster.write(client, '/dir/empty', Buffer.alloc(0));
  const request = path => new ProtobufWriter().writeString(1, path);
  const status = async path => fieldsOf(fieldsOf(await cluster.call('getFileInfo', request(path).toBuffer()))[1][0]);
  // Clients keep the path they asked for when a status has no name.
  expect((await status('/dir'))[2][0]).toHaveLength(0);
  expect((await status('/dir'))[14]).toEqual([3n]);
  expect((await status('/dir/file'))[14]).toEqual([0n]);
  expect((await status('/'))[18]).toEqual([8n]);
  const listing = fieldsOf(fieldsOf(await cluster.call('getListing',
    request('/dir').writeBytes(2, Buffer.alloc(0)).writeBool(3, false).toBuffer()))[1][0]);
  expect(listing[1].map(entry => Buffer.from(fieldsOf(entry)[2][0]).toString())).toEqual(['empty', 'file', 'sub']);

  const locations = async path => fieldsOf(fieldsOf(await cluster.call('getBlockLocations',
    request(path).writeUInt64(2, 0n).writeUInt64(3, 100n).toBuffer()))[1][0]);
  const file = await locations('/dir/file');
  expect(file[4]).toEqual(file[2]);
  expect(file[5]).toEqual([1n]);
  expect([...fieldsOf(file[2][0])[6][0]]).toEqual([0]);
  const empty = await locations('/dir/empty');
  expect([empty[2], empty[4], empty[5]]).toEqual([undefined, undefined, [0n]]);
}), 30_000);

it('speaks the DataNode protocol versions of Hadoop', () => {
  expect([DATA_NODE_PROTOCOL_VERSION, INTER_DATANODE_PROTOCOL_VERSION]).toEqual([1n, 1n]);
});

it('looks up a path once unless it has links, and leaves errors to the NameNode', () => withHdfsCluster(async (cluster, client) => {
  await makeTree(cluster, client);
  const uri = new HadoopUri('hdfs', `127.0.0.1:${cluster.nameNode.getAddress().port}`, '/');
  const configuration = new HdfsConfiguration();
  configuration.set('user.name', 'alice');
  const superuser = new HdfsFileSystem(cluster.configuration, uri), alice = new HdfsFileSystem(configuration, uri);
  const lookups = vi.spyOn(HdfsNameNodeClient.prototype, 'getFileLinkInfo');
  try {
    await client.mkdirs('/dir/sub/a/b/c', permission);
    expect((await superuser.getFileStatus(new Path('/dir/sub/a/b/c'))).isDirectory()).toBe(true);
    expect(lookups).toHaveBeenCalledTimes(1);
    expect((await superuser.getFileStatus(new Path('/link/sub/a/b/c'))).getPath().toUri().path).toBe('/dir/sub/a/b/c');
    await alice.access(new Path('/link/file'), FsAction.READ);

    const child = new Path('/dir/file/x');
    expect(await superuser.exists(child)).toBe(false);
    await expect(alice.getFileStatus(child)).rejects.toMatchObject({ remoteClassName: denied });
    for (const create of [fs => fs.mkdirs(child), fs => fs.create(child)]) {
      for (const fs of [superuser, alice]) await expect(create(fs)).rejects.toThrow(/not a directory/i);
    }
    // A wildcard that matches files does not look for children below them.
    expect((await alice.globStatus(new Path('/dir/*/a'))).map(status => status.getPath().toUri().path)).toEqual(['/dir/sub/a']);
  } finally {
    lookups.mockRestore();
    await superuser.close();
    await alice.close();
  }
}), 30_000);
