import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { FsPermission } from '../src/common/fs/index.js';
import { ProtobufWriter } from '../src/common/io/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';
import { waitFor, withHdfsCluster } from './helpers/hdfs-test-cluster.mjs';

const root = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };
const permission = new FsPermission(0o755);
const missing = 'java.io.FileNotFoundException';
const leaseExpired = 'org.apache.hadoop.hdfs.server.namenode.LeaseExpiredException';
const beingCreated = 'org.apache.hadoop.hdfs.protocol.AlreadyBeingCreatedException';
const beingRecovered = 'org.apache.hadoop.hdfs.protocol.RecoveryInProgressException';

async function withNamespace(run) {
  const path = await mkdtemp(join(tmpdir(), 'namespace-open-files-'));
  const open = async () => {
    const ns = new HdfsNamespace(path);
    await ns.initialize();
    return ns;
  };
  try { await run(await open(), open); } finally { await rm(path, { recursive: true, force: true }); }
}

const failure = request => request.then(() => undefined, error => error);
const classOf = async request => (await failure(request))?.remoteClassName;

/** Creates a file as a client that then stops, after asking for a block if `allocate` is set. */
async function createAndStop(cluster, path, allocate = false) {
  await cluster.call('create', new ProtobufWriter().writeString(1, path)
    .writeMessage(2, new ProtobufWriter().writeUInt32(1, 0o644)).writeString(3, 'stopped').writeUInt32(4, 1)
    .writeBool(5, true).writeUInt32(6, 1).writeUInt64(7, 1048576n).toBuffer());
  if (allocate) await cluster.call('addBlock', new ProtobufWriter().writeString(1, path).writeString(2, 'stopped').toBuffer());
}

it('moves and removes leases with open files, also over restarts', () => withNamespace(async (ns, open) => {
  await ns.mkdirs('/dir/sub', directory, root);
  const { entry } = await ns.createFile('/dir/sub/file', file, root);
  const { block } = await ns.addBlock('/dir/sub/file', 'writer', undefined, root);
  expect(await ns.rename('/dir', '/moved', root)).toBe(true);
  ns = await open();
  await expect(ns.complete('/dir/sub/file', 'writer', { ...block, numBytes: 5n }, root)).rejects.toThrow(/does not exist/);
  await ns.complete('/dir/sub/file', 'writer', { ...block, numBytes: 5n }, root, entry.fileId);
  expect(await ns.getStatus('/moved/sub/file', root, true)).toMatchObject({ length: 5n, underConstruction: false });

  await ns.append('/moved/sub/file', 'writer', root);
  const replacement = await ns.createFile('/moved/sub/file', { ...file, overwrite: true, clientName: 'other' }, root);
  expect(replacement.overwritten).toMatchObject({ fileId: entry.fileId, underConstruction: true });
  await expect(ns.complete('/moved/sub/file', 'writer', undefined, root)).rejects.toMatchObject({ name: leaseExpired });
  ns = await open();
  await ns.complete('/moved/sub/file', 'other', undefined, root);

  await ns.createFile('/source', file, root);
  await ns.createFile('/target', { ...file, clientName: 'other' }, root);
  await ns.renameWithOptions('/source', '/target', root, true);
  await ns.complete('/target', 'writer', undefined, root);
  await ns.append('/target', 'writer', root);
  const { removed } = await ns.delete('/target', false, root);
  expect(removed).toMatchObject([{ path: '/target', underConstruction: true }]);
  expect(await ns.getFilesWithExpiredLeases(-1)).toEqual([]);
  ns = await open();
  expect(await ns.getStatus('/target', root, true)).toBeUndefined();
}));

it('keeps the lease of an open file when replacing it fails', () => withNamespace(async ns => {
  await ns.createFile('/source', file, root);
  const { block } = await ns.addBlock('/source', 'writer', undefined, root);
  await ns.complete('/source', 'writer', { ...block, numBytes: 100n }, root);
  await ns.mkdirs('/limited', directory, root);
  await ns.setQuota('/limited', -1n, 10n, root);
  await ns.createFile('/limited/file', file, root);
  await expect(ns.renameWithOptions('/source', '/limited/file', root, true)).rejects.toThrow(/quota/);
  expect(await ns.recoverLease('/limited/file', root)).toEqual({ result: true });
}));

it('keeps the snapshot of a file that is deleted while it is written', () => withNamespace(async (ns, open) => {
  await ns.mkdirs('/s', directory, root);
  await ns.allowSnapshot('/s', root);
  await ns.createFile('/s/file', file, root);
  const { block } = await ns.addBlock('/s/file', 'writer', undefined, root);
  await ns.complete('/s/file', 'writer', { ...block, numBytes: 100n }, root);
  await ns.append('/s/file', 'writer', root);
  await ns.createSnapshot('/s', 'one', root);
  await ns.delete('/s/file', false, root);
  for (const namespace of [ns, await open()]) {
    const { entry, blocks } = await namespace.getBlockLocations('/s/.snapshot/one/file', 0n, 1000n, root);
    expect(entry).toMatchObject({ length: 100n, underConstruction: false });
    expect(blocks).toMatchObject([{ blockId: block.blockId, numBytes: 100n }]);
    expect(await namespace.hasBlockReference(block.blockId)).toBe(true);
  }
}));

it('lets a client delete, move, and replace files that others write', () => withHdfsCluster(async (cluster, client) => {
  const writer = await cluster.connect();
  const data = Buffer.from('data');
  const open = async path => {
    const output = await writer.createOutputStream(path);
    await output.write(data);
    await output.hflush();
    return output;
  };
  await client.mkdirs('/job', permission);
  const moved = await open('/job/moved');
  expect(await client.rename('/job', '/done')).toBe(true);
  await moved.write(data);
  await moved.close();
  expect((await client.getFileInfo('/done/moved')).getLen()).toBe(8n);

  const deleted = await open('/deleted'), replaced = await open('/replaced');
  expect(await client.delete('/deleted', false)).toBe(true);
  await cluster.write(client, '/replaced', Buffer.from('new'), { overwrite: true });
  for (const output of [deleted, replaced]) {
    expect(await classOf(output.close())).toBe(missing);
  }
  expect((await client.getFileInfo('/replaced')).getLen()).toBe(3n);
  await waitFor(async () => (await cluster.nodes[0].listStoredBlocks()).length === 2);
}), 30_000);

it('lets another client take over a file once its writer is silent for the soft limit', () => withHdfsCluster(async (cluster, client) => {
  const writer = await cluster.connect();
  const output = await writer.createOutputStream('/file');
  await output.write(Buffer.from('data'));
  await output.hflush();
  for (const request of [() => client.append('/file'), () => client.create('/file', { overwrite: false }), () => client.truncate('/file', 0n)]) {
    expect(await classOf(request())).toBe(beingCreated);
  }
  writer.close();
  await createAndStop(cluster, '/empty');
  const clock = performance.now.bind(performance);
  const spy = vi.spyOn(performance, 'now').mockImplementation(() => clock() + 61_000);
  try {
    expect(await classOf(client.append('/file'))).toBe(beingRecovered);
    expect(await classOf(client.create('/empty', { overwrite: false }))).toBe('org.apache.hadoop.fs.FileAlreadyExistsException');
    await waitFor(() => client.isFileClosed('/file'));
    await cluster.append(client, '/file', Buffer.from('+more'));
    expect((await client.getFileInfo('/file')).getLen()).toBe(9n);
  } finally { spy.mockRestore(); }
}), 30_000);

it('closes files of clients that are gone after the hard limit', () => withHdfsCluster(async (cluster, client) => {
  const stopped = await cluster.connect(), active = await cluster.connect();
  const lost = await stopped.createOutputStream('/written');
  await lost.write(Buffer.from('data'));
  await lost.hflush();
  stopped.close();
  await createAndStop(cluster, '/created');
  await createAndStop(cluster, '/allocated', true);
  await client.mkdirs('/striped', permission);
  await client.enableErasureCodingPolicy('XOR-2-1-1024k');
  await client.setErasureCodingPolicy('/striped', 'XOR-2-1-1024k');
  await createAndStop(cluster, '/striped/allocated', true);
  const kept = await active.createOutputStream('/active');
  const renewal = setInterval(() => void active.renewLease().catch(() => undefined), 200);
  try {
    for (const [path, length] of [['/written', 4n], ['/created', 0n], ['/allocated', 0n], ['/striped/allocated', 0n]]) {
      await waitFor(() => client.isFileClosed(path));
      expect((await client.getFileInfo(path)).getLen()).toBe(length);
    }
    expect(await client.isFileClosed('/active')).toBe(false);
    await kept.write(Buffer.from('still here'));
    await kept.close();
  } finally { clearInterval(renewal); }

  await createAndStop(cluster, '/restarted', true);
  await cluster.stopNameNode();
  await cluster.startNameNode();
  const again = await cluster.connect();
  await waitFor(() => again.isFileClosed('/restarted'));
  expect((await again.getFileInfo('/restarted')).getLen()).toBe(0n);
}, { dataNodes: 3, settings: { 'dfs.namenode.lease-hard-limit-sec': '1', 'dfs.namenode.lease-recheck-interval-ms': '100',
  'dfs.namenode.redundancy.considerLoad': 'false' } }), 60_000);
