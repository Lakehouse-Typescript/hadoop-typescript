import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { FsPermission } from '../src/common/fs/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';
import { withHdfsCluster, waitFor } from './helpers/hdfs-test-cluster.mjs';

const root = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };

async function writeBlock(ns, path, numBytes) {
  await ns.createFile(path, file, root);
  const { block } = await ns.addBlock(path, 'writer', undefined, root);
  const last = { ...block, numBytes };
  await ns.complete(path, 'writer', last, root);
  return last;
}

async function appendToBlock(ns, path, block, numBytes) {
  await ns.append(path, 'writer', root);
  const { generationStamp } = await ns.reservePipelineGeneration(block, 'writer');
  const updated = { ...block, generationStamp };
  await ns.updatePipeline(block, updated, 'writer');
  return { ...updated, numBytes };
}

const located = async (ns, path) => {
  const { entry, blocks } = await ns.getBlockLocations(path, 0n, 10_000n, root);
  return { length: entry.length, blocks: blocks.map(({ generationStamp, numBytes }) => ({ generationStamp, numBytes })) };
};

it('keeps snapshot data readable and stored after appends, deletion, and restarts', () => withHdfsCluster(async (cluster, client) => {
  const original = Buffer.alloc(1000, 65), tail = Buffer.from('tail');
  await client.mkdirs('/s', new FsPermission(0o755));
  await client.allowSnapshot('/s');
  for (const name of ['kept', 'deleted']) await cluster.write(client, `/s/${name}`, original);
  await client.createSnapshot('/s', 's1');
  for (const name of ['kept', 'deleted']) await cluster.append(client, `/s/${name}`, tail);
  expect(await client.readRange('/s/.snapshot/s1/kept')).toEqual(original);
  await client.delete('/s/deleted', false);
  const check = async (current) => {
    expect(await current.readRange('/s/kept')).toEqual(Buffer.concat([original, tail]));
    for (const name of ['kept', 'deleted']) {
      expect(await current.readRange(`/s/.snapshot/s1/${name}`)).toEqual(original);
      expect((await current.getFileInfo(`/s/.snapshot/s1/${name}`)).getLen()).toBe(1000n);
    }
  };
  await check(client);

  await cluster.nodes[0].close();
  await cluster.stopNameNode();
  await cluster.startNameNode();
  await cluster.startDataNode(0);
  const restarted = await cluster.connect();
  await waitFor(async () => (await restarted.getDatanodeStorageReport())[0]?.storageReports.length > 0);
  await sleep(1500);
  expect(await cluster.nodes[0].listStoredBlocks()).toHaveLength(2);
  await check(restarted);
}, { settings: { 'dfs.namenode.redundancy.interval.seconds': '1' } }), 40_000);

it('moves the stamp of a shared block for pipeline updates, recovery, replay, and saved images', async () => {
  const path = await mkdtemp(join(tmpdir(), 'snapshot-append-'));
  try {
    let ns = new HdfsNamespace(path);
    await ns.initialize();
    await ns.mkdirs('/s', directory, root);
    await ns.allowSnapshot('/s', root);
    const appended = await writeBlock(ns, '/s/appended', 600n);
    const recovered = await writeBlock(ns, '/s/recovered', 600n);
    const removed = await writeBlock(ns, '/s/removed', 600n);
    await ns.createSnapshot('/s', 's1', root);

    const appendedLast = await appendToBlock(ns, '/s/appended', appended, 700n);
    expect(await located(ns, '/s/.snapshot/s1/appended'))
      .toEqual({ length: 600n, blocks: [{ generationStamp: appendedLast.generationStamp, numBytes: 600n }] });
    await ns.complete('/s/appended', 'writer', appendedLast, root);
    await ns.append('/s/recovered', 'writer', root);
    const { recoveryId } = await ns.beginBlockRecovery('/s/recovered');
    await ns.commitBlockSynchronization(recovered.blockId, recovered.generationStamp, recoveryId, 650n, true, false);
    const removedLast = await appendToBlock(ns, '/s/removed', removed, 900n);
    await ns.complete('/s/removed', 'writer', removedLast, root);
    await ns.delete('/s/removed', false, root);

    const check = async () => {
      for (const [name, generationStamp] of [['appended', appendedLast.generationStamp], ['recovered', recoveryId],
        ['removed', removedLast.generationStamp]]) {
        expect(await located(ns, `/s/.snapshot/s1/${name}`)).toEqual({ length: 600n, blocks: [{ generationStamp, numBytes: 600n }] });
      }
      const report = await ns.getBlockReportSnapshot();
      expect(report.blocks.get(removed.blockId)).toMatchObject({ generationStamp: removedLast.generationStamp, numBytes: 900n });
      expect([...report.snapshotOnlyBlockIds]).toEqual([removed.blockId]);
      expect((await ns.getContentSummary('/s/.snapshot/s1', root)).getLength()).toBe(1800n);
    };
    await check();
    ns = new HdfsNamespace(path);
    await ns.initialize();
    await check();
    // The JSON file is the newest state when a crash precedes the image marker; without it the image is used.
    await rm(join(path, 'namespace.snapshot.json'));
    ns = new HdfsNamespace(path);
    await ns.initialize();
    await check();
  } finally { await rm(path, { recursive: true, force: true }); }
});

it('repairs the stamp in snapshots saved by an older version', async () => {
  const path = await mkdtemp(join(tmpdir(), 'snapshot-append-'));
  try {
    const ns = new HdfsNamespace(path);
    await ns.initialize();
    await ns.mkdirs('/s', directory, root);
    await ns.allowSnapshot('/s', root);
    const block = await writeBlock(ns, '/s/file', 600n);
    await ns.createSnapshot('/s', 's1', root);
    const last = await appendToBlock(ns, '/s/file', block, 700n);
    await ns.complete('/s/file', 'writer', last, root);
    await new HdfsNamespace(path).initialize();
    const jsonPath = join(path, 'namespace.snapshot.json');
    const saved = JSON.parse(await readFile(jsonPath, 'utf8'));
    const old = saved.snapshots[0].entries.find(entry => entry.path === '/s/file').blocks[0];
    expect(old).toMatchObject({ generationStamp: last.generationStamp.toString(), numBytes: '700' });
    Object.assign(old, { generationStamp: block.generationStamp.toString(), numBytes: '600' });
    await writeFile(jsonPath, JSON.stringify(saved));
    const loaded = new HdfsNamespace(path);
    await loaded.initialize();
    expect(await located(loaded, '/s/.snapshot/s1/file'))
      .toEqual({ length: 600n, blocks: [{ generationStamp: last.generationStamp, numBytes: 600n }] });
  } finally { await rm(path, { recursive: true, force: true }); }
});
