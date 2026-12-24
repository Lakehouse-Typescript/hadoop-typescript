import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const root = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const cell = 1024n * 1024n;
const file = { ...directory, permission: 0o644, overwrite: false, replication: 3, blockSize: 2n * cell,
  clientName: 'writer', clientMachine: 'localhost' };

async function withNamespace(run) {
  const path = await mkdtemp(join(tmpdir(), 'namespace-accounting-'));
  try {
    const ns = new HdfsNamespace(path);
    await ns.initialize();
    await run(ns);
  } finally { await rm(path, { recursive: true, force: true }); }
}

it('counts the data and parity of erasure-coded files against space quotas', () => withNamespace(async ns => {
  await ns.mkdirs('/ec', directory, root);
  await ns.updateErasureCodingPolicy('RS-3-2-1024k', 'enable');
  await ns.setErasureCodingPolicy('/ec', 'RS-3-2-1024k', root);
  await ns.createFile('/ec/file', file, root);
  const { block } = await ns.addBlock('/ec/file', 'writer', undefined, root);
  const space = async () => (await ns.getContentSummary('/ec', root)).getSpaceConsumed();
  expect(await space()).toBe(5n * file.blockSize);
  await ns.complete('/ec/file', 'writer', { ...block, numBytes: 3n * cell + 100n }, root);
  // Three full cells, 100 more bytes, and two parity blocks as long as the first data block.
  expect(await space()).toBe(3n * cell + 100n + 2n * (cell + 100n));
}));

it('refuses renames that would nest snapshottable directories or move snapshots', () => withNamespace(async ns => {
  await ns.mkdirs('/outer/child', directory, root);
  await ns.mkdirs('/other/inner', directory, root);
  await ns.allowSnapshot('/outer', root);
  await ns.allowSnapshot('/other/inner', root);
  for (const rename of [() => ns.rename('/other', '/outer/child', root), () => ns.renameWithOptions('/other/inner', '/outer/inner', root, false)]) {
    await expect(rename()).rejects.toMatchObject({ name: 'org.apache.hadoop.hdfs.protocol.SnapshotException' });
  }
  expect(await ns.rename('/other', '/elsewhere', root)).toBe(true);
  await ns.mkdirs('/parent/kept', directory, root);
  await ns.allowSnapshot('/parent/kept', root);
  await ns.createSnapshot('/parent/kept', 'first', root);
  for (const change of [() => ns.rename('/parent', '/moved', root), () => ns.renameWithOptions('/parent/kept', '/moved', root, true),
    () => ns.delete('/parent', true, root)]) {
    await expect(change()).rejects.toMatchObject({ name: 'org.apache.hadoop.hdfs.protocol.SnapshotException' });
  }
  await ns.deleteSnapshot('/parent/kept', 'first', root);
  expect(await ns.rename('/parent', '/moved', root)).toBe(true);
}));
