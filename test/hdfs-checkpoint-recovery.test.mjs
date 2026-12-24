import { cp, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };

async function checkpoint(ns) {
  ns.setInSafeMode(true);
  try { expect(await ns.saveNamespace(0n, 0n)).toBe(true); }
  finally { ns.setInSafeMode(false); }
}

it.each(['invalid JSON', 'invalid schema'])('recovers from a committed image and edits with %s', async damage => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-checkpoint-damage-'));
  try {
    const ns = new HdfsNamespace(root);
    await ns.initialize();
    await ns.mkdirs('/data', directory, user);
    await ns.createFile('/data/file', file, user);
    await ns.complete('/data/file', 'writer', undefined, user);
    await ns.allowSnapshot('/data', user);
    await ns.createSnapshot('/data', 'before', user);
    await checkpoint(ns);
    await ns.rename('/data/file', '/data/renamed', user);

    const snapshotPath = join(root, 'namespace.snapshot.json');
    await writeFile(snapshotPath, damage === 'invalid JSON' ? '{' : JSON.stringify({ formatVersion: 1 }));
    const restored = new HdfsNamespace(root);
    await restored.initialize();
    expect((await restored.getStatus('/data/renamed', user, true)).permission).toBe(0o644);
    expect((await restored.getStatus('/data/.snapshot/before/file', user, true)).permission).toBe(0o644);
    expect(await restored.getStatus('/data/file', user, true)).toBeUndefined();
    expect(JSON.parse(await readFile(snapshotPath, 'utf8')).entries.some(e => e.path === '/data/renamed')).toBe(true);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('recovers a newer JSON checkpoint when the image marker was not committed', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-checkpoint-marker-'));
  const state = join(root, 'state');
  const images = join(state, 'fsimage-checkpoints');
  const backup = join(root, 'previous-images');
  try {
    const ns = new HdfsNamespace(state);
    await ns.initialize();
    await ns.mkdirs('/data', directory, user);
    await ns.allowSnapshot('/data', user);
    await ns.createSnapshot('/data', 'before', user);
    await checkpoint(ns);
    await cp(images, backup, { recursive: true });
    await ns.mkdirs('/data/new', directory, user);
    await ns.createSnapshot('/data', 'after', user);
    await checkpoint(ns);
    const newerTransaction = await ns.getCurrentEditLogTxid(user);

    await rm(images, { recursive: true });
    await cp(backup, images, { recursive: true });
    const restored = new HdfsNamespace(state);
    await restored.initialize();
    expect((await restored.getStatus('/data/new', user, true)).directory).toBe(true);
    expect((await restored.getSnapshotListing('/data', user)).map(s => s.name).sort()).toEqual(['after', 'before']);
    expect(BigInt((await readFile(join(images, 'CURRENT'), 'utf8')).trim())).toBe(newerTransaction);
  } finally { await rm(root, { recursive: true, force: true }); }
});
