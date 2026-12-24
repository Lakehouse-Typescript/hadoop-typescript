import { mkdir, mkdtemp, readFile, readdir, rename, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };

it.each(['snapshot', 'marker'])('recovers after a checkpoint %s cannot be replaced', async stage => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-checkpoint-rollback-'));
  try {
    const ns = new HdfsNamespace(root);
    await ns.initialize();
    await ns.mkdirs('/committed', directory, user);
    ns.setInSafeMode(true);
    await ns.saveNamespace(0n, 0n);
    ns.setInSafeMode(false);
    await ns.mkdirs('/later', directory, user);

    const imageDirectory = join(root, 'fsimage-checkpoints');
    const marker = join(imageDirectory, 'CURRENT');
    const previousMarker = await readFile(marker, 'utf8');
    const blocked = stage === 'snapshot' ? join(root, 'namespace.snapshot.json') : marker;
    const saved = join(root, '.saved-checkpoint-file');
    await rename(blocked, saved);
    await mkdir(blocked);
    try {
      ns.setInSafeMode(true);
      await expect(ns.saveNamespace(0n, 0n)).rejects.toThrow(/Could not commit/);
    } finally {
      await rm(blocked, { recursive: true, force: true });
      await rename(saved, blocked);
    }
    expect(await readFile(marker, 'utf8')).toBe(previousMarker);
    expect((await readdir(imageDirectory)).filter(name => name.includes('.tmp-'))).toEqual([]);
    const restored = new HdfsNamespace(root);
    await restored.initialize();
    expect((await restored.getStatus('/committed', user, true)).directory).toBe(true);
    expect((await restored.getStatus('/later', user, true)).directory).toBe(true);
    expect(BigInt((await readFile(marker, 'utf8')).trim())).toBe(await restored.getCurrentEditLogTxid(user));
  } finally { await rm(root, { recursive: true, force: true }); }
});
