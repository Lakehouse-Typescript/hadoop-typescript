import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';

const disk = vi.hoisted(() => ({ failWrite: false, close: vi.fn() }));
vi.mock('node:fs/promises', async importOriginal => {
  const fs = await importOriginal();
  return { ...fs, open: async (path, flags, ...args) => {
    const handle = await fs.open(path, flags, ...args);
    if (!disk.failWrite || flags !== 'a' || !String(path).includes('edits_inprogress_')) return handle;
    return {
      writeFile: async () => { throw Object.assign(new Error('Disk full'), { code: 'ENOSPC' }); },
      sync: () => handle.sync(),
      close: async () => { await handle.close(); disk.close(); },
    };
  } };
});

import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };

it('stops namespace operations when an edit segment cannot be opened', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-edit-open-'));
  try {
    const namespace = new HdfsNamespace(root);
    await namespace.initialize();
    const collision = join(root, 'edits_inprogress_0000000000000000001');
    await writeFile(collision, 'existing segment');
    await expect(namespace.mkdirs('/failed', directory, user)).rejects.toThrow(/Could not open HDFS edit log/);
    await expect(namespace.getStatus('/failed', user, true)).rejects.toThrow(/persistence is unavailable/);
    await rm(collision);
    const restored = new HdfsNamespace(root);
    await restored.initialize();
    expect(await restored.getStatus('/failed', user, true)).toBeUndefined();
    expect(await restored.mkdirs('/recovered', directory, user)).toBe(true);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('rolls back a failed append and restores the last committed edit', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-edit-append-'));
  try {
    const namespace = new HdfsNamespace(root);
    await namespace.initialize();
    await namespace.mkdirs('/committed', directory, user);
    expect((await readdir(root)).some(name => name.startsWith('edits_inprogress_'))).toBe(true);
    disk.failWrite = true;
    await expect(namespace.mkdirs('/failed', directory, user)).rejects.toThrow(/Could not append HDFS edit log/);
    expect(disk.close).toHaveBeenCalledOnce();
    await expect(namespace.getStatus('/committed', user, true)).rejects.toThrow(/persistence is unavailable/);
    disk.failWrite = false;
    const restored = new HdfsNamespace(root);
    await restored.initialize();
    expect((await restored.getStatus('/committed', user, true)).directory).toBe(true);
    expect(await restored.getStatus('/failed', user, true)).toBeUndefined();
  } finally {
    disk.failWrite = false;
    await rm(root, { recursive: true, force: true });
  }
});
