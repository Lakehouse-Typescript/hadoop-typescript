import { mkdir, mkdtemp, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { formatHdfsFsImageFileName, formatHdfsFsImageMd5 } from '../src/hdfs/server/fsimage.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };

it('reports unreadable and mismatched checkpoint markers and restores a valid checkpoint', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-checkpoint-marker-'));
  const images = join(root, 'fsimage-checkpoints'), marker = join(images, 'CURRENT');
  try {
    const namespace = new HdfsNamespace(root);
    await namespace.initialize();
    await namespace.mkdirs('/saved', directory, user);
    namespace.setInSafeMode(true);
    await namespace.saveNamespace(0n, 0n);
    const originalMarker = await readFile(marker, 'utf8');
    const transaction = BigInt(originalMarker.trim());
    const image = await readFile(join(images, formatHdfsFsImageFileName(transaction)));
    const otherName = formatHdfsFsImageFileName(transaction + 1n);
    await writeFile(marker, String(transaction + 1n));
    const failure = async () => new HdfsNamespace(root).initialize().catch(error => error);
    expect((await failure()).cause.message).toMatch(/Could not read committed HDFS FSImage/);
    await writeFile(join(images, otherName), image);
    await writeFile(join(images, otherName + '.md5'), formatHdfsFsImageMd5(image, otherName));
    expect((await failure()).cause.message).toMatch(/transaction ID does not match/);
    await rename(marker, marker + '.saved');
    await mkdir(marker);
    try { expect((await failure()).cause.message).toMatch(/checkpoint marker/); }
    finally { await rm(marker, { recursive: true }); await rename(marker + '.saved', marker); }
    await writeFile(marker, originalMarker);
    const restored = new HdfsNamespace(root);
    await restored.initialize();
    expect((await restored.getStatus('/saved', user, true)).directory).toBe(true);
    const configuration = new HdfsConfiguration();
    configuration.set('dfs.namenode.ec.system.default.policy', 'unknown');
    await expect(new HdfsNamespace(root, { configuration }).initialize()).rejects.toThrow(/Unknown default HDFS erasure coding policy/);
  } finally { await rm(root, { recursive: true, force: true }); }
});
