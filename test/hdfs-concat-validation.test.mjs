import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 4096n,
  clientName: 'writer', clientMachine: 'localhost' };

it('validates concat inputs before changing any files', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-concat-validation-'));
  try {
    const namespace = new HdfsNamespace(root);
    await namespace.initialize();
    await namespace.mkdirs('/data', directory, user);
    await namespace.mkdirs('/other', directory, user);
    const create = async (path, options = {}, length = 100n) => {
      await namespace.createFile(path, { ...file, ...options }, user);
      const { block } = await namespace.addBlock(path, 'writer', undefined, user);
      await namespace.complete(path, 'writer', { ...block, numBytes: length }, user);
    };
    await create('/data/target');
    await create('/data/source');
    await create('/other/source');
    await create('/data/large', { blockSize: 8192n });
    await namespace.createFile('/data/working', file, user);
    await namespace.createFile('/data/empty', file, user);
    await namespace.complete('/data/empty', 'writer', undefined, user);
    await namespace.updateErasureCodingPolicy('RS-3-2-1024k', 'enable');
    await create('/data/striped', { erasureCodingPolicy: 'RS-3-2-1024k' });
    const concat = (target, sources) => namespace.concat(target, sources, user);
    for (const [target, sources, message] of [
      ['/data', ['/data/source'], /Path is not a file: \/data$/],
      ['/data/target', [], /source count/],
      ['/data/target', ['/data'], /Path is not a file: \/data$/],
      ['/data/target', ['/data/target'], /same with the target file/],
      ['/data/target', ['/data/source', '/data/source'], /two of the source files are the same/],
      ['/data/target', ['/other/source'], /not in the same directory/],
      ['/data/target', ['/data/large'], /greater than the target file's preferred block size/],
      ['/data/target', ['/data/working'], /invalid or empty or underConstruction/],
      ['/data/target', ['/data/empty'], /invalid or empty or underConstruction/],
      ['/data/target', ['/data/striped'], /different erasure coding policy/],
    ]) await expect(concat(target, sources)).rejects.toThrow(message);
    await namespace.allowSnapshot('/data', user);
    await namespace.createSnapshot('/data', 'before', user);
    await expect(concat('/data/target', ['/data/source'])).rejects.toThrow(/is in snapshot/);
    await namespace.deleteSnapshot('/data', 'before', user);
    await concat('/data/target', ['/data/source']);
    expect((await namespace.getEntryWithSymlinkResolution('/data/target', user)).entry.length).toBe(200n);
    expect(await namespace.getEntryWithSymlinkResolution('/data/source', user)).toEqual({});
  } finally { await rm(root, { recursive: true, force: true }); }
});
