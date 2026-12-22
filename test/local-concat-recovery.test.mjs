import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, expect, it, vi } from 'vitest';
import { HadoopIOException, Path, RawLocalFileSystem } from '../src/common/fs/index.js';

const hooks = vi.hoisted(() => ({}));
vi.mock('node:fs/promises', async importOriginal => {
  const original = await importOriginal();
  return {
    ...original,
    copyFile: async (...args) => {
      const result = await original.copyFile(...args);
      await hooks.copy?.(...args);
      return result;
    },
    open: async (...args) => {
      await hooks.open?.(...args);
      return original.open(...args);
    },
    rename: async (...args) => {
      const result = await original.rename(...args);
      await hooks.rename?.(...args);
      return result;
    },
  };
});

const roots = [];
afterEach(async () => {
  delete hooks.copy; delete hooks.open; delete hooks.rename;
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })));
});
async function fixture() {
  const root = await mkdtemp(join(tmpdir(), 'local-concat-recovery-'));
  roots.push(root);
  const target = join(root, 'target'), source = join(root, 'source');
  await Promise.all([writeFile(target, 'target'), writeFile(source, 'source')]);
  return { root, target, source, fs: new RawLocalFileSystem() };
}

it('preserves a concurrently changed target and removes the staged copy', async () => {
  const { root, target, source, fs } = await fixture();
  hooks.copy = () => writeFile(target, 'new target');
  await expect(fs.concat(new Path(target), [new Path(source)])).rejects.toThrow(/target changed/);
  expect(await readFile(target, 'utf8')).toBe('new target');
  expect(await readFile(source, 'utf8')).toBe('source');
  expect((await readdir(root)).sort()).toEqual(['source', 'target']);
  await fs.close();
});

it('preserves a source changed before it is read', async () => {
  const { root, target, source, fs } = await fixture();
  hooks.open = file => file === source ? writeFile(source, 'new source') : undefined;
  await expect(fs.concat(new Path(target), [new Path(source)])).rejects.toThrow(/source changed/);
  expect(await readFile(target, 'utf8')).toBe('target');
  expect(await readFile(source, 'utf8')).toBe('new source');
  expect((await readdir(root)).sort()).toEqual(['source', 'target']);
  await fs.close();
});

it('reports a source changed after publication without deleting the new data', async () => {
  const { root, target, source, fs } = await fixture();
  hooks.rename = () => writeFile(source, 'new source');
  await expect(fs.concat(new Path(target), [new Path(source)])).rejects.toThrow(HadoopIOException);
  expect(await readFile(target, 'utf8')).toBe('targetsource');
  expect(await readFile(source, 'utf8')).toBe('new source');
  expect((await readdir(root)).sort()).toEqual(['source', 'target']);
  await fs.close();
});
