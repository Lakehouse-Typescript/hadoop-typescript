import { chmod, lstat, mkdir, mkdtemp, readFile, readdir, readlink, rm, stat, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, expect, it, vi } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { AccessControlException, FileAlreadyExistsException, FileNotFoundException, FsPermission, ParentNotDirectoryException,
  Path, RawLocalFileSystem } from '../src/common/fs/index.js';

const hooks = vi.hoisted(() => ({}));
vi.mock('node:fs/promises', async original => {
  const fs = await original();
  return {
    ...fs,
    async rename(...args) {
      hooks.rename?.(...args);
      return fs.rename(...args);
    },
    async cp(...args) {
      const result = await fs.cp(...args);
      hooks.cp?.(...args);
      return result;
    },
  };
});

const cleanups = [];
afterEach(async () => {
  for (const name of Object.keys(hooks)) delete hooks[name];
  for (const cleanup of cleanups.splice(0)) await cleanup();
});
async function fixture() {
  const root = await mkdtemp(join(tmpdir(), 'common-local-filesystem-'));
  const configuration = new Configuration();
  configuration.set('fs.permissions.umask-mode', '022');
  const fs = new RawLocalFileSystem(configuration);
  cleanups.push(() => fs.close(), () => rm(root, { recursive: true, force: true }));
  return { root, fs, path: (...parts) => new Path(join(root, ...parts)) };
}
const failure = code => Object.assign(new Error(code), { code });
const mode = async file => (await stat(file)).mode & 0o7777;

// Hadoop 3.5.0's FileSystem.getLocal gives the same results for these paths.
it('treats a path below a regular file as missing', async () => {
  const { root, fs, path } = await fixture();
  await writeFile(join(root, 'file'), 'content');
  await writeFile(join(root, 'other'), 'other');
  for (const missing of [path('file', 'x'), path('file', 'x', 'y')]) {
    expect(await fs.exists(missing)).toBe(false);
    expect(await fs.isDirectory(missing)).toBe(false);
    expect(await fs.isFile(missing)).toBe(false);
    expect(await fs.delete(missing, false)).toBe(false);
    expect(await fs.delete(missing, true)).toBe(false);
    for (const operation of [() => fs.getFileStatus(missing), () => fs.getFileLinkStatus(missing), () => fs.listStatus(missing),
      () => fs.open(missing), () => fs.append(missing), () => fs.truncate(missing, 0),
      () => fs.rename(missing, path('target'))]) {
      await expect(operation()).rejects.toBeInstanceOf(FileNotFoundException);
    }
    await expect(fs.mkdirs(missing)).rejects.toBeInstanceOf(ParentNotDirectoryException);
  }
  await expect(fs.rename(path('other'), path('file', 'x'))).rejects.toThrow(FileAlreadyExistsException);
  await expect(fs.rename(path('other'), path('file', 'x')))
    .rejects.toThrow(`Destination exists and is not a directory: ${join(root, 'file')}`);
  await expect(fs.rename(path('other'), path('file', 'x', 'y'))).rejects.toThrow(ParentNotDirectoryException);
  await expect(fs.create(path('file', 'x'))).rejects.toThrow(FileAlreadyExistsException);
  await expect(fs.create(path('file', 'x', 'y'))).rejects.toThrow(ParentNotDirectoryException);
  expect(await readFile(join(root, 'file'), 'utf8')).toBe('content');
  expect(await readFile(join(root, 'other'), 'utf8')).toBe('other');
});

it.skipIf(process.platform === 'win32')('gives missing parents default permissions', async () => {
  const { root, fs, path } = await fixture();
  expect(await fs.mkdirs(path('a', 'b', 'c'), new FsPermission(0o500))).toBe(true);
  expect(await Promise.all(['a', 'a/b', 'a/b/c'].map(name => mode(join(root, name))))).toEqual([0o755, 0o755, 0o500]);
  expect(await fs.mkdirs(path('a', 'b', 'd', 'e'))).toBe(true);
  expect(await mode(join(root, 'a/b/d/e'))).toBe(0o755);
  expect(await mode(join(root, 'a/b/c'))).toBe(0o500);
});

it('moves files and directories to another device', async () => {
  const { root, fs, path } = await fixture();
  await mkdir(join(root, 'source/nested'), { recursive: true });
  await writeFile(join(root, 'source/nested/file'), 'nested');
  await chmod(join(root, 'source/nested/file'), 0o640);
  await symlink('nested/file', join(root, 'source/link'));
  await writeFile(join(root, 'plain'), 'plain');
  hooks.rename = (from) => { if (!from.endsWith('.rename')) throw failure('EXDEV'); };
  expect(await fs.rename(path('source'), path('target'))).toBe(true);
  expect(await fs.rename(path('plain'), path('moved'))).toBe(true);
  expect((await readdir(root)).sort()).toEqual(['moved', 'target']);
  expect(await readFile(join(root, 'moved'), 'utf8')).toBe('plain');
  expect(await readFile(join(root, 'target/nested/file'), 'utf8')).toBe('nested');
  expect((await lstat(join(root, 'target/link'))).isSymbolicLink()).toBe(true);
  expect(await readlink(join(root, 'target/link'))).toBe('nested/file');
  if (process.platform !== 'win32') expect(await mode(join(root, 'target/nested/file'))).toBe(0o640);
});

it('keeps the source and leaves nothing behind when moving to another device fails', async () => {
  const { root, fs, path } = await fixture();
  await mkdir(join(root, 'source'));
  await writeFile(join(root, 'source/file'), 'content');
  hooks.rename = () => { throw failure('EXDEV'); };
  hooks.cp = () => { throw failure('EACCES'); };
  await expect(fs.rename(path('source'), path('target'))).rejects.toBeInstanceOf(AccessControlException);
  expect(await readdir(root)).toEqual(['source']);
  expect(await readFile(join(root, 'source/file'), 'utf8')).toBe('content');
});

it('resolves reused paths in the current working directory and reads fresh file metadata', async () => {
  const { root, fs, path } = await fixture();
  const name = new Path('a #1%');
  await mkdir(join(root, 'nested'));
  fs.setWorkingDirectory(path());
  await writeFile(join(root, 'a #1%'), 'one');
  expect(fs.pathToFile(name)).toBe(join(root, 'a #1%'));
  expect((await fs.getFileStatus(name)).getLen()).toBe(3n);
  await writeFile(join(root, 'a #1%'), 'longer');
  expect((await fs.getFileStatus(name)).getLen()).toBe(6n);
  fs.setWorkingDirectory(path('nested'));
  expect(fs.pathToFile(name)).toBe(join(root, 'nested', 'a #1%'));
  await expect(fs.getFileStatus(name)).rejects.toThrow(FileNotFoundException);
  await writeFile(join(root, 'nested', 'a #1%'), 'nested file');
  expect((await fs.getFileStatus(name)).getLen()).toBe(11n);
});
