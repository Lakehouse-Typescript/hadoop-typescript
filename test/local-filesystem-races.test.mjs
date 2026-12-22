import { access, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, expect, it, vi } from 'vitest';
import { AccessControlException, FileNotFoundException, FsAction, FsPermission, HadoopIOException,
  ParentNotDirectoryException, Path, RawLocalFileSystem } from '../src/common/fs/index.js';

const hooks = vi.hoisted(() => ({}));
vi.mock('node:fs/promises', async original => {
  const fs = await original();
  return {
    ...fs,
    async open(...args) {
      await hooks.beforeOpen?.(...args);
      const handle = await fs.open(...args);
      await hooks.open?.(handle, ...args);
      return handle;
    },
    async statfs(...args) {
      await hooks.statfs?.(...args);
      return fs.statfs(...args);
    },
    async mkdir(...args) {
      await hooks.mkdir?.(fs, ...args);
      return fs.mkdir(...args);
    },
    async readdir(...args) {
      const result = await fs.readdir(...args);
      await hooks.readdir?.(fs, ...args);
      return result;
    },
    async stat(...args) {
      await hooks.stat?.(fs, ...args);
      return fs.stat(...args);
    },
    async lstat(...args) {
      await hooks.lstat?.(fs, ...args);
      return fs.lstat(...args);
    },
    async rename(...args) {
      await hooks.rename?.(fs, ...args);
      return fs.rename(...args);
    },
  };
});

const roots = [];
afterEach(async () => {
  for (const name of Object.keys(hooks)) delete hooks[name];
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })));
});
async function fixture() {
  const root = await mkdtemp(join(tmpdir(), 'local-filesystem-races-'));
  roots.push(root);
  return { root, fs: new RawLocalFileSystem() };
}
const failure = code => Object.assign(new Error(code), { code });

it('removes a newly created file when setting its permissions fails', async () => {
  const { root, fs } = await fixture();
  const file = join(root, 'created');
  let handle;
  hooks.open = (opened, path, flags) => {
    if (path === file && flags === 'w') {
      handle = opened;
      opened.chmod = async () => { throw failure('EACCES'); };
    }
  };
  try {
    await expect(fs.create(new Path(file))).rejects.toBeInstanceOf(AccessControlException);
    expect(handle.fd).toBe(-1);
    await expect(access(file)).rejects.toMatchObject({ code: 'ENOENT' });
  } finally { await fs.close(); }
});

it('handles children removed during a directory listing and propagates other errors', async () => {
  const { root, fs } = await fixture();
  const removed = join(root, 'removed'), retained = join(root, 'retained');
  await Promise.all([writeFile(removed, 'a'), writeFile(retained, 'b')]);
  hooks.readdir = async (native, path) => { if (path === root) await native.unlink(removed); };
  try {
    expect((await fs.listStatus(new Path(root))).map(status => status.getPath().getName())).toEqual(['retained']);
    delete hooks.readdir;
    hooks.stat = (_native, path) => { if (path === retained) throw failure('EACCES'); };
    await expect(fs.listStatus(new Path(root))).rejects.toBeInstanceOf(AccessControlException);
  } finally { await fs.close(); }
});

it('keeps the source when the rename destination parent disappears', async () => {
  const { root, fs } = await fixture();
  const source = join(root, 'source'), parent = join(root, 'parent'), target = join(parent, 'target');
  await writeFile(source, 'content');
  await mkdir(parent);
  hooks.rename = async (native, from, to) => {
    if (from === source && to === target) await native.rmdir(parent);
  };
  try {
    expect(await fs.rename(new Path(source), new Path(target))).toBe(false);
    expect(await readFile(source, 'utf8')).toBe('content');
  } finally { await fs.close(); }
});

it('reports filesystem errors while creating directories', async () => {
  const { root, fs } = await fixture();
  const target = join(root, 'dir');
  try {
    for (const [code, type] of [['ENOTDIR', ParentNotDirectoryException], ['EACCES', AccessControlException]]) {
      hooks.mkdir = (_native, path) => { if (path === target) throw failure(code); };
      await expect(fs.mkdirs(new Path(target))).rejects.toBeInstanceOf(type);
    }
  } finally { await fs.close(); }
});

it('reports failures after a file has been checked for append or truncate', async () => {
  const { root, fs } = await fixture();
  const file = join(root, 'file');
  await writeFile(file, 'original');
  try {
    for (const [flags, operation] of [['a', () => fs.append(new Path(file))],
      ['r+', () => fs.truncate(new Path(file), 2)]]) {
      hooks.beforeOpen = (path, mode) => { if (path === file && mode === flags) throw failure('EACCES'); };
      await expect(operation()).rejects.toBeInstanceOf(AccessControlException);
      expect(await readFile(file, 'utf8')).toBe('original');
    }
    hooks.statfs = () => { throw failure('EACCES'); };
    await expect(fs.getStatus(new Path(root))).rejects.toBeInstanceOf(AccessControlException);
    hooks.stat = (_native, path) => { if (path === root) throw failure('EACCES'); };
    await expect(fs.mkdirs(new Path(root))).rejects.toBeInstanceOf(AccessControlException);
  } finally { await fs.close(); }
});

it('keeps concat inputs when a source changes or ends during copying', async () => {
  const { root, fs } = await fixture();
  const target = join(root, 'target'), source = join(root, 'source');
  await writeFile(target, 'target'); await writeFile(source, 'source');
  try {
    hooks.open = async (_handle, path) => { if (path === source) await writeFile(source, 'changed'); };
    await expect(fs.concat(new Path(target), [new Path(source)])).rejects.toThrow(/source changed/);
    expect(await readFile(target, 'utf8')).toBe('target');
    hooks.open = (handle, path) => { if (path === source) handle.read = async () => ({ bytesRead: 0 }); };
    await expect(fs.concat(new Path(target), [new Path(source)])).rejects.toThrow(/source ended early/);
    expect(await readFile(target, 'utf8')).toBe('target');
    delete hooks.open;
    hooks.rename = async (_native, from, to) => { if (to === target && from !== target) await writeFile(source, 'replacement'); };
    await expect(fs.concat(new Path(target), [new Path(source)])).rejects.toThrow(/completed; could not remove source/);
    expect(await readFile(target, 'utf8')).toBe('targetchanged');
    expect(await readFile(source, 'utf8')).toBe('replacement');
  } finally { await fs.close(); }
});

it('maps missing and inaccessible local metadata operations', async () => {
  const { root, fs } = await fixture();
  const file = join(root, 'file'), missing = new Path(join(root, 'missing'));
  await writeFile(file, 'content');
  try {
    await expect(fs.setPermission(missing, new FsPermission(0o600))).rejects.toBeInstanceOf(FileNotFoundException);
    await expect(fs.access(missing, FsAction.READ)).rejects.toBeInstanceOf(FileNotFoundException);
    await expect(fs.setTimes(missing, 1000, 1000)).rejects.toBeInstanceOf(FileNotFoundException);
    await expect(fs.createSymlink(new Path(file), new Path(file))).rejects.toThrow(/create symbolic link/);
    await expect(fs.delete(new Path(join(file, 'child')))).rejects.toBeInstanceOf(ParentNotDirectoryException);
    await expect(fs.setOwner(new Path(file), '4294967296')).rejects.toThrow(/out of range/);
    await expect(fs.concat(missing, [new Path(file)])).rejects.toBeInstanceOf(FileNotFoundException);
    hooks.readdir = (_native, path) => { if (path === root) throw failure('EACCES'); };
    await expect(fs.listStatus(new Path(root))).rejects.toBeInstanceOf(AccessControlException);
  } finally { await fs.close(); }
});

it('reports rename failures when the destination cannot be inspected or the source disappears', async () => {
  const { root, fs } = await fixture();
  const source = join(root, 'source'), target = join(root, 'target');
  await writeFile(source, 'content');
  try {
    hooks.lstat = (_native, path) => { if (path === target) throw failure('EACCES'); };
    await expect(fs.rename(new Path(source), new Path(target))).rejects.toBeInstanceOf(AccessControlException);
    delete hooks.lstat;
    hooks.rename = async (native, from) => { if (from === source) await native.unlink(source); };
    await expect(fs.rename(new Path(source), new Path(target))).rejects.toBeInstanceOf(FileNotFoundException);
  } finally { await fs.close(); }
});
