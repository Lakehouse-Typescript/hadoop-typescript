import { chmod, mkdtemp, mkdir, readFile, rm, stat, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { FileAlreadyExistsException, HadoopIOException, Path, RawLocalFileSystem } from '../src/common/fs/index.js';

const roots = [];
afterEach(async () => { await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))); });
async function fixture() {
  const root = await mkdtemp(join(tmpdir(), 'local-mutations-'));
  roots.push(root);
  return { root, fs: new RawLocalFileSystem(new Configuration({ loadDefaults: false })),
    p: (...parts) => new Path(join(root, ...parts)) };
}

it('publishes renamed files without overwriting unless requested', async () => {
  const { root, fs, p } = await fixture();
  await Promise.all([writeFile(join(root, 'a'), 'A'), writeFile(join(root, 'b'), 'B')]);
  expect(await fs.renameFile(p('a'), p('b'))).toBe(false);
  expect(await readFile(join(root, 'b'), 'utf8')).toBe('B');
  expect(await fs.renameFile(p('a'), p('b'), true)).toBe(true);
  expect(await readFile(join(root, 'b'), 'utf8')).toBe('A');
  expect(await fs.renameFile(p('b'), p('c'))).toBe(true);
  await mkdir(join(root, 'dir'));
  await mkdir(join(root, 'dir', 'sub'));
  await expect(fs.rename(p('dir'), p('dir', 'sub'))).rejects.toThrow(HadoopIOException);
  await expect(fs.renameFile(p('dir'), p('other'))).rejects.toThrow(HadoopIOException);
  await writeFile(join(root, 'taken'), 'taken');
  await expect(fs.rename(p('c'), p('taken'))).rejects.toThrow(FileAlreadyExistsException);
  expect(await fs.rename(p('c'), p('c'))).toBe(true);
});

it('preserves target permissions and validates concat sources before modifying files', async () => {
  const { root, fs, p } = await fixture();
  await mkdir(join(root, 'other'));
  await Promise.all([
    writeFile(join(root, 'target'), 'T'), writeFile(join(root, 'one'), '1'),
    writeFile(join(root, 'two'), '2'), writeFile(join(root, 'other', 'three'), '3'),
  ]);
  await chmod(join(root, 'target'), 0o640);
  await symlink(join(root, 'one'), join(root, 'link'));
  await expect(fs.concat(p('target'), [p('one'), p('other', 'three')])).rejects.toThrow(HadoopIOException);
  await expect(fs.concat(p('target'), [p('link')])).rejects.toThrow(HadoopIOException);
  await expect(fs.concat(p('target'), [p('one'), p('one')])).rejects.toThrow(HadoopIOException);
  expect(await readFile(join(root, 'target'), 'utf8')).toBe('T');
  await fs.concat(p('target'), [p('two'), p('one')]);
  expect(await readFile(join(root, 'target'), 'utf8')).toBe('T21');
  expect((await stat(join(root, 'target'))).mode & 0o777).toBe(0o640);
  expect(await fs.exists(p('one'))).toBe(false);
  expect(await fs.exists(p('two'))).toBe(false);
});

it('sets the current local owner and group by name or ID', async () => {
  const { root, fs, p } = await fixture();
  const file = join(root, 'file');
  await writeFile(file, 'x');
  const metadata = await stat(file);
  const status = await fs.getFileStatus(p('file'));
  await fs.setOwner(p('file'), status.getOwner(), status.getGroup());
  await fs.setOwner(p('file'), String(metadata.uid));
  await fs.setOwner(p('file'), undefined, String(metadata.gid));
  expect([(await stat(file)).uid, (await stat(file)).gid]).toEqual([metadata.uid, metadata.gid]);
  await expect(fs.setOwner(p('file'), 'invalid/name')).rejects.toThrow();
});

it('reports local filesystem errors without changing existing files', async () => {
  const { root, fs, p } = await fixture();
  await writeFile(join(root, 'file'), 'original');
  await mkdir(join(root, 'directory'));
  await expect(fs.create(new Path('/'))).rejects.toThrow(FileAlreadyExistsException);
  await expect(fs.mkdirs(p('file'))).rejects.toThrow(FileAlreadyExistsException);
  await expect(fs.mkdirs(p('file', 'child'))).rejects.toThrow();
  await expect(fs.append(p('missing'))).rejects.toThrow();
  await expect(fs.append(p('directory'))).rejects.toThrow(FileAlreadyExistsException);
  await expect(fs.truncate(p('directory'), 0)).rejects.toThrow();
  await expect(fs.truncate(p('file'), -1)).rejects.toThrow();
  await expect(fs.truncate(p('file'), 100)).rejects.toThrow();
  await expect(fs.truncate(p('file'), 1n << 63n)).rejects.toThrow(RangeError);
  expect(await fs.rename(p('file'), p('missing', 'file'))).toBe(false);
  await expect(fs.rename(p('file'), p('file', 'child'))).rejects.toThrow();
  expect(await readFile(join(root, 'file'), 'utf8')).toBe('original');
  const status = await fs.getStatus(p('missing'));
  expect([status.getCapacity(), status.getUsed(), status.getRemaining()]).toEqual([0n, 0n, 0n]);
});
