import { expect, it, vi } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import {
  FileNotFoundException, FileStatus, FileSystem, FsAction, FsPermission, HadoopIOException,
  HadoopUri, IllegalArgumentException, Path, UnsupportedOperationException,
} from '../src/common/fs/index.js';

class ReadOnlyFileSystem extends FileSystem {
  constructor() {
    const configuration = new Configuration({ loadDefaults: false });
    configuration.set('user.name', 'user03');
    super(new HadoopUri('readonly', 'cluster', '/'), configuration);
    this.entries = new Map([
      ['/', { directory: true }], ['/user', { directory: true }], ['/user/user03', { directory: true }],
      ['/user/user03/.Trash', { directory: true }], ['/user/user03/file', { length: 12, replication: 2 }],
      ['/user/user06', { directory: true }], ['/user/user06/.Trash', { directory: true }],
    ]);
  }
  async getFileStatus(path) {
    const qualified = this.makeQualified(path);
    const name = qualified.toUri().path;
    if (name === '/denied') throw new HadoopIOException('Access denied');
    const entry = this.entries.get(name);
    if (entry === undefined) throw new FileNotFoundException(name);
    return new FileStatus({ ...entry, path: qualified });
  }
  async listStatus(path) {
    const parent = this.makeQualified(path).toUri().path;
    const children = [...this.entries.keys()].filter(name => name.slice(0, name.lastIndexOf('/')) === parent);
    return Promise.all(children.map(name => this.getFileStatus(new Path(name))));
  }
}

it('provides filesystem defaults and handles missing or unavailable paths', async () => {
  const fs = new ReadOnlyFileSystem();
  expect(fs.getHomeDirectory().toString()).toBe('readonly://cluster/user/user03');
  expect((await fs.getTrashRoot()).toString()).toBe('readonly://cluster/user/user03/.Trash');
  expect((await fs.getTrashRoots(false)).map(status => status.getPath().toUri().path)).toEqual(['/user/user03/.Trash']);
  expect((await fs.getTrashRoots(true)).map(status => status.getPath().toUri().path)).toEqual(['/user/user03/.Trash', '/user/user06/.Trash']);
  const file = new Path('/user/user03/file'), missing = new Path('/missing');
  expect(await fs.isFile(file)).toBe(true);
  expect(await fs.exists(missing)).toBe(false);
  expect(await fs.isFile(missing)).toBe(false);
  await expect(fs.exists(new Path('/denied'))).rejects.toThrow(/Access denied/);
  await expect(fs.isFile(new Path('/denied'))).rejects.toThrow(/Access denied/);
  expect(await fs.globStatus(missing)).toBeNull();
  expect(await fs.globStatus(new Path('/missing/*'))).toEqual([]);
  await expect(fs.globStatus(new Path('/denied'))).rejects.toThrow(/Access denied/);
  expect((await fs.getFileLinkStatus(file)).getLen()).toBe(12n);
  expect(await fs.getFileBlockLocations(file, 1, 2)).toEqual([{ hosts: [], offset: 0n, length: 12n }]);
  expect(await fs.getFileBlockLocations(file, 12, 1)).toEqual([]);
  expect((await fs.getStatus()).getRemaining()).toBe(0x7fff_ffff_ffff_ffffn);
  expect((await fs.getContentSummary(new Path('/user'))).getSpaceConsumed()).toBe(24n);
  await expect(fs.getTrashRoots(true)).resolves.toHaveLength(2);
  vi.spyOn(fs, 'listStatus').mockRejectedValueOnce(new HadoopIOException('offline'));
  expect(await fs.getTrashRoots(true)).toEqual([]);
  vi.restoreAllMocks();
});

it('reports unsupported operations and rejects qualified paths with queries', async () => {
  const fs = new ReadOnlyFileSystem(), path = new Path('/user/user03/file');
  expect(fs.supportsSymlinks()).toBe(false);
  const calls = [
    () => fs.setPermission(path, new FsPermission('600')), () => fs.setOwner(path, 'user03'),
    () => fs.access(path, FsAction.READ), () => fs.setTimes(path, 1n, 1n), () => fs.concat(path, []),
    () => fs.truncate(path, 0n), () => fs.getLinkTarget(path), () => fs.createSymlink(path, path),
    () => fs.renameFile(path, path),
  ];
  for (const call of calls) await expect(call()).rejects.toThrow(UnsupportedOperationException);
  expect(() => fs.makeQualified(Path.fromUri('readonly://cluster/file?query'))).toThrow(IllegalArgumentException);
});
