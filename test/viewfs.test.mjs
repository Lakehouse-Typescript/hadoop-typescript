import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import {
  AccessControlException, FileNotFoundException, FileSystem, FsAction, FsPermission,
  HadoopIOException, IllegalArgumentException, Path, UnsupportedOperationException,
} from '../src/common/fs/index.js';
import { ViewFsRegexMount } from '../src/common/fs/view-regex-mount.js';

const directories = [];
async function directory() {
  const dir = await mkdtemp(join(tmpdir(), 'hadoop-viewfs-'));
  directories.push(dir);
  return dir;
}
afterEach(async () => { await Promise.all(directories.splice(0).map(dir => rm(dir, { recursive: true, force: true }))); });
const uri = dir => pathToFileURL(dir).href;
const path = name => new Path(name);
function conf() { return new Configuration({ loadDefaults: false }).set('user.name', 'alice'); }
async function write(fs, name, value, options) {
  const stream = await fs.create(path(name), options);
  try { await stream.write(value); } finally { await stream.close(); }
}
async function read(fs, name) {
  const stream = await fs.open(path(name));
  try {
    const data = Buffer.alloc(await stream.available());
    await stream.readFully(data);
    return data.toString();
  } finally { await stream.close(); }
}

describe('ViewFS mount tables', () => {
  it('routes nested mounts, reports synthetic directories, and protects mount points', async () => {
    const dir = await directory();
    const a = join(dir, 'a'), b = join(dir, 'b'), fallback = join(dir, 'fallback');
    await Promise.all([a, b, fallback].map(item => mkdir(item)));
    const config = conf().set('fs.viewfs.mounttable.default.link./data', uri(a))
      .set('fs.viewfs.mounttable.default.link./data/nested', uri(b))
      .set('fs.viewfs.mounttable.default.linkFallback', uri(fallback));
    const fs = FileSystem.get('viewfs:///', config);
    try {
      expect(fs.getHomeDirectory().toString()).toBe('viewfs:///user/alice');
      expect((await fs.getFileStatus(path('/'))).isDirectory()).toBe(true);
      expect((await fs.listStatus(path('/'))).map(s => s.getPath().getName()).sort()).toEqual(['data']);
      expect((await fs.getFileLinkStatus(path('/data'))).isSymlink()).toBe(true);
      expect(fs.getMountTargets(path('/data')).map(String)).toEqual([new Path(new URL(uri(a))).toString()]);
      expect((await fs.getMountPointStatuses(path('/')))).toHaveLength(3);
      await write(fs, '/data/first', 'one');
      await write(fs, '/data/nested/second', 'two');
      await write(fs, '/elsewhere', 'fallback');
      expect(await readFile(join(a, 'first'), 'utf8')).toBe('one');
      expect(await readFile(join(b, 'second'), 'utf8')).toBe('two');
      expect(await readFile(join(fallback, 'elsewhere'), 'utf8')).toBe('fallback');
      expect(await read(fs, '/data/first')).toBe('one');
      expect((await fs.listStatus(path('/data'))).map(s => s.getPath().getName()).sort()).toEqual(['first', 'nested']);
      await fs.access(path('/'), FsAction.READ);
      await expect(fs.access(path('/'), FsAction.WRITE)).rejects.toThrow(AccessControlException);
      await expect(fs.delete(path('/data'), true)).rejects.toThrow(AccessControlException);
      await expect(fs.rename(path('/data/first'), path('/data/nested/moved'))).rejects.toThrow(HadoopIOException);
      await fs.setPermission(path('/data/first'), new FsPermission('600'));
      expect((await fs.getFileStatus(path('/data/first'))).getPermission().toShort()).toBe(0o600);
      expect((await fs.resolvePath(path('/data/first'))).toString()).toContain('file:');
      expect((await fs.getEnclosingRoot(path('/data/first'))).toString()).toBe('viewfs:///data');
      expect(await fs.getAllStoragePolicies()).toEqual([]);
      await expect(fs.getStoragePolicy(path('/data/first'))).rejects.toThrow(UnsupportedOperationException);
      expect(await fs.rename(path('/data/first'), path('/data/renamed'))).toBe(true);
      expect(await fs.delete(path('/data/renamed'))).toBe(true);
      expect(await fs.mkdirs(path('/data/folder'))).toBe(true);
      expect(await fs.mkdirs(path('/data'))).toBe(true);
    } finally { await fs.close(); }
    await expect(fs.getFileStatus(path('/'))).rejects.toThrow(HadoopIOException);
  });

  it('merges listings and stages replicated Nfly writes with repair on read', async () => {
    const dir = await directory();
    const a = join(dir, 'a'), b = join(dir, 'b');
    await Promise.all([mkdir(a), mkdir(b)]);
    await writeFile(join(a, 'one'), '1');
    await writeFile(join(b, 'two'), '2');
    const config = conf().set('fs.viewfs.mounttable.default.linkMerge./merged', uri(a) + ',' + uri(b))
      .set('fs.viewfs.mounttable.default.linkNfly.minReplication=2,readMostRecent=true,repairOnRead=true./rep', uri(a) + ',' + uri(b));
    const fs = FileSystem.get('viewfs:///', config);
    try {
      expect((await fs.listStatus(path('/merged'))).map(s => s.getPath().getName()).sort()).toEqual(['one', 'two']);
      expect(await read(fs, '/merged/two')).toBe('2');
      await write(fs, '/merged/three', '3');
      expect(await readFile(join(a, 'three'), 'utf8')).toBe('3');
      await write(fs, '/rep/replica', 'replicated', { overwrite: false });
      expect(await readFile(join(a, 'replica'), 'utf8')).toBe('replicated');
      expect(await readFile(join(b, 'replica'), 'utf8')).toBe('replicated');
      await expect(fs.create(path('/rep/replica'), { overwrite: false })).rejects.toThrow();
      await expect(fs.append(path('/rep/replica'))).rejects.toThrow(UnsupportedOperationException);
      await rm(join(b, 'replica'));
      expect(await read(fs, '/rep/replica')).toBe('replicated');
      expect(await readFile(join(b, 'replica'), 'utf8')).toBe('replicated');
      await write(fs, '/rep/replica', 'replacement');
      expect(await readFile(join(a, 'replica'), 'utf8')).toBe('replacement');
      expect(await fs.rename(path('/rep/replica'), path('/rep/renamed'))).toBe(true);
      expect(await fs.delete(path('/rep/renamed'))).toBe(true);
      expect(await fs.mkdirs(path('/rep/subdir'))).toBe(true);
      await expect(fs.renameFile(path('/rep/a'), path('/rep/b'))).rejects.toThrow(UnsupportedOperationException);
    } finally { await fs.close(); }
  });

  it('validates mount configuration and supports root, fallback and rename strategies', async () => {
    const dir = await directory();
    const a = join(dir, 'a'), b = join(dir, 'b');
    await Promise.all([mkdir(a), mkdir(b)]);
    const config = conf().set('fs.viewfs.mounttable.default.link./a', uri(a))
      .set('fs.viewfs.mounttable.default.link./b', uri(b))
      .set('fs.viewfs.rename.strategy', 'SAME_FILESYSTEM_ACROSS_MOUNTPOINT');
    const fs = FileSystem.get('viewfs:///', config);
    try {
      await write(fs, '/a/file', 'x');
      expect(await fs.rename(path('/a/file'), path('/b/file'))).toBe(true);
      expect(await read(fs, '/b/file')).toBe('x');
      await expect(fs.getAllErasureCodingPolicies()).rejects.toThrow(UnsupportedOperationException);
      await expect(fs.open(path('/unknown'))).rejects.toThrow(FileNotFoundException);
    } finally { await fs.close(); }
    const root = FileSystem.get('viewfs:///', conf().set('fs.viewfs.mounttable.default.linkMergeSlash', uri(a)));
    try { expect((await root.getFileStatus(path('/'))).isDirectory()).toBe(true); } finally { await root.close(); }
    const invalid = [
      conf(),
      conf().set('fs.viewfs.rename.strategy', 'bad'),
      conf().set('fs.viewfs.mounttable.default.link./', uri(a)),
      conf().set('fs.viewfs.mounttable.default.link./a', 'relative'),
      conf().set('fs.viewfs.mounttable.default.linkMergeSlash', uri(a)).set('fs.viewfs.mounttable.default.link./a', uri(a)),
      conf().set('fs.viewfs.mounttable.default.link./a', 'viewfs:///a'),
      conf().set('fs.viewfs.mounttable.default.linkNfly.minReplication=3./a', uri(a) + ',' + uri(b)),
      conf().set('fs.viewfs.mounttable.default.linkMerge./a', uri(a) + ',' + uri(a)),
      conf().set('fs.viewfs.mounttable.nested.mount.point.supported', 'false')
        .set('fs.viewfs.mounttable.default.link./a', uri(a)).set('fs.viewfs.mounttable.default.link./a/b', uri(b)),
    ];
    for (const item of invalid) expect(() => FileSystem.get('viewfs:///', item)).toThrow();
    expect(() => FileSystem.get('viewfs:///', conf().set('fs.viewfs.mounttable.default.homedir', 'relative'))).toThrow(IllegalArgumentException);
  });

  it('expands Java-style regex groups and destination rewrites', () => {
    const mount = new ViewFsRegexMount('^/user/(?<name>[a-z]+)', 'file:///tmp/${name}');
    expect(mount.resolve('/user/alice/file', true)).toEqual({ source: '/user/alice', target: 'file:///tmp/alice' });
    expect(mount.resolve('/user/alice', false)).toBeUndefined();
    const rewrite = new ViewFsRegexMount('^/([a-z]+)', 'file:///tmp/$1', 'replaceresolveddstpath:([a-z]+):$1-x');
    expect(rewrite.resolve('/alice/file', true).target).toContain('alice-x');
    expect(() => new ViewFsRegexMount('[', 'file:///')).toThrow(IllegalArgumentException);
    expect(() => new ViewFsRegexMount('a', 'file:///', 'bad')).toThrow(IllegalArgumentException);
    expect(() => new ViewFsRegexMount('a', 'file:///${unknown}').resolve('a', true)).toThrow(IllegalArgumentException);
  });

  it('routes through nested view tables and detects a cycle across tables', async () => {
    const dir = await directory();
    const config = conf().set('fs.viewfs.mounttable.outer.link./inner', 'viewfs://middle/')
      .set('fs.viewfs.mounttable.middle.link./deep', 'viewfs://leaf/')
      .set('fs.viewfs.mounttable.leaf.link./data', uri(dir));
    const fs = FileSystem.get('viewfs://outer/', config);
    try {
      await write(fs, '/inner/deep/data/file', 'nested');
      expect(await readFile(join(dir, 'file'), 'utf8')).toBe('nested');
      expect(await read(fs, '/inner/deep/data/file')).toBe('nested');
    } finally { await fs.close(); }
    const cyclic = conf().set('fs.viewfs.mounttable.outer.link./inner', 'viewfs://middle/')
      .set('fs.viewfs.mounttable.middle.link./deep', 'viewfs://leaf/')
      .set('fs.viewfs.mounttable.leaf.link./back', 'viewfs://outer/');
    expect(() => FileSystem.get('viewfs://outer/', cyclic)).toThrow(/Circular ViewFS/);
  });

  it('resolves absolute regex targets using the default filesystem', async () => {
    const dir = await directory();
    await mkdir(join(dir, 'alice'));
    const config = conf().set('fs.defaultFS', 'file:///')
      .set('fs.viewfs.mounttable.default.linkRegex.^/users/([a-z]+)', join(dir, '$1'));
    const fs = FileSystem.get('viewfs:///', config);
    try {
      await write(fs, '/users/alice/file', 'dynamic');
      expect(await readFile(join(dir, 'alice', 'file'), 'utf8')).toBe('dynamic');
      await expect(fs.getAllErasureCodingPolicies()).rejects.toThrow(/fixed target/);
    } finally { await fs.close(); }
  });
});
