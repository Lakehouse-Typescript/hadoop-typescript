import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import {
  AccessControlException, AclEntryScope, AclEntryType, ContentSummary, DirectoryNotEmptyException,
  FileAlreadyExistsException, FileChecksum, FileNotFoundException, FileStatus, FileSystem,
  FileSystemStatistics, FsAction, FsPermission, FsStatus, GlobPattern, HadoopIOException,
  HadoopUri, IllegalArgumentException, ParentNotDirectoryException, Path, QuotaUsage,
  RawLocalFileSystem, UnsupportedFileSystemException, UnsupportedOperationException,
  XAttrNamespace, XAttrSetFlag, aclPermissionsToMode, collectFileSystemStatistics,
  createMinimalAcl, formatAclEntry, isFsAction, isMinimalAcl, modifyAclEntries, parseAclEntry,
  parseAclSpec, removeAclEntries, removeDefaultAclEntries, removeExtendedAcl,
  replaceAclEntries, unescapeGlobPattern, validateAclEntries, validateXAttr,
  validateXAttrName, validateXAttrSetFlags, xAttrKey,
} from '../src/common/fs/index.js';

const directories = [];
async function directory() {
  const dir = await mkdtemp(join(tmpdir(), 'hadoop-fs-'));
  directories.push(dir);
  return dir;
}
afterEach(async () => { await Promise.all(directories.splice(0).map(dir => rm(dir, { recursive: true, force: true }))); });
const p = (dir, ...names) => new Path(join(dir, ...names));
const uri = dir => pathToFileURL(dir).href;
async function put(fs, path, data, options) {
  const stream = await fs.create(path, options);
  try { await stream.write(data); } finally { await stream.close(); }
}
async function get(fs, path) {
  const stream = await fs.open(path);
  try {
    const buffer = Buffer.alloc(await stream.available());
    await stream.readFully(buffer);
    return buffer;
  } finally { await stream.close(); }
}

describe('Hadoop paths and metadata', () => {
  it('normalizes paths, resolves children and qualifies against a filesystem', () => {
    const root = new Path('hdfs://namenode:8020/');
    const path = new Path('hdfs://namenode:8020/a//b/../c/');
    expect(path.toString()).toBe('hdfs://namenode:8020/a/c');
    expect(path.getName()).toBe('c');
    expect(path.getParent().toString()).toBe('hdfs://namenode:8020/a');
    expect(root.isRoot()).toBe(true);
    expect(root.getParent()).toBeUndefined();
    expect(path.depth()).toBe(2);
    expect(new Path('relative').isAbsolute()).toBe(false);
    expect(new Path('/abc').isAbsoluteAndSchemeAuthorityNull()).toBe(true);
    expect(new Path(path, 'child').toString()).toBe('hdfs://namenode:8020/a/c/child');
    expect(new Path(path, '/absolute').toString()).toBe('hdfs://namenode:8020/absolute');
    expect(path.suffix('.txt').getName()).toBe('c.txt');
    expect(Path.getPathWithoutSchemeAndAuthority(path).toString()).toBe('/a/c');
    expect(Path.mergePaths(new Path('hdfs://nn/base'), new Path('/child')).toString()).toBe('hdfs://nn/base/child');
    expect(new Path('child').makeQualified('hdfs://nn/', new Path('/work')).toString()).toBe('hdfs://nn/work/child');
    expect(Path.fromUri('file:///a%20b').toUri().getRawPath()).toBe('/a%20b');
    expect(new Path(new URL('file:///tmp/a%20b')).toString()).toBe('file:///tmp/a b');
    expect(new HadoopUri('HDFS', 'nn', '/a b', 'a=b', 'frag').toString()).toBe('HDFS://nn/a%20b?a%3Db#frag');
    expect(new HadoopUri('HDFS', 'nn', '/').equals(new HadoopUri('hdfs', 'nn', '/'))).toBe(true);
    expect(path.equals(new Path(path))).toBe(true);
    expect(path.compareTo(root)).toBeGreaterThan(0);
    expect(() => new Path('')).toThrow(TypeError);
    expect(() => new Path(null)).toThrow(TypeError);
    expect(() => new Path(null, null)).toThrow(TypeError);
  });

  it('applies permissions, ACL changes and storage attribute validation', () => {
    expect(new FsPermission('1777').toString()).toBe('rwxrwxrwt');
    expect(FsPermission.valueOf('-rw-r--r--').toShort()).toBe(0o644);
    const masked = FsPermission.getFileDefault().applyUMask(FsPermission.getUMask());
    expect(masked.toShort()).toBe(0o644);
    expect(masked.getUnmasked().toShort()).toBe(0o666);
    expect(FsPermission.getUMask({ get: () => 'u=rwx,g=rx,o=' }).toShort()).toBe(0o027);
    expect(() => new FsPermission('888')).toThrow(IllegalArgumentException);
    expect(() => FsPermission.getUMask({ get: () => 'invalid' })).toThrow(IllegalArgumentException);
    expect(isFsAction(FsAction.ALL)).toBe(true);
    expect(isFsAction(8)).toBe(false);
    const base = createMinimalAcl(0o754);
    expect(isMinimalAcl(base)).toBe(true);
    const extended = modifyAclEntries(base, parseAclSpec('user:user03:rwx,default:user:user06:r--'));
    expect(isMinimalAcl(extended)).toBe(false);
    expect(extended.map(formatAclEntry)).toContain('mask::rwx');
    expect(aclPermissionsToMode(extended, 0o1754)).toBe(0o1774);
    expect(removeDefaultAclEntries(extended).every(e => e.scope === AclEntryScope.ACCESS)).toBe(true);
    expect(removeExtendedAcl(extended).map(formatAclEntry)).toEqual(base.map(formatAclEntry));
    const removed = removeAclEntries(extended, parseAclSpec('user:user03', false));
    expect(removed.some(e => e.name === 'user03')).toBe(false);
    expect(replaceAclEntries(base, parseAclSpec('user::rwx,group::r--,other::---')).map(formatAclEntry))
      .toEqual(['user::rwx', 'group::r--', 'other::---']);
    expect(() => parseAclEntry('mask:user03:rwx')).toThrow(IllegalArgumentException);
    expect(() => parseAclEntry('user::rzz')).toThrow(IllegalArgumentException);
    expect(() => parseAclSpec('user::rwx,,other::---')).toThrow(IllegalArgumentException);
    expect(() => validateAclEntries([...base, base[0]])).toThrow(IllegalArgumentException);
    expect(() => validateAclEntries([base[0]])).toThrow(IllegalArgumentException);
    expect(() => removeAclEntries(extended, parseAclSpec('mask:', false))).toThrow(IllegalArgumentException);
    const attr = { namespace: XAttrNamespace.USER, name: 'key', value: Buffer.from('value') };
    const copy = validateXAttr(attr);
    attr.value[0] = 0;
    expect(copy.value.toString()).toBe('value');
    expect(xAttrKey(copy)).toBe('user\0key');
    expect(validateXAttrName(copy)).toEqual({ namespace: 'user', name: 'key' });
    expect(validateXAttrSetFlags([XAttrSetFlag.CREATE, XAttrSetFlag.CREATE])).toEqual([XAttrSetFlag.CREATE]);
    expect(() => validateXAttrName({ namespace: 'bad', name: 'x' })).toThrow(IllegalArgumentException);
    expect(() => validateXAttrName({ namespace: 'user', name: 'a/b' })).toThrow(IllegalArgumentException);
    expect(() => validateXAttrSetFlags([])).toThrow(IllegalArgumentException);
    expect(() => validateXAttrSetFlags([99])).toThrow(IllegalArgumentException);
  });

  it('validates status, quota and checksum metadata', () => {
    const status = new FileStatus({ path: new Path('/file'), length: 12, fileId: 7, blockSize: 1024,
      owner: 'user03', group: 'users', hasAcl: true, encrypted: true, erasureCoded: true, snapshotEnabled: true });
    expect([status.getLen(), status.getFileId(), status.getBlockSize()]).toEqual([12n, 7n, 1024n]);
    expect([status.isFile(), status.isDirectory(), status.isSymlink(), status.hasAcl(), status.isEncrypted(),
      status.isErasureCoded(), status.isSnapshotEnabled()]).toEqual([true, false, false, true, true, true, true]);
    expect(() => status.getSymlink()).toThrow(IllegalArgumentException);
    status.setPath(new Path('/new'));
    const symlink = new FileStatus({ path: new Path('/link'), symlink: new Path('/new') });
    expect(symlink.getSymlink().toString()).toBe('/new');
    expect(symlink.compareTo(status)).toBeLessThan(0);
    expect(() => new FileStatus({ path: new Path('/'), directory: true, symlink: new Path('/x') })).toThrow(IllegalArgumentException);
    expect(() => new FileStatus({ path: new Path('/'), length: -1 })).toThrow(IllegalArgumentException);
    const options = { length: 12, fileCount: 2, directoryCount: 1, quota: 9, spaceConsumed: 24,
      spaceQuota: 100, storageTypeQuotaInfos: [{ type: 1, quota: 50n, consumed: 24n }],
      snapshotLength: 3, snapshotFileCount: 1, snapshotDirectoryCount: 1, snapshotSpaceConsumed: 6, erasureCodingPolicy: 'RS' };
    const summary = new ContentSummary(options);
    expect([summary.getLength(), summary.getFileCount(), summary.getDirectoryCount(), summary.getQuota(),
      summary.getSpaceConsumed(), summary.getSpaceQuota()]).toEqual([12n, 2n, 1n, 9n, 24n, 100n]);
    expect([summary.getSnapshotLength(), summary.getSnapshotFileCount(), summary.getSnapshotDirectoryCount(),
      summary.getSnapshotSpaceConsumed(), summary.getErasureCodingPolicy()]).toEqual([3n, 1n, 1n, 6n, 'RS']);
    expect(summary.getTypeQuota(1)).toBe(50n);
    expect(summary.getTypeConsumed(99)).toBe(0n);
    const quota = new QuotaUsage({ fileAndDirectoryCount: 3, ...options });
    expect(quota.getFileAndDirectoryCount()).toBe(3n);
    expect(quota.getTypeQuota(99)).toBe(-1n);
    expect(quota.getTypeConsumed(1)).toBe(24n);
    expect(() => new ContentSummary({ ...options, length: -1 })).toThrow(IllegalArgumentException);
    expect(() => new QuotaUsage({ ...options, fileAndDirectoryCount: 3, storageTypeQuotaInfos: [...options.storageTypeQuotaInfos, ...options.storageTypeQuotaInfos] })).toThrow(IllegalArgumentException);
    const fsStatus = new FsStatus(100, 40, 60);
    expect([fsStatus.getCapacity(), fsStatus.getUsed(), fsStatus.getRemaining()]).toEqual([100n, 40n, 60n]);
    expect(() => new FsStatus(NaN, 0, 0)).toThrow(IllegalArgumentException);
    const checksum = new FileChecksum('CRC32', Buffer.from([1, 2]));
    checksum.getBytes()[0] = 0;
    expect(checksum.toString()).toBe('CRC32:0102');
    expect(checksum.equals(new FileChecksum('CRC32', Buffer.from([1, 2])))).toBe(true);
    expect(checksum.getLength()).toBe(2);
  });

  it('matches Hadoop globs and escaped literals', () => {
    const cases = [
      ['file*.txt', 'file123.txt', true], ['file?.txt', 'file12.txt', false],
      ['{a,b}[0-9]', 'b4', true], ['[!a-c]*', 'delta', true], ['[!a-c]*', 'cat', false],
      ['literal\\*', 'literal*', true], ['a.b', 'axb', false],
    ];
    for (const [pattern, value, expected] of cases) expect(new GlobPattern(pattern).matches(value)).toBe(expected);
    expect(new GlobPattern('plain').hasWildcard).toBe(false);
    expect(new GlobPattern('a*').hasWildcard).toBe(true);
    expect(unescapeGlobPattern('a\\*b')).toBe('a*b');
    for (const pattern of ['[abc', '{a,b', 'abc\\']) expect(() => new GlobPattern(pattern)).toThrow();
  });

  it('applies symbolic umasks and preserves the original permissions', () => {
    const mask = value => FsPermission.getUMask({ get: () => value });
    expect(mask('a=rwx,u-w,g-x,o-r').toShort()).toBe(0o214);
    expect(mask('u=rwx,g=rw,o=r,go-w').toShort()).toBe(0o033);
    expect(mask('+027').toShort()).toBe(0o027);
    const permission = new FsPermission(0o1777n).applyUMask(mask('027'));
    expect(permission.toShort()).toBe(0o1750);
    expect(permission.getUnmasked().toShort()).toBe(0o1777);
    expect(FsPermission.valueOf('drwxrwxrwt').toShort()).toBe(0o1777);
    expect(FsPermission.valueOf('drwxrwxrwT').toShort()).toBe(0o1776);
    expect(FsPermission.valueOf('-rwsr-sr-t').toShort()).toBe(0o1755);
    expect(FsPermission.valueOf('-rwSr-Sr-T').toShort()).toBe(0o1644);
    expect(FsPermission.valueOf('-rwxrwxrwt').toString()).toBe('rwxrwxrwt');
    expect(FsPermission.valueOf(new FsPermission(0o1777).toString()).toShort()).toBe(0o1777);
    expect(FsPermission.valueOf('rwxrwxrwT').toShort()).toBe(0o1776);
    expect(() => FsPermission.valueOf('rwx')).toThrow(IllegalArgumentException);
    for (const value of [-1n, 0o10000n, 1.5, '999']) expect(() => new FsPermission(value)).toThrow(IllegalArgumentException);
  });

  it('handles grouped glob literals and invalid character classes', () => {
    expect(new GlobPattern('{a,{b,c}}[!0-9]').matches('cX')).toBe(true);
    expect(new GlobPattern('[{,}]').matches('{')).toBe(true);
    expect(new GlobPattern('a^b').matches('a^b')).toBe(true);
    for (const pattern of ['[[a]]', '[z-a]']) expect(() => new GlobPattern(pattern)).toThrow();
    expect(unescapeGlobPattern('trailing\\')).toBe('trailing\\');
  });
});

describe('Local filesystem', () => {
  it('creates, reads, appends, seeks and reports isolated statistics', async () => {
    const dir = await directory();
    const conf = new Configuration({ loadDefaults: false });
    const fs = FileSystem.get('file:///', conf);
    expect(fs).toBeInstanceOf(RawLocalFileSystem);
    expect(fs.getScheme()).toBe('file');
    const file = p(dir, 'sub', 'file.txt');
    const activity = await collectFileSystemStatistics(async () => {
      await put(fs, file, 'hello', { overwrite: false });
      const append = await fs.append(file);
      expect(append.getPos()).toBe(5);
      await append.write(' world');
      await append.hflush();
      await append.hsync();
      expect(append.hasCapability('hsync')).toBe(true);
      await append.close();
      const input = await fs.open(file);
      expect(await input.available()).toBe(11);
      expect(await input.read()).toBe(104);
      input.seek(6);
      const part = Buffer.alloc(5);
      await input.readFully(part);
      expect(part.toString()).toBe('world');
      expect(await input.read()).toBe(-1);
      expect(await input.readAt(part, 0)).toBe(5);
      expect(part.toString()).toBe('hello');
      expect(await input.seekToNewSource(0)).toBe(false);
      await input.close();
      await input.close();
      await expect(input.read()).rejects.toThrow(HadoopIOException);
      return 'done';
    });
    expect(activity.result).toBe('done');
    expect(activity.statistics.get('FILE').bytesWritten).toBe(11n);
    expect(activity.statistics.get('FILE').bytesRead).toBe(11n);
    expect((await get(fs, file)).toString()).toBe('hello world');
    const status = await fs.getFileStatus(file);
    expect(status.getLen()).toBe(11n);
    expect(status.isFile()).toBe(true);
    expect(await fs.exists(file)).toBe(true);
    expect(await fs.isDirectory(file)).toBe(false);
    expect(await fs.isFile(p(dir, 'missing'))).toBe(false);
    expect((await fs.getContentSummary(p(dir))).getLength()).toBe(11n);
    expect((await fs.getQuotaUsage(p(dir))).getFileAndDirectoryCount()).toBe(3n);
    expect(await fs.getFileBlockLocations(file, 0, 1)).toHaveLength(1);
    expect(await fs.getFileBlockLocations(file, 100, 1)).toHaveLength(0);
    expect((await fs.getStatus(p(dir))).getCapacity()).toBeGreaterThan(0n);
    expect((await fs.resolvePath(file)).toString()).toContain('file:');
    await fs.close();
  });

  it('handles filesystem mutations, links, globbing and errors', async () => {
    const dir = await directory();
    const fs = new RawLocalFileSystem(new Configuration({ loadDefaults: false }));
    const a = p(dir, 'a'), b = p(dir, 'b'), c = p(dir, 'c');
    await put(fs, a, 'A');
    await put(fs, b, 'B');
    await expect(fs.create(a, { overwrite: false })).rejects.toThrow(FileAlreadyExistsException);
    await fs.concat(a, [b]);
    expect((await get(fs, a)).toString()).toBe('AB');
    expect(await fs.exists(b)).toBe(false);
    await expect(fs.concat(a, [a])).rejects.toThrow(HadoopIOException);
    await expect(fs.concat(a, [])).rejects.toThrow(IllegalArgumentException);
    expect(await fs.truncate(a, 1)).toBe(true);
    expect((await get(fs, a)).toString()).toBe('A');
    await expect(fs.truncate(a, 2)).rejects.toThrow(IllegalArgumentException);
    await fs.setPermission(a, new FsPermission('640'));
    expect((await fs.getFileStatus(a)).getPermission().toShort()).toBe(0o640);
    await fs.setTimes(a, 1_700_000_000_000n, -1);
    expect((await fs.getFileStatus(a)).getModificationTime()).toBe(1_700_000_000_000n);
    await fs.access(a, FsAction.READ);
    await expect(fs.access(a, 8)).rejects.toThrow(IllegalArgumentException);
    await expect(fs.setOwner(a)).rejects.toThrow(HadoopIOException);
    expect(await fs.rename(a, c)).toBe(true);
    expect(await fs.rename(c, p(dir, 'missing', 'file'))).toBe(false);
    await fs.createSymlink(c, p(dir, 'links', 'link'), true);
    const link = p(dir, 'links', 'link');
    expect((await fs.getFileLinkStatus(link)).isSymlink()).toBe(true);
    expect((await fs.getLinkTarget(link)).getName()).toBe('c');
    expect(fs.supportsSymlinks()).toBe(true);
    expect((await fs.globStatus(p(dir, '*'))).map(s => s.getPath().getName()).sort()).toEqual(['c', 'links']);
    expect(await fs.globStatus(p(dir, 'missing'))).toBeNull();
    expect(await fs.globStatus(p(dir, 'no*'))).toEqual([]);
    await expect(fs.delete(p(dir, 'links'))).rejects.toThrow(DirectoryNotEmptyException);
    expect(await fs.delete(p(dir, 'links'), true)).toBe(true);
    expect(await fs.delete(c)).toBe(true);
    expect(await fs.delete(c)).toBe(false);
    await expect(fs.open(c)).rejects.toThrow(FileNotFoundException);
    await put(fs, a, 'file');
    await expect(fs.mkdirs(p(dir, 'a', 'child'))).rejects.toThrow(ParentNotDirectoryException);
    await expect(fs.mkdirs(a)).rejects.toThrow(FileAlreadyExistsException);
    expect(() => fs.makeQualified(new Path('hdfs://nn/file'))).toThrow(IllegalArgumentException);
    await expect(fs.setAcl(a, [])).rejects.toThrow(UnsupportedOperationException);
  });

  it('supports scoped lifetimes and validates filesystem registration', async () => {
    const conf = new Configuration({ loadDefaults: false });
    let closed = 0;
    class Scoped extends RawLocalFileSystem { async close() { closed++; } }
    FileSystem.register('scoped-test', () => new Scoped(conf));
    const result = await FileSystem.withFileSystemScope(async () => {
      FileSystem.get('scoped-test:///', conf);
      return 42;
    });
    expect(result).toBe(42);
    expect(closed).toBe(1);
    await expect(FileSystem.withFileSystemScope(async () => {
      FileSystem.get('scoped-test:///', conf);
      throw new Error('failed');
    })).rejects.toThrow('failed');
    expect(closed).toBe(2);
    expect(() => FileSystem.register('bad scheme', () => {})).toThrow(IllegalArgumentException);
    expect(() => FileSystem.get('missing:///', conf)).toThrow(UnsupportedFileSystemException);
    expect(() => FileSystem.get('file://remote/', conf)).toThrow(HadoopIOException);
    const stats = new FileSystemStatistics('test');
    stats.incrementBytesReadErasureCoded(5);
    stats.incrementLargeReadOps();
    expect(stats.snapshot().bytesReadErasureCoded).toBe(5n);
    expect(() => stats.incrementBytesRead(-1)).toThrow(RangeError);
  });
});
