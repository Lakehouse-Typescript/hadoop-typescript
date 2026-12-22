import { mkdir, mkdtemp, readFile, readdir, rm, utimes, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, expect, it, vi } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { FileAlreadyExistsException, FileNotFoundException, FsAction, FsPermission, Path,
  RawLocalFileSystem, XAttrNamespace, XAttrSetFlag, parseAclSpec } from '../src/common/fs/index.js';
import { ViewFsMultiTargetFileSystem } from '../src/common/fs/view-multi-target-file-system.js';

const roots = [];
afterEach(async () => {
  vi.restoreAllMocks();
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })));
});

async function mount(mode, options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'viewfs-targets-'));
  roots.push(root);
  const config = new Configuration({ loadDefaults: false });
  const dirs = [join(root, 'a'), join(root, 'b')];
  await Promise.all(dirs.map(dir => mkdir(dir)));
  const targets = dirs.map(dir => ({ root: new Path(dir), fs: new RawLocalFileSystem(config) }));
  const settings = mode === 'merge' ? { mode, targets: targets.map(t => t.root) }
    : { mode, targets: targets.map(t => t.root), minReplication: 2, readMostRecent: true, repairOnRead: true, ...options };
  return { fs: new ViewFsMultiTargetFileSystem(config, settings, targets), targets, dirs };
}
const path = name => new Path(name);
async function read(fs, name) {
  const stream = await fs.open(path(name));
  try {
    const bytes = Buffer.alloc(await stream.available());
    await stream.readFully(bytes);
    return bytes.toString();
  } finally { await stream.close(); }
}

it('routes merged paths by existence and keeps names unique', async () => {
  const { fs, dirs } = await mount('merge');
  await Promise.all(dirs.map(dir => mkdir(join(dir, 'shared'))));
  await writeFile(join(dirs[0], 'shared', 'same'), 'first');
  await writeFile(join(dirs[1], 'shared', 'same'), 'second');
  await writeFile(join(dirs[1], 'shared', 'only-b'), 'b');
  expect((await fs.listStatus(path('/shared'))).map(s => s.getPath().getName()).sort()).toEqual(['only-b', 'same']);
  expect((await fs.listStatus(path('/shared/same')))[0].isFile()).toBe(true);
  expect(await read(fs, '/shared/only-b')).toBe('b');
  expect(await fs.mkdirs(path('/shared/new'))).toBe(true);
  const stream = await fs.create(path('/shared/only-b'));
  try { await stream.write('updated'); } finally { await stream.close(); }
  expect(await readFile(join(dirs[1], 'shared', 'only-b'), 'utf8')).toBe('updated');
  await expect(fs.rename(path('/shared/same'), path('/shared/renamed'))).rejects.toThrow();
  expect(await fs.delete(path('/shared/same'))).toBe(true);
  expect(await fs.delete(path('/missing'))).toBe(false);
  await expect(fs.open(path('/missing'))).rejects.toThrow(FileNotFoundException);
  expect((await fs.getStatus()).getCapacity()).toBeGreaterThan(0n);
  expect((await fs.getStatus(path('/shared'))).getCapacity()).toBeGreaterThan(0n);
  expect(fs.getDefaultBlockSize()).toBeGreaterThan(0n);
  expect(fs.getDefaultReplication()).toBeGreaterThan(0);
  expect(await fs.getFileBlockLocations(path('/shared/only-b'), 0, 10)).toHaveLength(1);
  expect(await fs.getFileChecksum(path('/shared/only-b'))).toBeUndefined();
  await fs.access(path('/shared/only-b'), FsAction.READ);
});

it('repairs stale replicas and forwards metadata operations to every target', async () => {
  const { fs, dirs, targets } = await mount('nfly');
  await writeFile(join(dirs[0], 'data'), 'new');
  await writeFile(join(dirs[1], 'data'), 'old');
  await utimes(join(dirs[0], 'data'), 1700000000, 1700000000);
  await utimes(join(dirs[1], 'data'), 1600000000, 1600000000);
  expect(await read(fs, '/data')).toBe('new');
  expect(await readFile(join(dirs[1], 'data'), 'utf8')).toBe('new');
  expect((await fs.getFileLinkStatus(path('/data'))).getPath().toString()).toContain('/data');
  expect((await fs.listStatus(path('/'))).map(s => s.getPath().getName())).toContain('data');
  await fs.setPermission(path('/data'), new FsPermission('600'));
  await fs.setTimes(path('/data'), 1700000001000n, 1700000001000n);
  expect((await fs.getFileStatus(path('/data'))).getPermission().toShort()).toBe(0o600);
  expect(await fs.setReplication(path('/data'), 2)).toBe(true);
  const acl = parseAclSpec('user:user03:r--');
  const attr = { namespace: XAttrNamespace.USER, name: 'tag', value: Buffer.from('v') };
  const calls = [
    ['setOwner', () => fs.setOwner(path('/data'), 'user03', 'staff')],
    ['modifyAclEntries', () => fs.modifyAclEntries(path('/data'), acl)],
    ['removeAclEntries', () => fs.removeAclEntries(path('/data'), acl)],
    ['removeDefaultAcl', () => fs.removeDefaultAcl(path('/data'))],
    ['removeAcl', () => fs.removeAcl(path('/data'))],
    ['setAcl', () => fs.setAcl(path('/data'), acl)],
    ['setXAttr', () => fs.setXAttr(path('/data'), attr, [XAttrSetFlag.CREATE])],
    ['removeXAttr', () => fs.removeXAttr(path('/data'), attr)],
    ['setStoragePolicy', () => fs.setStoragePolicy(path('/data'), 'HOT')],
    ['unsetStoragePolicy', () => fs.unsetStoragePolicy(path('/data'))],
    ['setErasureCodingPolicy', () => fs.setErasureCodingPolicy(path('/data'), 'RS-3-2-1024k')],
    ['unsetErasureCodingPolicy', () => fs.unsetErasureCodingPolicy(path('/data'))],
  ];
  for (const [name, invoke] of calls) {
    const spies = targets.map(target => vi.spyOn(target.fs, name).mockResolvedValue(undefined));
    await invoke();
    for (let i = 0; i < spies.length; i++) expect(spies[i].mock.calls[0][0].toString()).toContain(dirs[i] + '/data');
  }
  for (const [name, invoke, result] of [
    ['getAclStatus', () => fs.getAclStatus(path('/data')), { entries: [] }],
    ['getXAttrs', () => fs.getXAttrs(path('/data')), [attr]],
    ['listXAttrs', () => fs.listXAttrs(path('/data')), [attr]],
    ['getStoragePolicy', () => fs.getStoragePolicy(path('/data')), { name: 'HOT' }],
    ['getErasureCodingPolicy', () => fs.getErasureCodingPolicy(path('/data')), undefined],
  ]) {
    const spies = targets.map(target => vi.spyOn(target.fs, name).mockResolvedValue(result));
    expect(await invoke()).toEqual(result);
    expect(spies[0]).toHaveBeenCalled();
  }
});

it('cleans staged files when replication or a concurrent create fails', async () => {
  const { fs, dirs, targets } = await mount('nfly');
  const create = vi.spyOn(targets[1].fs, 'create').mockRejectedValueOnce(new Error('disk unavailable'));
  await expect(fs.create(path('/data'))).rejects.toThrow(/replication failed/);
  expect(create).toHaveBeenCalled();
  expect(await readdir(dirs[0])).toEqual([]);
  expect(await readdir(dirs[1])).toEqual([]);
  const stream = await fs.create(path('/data'), { overwrite: false });
  await stream.write('new');
  await writeFile(join(dirs[0], 'data'), 'concurrent');
  await expect(stream.close()).rejects.toThrow(FileAlreadyExistsException);
  expect(await readFile(join(dirs[0], 'data'), 'utf8')).toBe('concurrent');
  expect(await readdir(dirs[0])).toEqual(['data']);
  expect(await readdir(dirs[1])).toEqual([]);
});

it('keeps enough replicas after a write failure and restores an overwritten file on commit failure', async () => {
  const { fs, dirs, targets } = await mount('nfly', { minReplication: 1 });
  const originalCreate = targets[1].fs.create.bind(targets[1].fs);
  vi.spyOn(targets[1].fs, 'create').mockImplementation(async (...args) => {
    const stream = await originalCreate(...args);
    vi.spyOn(stream, 'write').mockRejectedValueOnce(new Error('write failed'));
    return stream;
  });
  const out = await fs.create(path('/data'));
  await out.write('survives');
  await out.hflush();
  await out.close();
  expect(await readFile(join(dirs[0], 'data'), 'utf8')).toBe('survives');
  expect(await readdir(dirs[1])).toEqual([]);
  vi.restoreAllMocks();
  await writeFile(join(dirs[1], 'data'), 'old');
  const originalRename = targets[1].fs.rename.bind(targets[1].fs);
  let renames = 0;
  vi.spyOn(targets[1].fs, 'rename').mockImplementation(async (...args) => {
    renames++;
    if (renames === 2) throw new Error('commit failed');
    return originalRename(...args);
  });
  const replacement = await fs.create(path('/data'));
  await replacement.write('replacement');
  await replacement.close();
  expect(await readFile(join(dirs[0], 'data'), 'utf8')).toBe('replacement');
  expect(await readFile(join(dirs[1], 'data'), 'utf8')).toBe('old');
  expect(await readdir(dirs[1])).toEqual(['data']);
});

it('renames merged files within their owning target and rejects cross-target moves', async () => {
  const { fs, dirs, targets } = await mount('merge');
  await writeFile(join(dirs[0], 'first'), 'a');
  await writeFile(join(dirs[1], 'second'), 'b');
  expect(await fs.rename(path('/second'), path('/renamed'))).toBe(true);
  expect(await readFile(join(dirs[1], 'renamed'), 'utf8')).toBe('b');
  await expect(fs.rename(path('/renamed'), path('/first'))).rejects.toThrow(/across merge targets/);
  await expect(fs.rename(path('/missing'), path('/new'))).rejects.toThrow(FileNotFoundException);
  vi.spyOn(targets[0].fs, 'getFileLinkStatus').mockRejectedValueOnce(new Error('unavailable'));
  await expect(fs.open(path('/renamed'))).rejects.toThrow('unavailable');
});

it('tries another Nfly replica when the preferred read fails', async () => {
  const { fs, dirs, targets } = await mount('nfly', { readMostRecent: false, repairOnRead: false });
  await Promise.all(dirs.map(dir => writeFile(join(dir, 'data'), 'replica')));
  vi.spyOn(targets[0].fs, 'open').mockRejectedValueOnce(new Error('unavailable'));
  expect(await read(fs, '/data')).toBe('replica');
  for (const target of targets) vi.spyOn(target.fs, 'rename').mockRejectedValueOnce(new Error('unavailable'));
  await expect(fs.rename(path('/data'), path('/new'))).rejects.toThrow();
});

it('repairs missing replicas and preserves a concurrent newer copy', async () => {
  const { fs, dirs, targets } = await mount('nfly');
  await writeFile(join(dirs[0], 'data'), 'original');
  await utimes(join(dirs[0], 'data'), 1600000000, 1600000000);
  expect(await read(fs, '/data')).toBe('original');
  expect(await readFile(join(dirs[1], 'data'), 'utf8')).toBe('original');

  await writeFile(join(dirs[0], 'data'), 'updated');
  await utimes(join(dirs[0], 'data'), 1700000000, 1700000000);
  await utimes(join(dirs[1], 'data'), 1600000000, 1600000000);
  const status = targets[1].fs.getFileLinkStatus.bind(targets[1].fs);
  vi.spyOn(targets[1].fs, 'getFileLinkStatus').mockImplementationOnce(async (...args) => {
    await writeFile(join(dirs[1], 'data'), 'concurrent');
    await utimes(join(dirs[1], 'data'), 1800000000, 1800000000);
    return status(...args);
  });
  expect(await read(fs, '/data')).toBe('updated');
  expect(await readFile(join(dirs[1], 'data'), 'utf8')).toBe('concurrent');
  expect((await readdir(dirs[1])).sort()).toEqual(['data']);
});

it('discards all staged replicas when a write cannot meet the minimum', async () => {
  const { fs, dirs, targets } = await mount('nfly');
  const create = targets[1].fs.create.bind(targets[1].fs);
  vi.spyOn(targets[1].fs, 'create').mockImplementation(async (...args) => {
    const stream = await create(...args);
    vi.spyOn(stream, 'write').mockRejectedValueOnce(new Error('disk full'));
    return stream;
  });
  const output = await fs.create(path('/data'));
  await expect(output.write('data')).rejects.toThrow(/replication failed/);
  await expect(output.close()).rejects.toThrow(/replication failed/);
  expect(await Promise.all(dirs.map(dir => readdir(dir)))).toEqual([[], []]);
});

it('selects the newest Nfly target for status and reports missing targets', async () => {
  const { fs, dirs, targets } = await mount('nfly');
  await writeFile(join(dirs[0], 'data'), 'old');
  await writeFile(join(dirs[1], 'data'), 'newer');
  await utimes(join(dirs[0], 'data'), 1600000000, 1600000000);
  await utimes(join(dirs[1], 'data'), 1700000000, 1700000000);
  expect((await fs.getStatus(path('/data'))).getCapacity()).toBeGreaterThan(0n);
  expect(await fs.setReplication(path('/data'), 2)).toBe(true);
  await expect(fs.getStatus(path('/missing'))).rejects.toThrow(FileNotFoundException);
  for (const target of targets) vi.spyOn(target.fs, 'getFileStatus').mockRejectedValueOnce(new Error('offline'));
  await expect(fs.getStatus(path('/data'))).rejects.toMatchObject({
    cause: expect.objectContaining({ errors: [expect.objectContaining({ message: 'offline' }),
      expect.objectContaining({ message: 'offline' })] }),
  });
});

it('reports missing merge targets for metadata changes and append', async () => {
  const { fs, dirs } = await mount('merge');
  await writeFile(join(dirs[1], 'data'), 'value');
  await fs.setPermission(path('/data'), new FsPermission('600'));
  expect((await fs.getFileStatus(path('/data'))).getPermission().toShort()).toBe(0o600);
  await expect(fs.setPermission(path('/missing'), new FsPermission('600'))).rejects.toThrow(FileNotFoundException);
  await expect(fs.append(path('/missing'))).rejects.toThrow(FileNotFoundException);
});

it('creates nested merge paths beside their nearest existing parent and appends there', async () => {
  const { fs, dirs } = await mount('merge');
  await mkdir(join(dirs[1], 'owned'));
  expect(await fs.mkdirs(path('/owned/nested/deep'))).toBe(true);
  const file = path('/owned/nested/deep/data');
  const created = await fs.create(file);
  await created.write('one');
  await created.close();
  const appended = await fs.append(file);
  await appended.write('two');
  await appended.close();
  expect(await readFile(join(dirs[1], 'owned', 'nested', 'deep', 'data'), 'utf8')).toBe('onetwo');
  expect(await readdir(dirs[0])).toEqual([]);
});

it('syncs Nfly output and reports when every replica is unavailable', async () => {
  const { fs, dirs, targets } = await mount('nfly');
  const stream = await fs.create(path('/data'));
  await stream.write('replicated');
  expect(stream.hasCapability('hsync')).toBe(true);
  await stream.flush();
  await stream.hsync();
  await stream.close();
  expect(await Promise.all(dirs.map(dir => readFile(join(dir, 'data'), 'utf8')))).toEqual(['replicated', 'replicated']);
  for (const target of targets) vi.spyOn(target.fs, 'open').mockRejectedValueOnce(new Error('offline'));
  await expect(fs.open(path('/data'))).rejects.toMatchObject({
    cause: expect.objectContaining({ errors: [expect.objectContaining({ message: 'offline' }),
      expect.objectContaining({ message: 'offline' })] }),
  });
  for (const target of targets) vi.spyOn(target.fs, 'mkdirs').mockRejectedValueOnce(new Error('offline'));
  await expect(fs.mkdirs(path('/dir'))).rejects.toThrow(/target operation failed/);
});

it('retains the backup when an Nfly replacement cannot be restored', async () => {
  const { fs, dirs, targets } = await mount('nfly');
  await Promise.all(dirs.map(dir => writeFile(join(dir, 'data'), 'original')));
  const rename = targets[1].fs.rename.bind(targets[1].fs);
  vi.spyOn(targets[1].fs, 'rename').mockImplementationOnce(rename).mockResolvedValue(false);
  const stream = await fs.create(path('/data'));
  await stream.write('replacement');
  await expect(stream.close()).rejects.toThrow(/replication failed/);
  const remaining = await readdir(dirs[1]);
  expect(remaining).toHaveLength(1);
  expect(remaining[0]).toMatch(/^_nfly_tmp_/);
  expect(await readFile(join(dirs[1], remaining[0]), 'utf8')).toBe('original');
});
