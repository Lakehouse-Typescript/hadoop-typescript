import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { Configuration, HdfsConfiguration } from '../src/common/config/index.js';
import {
  FileNotFoundException, FileSystem, HadoopIOException, HadoopUri, IllegalArgumentException, Path,
  UnsupportedOperationException,
} from '../src/common/fs/index.js';
import { ViewFileSystem } from '../src/common/fs/view-file-system.js';
import { HdfsNameNodeServer } from '../src/hdfs/index.js';

const path = value => new Path(value);
const uri = value => pathToFileURL(value).href;

it('resolves local links, truncates files and lists virtual directories over a missing fallback', async () => {
  const root = await mkdtemp(join(tmpdir(), 'viewfs-operations-'));
  const a = join(root, 'a'), b = join(root, 'b');
  await Promise.all([mkdir(a), mkdir(b)]);
  await writeFile(join(a, 'data'), 'abcdef');
  await symlink('data', join(a, 'link'));
  const config = new Configuration({ loadDefaults: false }).set('user.name', 'user03')
    .set('fs.viewfs.mounttable.default.link./virtual/data', uri(a))
    .set('fs.viewfs.mounttable.default.link./other', uri(b))
    .set('fs.viewfs.mounttable.default.linkFallback', uri(join(root, 'missing')))
    .set('fs.viewfs.enable.inner.cache', 'false');
  const fs = FileSystem.get('viewfs:///', config);
  try {
    expect((await fs.listStatus(path('/virtual'))).map(status => status.getPath().getName())).toEqual(['data']);
    expect((await fs.getFileLinkStatus(path('/virtual/data'))).isSymlink()).toBe(true);
    expect((await fs.getFileLinkStatus(path('/virtual/data/link'))).isSymlink()).toBe(true);
    expect((await fs.getLinkTarget(path('/virtual/data/link'))).toString()).toBe('data');
    await expect(fs.open(path('/virtual'))).rejects.toThrow(FileNotFoundException);
    await expect(fs.listStatus(path('/missing'))).rejects.toThrow(FileNotFoundException);
    expect(await fs.truncate(path('/virtual/data/data'), 3)).toBe(true);
    expect(await readFile(join(a, 'data'), 'utf8')).toBe('abc');
    expect(await fs.renameFile(path('/virtual/data/data'), path('/virtual/data/renamed'))).toBe(true);
    expect(await readFile(join(a, 'renamed'), 'utf8')).toBe('abc');
    await expect(fs.concat(path('/virtual/data/renamed'), [path('/other/source')])).rejects.toThrow(HadoopIOException);
    expect(fs.getDefaultBlockSize()).toBeGreaterThan(0n);
    expect(fs.getDefaultReplication()).toBeGreaterThan(0);
    expect((await fs.getStatus(path('/virtual'))).getCapacity()).toBeGreaterThan(0n);
    expect((await fs.getFileBlockLocations(path('/virtual'), 0, 1))).toEqual([]);
    expect((await fs.getTrashRoot(path('/virtual/data/renamed'))).toString()).toBeDefined();
    expect((await fs.getMountPointStatuses(path('/virtual/absent')))[0].mountedOn.toString()).toBe('/');
  } finally {
    await fs.close();
    await rm(root, { recursive: true, force: true });
  }
});

it('validates conflicting mount definitions and reports replicated trash roots', async () => {
  const root = await mkdtemp(join(tmpdir(), 'viewfs-mount-validation-'));
  const a = join(root, 'a'), b = join(root, 'b');
  await Promise.all([mkdir(a, { recursive: true }), mkdir(b, { recursive: true })]);
  const conf = () => new Configuration({ loadDefaults: false }).set('user.name', 'user03');
  try {
    expect(() => new ViewFileSystem(conf(), new HadoopUri('file', '', '/'))).toThrow(IllegalArgumentException);
    for (const config of [
      conf().set('fs.viewfs.mounttable.default.linkUnknown', uri(a)),
      conf().set('fs.viewfs.mounttable.default.linkNfly.bad', uri(a)),
      conf().set('fs.viewfs.mounttable.default.link./same', uri(a))
        .set('fs.viewfs.mounttable.default.linkMerge./same', uri(a) + ',' + uri(b)),
    ]) expect(() => FileSystem.get('viewfs:///', config)).toThrow();
    await Promise.all([a, b].map(dir => mkdir(join(dir, '.Trash', 'user03'), { recursive: true })));
    const config = conf().set('fs.viewfs.mounttable.default.linkNfly.minReplication=2./rep', uri(a) + ',' + uri(b))
      .set('fs.viewfs.trash.force-inside-mount-point', 'true');
    const fs = FileSystem.get('viewfs:///', config);
    try {
      expect((await fs.getTrashRoot(path('/rep/file'))).toString()).toBe('viewfs:///rep/.Trash/user03');
      expect((await fs.getTrashRoots(true)).map(status => status.getPath().getName())).toContain('user03');
      await expect(fs.getAllErasureCodingPolicies()).rejects.toThrow(UnsupportedOperationException);
    } finally { await fs.close(); }
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('reports unmapped paths and uses filesystem defaults for virtual directories', async () => {
  const root = await mkdtemp(join(tmpdir(), 'viewfs-unmapped-'));
  const config = new Configuration({ loadDefaults: false })
    .set('fs.viewfs.mounttable.default.link./virtual/data', uri(root));
  const fs = FileSystem.get('viewfs:///', config);
  try {
    expect((await fs.listStatus(path('/virtual'))).map(status => status.getPath().getName())).toEqual(['data']);
    await expect(fs.listStatus(path('/unmapped'))).rejects.toThrow(FileNotFoundException);
    await expect(fs.mkdirs(path('/unmapped'))).rejects.toThrow(/No writable ViewFS mount/);
    expect(fs.getDefaultBlockSize(path('/virtual'))).toBe(fs.getDefaultBlockSize());
    expect(fs.getDefaultReplication(path('/virtual'))).toBe(fs.getDefaultReplication());
    expect(fs.getDefaultBlockSize(path('/unmapped'))).toBe(fs.getDefaultBlockSize());
    expect(fs.getDefaultReplication(path('/unmapped'))).toBe(fs.getDefaultReplication());
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('validates multi-target mount points and Nfly settings', async () => {
  const root = await mkdtemp(join(tmpdir(), 'viewfs-multi-settings-'));
  const targets = uri(join(root, 'a')) + ',' + uri(join(root, 'b'));
  try {
    for (const [key, message] of [
      ['linkMerge./', /Invalid ViewFS mount point/],
      ['linkNfly.unknown./rep', /Invalid Nfly setting/],
      ['linkNfly.minReplication=3./rep', /minimum replication/],
    ]) {
      const config = new Configuration({ loadDefaults: false }).set('fs.viewfs.mounttable.default.' + key, targets);
      expect(() => FileSystem.get('viewfs:///', config)).toThrow(message);
    }
    const config = new Configuration({ loadDefaults: false })
      .set('fs.viewfs.mounttable.default.link./local', uri(root))
      .set('fs.viewfs.mounttable.default.link./other', 'hdfs://127.0.0.1:1/data');
    const fs = FileSystem.get('viewfs:///', config);
    try { await expect(fs.getAllErasureCodingPolicies()).rejects.toThrow(/one target filesystem/); }
    finally { await fs.close(); }
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('forwards paged snapshot differences and erasure coding administration to a single HDFS target', async () => {
  const root = await mkdtemp(join(tmpdir(), 'viewfs-hdfs-admin-'));
  const config = new HdfsConfiguration().set('user.name', userInfo().username)
    .set('dfs.namenode.safemode.threshold-pct', '0').set('dfs.namenode.safemode.extension', '0');
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-viewfs-admin',
    host: '127.0.0.1', port: 0, configuration: config });
  let fs;
  try {
    await nn.listen();
    config.set('fs.viewfs.mounttable.default.link./mount', 'hdfs://127.0.0.1:' + nn.getAddress().port + '/data');
    fs = FileSystem.get('viewfs:///', config);
    await fs.mkdirs(path('/mount/old'));
    await fs.allowSnapshot(path('/mount'));
    await fs.createSnapshot(path('/mount'), 'before');
    await fs.rename(path('/mount/old'), path('/mount/new'));
    await fs.createSnapshot(path('/mount'), 'after');
    const listing = await fs.getSnapshotDiffReportListing(path('/mount'), 'before', 'after');
    expect(listing).toBeDefined();
    expect(Object.keys(await fs.getAllErasureCodingCodecs())).toContain('rs');
    const [added] = await fs.addErasureCodingPolicies([{ schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2 }, cellSize: 1024 }]);
    expect(added.succeed).toBe(true);
    await fs.enableErasureCodingPolicy(added.policy.name);
    expect(await fs.getECTopologyResultForPolicies([added.policy.name])).toBeDefined();
    await fs.disableErasureCodingPolicy(added.policy.name);
    await fs.removeErasureCodingPolicy(added.policy.name);
  } finally {
    await fs?.close();
    await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
