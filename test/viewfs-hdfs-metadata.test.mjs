import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FileSystem, FsAction, Path, XAttrNamespace, XAttrSetFlag, parseAclSpec } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsNameNodeServer } from '../src/hdfs/index.js';

it('forwards HDFS metadata, snapshots, concat and trash through a mount', async () => {
  const root = await mkdtemp(join(tmpdir(), 'viewfs-hdfs-'));
  const configuration = new HdfsConfiguration();
  const user = userInfo().username;
  for (const [key, value] of Object.entries({
    'user.name': user, 'dfs.replication': '1', 'dfs.namenode.safemode.threshold-pct': '0',
    'dfs.namenode.safemode.extension': '0', 'fs.viewfs.trash.force-inside-mount-point': 'true',
  })) configuration.set(key, value);
  const blockPoolId = 'BP-viewfs';
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId,
    host: '127.0.0.1', port: 0, configuration });
  let dn, fs;
  const path = value => new Path(value);
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    dn = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId, configuration,
      nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
    await dn.listen();
    configuration.set('fs.viewfs.mounttable.default.link./mount', 'hdfs://127.0.0.1:' + port + '/data');
    configuration.set('fs.viewfs.mounttable.default.link./home', 'hdfs://127.0.0.1:' + port + '/user/' + user);
    fs = FileSystem.get('viewfs:///', configuration);
    await fs.mkdirs(path('/mount'));
    const write = async (name, bytes) => {
      const out = await fs.create(path(name), { blockSize: 1024n, replication: 1 });
      try { await out.write(bytes); } finally { await out.close(); }
    };
    await write('/mount/target', Buffer.alloc(1024, 1));
    await write('/mount/source', Buffer.alloc(512, 2));
    await fs.concat(path('/mount/target'), [path('/mount/source')]);
    expect((await fs.getFileStatus(path('/mount/target'))).getLen()).toBe(1536n);
    expect((await fs.getContentSummary(path('/mount'))).getFileCount()).toBe(1n);
    expect((await fs.getQuotaUsage(path('/mount'))).getFileAndDirectoryCount()).toBeGreaterThan(0n);
    expect((await fs.getFileBlockLocations(path('/mount/target'), 0, 1536)).length).toBeGreaterThan(0);
    expect(fs.getDefaultBlockSize(path('/mount/target'))).toBeGreaterThan(0n);
    expect(fs.getDefaultReplication(path('/mount/target'))).toBeGreaterThan(0);
    expect((await fs.getStatus(path('/mount'))).getCapacity()).toBeGreaterThan(0n);
    await fs.allowSnapshot(path('/mount'));
    await fs.createSnapshot(path('/mount'), 'before');
    await fs.rename(path('/mount/target'), path('/mount/renamed'));
    const diff = await fs.getSnapshotDiffReport(path('/mount'), 'before', '');
    expect(diff.entries.some(entry => entry.type === 'RENAME')).toBe(true);
    await fs.renameSnapshot(path('/mount'), 'before', 'after');
    await fs.deleteSnapshot(path('/mount'), 'after');
    await fs.disallowSnapshot(path('/mount'));
    const renamed = path('/mount/renamed');
    await fs.setOwner(renamed, user);
    await fs.setPermission(renamed, (await fs.getFileStatus(renamed)).getPermission());
    await fs.setAcl(renamed, parseAclSpec('user::rw-,user:user03:r--,group::r--,other::---'));
    await fs.modifyAclEntries(renamed, parseAclSpec('user:user06:rw-'));
    expect((await fs.getAclStatus(renamed)).entries.length).toBeGreaterThan(0);
    await fs.removeAclEntries(renamed, parseAclSpec('user:user06', false));
    await fs.removeDefaultAcl(renamed);
    await fs.removeAcl(renamed);
    const attr = { namespace: XAttrNamespace.USER, name: 'label', value: Buffer.from('blue') };
    await fs.setXAttr(renamed, attr, [XAttrSetFlag.CREATE]);
    expect(await fs.getXAttrs(renamed, [attr])).toEqual([attr]);
    expect(await fs.listXAttrs(renamed)).toEqual([{ namespace: XAttrNamespace.USER, name: 'label' }]);
    await fs.removeXAttr(renamed, attr);
    await fs.access(renamed, FsAction.READ);
    await fs.setTimes(renamed, 10000n, 9000n);
    expect(await fs.setReplication(renamed, 1)).toBe(true);
    expect(await fs.getFileChecksum(renamed)).toBeDefined();
    await fs.setStoragePolicy(renamed, 'ALL_SSD');
    expect((await fs.getStoragePolicy(renamed)).name).toBe('ALL_SSD');
    await fs.unsetStoragePolicy(renamed);
    await fs.enableErasureCodingPolicy('RS-3-2-1024k');
    await fs.setErasureCodingPolicy(path('/mount'), 'RS-3-2-1024k');
    expect((await fs.getErasureCodingPolicy(path('/mount'))).name).toBe('RS-3-2-1024k');
    await fs.unsetErasureCodingPolicy(path('/mount'));
    await fs.mkdirs(path('/mount/.Trash/' + user));
    await fs.mkdirs(path('/mount/.Trash/other'));
    expect((await fs.getTrashRoot(path('/mount/renamed'))).toString()).toBe('viewfs:///mount/.Trash/' + user);
    expect((await fs.getTrashRoots(false)).map(status => status.getPath().getName())).toContain(user);
    expect((await fs.getTrashRoots(true)).map(status => status.getPath().getName())).toContain('other');
    await fs.mkdirs(path('/home/.Trash'));
    expect((await fs.getTrashRoot(path('/home/file'))).toString()).toBe('viewfs:///home/.Trash');
    expect((await fs.getLinkTarget(path('/mount'))).toString()).toContain('/data');
  } finally {
    await fs?.close();
    await dn?.close();
    await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
