import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import {
  HdfsDataNodeReportType, HdfsFileSystem, HdfsNameNodeClient, HdfsNameNodeServer,
  HdfsNameNodeServerProtocolClient,
} from '../src/hdfs/index.js';

it('applies NameNode administration permissions and reports invalid file paths', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-admin-access-'));
  const owner = userInfo().username;
  const reader = owner === 'reader' ? 'other-reader' : 'reader';
  const configuration = new HdfsConfiguration().set('user.name', owner)
    .set('dfs.namenode.safemode.threshold-pct', '0').set('dfs.namenode.safemode.extension', '0');
  const server = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-admin-access',
    host: '127.0.0.1', port: 0, configuration, resolveUserGroups: () => ['users'] });
  let fs, admin, ordinary, service;
  try {
    await server.listen();
    const address = { host: '127.0.0.1', port: server.getAddress().port, configuration };
    admin = await HdfsNameNodeClient.connect({ ...address, userInfo: { effectiveUser: owner } });
    ordinary = await HdfsNameNodeClient.connect({ ...address, userInfo: { effectiveUser: reader } });
    service = await HdfsNameNodeServerProtocolClient.connect({ ...address, userInfo: { effectiveUser: reader } });
    fs = new HdfsFileSystem(configuration, new HadoopUri('hdfs', '127.0.0.1:' + address.port, '/'));
    await fs.mkdirs(new Path('/dir'));
    const output = await fs.create(new Path('/dir/file'));
    await output.close();
    expect(await admin.isFileClosed('/dir/file')).toBe(true);
    await expect(admin.isFileClosed('/dir')).rejects.toThrow(/not a file/);
    await expect(admin.isFileClosed('/dir/file/child')).rejects.toThrow();
    for (const type of [HdfsDataNodeReportType.DECOMMISSIONING, HdfsDataNodeReportType.ENTERING_MAINTENANCE,
      HdfsDataNodeReportType.IN_MAINTENANCE]) {
      expect(await admin.getDatanodeReport(type)).toEqual([]);
    }
    await expect(ordinary.getDatanodeReport()).rejects.toThrow(/Superuser privilege is required/);
    await expect(ordinary.getDatanodeStorageReport()).rejects.toThrow(/Superuser privilege is required/);
    await expect(service.getBlockKeys()).rejects.toThrow(/Superuser privilege is required/);
    const definition = { schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2 }, cellSize: 1024 };
    await expect(ordinary.addErasureCodingPolicies([definition])).rejects.toThrow(/Superuser privilege is required/);
    await expect(ordinary.enableErasureCodingPolicy('RS-3-2-1024k')).rejects.toThrow(/Superuser privilege is required/);
    await expect(ordinary.disableErasureCodingPolicy('RS-3-2-1024k')).rejects.toThrow(/Superuser privilege is required/);
    await expect(ordinary.removeErasureCodingPolicy('RS-3-2-1024k')).rejects.toThrow(/Superuser privilege is required/);
  } finally {
    await fs?.close();
    admin?.close(); ordinary?.close(); service?.close();
    await server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);

it.each([
  ['dfs.namenode.heartbeat.recheck-interval', '0', /heartbeat recheck interval/],
  ['dfs.heartbeat.interval', '0s', /heartbeat.interval/],
  ['dfs.namenode.reencrypt.sleep.interval', '0ms', /re-encryption/],
  ['dfs.namenode.redundancy.interval.seconds', '0s', /redundancy.interval/],
  ['dfs.block.placement.ec.classname', 'unknown', /block placement policy/],
])('validates NameNode timing and placement setting %s', (key, value, message) => {
  const configuration = new HdfsConfiguration().set(key, value);
  expect(() => new HdfsNameNodeServer({ namespaceDirectory: '/tmp/hdfs-admin-settings',
    blockPoolId: 'BP-settings', configuration })).toThrow(message);
});
