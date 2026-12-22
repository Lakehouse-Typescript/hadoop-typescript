import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { FileStatus, FileSystem, FsAction, FsPermission, Path, UnsupportedOperationException, XAttrNamespace } from '../src/common/fs/index.js';

const path = new Path('/unused');
const attr = { namespace: XAttrNamespace.USER, name: 'label' };

it('reports unsupported filesystem capabilities consistently', async () => {
  const fs = FileSystem.get('file:///', new Configuration({ loadDefaults: false }));
  try {
    const operations = [
      () => fs.msync(), () => fs.setStoragePolicy(path, 'HOT'), () => fs.unsetStoragePolicy(path),
      () => fs.satisfyStoragePolicy(path), () => fs.getStoragePolicy(path), () => fs.getStoragePolicies(),
      () => fs.setErasureCodingPolicy(path), () => fs.unsetErasureCodingPolicy(path), () => fs.getErasureCodingPolicy(path),
      () => fs.getAllErasureCodingPolicies(), () => fs.getAllErasureCodingCodecs(), () => fs.addErasureCodingPolicies([]),
      () => fs.enableErasureCodingPolicy('test'), () => fs.disableErasureCodingPolicy('test'),
      () => fs.removeErasureCodingPolicy('test'), () => fs.getECTopologyResultForPolicies(),
      () => fs.allowSnapshot(path), () => fs.disallowSnapshot(path), () => fs.createSnapshot(path),
      () => fs.renameSnapshot(path, 'a', 'b'), () => fs.deleteSnapshot(path, 'a'),
      () => fs.getSnapshotDiffReport(path, 'a', 'b'), () => fs.getSnapshotDiffReportListing(path, 'a', 'b'),
      () => fs.modifyAclEntries(path, []), () => fs.removeAclEntries(path, []), () => fs.removeDefaultAcl(path),
      () => fs.removeAcl(path), () => fs.setAcl(path, []), () => fs.getAclStatus(path),
      () => fs.setXAttr(path, attr), () => fs.getXAttrs(path), () => fs.listXAttrs(path), () => fs.removeXAttr(path, attr),
    ];
    for (const operation of operations) await expect(operation()).rejects.toThrow(UnsupportedOperationException);
    expect(() => fs.snapshotDiffReportListingRemoteIterator(path, '', 'b')).toThrow(UnsupportedOperationException);
    expect(await fs.getDelegationToken()).toBeUndefined();
    expect(await fs.getFileChecksum(path)).toBeUndefined();
    expect(await fs.setReplication(path, 1)).toBe(true);
  } finally { await fs.close(); }
});

it('summarizes local files and validates block ranges and filesystem paths', async () => {
  const root = await mkdtemp(join(tmpdir(), 'filesystem-defaults-'));
  const fs = FileSystem.get('file:///', new Configuration({ loadDefaults: false }));
  try {
    await mkdir(join(root, 'nested'));
    await writeFile(join(root, 'first'), '123');
    await writeFile(join(root, 'nested', 'second'), '12345');
    const summary = await fs.getContentSummary(new Path(root));
    expect(summary.getFileCount()).toBe(2n);
    expect(summary.getDirectoryCount()).toBe(2n);
    expect(summary.getLength()).toBe(8n);
    const blocks = await fs.getFileBlockLocations(new Path(join(root, 'first')), 0, 3);
    expect(blocks).toHaveLength(1);
    expect(await fs.getFileBlockLocations(new Path(join(root, 'first')), 3, 1)).toEqual([]);
    await expect(fs.getFileBlockLocations(path, -1, 1)).rejects.toThrow(RangeError);
    await expect(fs.getFileBlockLocations(path, 0, 1.5)).rejects.toThrow(RangeError);
    expect(() => fs.makeQualified(new Path('hdfs://other/path'))).toThrow();
    expect(() => fs.makeQualified(new Path('file://other/path'))).toThrow();
    expect(() => fs.makeQualified(new Path('file://localhost/path'))).not.toThrow();
    await fs.access(new Path(root), FsAction.READ);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('applies symbolic permissions and formats sizes and dates', async () => {
  const { applyMode, formatBytes, formatDate, parseOptions } = await import('../src/shell/common.js');
  const file = new FileStatus({ path, permission: new FsPermission('644') });
  const dir = new FileStatus({ path, directory: true, permission: new FsPermission('755') });
  expect(applyMode('u+x,g-w,o-r', file).toShort()).toBe(0o740);
  expect(applyMode('a+X', file).toShort()).toBe(0o644);
  expect(applyMode('a+X, o+t'.replace(' ', ''), dir).toShort()).toBe(0o1755);
  expect(applyMode('0750', file).toShort()).toBe(0o750);
  expect(() => applyMode('bad', file)).toThrow();
  expect(formatBytes(1536n, true)).toBe('1.5 K');
  expect(formatBytes(-1024n, true)).toBe('-1 K');
  expect(formatBytes(1048575n, true)).toBe('1.0 M');
  expect(formatBytes(123n, false)).toBe('123');
  expect(formatDate(0x7fffffffffffffffn)).toBe('-');
  expect(formatDate(0n, true)).toMatch(/:\d\d$/);
  const parsed = parseOptions(['-rp', '-pax', '--', '-file'], ['r', 'p'], [], true);
  expect([...parsed.flags]).toEqual(['r', 'p']);
  expect(parsed.values.get('p')).toBe('ax');
  expect(parsed.args).toEqual(['-file']);
});
