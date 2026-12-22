import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { WebHdfsFileSystem } from '../src/hdfs/client/webhdfs-file-system.js';

it('validates snapshot, ACL and extended attribute responses', async () => {
  let response;
  vi.stubGlobal('fetch', async () => new Response(JSON.stringify(response), {
    status: 200, headers: { 'content-type': 'application/json' },
  }));
  const fs = new WebHdfsFileSystem(new HdfsConfiguration(), new HadoopUri('webhdfs', 'localhost:9870', '/'));
  const path = new Path('/data');
  const diff = { snapshotRoot: '/data', fromSnapshot: '', toSnapshot: 'second', diffList: [] };
  const listing = { lastPath: '', lastIndex: -1, isFromEarlier: true, modifyList: [], createList: [], deleteList: [] };
  const acl = { owner: 'user03', group: 'staff', stickyBit: false, permission: '755', entries: ['user::rwx'] };
  try {
    response = { SnapshotDiffReport: diff };
    expect((await fs.getSnapshotDiffReport(path, '', 'second')).entries).toEqual([]);
    for (const [report, message] of [
      [{ ...diff, diffList: null }, /missing report fields/],
      [{ ...diff, diffList: [{ type: 'RENAME', sourcePath: 'old' }] }, /invalid diff entry/],
      [{ ...diff, diffList: [null] }, /invalid entry/],
    ]) {
      response = { SnapshotDiffReport: report };
      await expect(fs.getSnapshotDiffReport(path, '', 'second')).rejects.toThrow(message);
    }
    for (const [report, message] of [
      [{ ...listing, lastPath: null }, /missing listing fields/],
      [{ ...listing, createList: [{ sourcePath: 'file', isReference: 'false' }] }, /invalid diff entry/],
      [{ ...listing, modifyList: [{ sourcePath: 'file', isReference: false, dirId: -1, fileId: 2 }] }, /inode ID/],
    ]) {
      response = { SnapshotDiffReportListing: report };
      await expect(fs.getSnapshotDiffReportListing(path, 'first', 'second')).rejects.toThrow(message);
    }
    response = {};
    await expect(fs.getSnapshottableDirectoryListing()).rejects.toThrow(/missing SnapshottableDirectoryList/);
    response = { SnapshottableDirectoryList: [{}] };
    await expect(fs.getSnapshottableDirectoryListing()).rejects.toThrow(/parentFullPath/);
    response = { AclStatus: acl };
    expect((await fs.getAclStatus(path)).owner).toBe('user03');
    for (const [status, message] of [
      [{ ...acl, owner: null }, /required field/],
      [{ ...acl, entries: ['user:broken'] }, /invalid ACL metadata/],
      [{ ...acl, permission: 755 }, /permission is invalid/],
    ]) {
      response = { AclStatus: status };
      await expect(fs.getAclStatus(path)).rejects.toThrow(message);
    }
    for (const [attribute, message] of [
      [{ name: 'unknown.name', value: '0x00' }, /namespace/],
      [{ name: 'user.invalid/name', value: '0x00' }, /Invalid WebHDFS XAttr name/],
      [{ name: 'user.name', value: '0xabc' }, /hexadecimal/],
    ]) {
      response = { XAttrs: [attribute] };
      await expect(fs.getXAttrs(path)).rejects.toThrow(message);
    }
    response = { XAttrNames: '{' };
    await expect(fs.listXAttrs(path)).rejects.toThrow(/invalid XAttrNames JSON/);
    response = { XAttrNames: JSON.stringify(['user.valid', 'trusted.other']) };
    expect((await fs.listXAttrs(path)).map(item => item.name)).toEqual(['valid', 'other']);
  } finally { await fs.close(); vi.unstubAllGlobals(); }
});
