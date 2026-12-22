import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { parseAclSpec, XAttrNamespace, XAttrSetFlag } from '../src/common/fs/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';
import { snapshotDiffReportFromListing } from '../src/hdfs/protocol/snapshot-diff-report.js';
import { iterateSnapshotDiffListings } from '../src/hdfs/protocol/snapshot-diff-iterator.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directoryOptions = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const fileOptions = { createParent: true, overwrite: false, permission: 0o644, replication: 1, blockSize: 1024n,
  owner: 'root', group: 'supergroup', clientName: 'writer', clientMachine: 'localhost' };
const display = entry => [entry.type, entry.sourcePath.toString(), entry.targetPath?.toString()];

it('compares renamed, deleted, created and modified snapshot entries across pages', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-snapshot-diff-'));
  const config = new HdfsConfiguration();
  config.set('dfs.namenode.snapshotdiff.listing.limit', '2');
  const ns = new HdfsNamespace(root, { configuration: config });
  const makeFile = async name => {
    await ns.createFile(name, fileOptions, user);
    expect((await ns.complete(name, 'writer', undefined, user)).result).toBe(true);
  };
  try {
    await ns.initialize();
    await ns.mkdirs('/data/sub', directoryOptions, user);
    await makeFile('/data/old');
    await makeFile('/data/deleted');
    await makeFile('/data/changed');
    await ns.allowSnapshot('/data', user);
    await ns.createSnapshot('/data', 'before', user);
    await ns.rename('/data/old', '/data/sub/new', user);
    await ns.delete('/data/deleted', false, user);
    await makeFile('/data/created');
    await ns.setPermission('/data/changed', 0o600, user);
    await ns.modifyAclEntries('/data/changed', parseAclSpec('user:alice:r--'), user);
    await ns.setXAttr('/data/changed', { namespace: XAttrNamespace.USER, name: 'label', value: Buffer.from('new') },
      [XAttrSetFlag.CREATE], user);
    await ns.createSnapshot('/data', 'after', user);

    const report = await ns.getSnapshotDiffReport('/data', 'before', 'after', user);
    const entries = report.entries.map(display);
    expect(entries).toContainEqual(['RENAME', 'old', 'sub/new']);
    expect(entries).toContainEqual(['DELETE', 'deleted', undefined]);
    expect(entries).toContainEqual(['CREATE', 'created', undefined]);
    expect(entries).toContainEqual(['MODIFY', 'changed', undefined]);
    const reverse = (await ns.getSnapshotDiffReport('/data', 'after', 'before', user)).entries.map(display);
    expect(reverse).toContainEqual(['RENAME', 'sub/new', 'old']);
    expect(reverse).toContainEqual(['CREATE', 'deleted', undefined]);
    expect(reverse).toContainEqual(['DELETE', 'created', undefined]);
    expect((await ns.getSnapshotDiffReport('/data', 'before', 'before', user)).entries).toEqual([]);
    expect((await ns.getSnapshotDiffReport('/data/sub', 'before', 'after', user)).entries.map(display))
      .toContainEqual(['CREATE', 'new', undefined]);

    const pages = [];
    for await (const page of iterateSnapshotDiffListings(cursor => ns.getSnapshotDiffReportListing('/data', 'before', 'after', cursor, user))) {
      pages.push(page);
    }
    expect(pages.length).toBeGreaterThan(2);
    const combined = { isFromEarlier: pages[0].isFromEarlier, modified: pages.flatMap(p => p.modified),
      created: pages.flatMap(p => p.created), deleted: pages.flatMap(p => p.deleted) };
    expect(snapshotDiffReportFromListing('/data', 'before', 'after', combined)).toEqual(report);
    expect((await ns.getContentSummary('/data/.snapshot/before', user)).getFileCount()).toBe(3n);
    expect((await ns.getContentSummary('/data', user)).getSnapshotFileCount()).toBeGreaterThan(0n);
    await expect(ns.getSnapshotDiffReport('/data', 'missing', '', user)).rejects.toThrow();
    await expect(ns.getSnapshotDiffReport('/data/changed', 'before', 'after', user)).rejects.toThrow();
    await expect(ns.getSnapshotDiffReportListing('/data', 'before', 'after', { startPath: Buffer.alloc(0), index: -2 }, user))
      .rejects.toThrow();
  } finally { await rm(root, { recursive: true, force: true }); }
}, 30_000);

it('detects stalled cursors and changing directions between snapshot pages', async () => {
  const page = { modified: [], created: [], deleted: [], isFromEarlier: true,
    cursor: { startPath: Buffer.from('dir'), index: 0 } };
  const collect = async fetch => { for await (const _ of iterateSnapshotDiffListings(fetch)) { /* consume */ } };
  await expect(collect(async () => page)).rejects.toThrow(/cursor did not advance/);
  let calls = 0;
  await expect(collect(async () => ({ ...page, isFromEarlier: calls++ === 0 }))).rejects.toThrow(/direction changed/);
});
