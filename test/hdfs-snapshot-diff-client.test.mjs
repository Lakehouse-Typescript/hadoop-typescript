import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { collectSnapshotDiffReport } from '../src/hdfs/client/snapshot-diff-client.js';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const dir = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };

it('collects paged snapshot differences and falls back for current or unsupported listings', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-diff-client-'));
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.namenode.snapshotdiff.listing.limit', '1');
  const ns = new HdfsNamespace(root, { configuration });
  try {
    await ns.initialize();
    await ns.mkdirs('/data/old', dir, user);
    await ns.allowSnapshot('/data', user);
    await ns.createSnapshot('/data', 'before', user);
    await ns.rename('/data/old', '/data/new', user);
    await ns.mkdirs('/data/added', dir, user);
    await ns.createSnapshot('/data', 'after', user);
    const without = vi.fn(() => ns.getSnapshotDiffReport('/data', 'before', 'after', user));
    const withListing = vi.fn(cursor => ns.getSnapshotDiffReportListing('/data', 'before', 'after', cursor, user));
    const report = await collectSnapshotDiffReport('/data', 'before', 'after', without, withListing, () => false);
    expect(report).toEqual(await ns.getSnapshotDiffReport('/data', 'before', 'after', user));
    expect(withListing.mock.calls.length).toBeGreaterThan(1);
    expect(without).not.toHaveBeenCalled();

    const unsupported = new Error('listing unavailable');
    const unavailable = vi.fn(async () => { throw unsupported; });
    expect(await collectSnapshotDiffReport('/data', 'before', 'after', without, unavailable, e => e === unsupported))
      .toEqual(report);
    await expect(collectSnapshotDiffReport('/data', 'before', 'after', without, unavailable, () => false))
      .rejects.toBe(unsupported);
    await collectSnapshotDiffReport('/data', 'before', '', without, unavailable, () => false);
    await collectSnapshotDiffReport('/data', '', 'after', without, unavailable, () => false);
    expect(unavailable).toHaveBeenCalledTimes(2);
    expect(without).toHaveBeenCalledTimes(3);
  } finally { await rm(root, { recursive: true, force: true }); }
});
