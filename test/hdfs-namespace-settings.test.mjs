import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { XAttrNamespace, defaultXAttrSetFlags } from '../src/common/fs/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const root = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const user = { name: 'user03', groups: [], isSuperuser: false, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };

it('validates namespace settings before opening storage', () => {
  for (const [key, value, message] of [
    ['dfs.namenode.path.based.cache.refresh.interval.ms', '0', /cache refresh interval/],
    ['dfs.storage.default.policy', 'unknown', /default HDFS storage policy/],
  ]) {
    const configuration = new HdfsConfiguration(); configuration.set(key, value);
    expect(() => new HdfsNamespace('/unused', { configuration })).toThrow(message);
  }
  expect(() => new HdfsNamespace('/unused', { maximumXAttrsPerInode: -1 })).toThrow(/XAttrs per inode/);
  expect(() => new HdfsNamespace('/unused', { maximumXAttrSize: 0 })).toThrow(/XAttr size/);
});

it('enforces snapshot and encryption zone rules and updates the storage satisfier queue', async () => {
  const path = await mkdtemp(join(tmpdir(), 'hdfs-namespace-settings-'));
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.storage.policy.satisfier.mode', 'external');
  const ns = new HdfsNamespace(path, { configuration });
  try {
    await ns.initialize();
    await ns.mkdirs('/data/child', directory, root);
    await ns.mkdirs('/zone', directory, root);
    await expect(ns.createSnapshot('/data', 'before', root)).rejects.toThrow(/not a snapshottable directory/);
    await ns.allowSnapshot('/data', root);
    await expect(ns.allowSnapshot('/data/child', root)).rejects.toThrow(/Nested/);
    await expect(ns.createSnapshot('/data', 'before', user)).rejects.toThrow(/Permission denied/);
    await ns.createSnapshot('/data', 'before', root);
    await expect(ns.deleteSnapshot('/data', 'before', user)).rejects.toThrow(/Permission denied/);
    await expect(ns.deleteSnapshot('/data', 'missing', root)).rejects.toThrow(/does not exist/);
    await ns.deleteSnapshot('/data', 'before', root);

    await expect(ns.createEncryptionZone('/zone', '', 2, root)).rejects.toThrow(/supported cipher and a key name/);
    await ns.createEncryptionZone('/zone', 'key', 2, root);
    await expect(ns.createEncryptionZone('/zone', 'key', 2, root)).rejects.toThrow(/already an encryption zone/);
    await expect(ns.createEncryptionZone('/data', 'key', 2, root)).rejects.toThrow(/not empty/);
    await expect(ns.removeXAttr('/.reserved/raw/zone', { namespace: XAttrNamespace.RAW, name: 'hdfs.crypto.encryption.zone' }, root))
      .rejects.toThrow(/cannot be removed/);

    const sps = { namespace: XAttrNamespace.USER, name: 'hdfs.sps' };
    await ns.setXAttr('/data', sps, defaultXAttrSetFlags, root);
    await ns.removeXAttr('/data', sps, root);
    expect(await ns.getNextSPSPath(root)).toBeUndefined();
  } finally { await rm(path, { recursive: true, force: true }); }
});
