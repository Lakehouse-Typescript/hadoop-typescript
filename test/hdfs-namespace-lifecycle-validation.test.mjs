import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { parseAclSpec } from '../src/common/fs/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const root = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const user03 = { name: 'user03', groups: [], isSuperuser: false, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };
const policy = (codecName = 'rs', cellSize = 1024, parityUnits = 2) => ({
  schema: { codecName, dataUnits: 3, parityUnits }, cellSize,
});

async function withNamespace(run, configuration = new HdfsConfiguration()) {
  const path = await mkdtemp(join(tmpdir(), 'hdfs-lifecycle-'));
  try {
    const ns = new HdfsNamespace(path, { configuration });
    await ns.initialize();
    await ns.mkdirs('/data/sub', directory, root);
    await run(ns);
  } finally { await rm(path, { recursive: true, force: true }); }
}

it('preserves snapshots when renaming, deleting or changing their root is rejected', () => withNamespace(async ns => {
  await ns.allowSnapshot('/data', root);
  await expect(ns.allowSnapshot('/data/sub', root)).rejects.toThrow(/Nested snapshottable/);
  await ns.createSnapshot('/data', 'first', root);
  await ns.createSnapshot('/data', 'second', root);
  await expect(ns.renameSnapshot('/data', 'first', 'third', user03)).rejects.toThrow(/Permission denied/);
  await expect(ns.renameSnapshot('/data', 'first', 'second', root)).rejects.toThrow(/already exists/);
  await expect(ns.renameSnapshot('/data', 'first', 'bad/name', root)).rejects.toThrow(/Invalid snapshot name/);
  await expect(ns.deleteSnapshot('/data', 'first', user03)).rejects.toThrow(/Permission denied/);
  await expect(ns.delete('/data', true, root)).rejects.toThrow(/has snapshots/);
  await expect(ns.disallowSnapshot('/data', root)).rejects.toThrow(/has snapshot\(s\)/);
  await expect(ns.mkdirs('/data/.snapshot/first/new', directory, root)).rejects.toThrow(/read-only/);
  await ns.renameSnapshot('/data', 'first', 'third', root);
  expect((await ns.getSnapshotListing('/data', root)).map(snapshot => snapshot.name).sort()).toEqual(['second', 'third']);
  await ns.deleteSnapshot('/data', 'second', root);
  await ns.deleteSnapshot('/data', 'third', root);
  await ns.disallowSnapshot('/data', root);
  expect((await ns.delete('/data', true, root)).result).toBe(true);
}));

it('reports rejected custom erasure policies without registering them', async () => {
  const disabled = new HdfsConfiguration();
  disabled.set('dfs.namenode.ec.userdefined.policy.allowed', 'false');
  await withNamespace(async ns => {
    const [result] = await ns.addErasureCodingPolicies([policy()]);
    expect(result).toMatchObject({ succeed: false, errorMessage: expect.stringMatching(/disabled/) });
    expect(ns.getErasureCodingPolicies().some(value => value.name === result.policy.name)).toBe(false);
  }, disabled);

  const limited = new HdfsConfiguration();
  limited.set('dfs.namenode.ec.policies.max.cellsize', '2048');
  await withNamespace(async ns => {
    const [tooLarge, unsupported, badXor, valid] = await ns.addErasureCodingPolicies([
      policy('rs', 4096), policy('unknown'), policy('xor'), policy('rs', 1024),
    ]);
    expect(tooLarge).toMatchObject({ succeed: false, errorMessage: expect.stringMatching(/should not exceed maximum/) });
    expect(unsupported).toMatchObject({ succeed: false, errorMessage: expect.stringMatching(/unknown is not supported/) });
    expect(badXor).toMatchObject({ succeed: false, errorMessage: expect.stringMatching(/exactly one parity unit/) });
    expect(valid.succeed).toBe(true);
    expect((await ns.addErasureCodingPolicies([policy()]))[0].policy.id).toBe(valid.policy.id);
    await ns.updateErasureCodingPolicy(valid.policy.name, 'remove');
    await ns.updateErasureCodingPolicy(valid.policy.name, 'disable');
    expect(ns.getErasureCodingPolicies().find(value => value.id === valid.policy.id).state).toBe(3);
  }, limited);
});

it('rejects invalid ACL and storage policy changes without altering the file', () => withNamespace(async ns => {
  await ns.createFile('/data/file', file, root);
  await ns.complete('/data/file', 'writer', undefined, root);
  await expect(ns.setAcl('/data/file', parseAclSpec(
    'user::rw-,group::r--,other::---,default:user::rwx,default:group::r-x,default:other::---',
  ), root)).rejects.toThrow(/only directories may have a default ACL/);
  await expect(ns.unsetErasureCodingPolicy('/data/file', root)).rejects.toThrow(/only be unset on directories/);
  await expect(ns.setStoragePolicy('/data/file', 15, root)).rejects.toThrow(/LAZY_PERSIST/);
  await expect(ns.getStoragePolicyForBlockAllocation('/data', root)).rejects.toThrow(/regular file/);
  await expect(ns.getContentSummary('/data/missing', root)).rejects.toThrow(/does not exist/);
  expect((await ns.getEntryWithSymlinkResolution('/data/file', root)).entry.permission).toBe(0o644);
  await ns.setStoragePolicy('/data', 2, root);
  expect((await ns.getStoragePolicyForBlockAllocation('/data/file', root)).name).toBe('COLD');
  await ns.setStoragePolicy('/data', 0, root);
  expect((await ns.getStoragePolicy('/data/file', root)).name).toBe('HOT');
}));

it('honors disabled storage policies and satisfier configuration', async () => {
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.storage.policy.enabled', 'false');
  await withNamespace(async ns => {
    await expect(ns.setStoragePolicy('/data', 2, root)).rejects.toThrow(/disabled/);
    await expect(ns.satisfyStoragePolicy('/data', root)).rejects.toThrow(/disabled/);
    await expect(ns.getNextSPSPath(root)).rejects.toThrow(/disabled/);
  }, configuration);
});
