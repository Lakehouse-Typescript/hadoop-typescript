import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { XAttrNamespace, XAttrSetFlag, parseAclSpec } from '../src/common/fs/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';
import { HDFS_STORAGE_POLICY_XATTR_NAME } from '../src/hdfs/protocol/storage-policy.js';
import { encodeHdfsErasureCodingPolicyXAttrValue, HDFS_ERASURE_CODING_POLICY_XATTR_NAME } from '../src/hdfs/protocol/erasure-coding-policy.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };
const block = { blockId: '1073741825', generationStamp: '1001', fileOffset: '0', numBytes: '10', complete: true };
const entry = (snapshot, path) => snapshot.entries.find(item => item.path === path);
const saved = (snapshot, path) => snapshot.snapshots[0].entries.find(item => item.path === path);
let root, checkpoint;

beforeAll(async () => {
  root = await mkdtemp(join(tmpdir(), 'hdfs-checkpoint-'));
  const source = join(root, 'source');
  const ns = new HdfsNamespace(source);
  await ns.initialize();
  await ns.mkdirs('/data/sub', directory, user);
  await ns.createFile('/data/file', file, user);
  await ns.complete('/data/file', 'writer', undefined, user);
  await ns.modifyAclEntries('/data/file', parseAclSpec('user:user03:r--'), user);
  await ns.setXAttr('/data/file', { namespace: XAttrNamespace.USER, name: 'tag', value: Buffer.from('saved') },
    [XAttrSetFlag.CREATE], user);
  await ns.setQuota('/data', 100n, 100000n, user);
  await ns.allowSnapshot('/data', user);
  await ns.createSnapshot('/data', 'before', user);
  await ns.createSnapshot('/data', 'after', user);
  ns.setInSafeMode(true);
  await ns.saveNamespace(0n, 0n);
  checkpoint = JSON.parse(await readFile(join(source, 'namespace.snapshot.json'), 'utf8'));
});

afterAll(async () => { if (root) await rm(root, { recursive: true, force: true }); });

async function restore(snapshot) {
  const directory = await mkdtemp(join(root, 'restore-'));
  await writeFile(join(directory, 'namespace.snapshot.json'), JSON.stringify(snapshot));
  const ns = new HdfsNamespace(directory);
  await ns.initialize();
  return ns;
}

it('restores a standalone namespace checkpoint with snapshot history and metadata', async () => {
  const ns = await restore(checkpoint);
  expect((await ns.getSnapshotListing('/data', user)).map(s => s.name).sort()).toEqual(['after', 'before']);
  expect((await ns.getXAttrs('/data/.snapshot/before/file', undefined, user))[0].value.toString()).toBe('saved');
  expect((await ns.getQuotaUsage('/data', user)).getQuota()).toBe(100n);
  expect((await ns.getAclStatus('/data/file', user)).entries.some(e => e.name === 'user03')).toBe(true);
});

const damaged = [
  ['missing header', s => { delete s.nextBlockId; }, 'missing required fields'],
  ['invalid transaction ID', s => { s.transactionId = '-1'; }, 'transaction ID'],
  ['invalid striped high water mark', s => { s.lastAllocatedStripedBlockId = '12'; }, 'striped block ID'],
  ['invalid policy list', s => { s.erasureCodingPolicies = {}; }, 'policy list'],
  ['invalid policy entry', s => { s.erasureCodingPolicies = [null]; }, 'policy entry'],
  ['duplicate policies', s => { s.erasureCodingPolicies.push(s.erasureCodingPolicies[0]); }, 'duplicate erasure coding policy'],
  ['invalid inode', s => { s.entries.push(null); }, 'entry is invalid'],
  ['missing inode field', s => { delete entry(s, '/data/file').owner; }, 'missing fields'],
  ['invalid permission', s => { entry(s, '/data/file').permission = -1; }, 'invalid permissions'],
  ['duplicate path', s => { s.entries.push(structuredClone(s.entries[0])); }, 'duplicate path'],
  ['missing root', s => { s.entries = s.entries.filter(e => e.path !== '/'); }, 'missing the root'],
  ['missing parent', s => { s.entries = s.entries.filter(e => e.path !== '/data/sub'); entry(s, '/data/file').path = '/data/sub/file'; }, 'no parent'],
  ['duplicate inode ID', s => { entry(s, '/data/file').fileId = entry(s, '/data/sub').fileId; }, 'duplicate inode ID'],
  ['directory with blocks', s => { entry(s, '/data/sub').blocks.push(block); }, 'directory has blocks'],
  ['invalid symlink', s => { entry(s, '/data/sub').symlink = '/data/file'; }, 'symbolic link entry is invalid'],
  ['invalid block fields', s => { entry(s, '/data/file').blocks.push({}); }, 'block entry is missing fields'],
  ['invalid block ID', s => { entry(s, '/data/file').blocks.push({ ...block, blockId: '-1' }); }, 'block ID'],
  ['duplicate block ID', s => { entry(s, '/data/file').blocks.push(block, block); }, 'duplicate block ID'],
  ['invalid ACL', s => { entry(s, '/data/file').aclEntries = [{}]; }, 'invalid ACL'],
  ['invalid xattr value', s => { entry(s, '/data/file').xAttrs[0].value = '%%%'; }, 'XAttr is invalid'],
  ['duplicate xattr', s => { const attrs = entry(s, '/data/file').xAttrs; attrs.push(attrs[0]); }, 'duplicate XAttr'],
  ['invalid storage policy', s => { entry(s, '/data/file').storagePolicyId = 99; }, 'invalid storage policy'],
  ['invalid EC policy', s => { entry(s, '/data/file').erasureCodingPolicyId = 127; }, 'invalid erasure coding policy'],
  ['quota on file', s => { entry(s, '/data/file').namespaceQuota = '100'; }, 'file entry cannot have quotas'],
  ['invalid storage quota', s => { entry(s, '/data').storageTypeQuotas = [{ type: 999, quota: '10' }]; }, 'invalid storage type quotas'],
  ['oversized quota', s => { entry(s, '/data').namespaceQuota = '9223372036854775808'; }, 'signed 64-bit range'],
  ['invalid quota format', s => { entry(s, '/data').spaceQuota = '-2'; }, 'Invalid HDFS space quota'],
  ['invalid policy object', s => { s.erasureCodingPolicies = [{}]; }, 'policy entry'],
  ['invalid striped block', s => {
    const file = entry(s, '/data/file'); file.erasureCodingPolicyId = s.erasureCodingPolicies[0].id; file.blocks = [block];
  }, 'invalid block group ID'],
  ['invalid truncate metadata', s => { entry(s, '/data/file').truncateRecovery = {}; }, 'truncate recovery metadata is invalid'],
  ['inconsistent truncate metadata', s => {
    entry(s, '/data/file').truncateRecovery = { blockId: '10', sourceGenerationStamp: '1', sourceLength: '10',
      recoveryId: '2', truncateLength: '5', targetLength: '5' };
  }, 'truncate recovery state is inconsistent'],
  ['invalid XAttr object', s => { entry(s, '/data/file').xAttrs = [null]; }, 'XAttr is invalid'],
  ['missing XAttr fields', s => { entry(s, '/data/file').xAttrs = [{}]; }, 'XAttr is missing fields'],
  ['invalid storage policy XAttr length', s => { entry(s, '/data').xAttrs = [
    { namespace: XAttrNamespace.SYSTEM, name: HDFS_STORAGE_POLICY_XATTR_NAME, value: '' }]; }, 'exactly one policy ID byte'],
  ['unknown storage policy XAttr', s => { entry(s, '/data').xAttrs = [
    { namespace: XAttrNamespace.SYSTEM, name: HDFS_STORAGE_POLICY_XATTR_NAME, value: Buffer.from([99]).toString('base64') }];
  }, 'unknown policy ID'],
  ['conflicting storage policies', s => { const data = entry(s, '/data'); data.storagePolicyId = 7; data.xAttrs = [
    { namespace: XAttrNamespace.SYSTEM, name: HDFS_STORAGE_POLICY_XATTR_NAME, value: Buffer.from([2]).toString('base64') }];
  }, 'conflicting storage policy IDs'],
  ['invalid EC policy XAttr on a file', s => { entry(s, '/data/file').xAttrs = [{ namespace: XAttrNamespace.SYSTEM,
    name: HDFS_ERASURE_CODING_POLICY_XATTR_NAME, value: encodeHdfsErasureCodingPolicyXAttrValue('RS-3-2-1024k').toString('base64') }];
  }, 'invalid erasure coding policy XAttr'],
  ['invalid cache manager data', s => { s.cacheManager = '%%%'; }, 'Invalid HDFS cache manager snapshot'],
  ['invalid snapshot metadata object', s => { s.snapshots[0] = null; }, 'snapshot metadata is invalid'],
  ['invalid following file ID', s => { s.snapshots[0].followingOpenFiles = ['-1']; }, 'following snapshot file ID'],
  ['invalid snapshot fields', s => { delete s.snapshots[0].rootPath; }, 'snapshot metadata is missing'],
  ['invalid snapshottable ID', s => { s.snapshottableDirectories = [42]; }, 'invalid snapshottable directory IDs'],
  ['missing snapshottable inode', s => { s.snapshottableDirectories = ['123']; }, 'missing directory inode'],
  ['duplicate snapshottable inode', s => { s.snapshottableDirectories.push(s.snapshottableDirectories[0]); }, 'Duplicate snapshottable'],
  ['unknown snapshot root', s => { s.snapshots[0].rootFileId = '123'; }, 'non-snapshottable'],
  ['duplicate snapshot ID', s => { s.snapshots[1].id = s.snapshots[0].id; }, 'duplicate snapshot ID'],
  ['duplicate snapshot name', s => { s.snapshots[1].name = s.snapshots[0].name; }, 'duplicate name'],
  ['invalid snapshot path', s => { saved(s, '/data/file').path = '/elsewhere'; }, 'Invalid path in HDFS snapshot'],
  ['duplicate snapshot inode', s => { saved(s, '/data/file').fileId = saved(s, '/data/sub').fileId; }, 'Duplicate inode ID in HDFS snapshot'],
  ['snapshot without root', s => { s.snapshots[0].entries = s.snapshots[0].entries.filter(e => e.path !== '/data'); }, 'missing its root'],
  ['snapshot without parent', s => { saved(s, '/data/file').path = '/data/sub/file'; s.snapshots[0].entries = s.snapshots[0].entries.filter(e => e.path !== '/data/sub'); }, 'no parent directory'],
];

it.each(damaged)('rejects a checkpoint with %s', async (_name, damage, reason) => {
  const snapshot = structuredClone(checkpoint);
  damage(snapshot);
  try {
    await restore(snapshot);
    throw new Error('Checkpoint unexpectedly restored');
  } catch (error) {
    expect(error.message).toContain('namespace snapshot is not valid');
    expect(error.cause?.message).toContain(reason);
  }
});

it('migrates legacy inode IDs in live entries and snapshot history', async () => {
  const legacy = structuredClone(checkpoint);
  const oldId = id => String(BigInt(id) - 16384n);
  legacy.nextFileId = oldId(legacy.nextFileId);
  for (const item of legacy.entries) item.fileId = oldId(item.fileId);
  legacy.snapshottableDirectories = legacy.snapshottableDirectories.map(oldId);
  for (const snapshot of legacy.snapshots) {
    snapshot.rootFileId = oldId(snapshot.rootFileId);
    for (const item of snapshot.entries) item.fileId = oldId(item.fileId);
    if (snapshot.followingOpenFiles) snapshot.followingOpenFiles = snapshot.followingOpenFiles.map(oldId);
  }
  const ns = await restore(legacy);
  expect((await ns.getStatus('/data/file', user, true)).fileId).toBe(BigInt(entry(checkpoint, '/data/file').fileId));
  expect((await ns.getStatus('/data/.snapshot/before/file', user, true)).fileId).toBe(BigInt(entry(checkpoint, '/data/file').fileId));
  expect(await ns.mkdirs('/data/new', directory, user)).toBe(true);
});

it('takes checkpoints less often the larger the namespace is, up to a limit', async () => {
  const countCheckpoints = async (directories, settings = {}) => {
    const path = await mkdtemp(join(root, 'interval-'));
    const configuration = new HdfsConfiguration();
    for (const [name, value] of Object.entries(settings)) configuration.set(name, value);
    const ns = new HdfsNamespace(path, { configuration });
    await ns.initialize();
    const checkpoints = new Set();
    for (let index = 0; index < directories; index += 1) {
      await ns.mkdirs(`/d${index % 50}/e${index}`, directory, user);
      if (index % 10 === 9) checkpoints.add(JSON.parse(await readFile(join(path, 'namespace.snapshot.json'), 'utf8')).transactionId);
    }
    return checkpoints.size - 1;
  };
  // The second checkpoint follows about 1,000 transactions after the first, when there are about 2,000 entries.
  expect(await countCheckpoints(1_800)).toBe(1);
  expect(await countCheckpoints(100, { 'dfs.namenode.checkpoint.txns': '20' })).toBeGreaterThanOrEqual(5);
}, 30_000);
