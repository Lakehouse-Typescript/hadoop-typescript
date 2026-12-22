import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { parseAclSpec, XAttrNamespace } from '../src/common/fs/index.js';
import { createHdfsEditLogHeader, encodeHdfsEditLogOperation, encodeHdfsEditLogSegmentStart } from '../src/hdfs/server/editlog.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { kind: 'mkdir', inodeId: 16386n, path: '/dir', timestamp: 100n,
  permission: 0o755, owner: 'root', group: 'supergroup' };
const block = { blockId: 0x40000001n, generationStamp: 1001n, numBytes: 10n };
const file = { kind: 'add', inodeId: 16387n, path: '/dir/file', replication: 1, modificationTime: 100n,
  accessTime: 100n, blockSize: 1024n, blocks: [block], owner: 'root', group: 'supergroup',
  permission: 0o644, clientName: 'writer', clientMachine: 'localhost', overwrite: false };
const close = { kind: 'close', path: '/dir/file', replication: 1, modificationTime: 100n,
  accessTime: 100n, blockSize: 1024n, blocks: [block], owner: 'root', group: 'supergroup', permission: 0o644 };
const missing = '/dir/missing';
const attribute = { namespace: XAttrNamespace.USER, name: 'tag', value: Buffer.from('value') };

async function recover(operations, check) {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-edit-replay-'));
  try {
    const log = Buffer.concat([createHdfsEditLogHeader(), encodeHdfsEditLogSegmentStart(1n),
      ...operations.map((op, i) => encodeHdfsEditLogOperation(BigInt(i + 2), op))]);
    await writeFile(join(root, 'edits_inprogress_0000000000000000001'), log);
    const namespace = new HdfsNamespace(root);
    await check(namespace);
  } finally { await rm(root, { recursive: true, force: true }); }
}

it('replays metadata changes, snapshots and cache edits into a checkpoint', async () => {
  await recover([directory, file, close,
    { kind: 'setOwner', path: '/dir/file', owner: 'user03', group: 'staff' },
    { kind: 'setPermission', path: '/dir/file', permission: 0o640 },
    { kind: 'setReplication', path: '/dir/file', replication: 2 },
    { kind: 'setTimes', path: '/dir/file', modificationTime: 200n, accessTime: 150n },
    { kind: 'setQuota', path: '/dir', namespaceQuota: 100n, spaceQuota: 5000n },
    { kind: 'setQuotaByStorageType', path: '/dir', storageType: HdfsStorageType.DISK, quota: 4000n },
    { kind: 'setStoragePolicy', path: '/dir', policyId: 5 },
    { kind: 'setXAttr', path: '/dir/file', xAttrs: [attribute] },
    { kind: 'removeXAttr', path: '/dir/file', xAttrs: [attribute] },
    { kind: 'allowSnapshot', snapshotRoot: '/dir' },
    { kind: 'createSnapshot', snapshotRoot: '/dir', snapshotName: 'before', modificationTime: 200n },
    { kind: 'renameSnapshot', snapshotRoot: '/dir', oldName: 'before', newName: 'after', modificationTime: 201n },
    { kind: 'rename2', source: '/dir/file', destination: '/dir/moved', timestamp: 202n, overwrite: false, moveToTrash: false },
    { kind: 'addCachePool', info: { poolName: 'pool', ownerName: 'root', groupName: 'supergroup', mode: 0o755,
      limit: 10000n, maxRelativeExpiryMs: 10000n, defaultReplication: 1 } },
    { kind: 'addCacheDirective', info: { id: 1n, path: '/dir/moved', pool: 'pool', replication: 1,
      expiration: { millis: BigInt(Date.now()) + 10000n, relative: false } } },
  ], async ns => {
    await ns.initialize();
    const { entry } = await ns.getEntryWithSymlinkResolution('/dir/moved', user);
    expect(entry).toMatchObject({ owner: 'user03', group: 'staff', permission: 0o640, replication: 2, modificationTime: 200n });
    expect(await ns.getXAttrs('/dir/moved', undefined, user)).toEqual([]);
    expect((await ns.getSnapshotListing('/dir', user)).map(s => s.name)).toEqual(['after']);
    expect((await ns.listCachePools('', user)).entries).toHaveLength(1);
    expect((await ns.listCacheDirectives(0n, {}, user)).entries).toHaveLength(1);
    expect((await ns.getStoragePolicy('/dir/moved', user)).name).toBe('WARM');
    expect((await ns.getQuotaUsage('/dir', user)).getQuota()).toBe(100n);
    await ns.deleteSnapshot('/dir', 'after', user);
    await ns.disallowSnapshot('/dir', user);
  });
});

const badEdits = [
  ['duplicate directory', directory, /MKDIR path already exists/],
  ['directory without parent', { ...directory, path: '/absent/child' }, /MKDIR parent is missing/],
  ['empty symlink target', { kind: 'symlink', inodeId: 16390n, path: '/dir/link', target: '', modificationTime: 1n,
    accessTime: 1n, permission: 0o777, owner: 'root', group: 'supergroup' }, /SYMLINK entry is unavailable/],
  ['delete root', { kind: 'delete', path: '/', timestamp: 1n }, /DELETE path does not exist/],
  ['delete missing', { kind: 'delete', path: missing, timestamp: 1n }, /DELETE path does not exist/],
  ['rename missing', { kind: 'rename', source: missing, destination: '/dir/new', timestamp: 1n }, /RENAME has an invalid/],
  ['rename into itself', { kind: 'rename', source: '/dir', destination: '/dir/nested', timestamp: 1n }, /RENAME has an invalid/],
  ['rename to missing parent', { kind: 'rename', source: '/dir/file', destination: '/absent/new', timestamp: 1n }, /RENAME destination parent/],
  ['rename over existing', { kind: 'rename', source: '/dir/file', destination: '/dir', timestamp: 1n }, /RENAME destination is unavailable/],
  ['overwrite different types', { kind: 'rename2', source: '/dir/file', destination: '/dir', timestamp: 1n,
    overwrite: true, moveToTrash: false }, /RENAME source and destination have different types/],
  ['permission on missing path', { kind: 'setPermission', path: missing, permission: 0o600 }, /SET_PERMISSIONS path does not exist/],
  ['owner on missing path', { kind: 'setOwner', path: missing, owner: 'user03', group: '' }, /SET_OWNER path does not exist/],
  ['times on missing path', { kind: 'setTimes', path: missing, modificationTime: 1n, accessTime: 1n }, /TIMES path does not exist/],
  ['quota on file', { kind: 'setQuota', path: '/dir/file', namespaceQuota: 5n, spaceQuota: 5n }, /SET_QUOTA path is not a directory/],
  ['storage quota on file', { kind: 'setQuotaByStorageType', path: '/dir/file', storageType: HdfsStorageType.DISK, quota: 5n }, /SET_QUOTA_BY_STORAGETYPE/],
  ['storage policy on missing path', { kind: 'setStoragePolicy', path: missing, policyId: 7 }, /SET_STORAGE_POLICY/],
  ['unknown storage policy', { kind: 'setStoragePolicy', path: '/dir', policyId: 99 }, /SET_STORAGE_POLICY/],
  ['ACL on missing path', { kind: 'setAcl', path: missing, entries: [] }, /SET_ACL path does not exist/],
  ['xattr on missing path', { kind: 'setXAttr', path: missing, xAttrs: [attribute] }, /SET_XATTR path does not exist/],
  ['remove missing xattr', { kind: 'removeXAttr', path: '/dir/file', xAttrs: [attribute] }, /REMOVE_XATTR attribute does not exist/],
  ['allow missing snapshot root', { kind: 'allowSnapshot', snapshotRoot: missing }, /ALLOW_SNAPSHOT root is unavailable/],
  ['disallow missing snapshot root', { kind: 'disallowSnapshot', snapshotRoot: missing }, /DISALLOW_SNAPSHOT root is unavailable/],
  ['create without allowing snapshots', { kind: 'createSnapshot', snapshotRoot: '/dir', snapshotName: 'a', modificationTime: 1n }, /CREATE_SNAPSHOT root is unavailable/],
  ['delete missing snapshot', { kind: 'deleteSnapshot', snapshotRoot: '/dir', snapshotName: 'a', modificationTime: 1n }, /DELETE_SNAPSHOT entry is unavailable/],
  ['rename missing snapshot', { kind: 'renameSnapshot', snapshotRoot: '/dir', oldName: 'a', newName: 'b', modificationTime: 1n }, /RENAME_SNAPSHOT entry is unavailable/],
  ['add without parent', { ...file, path: '/absent/file' }, /ADD parent is missing/],
  ['add existing file', file, /ADD path already exists/],
  ['invalid file settings', { ...file, path: '/dir/new', blockSize: 0n }, /ADD has invalid file settings/],
  ['close missing file', { ...close, path: missing }, /CLOSE file is unavailable/],
  ['close twice', close, /CLOSE file is unavailable/, [close]],
  ['append missing file', { kind: 'append', path: missing, clientName: 'writer', clientMachine: 'localhost', newBlock: false }, /APPEND path does not exist/],
  ['add block to closed file', { kind: 'addBlock', path: '/dir/file', lastBlock: block }, /ADD_BLOCK file is unavailable/, [close]],
  ['add block without previous block', { kind: 'addBlock', path: '/dir/file', lastBlock: block }, /ADD_BLOCK expected an empty file/],
  ['update missing blocks', { kind: 'updateBlocks', path: missing, blocks: [] }, /UPDATE_BLOCKS path does not exist/],
  ['truncate beyond file', { kind: 'truncate', path: '/dir/file', clientName: 'writer', clientMachine: 'localhost',
    newLength: 11n, timestamp: 1n }, /TRUNCATE has an invalid length/, [close]],
  ['truncate without recovery block', { kind: 'truncate', path: '/dir/file', clientName: 'writer', clientMachine: 'localhost',
    newLength: 5n, timestamp: 1n }, /TRUNCATE is missing a valid recovery block/, [close]],
  ['nested snapshot roots', { kind: 'allowSnapshot', snapshotRoot: '/dir/nested' }, /nested roots/, [
    { ...directory, inodeId: 16388n, path: '/dir/nested' }, { kind: 'allowSnapshot', snapshotRoot: '/dir' },
  ]],
  ['disallow with snapshots', { kind: 'disallowSnapshot', snapshotRoot: '/dir' }, /DISALLOW_SNAPSHOT/, [
    { kind: 'allowSnapshot', snapshotRoot: '/dir' },
    { kind: 'createSnapshot', snapshotRoot: '/dir', snapshotName: 'a', modificationTime: 1n },
  ]],
  ['duplicate snapshot', { kind: 'createSnapshot', snapshotRoot: '/dir', snapshotName: 'a', modificationTime: 2n },
    /name is unavailable/, [{ kind: 'allowSnapshot', snapshotRoot: '/dir' },
      { kind: 'createSnapshot', snapshotRoot: '/dir', snapshotName: 'a', modificationTime: 1n }]],
  ['rename to an existing snapshot', { kind: 'renameSnapshot', snapshotRoot: '/dir', oldName: 'a', newName: 'b',
    modificationTime: 3n }, /RENAME_SNAPSHOT/, [{ kind: 'allowSnapshot', snapshotRoot: '/dir' },
    { kind: 'createSnapshot', snapshotRoot: '/dir', snapshotName: 'a', modificationTime: 1n },
    { kind: 'createSnapshot', snapshotRoot: '/dir', snapshotName: 'b', modificationTime: 2n }]],
  ['overwrite a nonempty directory', { kind: 'rename2', source: '/dir/a', destination: '/dir/b', timestamp: 1n,
    overwrite: true, moveToTrash: false }, /directory is not empty/, [
    { ...directory, inodeId: 16388n, path: '/dir/a' }, { ...directory, inodeId: 16389n, path: '/dir/b' },
    { ...directory, inodeId: 16390n, path: '/dir/b/child' },
  ]],
  ['overwrite a directory with snapshots', { kind: 'rename2', source: '/dir/a', destination: '/dir/b', timestamp: 2n,
    overwrite: true, moveToTrash: false }, /destination has snapshots/, [
    { ...directory, inodeId: 16388n, path: '/dir/a' }, { ...directory, inodeId: 16389n, path: '/dir/b' },
    { kind: 'allowSnapshot', snapshotRoot: '/dir/b' },
    { kind: 'createSnapshot', snapshotRoot: '/dir/b', snapshotName: 'a', modificationTime: 1n },
  ]],
  ['truncate at a boundary with a recovery block', { kind: 'truncate', path: '/dir/file', clientName: 'writer',
    clientMachine: 'localhost', newLength: 10n, timestamp: 1n, truncateBlock: block }, /block boundary/, [close]],
  ['remove blocks from a closed file', { kind: 'updateBlocks', path: '/dir/file', blocks: [] },
    /cannot remove these blocks/, [close]],
  ['replace a block with a different ID', { kind: 'updateBlocks', path: '/dir/file',
    blocks: [{ ...block, blockId: 0x40000002n }] }, /block does not match/, [close]],
  ['allocate after the wrong previous block', { kind: 'addBlock', path: '/dir/file',
    penultimateBlock: { ...block, blockId: 0x40000002n }, lastBlock: { ...block, blockId: 0x40000003n } },
    /previous block does not match/],
];

it.each(badEdits)('rejects inconsistent edit logs for %s', async (_name, edit, message, prefix = []) => {
  await recover([directory, file, ...prefix, edit], async ns => {
    await expect(ns.initialize()).rejects.toThrow(message);
  });
});

it('restores ACLs and attributes from new inodes and replays an overwrite', async () => {
  const directoryAcl = parseAclSpec('user::rwx,user:user03:r-x,group::r-x,mask::r-x,other::---');
  const fileAcl = parseAclSpec('user::rw-,user:user03:r--,group::r--,mask::r--,other::---');
  const updated = { ...attribute, value: Buffer.from('updated') };
  await recover([{ ...directory, aclEntries: directoryAcl, xAttrs: [attribute] },
    { ...file, aclEntries: fileAcl, xAttrs: [attribute] }, { ...close, permission: 0o640 },
    { ...file, inodeId: 16388n, path: '/dir/destination', blocks: [{ ...block, blockId: 0x40000002n }] },
    { ...close, path: '/dir/destination', blocks: [{ ...block, blockId: 0x40000002n }] },
    { kind: 'setXAttr', path: '/dir/file', xAttrs: [updated] },
    { kind: 'rename2', source: '/dir/file', destination: '/dir/destination', timestamp: 200n,
      overwrite: true, moveToTrash: false },
  ], async ns => {
    await ns.initialize();
    expect((await ns.getAclStatus('/dir', user)).entries).toEqual(expect.arrayContaining([directoryAcl[1], directoryAcl[2]]));
    expect((await ns.getAclStatus('/dir/destination', user)).entries).toEqual(expect.arrayContaining([fileAcl[1], fileAcl[2]]));
    expect((await ns.getEntryWithSymlinkResolution('/dir/destination', user)).entry.permission).toBe(0o640);
    expect(await ns.getXAttrs('/dir/destination', undefined, user)).toEqual([updated]);
    expect((await ns.getEntryWithSymlinkResolution('/dir/file', user)).entry).toBeUndefined();
  });
});

it('replays append, recovery, truncate and snapshot edits in order', async () => {
  const next = { ...block, generationStamp: 1002n, numBytes: 15n };
  const truncated = { ...block, generationStamp: 1003n, numBytes: 5n };
  await recover([directory, file, close,
    { kind: 'allowSnapshot', snapshotRoot: '/dir' },
    { kind: 'createSnapshot', snapshotRoot: '/dir', snapshotName: 'original', modificationTime: 101n },
    { kind: 'append', path: '/dir/file', clientName: 'writer', clientMachine: 'localhost', newBlock: false },
    { kind: 'updateBlocks', path: '/dir/file', blocks: [next] },
    { ...close, blocks: [next] },
    { kind: 'truncate', path: '/dir/file', clientName: 'writer', clientMachine: 'localhost',
      newLength: 5n, timestamp: 102n, truncateBlock: truncated },
    { ...close, blocks: [truncated] },
  ], async ns => {
    await ns.initialize();
    const current = await ns.getEntryWithSymlinkResolution('/dir/file', user);
    const snapshot = await ns.getEntryWithSymlinkResolution('/dir/.snapshot/original/file', user);
    expect(current.entry.length).toBe(5n);
    expect(current.entry.underConstruction).toBe(false);
    expect(snapshot.entry.length).toBe(10n);
  });

  await recover([directory, file, close,
    { kind: 'truncate', path: '/dir/file', clientName: 'writer', clientMachine: 'localhost',
      newLength: 0n, timestamp: 103n },
  ], async ns => {
    await ns.initialize();
    expect((await ns.getEntryWithSymlinkResolution('/dir/file', user)).entry.length).toBe(0n);
  });
});

it('replays linked files, concatenation, block allocation and policy edits', async () => {
  const sourceBlock = { blockId: 0x40000002n, generationStamp: 1002n, numBytes: 7n };
  const source = { ...file, inodeId: 16388n, path: '/dir/source', blocks: [sourceBlock] };
  const sourceClose = { ...close, path: '/dir/source', blocks: [sourceBlock] };
  const policy = { name: 'RS-3-2-2k', id: 64, state: 1, cellSize: 2048,
    schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2 } };
  await recover([directory, file, close, source, sourceClose,
    { kind: 'concat', target: '/dir/file', sources: ['/dir/source'], timestamp: 102n },
    { kind: 'symlink', inodeId: 16389n, path: '/dir/link', target: '/dir/file', modificationTime: 103n,
      accessTime: 103n, permission: 0o777, owner: 'root', group: 'supergroup' },
    { kind: 'setQuotaByStorageType', path: '/dir', storageType: HdfsStorageType.DISK, quota: 5000n },
    { kind: 'setQuotaByStorageType', path: '/dir', storageType: HdfsStorageType.DISK, quota: -1n },
    { kind: 'addErasureCodingPolicy', policy },
    { kind: 'enableErasureCodingPolicy', name: policy.name },
    { kind: 'disableErasureCodingPolicy', name: policy.name },
    { kind: 'removeErasureCodingPolicy', name: policy.name },
    { kind: 'allocateBlockId', blockId: 0x40000003n },
    { kind: 'setGenerationStampV2', generationStamp: 1003n },
  ], async ns => {
    await ns.initialize();
    expect((await ns.getEntryWithSymlinkResolution('/dir/link', user)).symlink.target).toBe('/dir/file');
    expect((await ns.getEntryWithSymlinkResolution('/dir/file', user)).entry.length).toBe(17n);
    expect((await ns.getEntryWithSymlinkResolution('/dir/source', user)).entry).toBeUndefined();
    expect(ns.getErasureCodingPolicies().find(p => p.name === policy.name).state).toBe(3);
  });
});

it('replays subtree deletion and releases snapshot roots for later use', async () => {
  await recover([directory, file, close,
    { ...directory, inodeId: 16388n, path: '/dir/nested' },
    { kind: 'allowSnapshot', snapshotRoot: '/dir/nested' },
    { kind: 'delete', path: '/dir/nested', timestamp: 101n },
    { kind: 'allowSnapshot', snapshotRoot: '/dir' },
    { kind: 'createSnapshot', snapshotRoot: '/dir', snapshotName: 'before', modificationTime: 102n },
    { kind: 'renameSnapshot', snapshotRoot: '/dir', oldName: 'before', newName: 'after', modificationTime: 103n },
    { kind: 'deleteSnapshot', snapshotRoot: '/dir', snapshotName: 'after', modificationTime: 104n },
    { kind: 'disallowSnapshot', snapshotRoot: '/dir' },
    { kind: 'delete', path: '/dir/file', timestamp: 105n },
  ], async ns => {
    await ns.initialize();
    expect(await ns.getSnapshottableDirectories(user)).toEqual([]);
    expect((await ns.listChildren('/dir', Buffer.alloc(0), 10, user)).entries).toEqual([]);
    await ns.allowSnapshot('/dir', user);
    await ns.createSnapshot('/dir', 'new', user);
    expect((await ns.getSnapshotListing('/dir', user)).map(snapshot => snapshot.name)).toEqual(['new']);
  });
});
