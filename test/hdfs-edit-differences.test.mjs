import { expect, it } from 'vitest';
import { parseAclSpec, XAttrNamespace } from '../src/common/fs/index.js';
import { deriveHdfsNamespaceEdits } from '../src/hdfs/server/editlog.js';

function directory(path, fileId, time = '100') {
  return { path, fileId, directory: true, permission: 0o755, owner: 'user03', group: 'staff',
    modificationTime: time, accessTime: time, replication: 0, blockSize: '0', length: '0',
    underConstruction: false, blocks: [] };
}
function file(path, fileId, extra = {}) {
  return { ...directory(path, fileId), directory: false, permission: 0o644, replication: 1, blockSize: '1024', ...extra };
}
const block = { blockId: '1073741825', generationStamp: '1001', fileOffset: '0', numBytes: '10', complete: true };
const root = directory('/', '1');
const dir = directory('/dir', '2');
const other = directory('/other', '3');
const original = file('/dir/file', '4', { length: '10', blocks: [block] });
const base = [root, dir, other, original];
const at = (entry, modificationTime = '200') => ({ ...entry, modificationTime });
const diff = (before, after) => deriveHdfsNamespaceEdits({ entries: before }, { entries: after });

it('derives directory, file, symlink, overwrite and subtree edits', () => {
  const child = directory('/dir/sub', '5', '200');
  const nested = directory('/dir/sub/nested', '6', '200');
  expect(diff(base, [root, at(dir), other, original, child, nested])).toMatchObject([
    { kind: 'mkdir', path: '/dir/sub' }, { kind: 'mkdir', path: '/dir/sub/nested' },
  ]);
  const fresh = file('/dir/new', '5', { modificationTime: '200', underConstruction: true, clientName: 'writer' });
  expect(diff(base, [root, at(dir), other, original, fresh])).toMatchObject([
    { kind: 'add', path: '/dir/new', overwrite: false, clientName: 'writer' },
  ]);
  const replacement = { ...fresh, path: original.path };
  expect(diff(base, [root, at(dir), other, replacement])).toMatchObject([
    { kind: 'add', path: original.path, overwrite: true },
  ]);
  const link = file('/dir/link', '5', { symlink: '/other', modificationTime: '200' });
  expect(diff(base, [root, at(dir), other, original, link])).toMatchObject([
    { kind: 'symlink', path: '/dir/link', target: '/other' },
  ]);
  const moved = [at(root), { ...dir, path: '/moved' }, other, { ...original, path: '/moved/file' }];
  expect(diff(base, moved)).toEqual([{ kind: 'rename', source: '/dir', destination: '/moved', timestamp: 200n }]);
  expect(diff(base, [root, at(dir), at(other), { ...original, path: '/other/file' }])).toEqual([
    { kind: 'rename', source: '/dir/file', destination: '/other/file', timestamp: 200n },
  ]);
  expect(diff(base, [at(root), other])).toEqual([{ kind: 'delete', path: '/dir', timestamp: 200n }]);
});

it('derives metadata edits including ACL and attribute changes', () => {
  const oldAttr = { namespace: XAttrNamespace.USER, name: 'old', value: Buffer.from('old') };
  const newAttr = { namespace: XAttrNamespace.USER, name: 'new', value: Buffer.from('new') };
  const oldFile = { ...original, xAttrs: [oldAttr] };
  const newFile = { ...oldFile, permission: 0o640, storagePolicyId: 5, owner: 'user06', group: 'ops',
    modificationTime: '200', accessTime: '150', aclEntries: parseAclSpec('user:user03:r--'), xAttrs: [newAttr] };
  expect(diff([root, dir, oldFile], [root, dir, newFile])).toMatchObject([
    { kind: 'setPermission', permission: 0o640 }, { kind: 'setStoragePolicy', policyId: 5 },
    { kind: 'setOwner', owner: 'user06', group: 'ops' }, { kind: 'setTimes', modificationTime: 200n, accessTime: 150n },
    { kind: 'setAcl' }, { kind: 'setXAttr', xAttrs: [newAttr] },
    { kind: 'removeXAttr', xAttrs: [{ namespace: XAttrNamespace.USER, name: 'old' }] },
  ]);
  expect(diff([root, dir, oldFile], [root, dir, { ...oldFile, xAttrs: [{ ...oldAttr, value: Buffer.from('changed') }] }]))
    .toMatchObject([{ kind: 'setXAttr' }]);
  expect(diff(base, base)).toEqual([]);
});

it('derives append, block allocation, abandonment and close transitions', () => {
  const writing = { ...original, underConstruction: true, clientName: 'writer', clientMachine: 'localhost',
    blocks: [{ ...block, complete: false }] };
  const withFile = entry => [root, dir, other, entry];
  expect(diff(withFile(original), withFile(writing))).toMatchObject([
    { kind: 'append', path: '/dir/file', clientName: 'writer', newBlock: false },
  ]);
  const empty = { ...writing, length: '0', blocks: [] };
  const pendingBlock = { ...block, numBytes: '0', complete: false };
  const allocated = { ...empty, blocks: [pendingBlock] };
  expect(diff(withFile(empty), withFile(allocated))).toMatchObject([
    { kind: 'allocateBlockId', blockId: 1073741825n }, { kind: 'setGenerationStampV2', generationStamp: 1001n },
    { kind: 'addBlock', path: '/dir/file' },
  ]);
  expect(diff(withFile(allocated), withFile(empty))).toMatchObject([{ kind: 'updateBlocks', blocks: [] }]);
  expect(diff(withFile(writing), withFile(original))).toMatchObject([{ kind: 'close', path: '/dir/file' }]);
  const closedEmpty = { ...original, length: '0', blocks: [] };
  expect(diff(withFile(allocated), withFile(closedEmpty))).toMatchObject([{ kind: 'close', blocks: [] }]);
});

it('falls back to a checkpoint for changes that cannot be represented by one edit', () => {
  const moved = { ...original, path: '/other/file', permission: 0o600 };
  expect(diff(base, [root, at(dir), at(other), moved])).toBeUndefined();
  expect(diff(base, [root, dir, other, { ...original, replication: 3 }])).toBeUndefined();
  expect(diff(base, [root, dir, other, file('/dir/new', '5'), file('/dir/another', '6')])).toBeUndefined();
  expect(diff(base, [root, dir, other, { ...original, underConstruction: true, clientName: 'writer', length: '11' }]))
    .toBeUndefined();
  expect(diff(base, [root, dir, other, { ...original, path: '/missing/file' }])).toBeUndefined();
});
