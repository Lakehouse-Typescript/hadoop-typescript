import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { crc32 } from 'node:zlib';
import { afterEach, beforeEach, expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { ProtobufReader } from '../src/common/io/index.js';
import { XAttrNamespace } from '../src/common/fs/index.js';
import { compareHdfsNames } from '../src/hdfs/protocol/name-order.js';
import { currentStateSnapshotId, parseHdfsFsImage, serializeHdfsFsImage } from '../src/hdfs/server/fsimage.js';
import { encodeHdfsEditLogOperation, createHdfsEditLogHeader, readHdfsEditLog } from '../src/hdfs/server/editlog.js';
import { decodeHdfsErasureCodingPolicyXAttrValue, encodeHdfsErasureCodingPolicyXAttrValue } from '../src/hdfs/protocol/erasure-coding-policy.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

// Written by the NameNode of Hadoop 3.3.6 with test/interop/NameNodeFixture.java. namespace.txt is Java's own listing.
const fixture = (name) => readFile(new URL(`./fixtures/hadoop-namenode/${name}`, import.meta.url));
const compareNames = (left, right) => compareHdfsNames(Buffer.from(left), Buffer.from(right));
const parentOf = (path) => path.slice(0, path.lastIndexOf('/')) || '/';
const bits = (value) => (value & 4 ? 'r' : '-') + (value & 2 ? 'w' : '-') + (value & 1 ? 'x' : '-');

/** The only change in layout 67 is a new storage type, so files of version 66 can be read after changing the version. */
function useCurrentLayout(bytes, image) {
  if (image) bytes[bytes.lastIndexOf(Buffer.from('10beffffff0f', 'hex')) + 1] = 0xbd;
  else bytes.writeInt32BE(-67, 0);
  return bytes;
}

function describeEntry(entry, byPath, current) {
  const type = entry.directory ? 'd' : 'f';
  let text = `${type} ${entry.fileId} ${entry.owner}:${entry.group}:${(entry.permission & 0o1777).toString(8)} m=${entry.modificationTime}`;
  if (entry.aclEntries !== undefined) {
    const stored = entry.aclEntries.filter((acl) => acl.scope.toLowerCase() === 'default'
      || !(['mask', 'other'].includes(acl.type.toLowerCase()) || (acl.type.toLowerCase() === 'user' && acl.name === undefined)));
    text += ` acl=${stored.map((acl) => `${acl.scope.toLowerCase() === 'default' ? 'default:' : ''}${acl.type.toLowerCase()}:${acl.name ?? ''}:${bits(acl.permission)},`).join('')}`;
  }
  if (entry.xAttrs?.length > 0) {
    text += ` x=[${entry.xAttrs.map((attr) => `${attr.namespace}.${attr.name}=${Buffer.from(attr.value ?? []).toString('hex')}`).sort().join(', ')}]`;
  }
  if (!entry.directory) {
    const replication = entry.erasureCodingPolicyId ? `ec${entry.erasureCodingPolicyId}` : entry.replication;
    text += ` r=${replication} size=${entry.length} a=${entry.accessTime} pb=${entry.blockSize}`;
    if (current) {
      for (const block of entry.blocks) text += ` ${BigInt.asIntN(64, block.blockId)}/${block.generationStamp}/${block.numBytes}`;
    }
  } else if (current) {
    const namespaceQuota = entry.path === '/' ? 0x7fff_ffff_ffff_ffffn : entry.namespaceQuota ?? -1n;
    text += ` q=${namespaceQuota}/${entry.spaceQuota ?? -1n}/${entry.storageTypeQuotas?.find((quota) => quota.type === 1)?.quota ?? -1n}`;
  }
  if (current) {
    let holder = entry;
    while (!holder.storagePolicyId && holder.path !== '/') holder = byPath.get(parentOf(holder.path));
    text += ` sp=${holder.storagePolicyId ?? 0}`;
  }
  return text;
}

function listTree(entries, rootPath, shownRoot, current) {
  const byPath = new Map(entries.map((entry) => [entry.path, entry]));
  const visit = (entry, shown) => [
    `${shown || '/'} ${describeEntry(entry, byPath, current)}`,
    ...entries.filter((child) => child.path !== rootPath && parentOf(child.path) === entry.path)
      .sort((left, right) => compareNames(left.path, right.path))
      .flatMap((child) => visit(child, `${shown}/${child.path.slice(child.path.lastIndexOf('/') + 1)}`)),
  ];
  return visit(byPath.get(rootPath), shownRoot);
}

function listImage(bytes) {
  const image = parseHdfsFsImage(bytes);
  const paths = new Map(image.entries.map((entry) => [entry.fileId, entry.path]));
  return [
    ...listTree(image.entries, '/', '', true),
    ...image.snapshottableDirectories.map((id) => ({ id, path: paths.get(id) }))
      .sort((left, right) => compareNames(parentOf(left.path), parentOf(right.path)) || compareNames(left.path, right.path))
      .flatMap(({ id, path }) => {
        const snapshots = image.snapshots.filter((snapshot) => snapshot.rootFileId === id);
        return [
          `snapshottable ${path} ${snapshots.length}`,
          ...snapshots.flatMap((snapshot) => listTree(snapshot.entries, snapshot.rootPath, `${path}/.snapshot/${snapshot.name}`, false)),
        ];
      }),
  ];
}

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const options = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
let directory;
beforeEach(async () => { directory = await mkdtemp(join(tmpdir(), 'hdfs-java-namespace-')); });
afterEach(() => rm(directory, { recursive: true, force: true }));

async function openNamespace() {
  const namespace = new HdfsNamespace(directory, { configuration: new HdfsConfiguration() });
  await namespace.initialize();
  return namespace;
}

async function saveImage(namespace) {
  namespace.setInSafeMode(true);
  await namespace.saveNamespace(0n, 0n);
  const images = join(directory, 'fsimage-checkpoints');
  return readFile(join(images, `fsimage_${(await readFile(join(images, 'CURRENT'), 'utf8')).trim().padStart(19, '0')}`));
}

it('reads an image that Hadoop wrote in sub-sections', async () => {
  const expected = (await fixture('namespace.txt')).toString('utf8').trimEnd().split('\n');
  expect(expected.length).toBeGreaterThan(50);
  expect(listImage(useCurrentLayout(await fixture('fsimage'), true))).toEqual(expected);
});

it('replays an edit log that Hadoop wrote, and writes the same namespace to an image', async () => {
  await writeFile(join(directory, 'edits_inprogress_0000000000000000001'), useCurrentLayout(await fixture('edits'), false));
  const namespace = await openNamespace();
  expect((await namespace.getSnapshottableDirectories(user)).map((status) => status.entry.path)).toEqual(['/snap', '/more/snap']);
  const listing = listImage(await saveImage(namespace));
  const expected = (await fixture('namespace.txt')).toString('utf8').trimEnd().split('\n');
  // The root directory is new in this test, so its time is later than that of any change in the log.
  expect(listing.slice(1)).toEqual(expected.slice(1));
});

it('lists names in the order of signed bytes, as Hadoop does', async () => {
  const namespace = await openNamespace();
  for (const name of ['zebra', 'ünï', 'Zoo', '日本', 'a', 'a-b', 'aü', '😀']) await namespace.mkdirs(`/${name}`, options, user);
  const list = async (startAfter, limit) => (await namespace.listChildren('/', Buffer.from(startAfter), limit, user))
    .entries.map((entry) => entry.path.slice(1));
  const sorted = ['ünï', '日本', '😀', 'Zoo', 'a', 'aü', 'a-b', 'zebra'];
  expect(await list('', 10)).toEqual(sorted);
  expect(await list('', 3)).toEqual(sorted.slice(0, 3));
  expect(await list('😀', 3)).toEqual(sorted.slice(3, 6));
  expect(await list('aü', 10)).toEqual(sorted.slice(6));
});

it('always gives the root directory a namespace quota', async () => {
  const namespace = await openNamespace();
  expect((await namespace.getContentSummary('/', user)).getQuota()).toBe(0x7fff_ffff_ffff_ffffn);
  await expect(namespace.setQuota('/', -1n, 0x7fff_ffff_ffff_ffffn, user)).rejects.toThrow('Cannot clear namespace quota on root.');
  await namespace.setQuota('/', 1000n, 0x7fff_ffff_ffff_ffffn, user);
  expect((await namespace.getContentSummary('/', user)).getQuota()).toBe(1000n);
});

it('updates the time of a directory when one of its snapshots is deleted', async () => {
  const namespace = await openNamespace();
  await namespace.mkdirs('/data', options, user);
  await namespace.allowSnapshot('/data', user);
  await namespace.createSnapshot('/data', 'one', user);
  await namespace.setTimes('/data', 1000n, -1n, user);
  await namespace.deleteSnapshot('/data', 'one', user);
  const { modificationTime } = await namespace.getStatus('/data', user, true);
  expect(modificationTime).toBeGreaterThan(1000n);
  expect((await (await openNamespace()).getStatus('/data', user, true)).modificationTime).toBe(modificationTime);
});

it('uses the edit log codes of Hadoop for attributes, and reads the codes of earlier versions', () => {
  const xAttrs = [{ namespace: XAttrNamespace.USER, name: 'x', value: Buffer.from('1') }];
  const set = encodeHdfsEditLogOperation(5n, { kind: 'setXAttr', path: '/f', xAttrs });
  const remove = encodeHdfsEditLogOperation(6n, { kind: 'removeXAttr', path: '/f', xAttrs });
  expect([set[0], remove[0]]).toEqual([43, 44]);

  const withOpcode = (record, opcode) => {
    const changed = Buffer.from(record);
    changed[0] = opcode;
    changed.writeInt32BE(crc32(changed.subarray(0, -4)) | 0, changed.length - 4);
    return changed;
  };
  const read = (...records) => readHdfsEditLog(Buffer.concat([createHdfsEditLogHeader(), ...records])).records;
  expect(read(withOpcode(set, 43))[0]).toEqual(read(set)[0]);
  expect(read(withOpcode(set, 41), withOpcode(remove, 42)).map((record) => record.operation.kind)).toEqual(['setXAttr', 'removeXAttr']);

  // Hadoop starts a rolling upgrade with code 41, and stores only the time.
  const rollingUpgrade = Buffer.alloc(1 + 4 + 8 + 8 + 4);
  rollingUpgrade[0] = 41;
  rollingUpgrade.writeInt32BE(4 + 8 + 8, 1);
  rollingUpgrade.writeBigInt64BE(7n, 5);
  rollingUpgrade.writeInt32BE(crc32(rollingUpgrade.subarray(0, -4)) | 0, rollingUpgrade.length - 4);
  const [record] = read(rollingUpgrade);
  expect(record.opcode).toBe(41);
  expect(record.operation).toBeUndefined();
});

it('stores the name of an erasure coding policy as Hadoop does, and reads that of earlier versions', () => {
  expect(encodeHdfsErasureCodingPolicyXAttrValue('RS-3-2-1024k').toString('latin1')).toBe('\0\0\0\x0cRS-3-2-1024k');
  expect(decodeHdfsErasureCodingPolicyXAttrValue(Buffer.from('\0\0\0\x0cRS-3-2-1024k', 'latin1'))).toBe('RS-3-2-1024k');
  expect(decodeHdfsErasureCodingPolicyXAttrValue(Buffer.from('\x0cRS-3-2-1024k', 'latin1'))).toBe('RS-3-2-1024k');
});

const metadata = { namespaceId: 1, transactionId: 2n, lastInodeId: 16400n, lastAllocatedBlockId: 10n,
  generationStampV1: 1n, generationStampV1Limit: 2n, generationStampV2: 3n };
const inode = (path, fileId, isDirectory, extra = {}) => ({
  path, fileId, directory: isDirectory, permission: 0o755, owner: 'root', group: 'supergroup', modificationTime: 10n, accessTime: 5n,
  replication: isDirectory ? 0 : 1, blockSize: isDirectory ? 0n : 1024n, length: 0n, underConstruction: false, blocks: [], ...extra,
});

/** Reads the delimited messages of an image section, as maps of field numbers to values. */
function readSection(image, name) {
  const summary = new ProtobufReader(image.subarray(image.length - 4 - image.readInt32BE(image.length - 4), image.length - 4)).readDelimitedMessage();
  for (let tag = summary.nextField(); tag !== null; tag = summary.nextField()) {
    if (tag.fieldNumber !== 4) { summary.skipField(tag); continue; }
    const section = readFields(summary.readMessage(tag));
    if (section.get(1)?.toString() !== name) continue;
    const start = Number(section.get(3));
    const messages = new ProtobufReader(image.subarray(start, start + Number(section.get(2))));
    const result = [];
    while (!messages.isAtEnd) result.push(readFields(messages.readDelimitedMessage()));
    return result;
  }
  return [];
}

function readFields(reader) {
  const fields = new Map();
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    fields.set(tag.fieldNumber, tag.wireType === 2 ? reader.readBytes(tag) : reader.readUInt64(tag));
  }
  return fields;
}

it('records the last snapshot from before a file was moved', () => {
  const root = [inode('/', 16385n, true)];
  const data = inode('/data', 16386n, true);
  const file = (path) => inode(path, 16387n, false);
  const snapshot = (id, name, entry) => ({ id, rootFileId: 16386n, rootPath: '/data', name, modificationTime: 10n, entries: [data, entry] });
  const history = (current, ...snapshots) => serializeHdfsFsImage([...root, data, inode('/other', 16388n, true), current], metadata, {
    snapshotCounter: snapshots.length, snapshottableDirectories: [16386n], snapshots,
  });
  const destinations = (image) => readSection(image, 'INODE_REFERENCE').filter((fields) => !fields.has(2)).map((fields) => fields.get(3));

  const moved = [snapshot(0, 'a', file('/data/old')), snapshot(1, 'b', file('/data/old')), snapshot(2, 'c', file('/data/new'))];
  expect(destinations(history(file('/data/new'), ...moved))).toEqual([1n]);
  expect(destinations(history(file('/other/new'), ...moved))).toEqual([BigInt(currentStateSnapshotId)]);
});

it('reads images of earlier versions, which stored system and security attributes the wrong way round', () => {
  const policy = encodeHdfsErasureCodingPolicyXAttrValue('RS-3-2-1024k');
  const entries = [inode('/', 16385n, true), inode('/ec', 16386n, true, { xAttrs: [
    { namespace: XAttrNamespace.SECURITY, name: 'hdfs.erasurecoding.policy', value: policy },
  ] }), inode('/secret', 16387n, false, { xAttrs: [
    { namespace: XAttrNamespace.SYSTEM, name: 'hdfs.unreadable.by.superuser' },
  ] })];
  const image = parseHdfsFsImage(serializeHdfsFsImage(entries, metadata, { snapshotCounter: 0, snapshottableDirectories: [], snapshots: [] }));
  expect(image.entries.flatMap((entry) => entry.xAttrs ?? []).map((attr) => `${attr.namespace}.${attr.name}`))
    .toEqual(['system.hdfs.erasurecoding.policy', 'security.hdfs.unreadable.by.superuser']);
});
