import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';
import { describe, expect, it } from 'vitest';
import { DefaultCodec, GzipCodec, ProtobufWriter } from '../src/common/io/index.js';
import { parseHdfsErasureCodingPoliciesXml } from '../src/hdfs/protocol/erasure-coding-policy-xml.js';
import { parseAclSpec, XAttrNamespace } from '../src/common/fs/index.js';
import {
  HDFS_SYSTEM_ERASURE_CODING_POLICIES, createHdfsErasureCodingPolicyDefinition,
  decodeHdfsErasureCodingPolicyProto, decodeHdfsErasureCodingPolicyXAttrValue,
  encodeHdfsErasureCodingPolicyProto, encodeHdfsErasureCodingPolicyXAttrValue,
  validateHdfsErasureCodingPolicy,
} from '../src/hdfs/protocol/erasure-coding-policy.js';
import {
  encodeHdfsErasureCodingStripe, reconstructHdfsErasureCodingShards, getHdfsStripedInternalBlockLength,
  getHdfsStripedInternalBlockId, getHdfsStripedLogicalOffset, mapHdfsStripedLogicalOffset,
  getHdfsErasureCodingReconstructionXmits,
} from '../src/hdfs/protocol/erasure-coding-codec.js';
import {
  HDFS_BLOCK_STORAGE_POLICIES, HdfsStorageType, chooseHdfsStorageTypes, chooseHdfsExcessStorageTypes,
  encodeBlockStoragePolicyProto, decodeBlockStoragePolicyProto,
} from '../src/hdfs/protocol/storage-policy.js';
import {
  serializeHdfsFsImage, parseHdfsFsImage, formatHdfsFsImageFileName, formatHdfsFsImageMd5,
} from '../src/hdfs/server/fsimage.js';
import {
  createHdfsEditLogHeader, encodeHdfsEditLogOperation, encodeHdfsEditLogSegmentStart, readHdfsEditLog,
} from '../src/hdfs/server/editlog.js';
import {
  encodeHdfsCacheDirectiveInfo, decodeHdfsCacheDirectiveInfo, encodeHdfsCachePoolInfo, decodeHdfsCachePoolInfo,
  encodeHdfsCacheDirectivePage, decodeHdfsCacheDirectivePage, encodeHdfsCachePoolPage, decodeHdfsCachePoolPage,
} from '../src/hdfs/protocol/cache-directives.js';
import {
  encodeSnapshotDiffCursor, decodeSnapshotDiffCursor, encodeSnapshotDiffReport, decodeSnapshotDiffReportResponse,
  encodeSnapshotDiffListing, decodeSnapshotDiffListingResponse,
} from '../src/hdfs/protocol/snapshot-diff.js';

describe('HDFS erasure coding and storage formats', () => {
  it('reads Hadoop erasure coding policy configuration XML', () => {
    const xml = `<configuration>
      <layoutversion>1</layoutversion>
      <schemas><schema id="rack"><codec>rs</codec><k>3</k><m>2</m><options/><step>fast</step></schema></schemas>
      <policies><policy><schema>rack</schema><cellsize>4096</cellsize></policy>
        <policy><schema>rack</schema><cellsize>4096</cellsize></policy></policies>
    </configuration>`;
    expect(parseHdfsErasureCodingPoliciesXml(xml)).toEqual([{
      schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2, options: { step: 'fast' } }, cellSize: 4096,
    }]);
    expect(() => parseHdfsErasureCodingPoliciesXml(xml.replace('<layoutversion>1', '<layoutversion>2'))).toThrow();
    expect(() => parseHdfsErasureCodingPoliciesXml(xml.replaceAll('<schema>rack', '<schema>missing'))).toThrow();
    expect(() => parseHdfsErasureCodingPoliciesXml(xml.replace('<k>3</k>', '<k>zero</k>'))).toThrow();
    expect(() => parseHdfsErasureCodingPoliciesXml('<configuration>')).toThrow();
  });

  it.each(HDFS_SYSTEM_ERASURE_CODING_POLICIES)('reconstructs missing shards using $name', policy => {
    expect(decodeHdfsErasureCodingPolicyProto(encodeHdfsErasureCodingPolicyProto(policy))).toEqual(policy);
    const data = Array.from({ length: policy.schema.dataUnits }, (_, index) =>
      Buffer.from(Array.from({ length: 83 }, (_, offset) => (index * 71 + offset * 17) & 255)));
    const encoded = encodeHdfsErasureCodingStripe(policy, data);
    const shards = [...encoded.dataShards, ...encoded.parityShards];
    for (let missing = 0; missing < shards.length; missing++) {
      const input = shards.slice();
      input[missing] = undefined;
      expect(reconstructHdfsErasureCodingShards(policy, input)).toEqual(shards);
    }
    const input = shards.slice();
    for (let n = 0; n < policy.schema.parityUnits; n++) input[n] = undefined;
    expect(reconstructHdfsErasureCodingShards(policy, input)).toEqual(shards);
    expect(() => reconstructHdfsErasureCodingShards(policy, shards.map(() => undefined))).toThrow();
    expect(() => encodeHdfsErasureCodingStripe(policy, [])).toThrow();
    expect(getHdfsErasureCodingReconstructionXmits(BigInt(policy.cellSize * 2), policy, 1, 0.5)).toBe(1);
    for (const offset of [0n, 17n, BigInt(policy.cellSize), BigInt(policy.cellSize * policy.schema.dataUnits + 4)]) {
      const mapped = mapHdfsStripedLogicalOffset(policy, offset);
      expect(getHdfsStripedLogicalOffset(policy, mapped.dataShardIndex, mapped.internalBlockOffset)).toBe(offset);
    }
    expect(getHdfsStripedInternalBlockLength(0n, policy, 0)).toBe(0n);
    expect(getHdfsStripedInternalBlockLength(BigInt(policy.cellSize + 3), policy, 1)).toBe(3n);
    expect(getHdfsStripedInternalBlockId(0x8000000000000010n, 1, policy)).toBe(0x8000000000000011n);
  });

  it('round trips custom policies and validates their inputs', () => {
    const custom = createHdfsErasureCodingPolicyDefinition({
      schema: { codecName: 'rs', dataUnits: 4, parityUnits: 2, options: { level: 'fast' } }, cellSize: 4096,
    });
    expect(decodeHdfsErasureCodingPolicyProto(encodeHdfsErasureCodingPolicyProto(custom))).toEqual(custom);
    expect(decodeHdfsErasureCodingPolicyXAttrValue(encodeHdfsErasureCodingPolicyXAttrValue(custom.name))).toBe(custom.name);
    for (const change of [{ id: 0 }, { cellSize: 33 }, { name: '' }, { state: 0 },
      { schema: { codecName: 'rs', dataUnits: 16, parityUnits: 2 } }]) {
      expect(() => validateHdfsErasureCodingPolicy({ ...custom, ...change })).toThrow();
    }
    expect(() => getHdfsStripedInternalBlockId(7n, 0, custom)).toThrow();
    expect(() => mapHdfsStripedLogicalOffset(custom, -1n)).toThrow();
  });

  it.each(HDFS_BLOCK_STORAGE_POLICIES)('round trips and selects $name storage', policy => {
    expect(decodeBlockStoragePolicyProto(addProtobufForwardFields(encodeBlockStoragePolicyProto(policy)))).toEqual(policy);
    const selected = chooseHdfsStorageTypes(policy, 3, [], new Set(), true);
    expect(selected.length).toBeGreaterThan(0);
    expect(chooseHdfsExcessStorageTypes(policy, 3, selected)).toEqual([]);
    expect(chooseHdfsStorageTypes(policy, 0, [], new Set(), false)).toEqual([]);
    expect(() => chooseHdfsStorageTypes(policy, -1, [], new Set(), true)).toThrow();
  });
});

describe('HDFS cache and snapshot messages', () => {
  it('preserves cache options and listing statistics', () => {
    const info = { id: 4n, path: '/data', pool: 'fast', replication: 2, expiration: { millis: 5000n, relative: true } };
    const pool = { poolName: 'fast', ownerName: 'user03', groupName: 'staff', mode: 0o750, limit: 100n,
      maxRelativeExpiryMs: 8000n, defaultReplication: 2 };
    expect(decodeHdfsCacheDirectiveInfo(addProtobufForwardFields(encodeHdfsCacheDirectiveInfo(info)))).toEqual(info);
    expect(decodeHdfsCachePoolInfo(encodeHdfsCachePoolInfo(pool))).toEqual(pool);
    const directives = { entries: [{ info, stats: { bytesNeeded: 10n, bytesCached: 5n, filesNeeded: 1n, filesCached: 0n, hasExpired: false } }], hasMore: true };
    const pools = { entries: [{ info: pool, stats: { bytesNeeded: 10n, bytesCached: 5n, bytesOverlimit: 0n, filesNeeded: 1n, filesCached: 0n } }], hasMore: false };
    expect(decodeHdfsCacheDirectivePage(encodeHdfsCacheDirectivePage(directives))).toEqual(directives);
    expect(decodeHdfsCachePoolPage(encodeHdfsCachePoolPage(pools))).toEqual(pools);
    expect(() => decodeHdfsCachePoolPage(Buffer.alloc(0))).toThrow();
    expect(() => decodeHdfsCacheDirectiveInfo(new ProtobufWriter().writeMessage(5, Buffer.alloc(0)).toBuffer())).toThrow();
  });

  it('round trips snapshot cursors, reports and paginated listings', () => {
    const cursor = { startPath: Buffer.from('child'), index: 3 };
    expect(decodeSnapshotDiffCursor(addProtobufForwardFields(encodeSnapshotDiffCursor(cursor)))).toEqual(cursor);
    const report = { snapshotRoot: '/data', fromSnapshot: 'a', toSnapshot: 'b', entries: [
      { type: 'CREATE', sourcePath: Buffer.from('new') },
      { type: 'MODIFY', sourcePath: Buffer.from('file') },
      { type: 'DELETE', sourcePath: Buffer.from('old') },
      { type: 'RENAME', sourcePath: Buffer.from('before'), targetPath: Buffer.from('after') },
    ] };
    const response = data => new ProtobufWriter().writeBytes(1, data).toBuffer();
    expect(decodeSnapshotDiffReportResponse(response(encodeSnapshotDiffReport(report)))).toEqual(report);
    const listing = { modified: [{ sourcePath: Buffer.from('dir'), dirId: 1n, fileId: 2n, isReference: false }],
      created: [], deleted: [], isFromEarlier: true, cursor };
    expect(decodeSnapshotDiffListingResponse(response(encodeSnapshotDiffListing(listing)))).toEqual(listing);
  });
});

const entry = (path, fileId, extra = {}) => ({
  path, fileId, directory: false, permission: 0o644, owner: 'user03', group: 'staff',
  modificationTime: 1234n, accessTime: 1000n, replication: 1, blockSize: 1048576n,
  length: 0n, underConstruction: false, blocks: [], ...extra,
});
const metadata = { namespaceId: 23, transactionId: 9n, lastInodeId: 16390n, lastAllocatedBlockId: 100n,
  generationStampV1: 1n, generationStampV1Limit: 100n, generationStampV2: 101n };

describe('NameNode persistence formats', () => {
  it.each([undefined, new DefaultCodec(), new GzipCodec()])('round trips a populated FSImage with %s', codec => {
    const entries = [
      entry('/', 16385n, { directory: true, permission: 0o755, replication: 0, blockSize: 0n, namespaceQuota: 100n, spaceQuota: 10000n }),
      entry('/dir', 16386n, { directory: true, permission: 0o750, replication: 0, blockSize: 0n,
        aclEntries: parseAclSpec('user::rwx,user:user06:r--,group::r-x,mask::r-x,other::---'),
        xAttrs: [{ namespace: XAttrNamespace.USER, name: 'label', value: Buffer.from('hello') }], snapshotEnabled: true }),
      entry('/dir/file', 16387n, { length: 5n, blocks: [{ blockId: 100n, generationStamp: 101n, fileOffset: 0n, numBytes: 5n, complete: true }] }),
      entry('/dir/link', 16388n, { symlink: '/dir/file', permission: 0o777, replication: 0, blockSize: 0n }),
      entry('/dir/open', 16389n, { underConstruction: true, clientName: 'client' }),
    ];
    const image = serializeHdfsFsImage(entries, metadata, { snapshotCounter: 1, snapshottableDirectories: [16386n],
      snapshots: [{ id: 0, rootFileId: 16386n, rootPath: '/dir', name: 'first', modificationTime: 1200n, entries: entries.slice(1, 3) }] },
    codec ? { compressionCodec: codec } : {});
    const decoded = parseHdfsFsImage(image);
    expect(decoded.metadata.transactionId).toBe(9n);
    expect(decoded.entries.map(e => e.path).sort()).toEqual(entries.map(e => e.path).sort());
    expect(decoded.entries.find(e => e.path === '/dir/file').blocks[0].numBytes).toBe(5n);
    expect(decoded.entries.find(e => e.path === '/dir/link').symlink).toBe('/dir/file');
    expect(decoded.entries.find(e => e.path === '/dir').xAttrs[0].value.toString()).toBe('hello');
    expect(decoded.snapshots[0].name).toBe('first');
    expect(() => parseHdfsFsImage(image.subarray(0, 7))).toThrow();
    expect(() => serializeHdfsFsImage(entries.slice(1), metadata)).toThrow();
    expect(formatHdfsFsImageFileName(9n)).toMatch(/0000000000000000009$/);
    expect(formatHdfsFsImageMd5(image, 'fsimage')).toMatch(/^[a-f0-9]{32}/);
  });

  it('reads edit records and detects incomplete or corrupted logs', () => {
    const operations = [
      { kind: 'mkdir', inodeId: 20n, path: '/dir', timestamp: 1n, permission: 0o755, owner: 'user03', group: 'staff' },
      { kind: 'symlink', inodeId: 21n, path: '/dir/link', target: '/target', modificationTime: 2n, accessTime: 2n, permission: 0o777, owner: 'user03', group: 'staff' },
      { kind: 'setPermission', path: '/dir', permission: 0o700 },
      { kind: 'setOwner', path: '/dir', owner: 'user06', group: 'staff' },
      { kind: 'setReplication', path: '/file', replication: 2 },
      { kind: 'setTimes', path: '/file', modificationTime: 3n, accessTime: 4n },
      { kind: 'setQuota', path: '/dir', namespaceQuota: 10n, spaceQuota: 100n },
      { kind: 'setStoragePolicy', path: '/dir', policyId: 7 },
      { kind: 'setAcl', path: '/dir', entries: parseAclSpec('user::rwx,group::r-x,other::---') },
      { kind: 'setXAttr', path: '/dir', xAttrs: [{ namespace: XAttrNamespace.USER, name: 'label', value: Buffer.from('v') }] },
      { kind: 'removeXAttr', path: '/dir', xAttrs: [{ namespace: XAttrNamespace.USER, name: 'label' }] },
      { kind: 'allowSnapshot', snapshotRoot: '/dir' },
      { kind: 'createSnapshot', snapshotRoot: '/dir', snapshotName: 'first', modificationTime: 5n },
      { kind: 'renameSnapshot', snapshotRoot: '/dir', oldName: 'first', newName: 'second', modificationTime: 6n },
      { kind: 'deleteSnapshot', snapshotRoot: '/dir', snapshotName: 'second', modificationTime: 7n },
      { kind: 'disallowSnapshot', snapshotRoot: '/dir' },
      { kind: 'rename2', source: '/a', destination: '/b', timestamp: 8n, overwrite: true, moveToTrash: false },
      { kind: 'concat', target: '/a', sources: ['/b', '/c'], timestamp: 9n },
      { kind: 'delete', path: '/a', timestamp: 10n },
      { kind: 'allocateBlockId', blockId: 100n },
      { kind: 'setGenerationStampV2', generationStamp: 101n },
      { kind: 'addCachePool', info: { poolName: 'fast', ownerName: 'user03', groupName: 'staff', mode: 0o755, limit: 100n, maxRelativeExpiryMs: 500n, defaultReplication: 1 } },
    ];
    const bytes = Buffer.concat([createHdfsEditLogHeader(), encodeHdfsEditLogSegmentStart(1n),
      ...operations.map((op, i) => encodeHdfsEditLogOperation(BigInt(i + 2), op))]);
    const result = readHdfsEditLog(bytes);
    expect(result.incompleteTail).toBe(false);
    expect(result.records.slice(1).map(record => record.operation.kind)).toEqual(operations.map(op => op.kind));
    expect(result.records.at(-1).transactionId).toBe(BigInt(operations.length + 1));
    expect(readHdfsEditLog(bytes.subarray(0, -1)).incompleteTail).toBe(true);
    const corrupted = Buffer.from(bytes);
    corrupted[corrupted.length - 1] ^= 1;
    expect(() => readHdfsEditLog(corrupted)).toThrow(/checksum/);
  });

  it('preserves high-bit striped block IDs in edit log records', () => {
    const block = { blockId: 0x8000000000000010n, generationStamp: 20n, numBytes: 4096n };
    const operations = [
      { kind: 'allocateBlockId', blockId: block.blockId },
      { kind: 'addBlock', path: '/file', penultimateBlock: undefined, lastBlock: block },
      { kind: 'updateBlocks', path: '/file', blocks: [block] },
      { kind: 'close', path: '/file', replication: 1, modificationTime: 1n, accessTime: 1n,
        blockSize: 4096n, blocks: [block], owner: 'user03', group: 'staff', permission: 0o644 },
    ];
    const bytes = Buffer.concat([createHdfsEditLogHeader(),
      ...operations.map((op, i) => encodeHdfsEditLogOperation(BigInt(i + 1), op))]);
    const decoded = readHdfsEditLog(bytes).records.map(record => record.operation);
    expect(decoded[0].blockId).toBe(block.blockId);
    expect(decoded[1].lastBlock).toEqual(block);
    expect(decoded[2].blocks).toEqual([block]);
    expect(decoded[3].blocks).toEqual([block]);
    expect(() => encodeHdfsEditLogOperation(1n, { kind: 'allocateBlockId', blockId: 1n << 64n })).toThrow();
  });
});
