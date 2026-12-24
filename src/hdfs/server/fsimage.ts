import { createHash } from 'node:crypto';
import { TextDecoder } from 'node:util';
import { IOException } from '../../common/io/index.js';
import { CompressionCodecFactory } from '../../common/io/compression-codec-factory.js';
import type { CompressionCodec } from '../../common/io/compression-codec.js';
import {
  AclEntryScope,
  AclEntryType,
  createMinimalAcl,
  isMinimalAcl,
  validateAclEntries,
  type AclEntry,
} from '../../common/fs/acl.js';
import { XAttrNamespace, validateXAttr, type XAttr } from '../../common/fs/xattr.js';
import { ProtobufReader, ProtobufWriter, type ProtobufFieldTag, ProtobufWireType } from '../../common/io/protobuf.js';
import type { HdfsNamespaceEntry } from './namespace.js';
import { HdfsStorageType } from '../protocol/block-locations.js';
import { compareHdfsNames } from '../protocol/name-order.js';
import { protoToXAttrNamespace, xAttrNamespaceToProto } from '../protocol/xattr.js';
import { HDFS_STORAGE_POLICY_XATTR_NAME, getHdfsBlockStoragePolicy } from '../protocol/storage-policy.js';
import {
  decodeHdfsErasureCodingPolicyXAttrValue,
  decodeHdfsErasureCodingPolicyProto,
  encodeHdfsErasureCodingPolicyProto,
  HDFS_ERASURE_CODING_POLICY_XATTR_NAME,
  HDFS_SYSTEM_ERASURE_CODING_POLICIES,
  isHdfsReplicationPolicyName,
  type HdfsErasureCodingPolicy,
  validateHdfsErasureCodingPolicy,
} from '../protocol/erasure-coding-policy.js';

const fsImageMagic = Buffer.from('HDFSIMG1', 'ascii');
const fsImageLayoutVersion = (-67) >>> 0;
const stringTableMaskBits = 3;
const userStringTableMask = 1 << (32 - stringTableMaskBits);
const groupStringTableMask = 2 << (32 - stringTableMaskBits);
const xAttrStringTableMask = 3 << (32 - stringTableMaskBits);
const initialStripedBlockId = 0x8000_0000_0000_0000n;
const maximumStringSerial = 0x00ff_ffff;
const maximumUInt64 = 0xffff_ffff_ffff_ffffn;
const unlimitedQuota = maximumUInt64;
/** Snapshot.CURRENT_STATE_ID in Hadoop. */
export const currentStateSnapshotId = 0x7fff_fffe;

export interface HdfsFsImageMetadata {
  readonly namespaceId: number;
  readonly transactionId: bigint;
  readonly lastInodeId: bigint;
  readonly lastAllocatedBlockId: bigint;
  readonly lastAllocatedStripedBlockId?: bigint;
  readonly generationStampV1: bigint;
  readonly generationStampV1Limit: bigint;
  readonly generationStampV2: bigint;
}

interface FsImageSection {
  readonly name: string;
  readonly data: Buffer;
}

export interface HdfsFsImageSnapshot {
  readonly metadata: HdfsFsImageMetadata;
  readonly entries: readonly HdfsNamespaceEntry[];
  readonly managerSections: HdfsFsImageManagerSections;
  readonly erasureCodingPolicies: readonly HdfsErasureCodingPolicy[];
  readonly snapshotCounter: number;
  readonly snapshottableDirectories: readonly bigint[];
  readonly snapshots: readonly HdfsFsImageDirectorySnapshot[];
}

export interface HdfsFsImageManagerSections {
  readonly secretManager: Buffer;
  readonly cacheManager: Buffer;
}

export interface HdfsFsImageDirectorySnapshot {
  readonly id: number;
  readonly rootFileId: bigint;
  readonly rootPath: string;
  readonly name: string;
  readonly modificationTime: bigint;
  readonly entries: readonly HdfsNamespaceEntry[];
  readonly followingOpenFileIds?: readonly bigint[];
}

export interface HdfsFsImageSnapshotHistory {
  readonly snapshotCounter: number;
  readonly snapshottableDirectories: readonly bigint[];
  readonly snapshots: readonly HdfsFsImageDirectorySnapshot[];
}

export interface HdfsFsImageSerializationOptions {
  readonly compressionCodec?: CompressionCodec;
  readonly erasureCodingPolicies?: readonly HdfsErasureCodingPolicy[];
  readonly managerSections?: HdfsFsImageManagerSections;
  readonly secretManager?: Buffer;
  readonly cacheManager?: Buffer;
}

interface ParsedFsImageInode {
  readonly id: bigint;
  readonly type: number;
  readonly name: Buffer;
  readonly modificationTime: bigint;
  readonly accessTime: bigint;
  readonly permission: bigint;
  readonly aclFeatureEntries?: readonly number[];
  readonly xAttrEntries?: readonly { readonly name: number; readonly value?: Buffer }[];
  readonly symlink?: string;
  readonly storagePolicyId?: number;
  readonly erasureCodingPolicyId?: number;
  readonly blockType?: number;
  readonly replication: number;
  readonly blockSize: bigint;
  readonly blocks: readonly { readonly blockId: bigint; readonly generationStamp: bigint; readonly numBytes: bigint }[];
  readonly clientName?: string;
  readonly namespaceQuota?: bigint;
  readonly spaceQuota?: bigint;
  readonly storageTypeQuotas?: readonly { readonly type: number; readonly quota: bigint }[];
}

interface ParsedFsImageSnapshotRoot {
  readonly id: number;
  readonly root: ParsedFsImageInode;
}

interface ParsedFsImageSnapshotSection {
  readonly snapshotCounter: number;
  readonly snapshottableDirectories: readonly bigint[];
  readonly snapshots: readonly ParsedFsImageSnapshotRoot[];
}

interface ParsedFsImageFileDiff {
  readonly snapshotId: number;
  readonly fileSize: bigint;
  readonly name?: Buffer;
  readonly snapshotCopy?: Omit<ParsedFsImageInode, 'id' | 'type' | 'name'>;
  readonly blocks: readonly ParsedFsImageInode['blocks'][number][];
}

interface ParsedFsImageDirectoryDiff {
  readonly snapshotId: number;
  readonly childrenSize: number;
  readonly isSnapshotRoot: boolean;
  readonly name?: Buffer;
  readonly snapshotCopy?: Omit<ParsedFsImageInode, 'id' | 'type' | 'name' | 'replication' | 'blockSize' | 'blocks'>;
  readonly createdNames: readonly Buffer[];
  readonly deletedInodeIds: readonly bigint[];
  readonly deletedReferences: readonly { readonly inodeId: bigint; readonly name?: Buffer }[];
}

interface ParsedFsImageReference {
  readonly referredId: bigint;
  readonly name?: Buffer;
  readonly dstSnapshotId?: number;
  readonly lastSnapshotId?: number;
}

interface ParsedFsImageSnapshotDiffs {
  readonly files: ReadonlyMap<bigint, readonly ParsedFsImageFileDiff[]>;
  readonly directories: ReadonlyMap<bigint, readonly ParsedFsImageDirectoryDiff[]>;
}

interface ParsedFsImageSummary {
  readonly ondiskVersion: number;
  readonly layoutVersion: number;
  readonly codec?: string;
  readonly sections: readonly { readonly name: string; readonly length: bigint; readonly offset: bigint }[];
}

interface ParsedStringTable {
  readonly entries: ReadonlyMap<number, string>;
  readonly maskBits: number;
}

/** Serialize a Hadoop 3.5 protobuf FSImage. */
export function serializeHdfsFsImage(
  entries: readonly HdfsNamespaceEntry[],
  metadata: HdfsFsImageMetadata,
  history: HdfsFsImageSnapshotHistory = {
    snapshotCounter: 0,
    snapshottableDirectories: [],
    snapshots: [],
  },
  options: HdfsFsImageSerializationOptions = {},
): Buffer {
  validateMetadata(metadata);
  validateSnapshotHistory(history, entries);
  const erasureCodingPolicies = validateErasureCodingPolicies(
    options.erasureCodingPolicies ?? HDFS_SYSTEM_ERASURE_CODING_POLICIES,
  );
  const byPath = new Map(entries.map((entry) => [entry.path, entry]));
  const root = byPath.get('/');
  if (root === undefined || !root.directory) throw new RangeError('HDFS FSImage requires a root directory');
  if (entries.some((entry) => entry.directory && entry.symlink !== undefined)) {
    throw new RangeError('HDFS FSImage entries cannot be both directories and symbolic links');
  }
  const serializedHistory = prepareSnapshotHistory(entries, history);
  validateErasureCodingReferences(
    [...entries, ...history.snapshots.flatMap((snapshot) => snapshot.entries)],
    erasureCodingPolicies,
  );
  const imageEntries = serializedHistory.inodeEntries;
  const effectiveMetadata = {
    ...metadata,
    lastInodeId: imageEntries.reduce((largest, entry) => entry.fileId > largest ? entry.fileId : largest, metadata.lastInodeId),
  };
  const orderedEntries = [...imageEntries].sort((left, right) => compareBigInt(left.fileId, right.fileId));
  const permissionEntries = [...orderedEntries, ...serializedHistory.snapshots.flatMap((snapshot) => snapshot.entries)];
  const users = makeStringSerials([
    ...permissionEntries.map((entry) => entry.owner),
    ...permissionEntries.flatMap((entry) => (entry.aclEntries ?? [])
      .filter((aclEntry) => aclEntry.type === AclEntryType.USER && aclEntry.name !== undefined)
      .map((aclEntry) => aclEntry.name!)),
  ]);
  const groups = makeStringSerials([
    ...permissionEntries.map((entry) => entry.group),
    ...permissionEntries.flatMap((entry) => (entry.aclEntries ?? [])
      .filter((aclEntry) => aclEntry.type === AclEntryType.GROUP && aclEntry.name !== undefined)
      .map((aclEntry) => aclEntry.name!)),
  ]);
  const xAttrNames = makeStringSerials(permissionEntries.flatMap((entry) => (
    entry.xAttrs ?? []
  ).map((xAttr) => xAttr.name)));
  const childrenByParent = new Map<bigint, HdfsNamespaceEntry[]>();
  for (const entry of entries) {
    if (entry.path === '/') continue;
    const parent = byPath.get(parentOf(entry.path));
    if (parent === undefined || !parent.directory) {
      throw new RangeError(`HDFS FSImage entry has no parent directory: ${entry.path}`);
    }
    const children = childrenByParent.get(parent.fileId) ?? [];
    children.push(entry);
    childrenByParent.set(parent.fileId, children);
  }

  const nameSystem = new ProtobufWriter()
    .writeUInt32(1, effectiveMetadata.namespaceId)
    .writeUInt64(2, effectiveMetadata.generationStampV1)
    .writeUInt64(3, effectiveMetadata.generationStampV2)
    .writeUInt64(4, effectiveMetadata.generationStampV1Limit)
    .writeUInt64(5, effectiveMetadata.lastAllocatedBlockId)
    .writeUInt64(6, effectiveMetadata.transactionId)
    .writeUInt64(8, effectiveMetadata.lastAllocatedStripedBlockId ?? initialStripedBlockId);

  const inodeHeader = new ProtobufWriter()
    .writeUInt64(1, effectiveMetadata.lastInodeId)
    .writeUInt64(2, BigInt(orderedEntries.length));
  const inodeRecords = orderedEntries.map((entry) => serializeINode(entry, users, groups, xAttrNames).toDelimitedBuffer());
  const inodeDirectoryRecords = entries
    .filter((entry) => entry.directory)
    .flatMap((entry) => {
      const children = childrenByParent.get(entry.fileId) ?? [];
      if (children.length === 0) return [];
      children.sort((left, right) => compareHdfsNames(nameOf(left.path), nameOf(right.path)));
      const packedChildren = Buffer.concat(children
        .filter((child) => !serializedHistory.dstReferenceByFileId.has(child.fileId))
        .map((child) => encodeVarint(child.fileId)));
      const packedReferences = Buffer.concat(children
        .flatMap((child) => {
          const refId = serializedHistory.dstReferenceByFileId.get(child.fileId);
          return refId === undefined ? [] : [encodeVarint(BigInt(refId))];
        }));
      const directoryRecord = new ProtobufWriter().writeUInt64(1, entry.fileId);
      if (packedChildren.byteLength > 0) directoryRecord.writeBytes(2, packedChildren);
      if (packedReferences.byteLength > 0) directoryRecord.writeBytes(3, packedReferences);
      return [directoryRecord.toDelimitedBuffer()];
    });
  const underConstructionRecords = entries
    .filter((entry) => !entry.directory && entry.symlink === undefined && entry.underConstruction)
    .map((entry) => new ProtobufWriter()
      .writeUInt64(1, entry.fileId)
      .writeString(2, entry.path)
      .toDelimitedBuffer());

  const snapshotSection = serializeSnapshotSection(serializedHistory, users, groups, xAttrNames);
  const snapshotDiffSection = serializeSnapshotDiffSection(serializedHistory, users, groups, xAttrNames);
  const inodeReferenceSection = serializeSnapshotReferences(serializedHistory);
  const managerSections = options.managerSections ?? {
    secretManager: new ProtobufWriter().writeUInt32(1, 0).writeUInt32(2, 0)
      .writeUInt32(3, 0).writeUInt32(4, 0).toDelimitedBuffer(),
    cacheManager: new ProtobufWriter().writeUInt64(1, 1n).writeUInt32(2, 0).writeUInt32(3, 0).toDelimitedBuffer(),
  };
  const secretManager = options.secretManager ?? managerSections.secretManager;
  const cacheManager = options.cacheManager ?? managerSections.cacheManager;
  validateManagerSection(secretManager, 'SECRET_MANAGER');
  validateManagerSection(cacheManager, 'CACHE_MANAGER');
  const stringTableRecords = serializeStringTable(users, groups, xAttrNames);

  const sections: FsImageSection[] = [
    { name: 'NS_INFO', data: nameSystem.toDelimitedBuffer() },
    { name: 'ERASURE_CODING', data: serializeErasureCodingSection(erasureCodingPolicies) },
    { name: 'INODE', data: Buffer.concat([inodeHeader.toDelimitedBuffer(), ...inodeRecords]) },
    { name: 'INODE_DIR', data: Buffer.concat(inodeDirectoryRecords) },
    { name: 'FILES_UNDERCONSTRUCTION', data: Buffer.concat(underConstructionRecords) },
    { name: 'SNAPSHOT', data: snapshotSection },
    { name: 'SNAPSHOT_DIFF', data: snapshotDiffSection },
    { name: 'INODE_REFERENCE', data: inodeReferenceSection },
    { name: 'SECRET_MANAGER', data: secretManager },
    { name: 'CACHE_MANAGER', data: cacheManager },
    { name: 'STRING_TABLE', data: stringTableRecords },
  ];
  const compressionCodec = options.compressionCodec;
  const outputSections = compressionCodec === undefined
    ? sections
    : sections.map((section) => ({
      name: section.name,
      data: compressFsImageSection(compressionCodec, section.name, section.data),
    }));

  const summary = new ProtobufWriter()
    .writeUInt32(1, 1)
    .writeUInt32(2, fsImageLayoutVersion);
  if (compressionCodec !== undefined) summary.writeString(3, compressionCodec.className);
  let offset = BigInt(fsImageMagic.byteLength);
  for (const section of outputSections) {
    const sectionHeader = new ProtobufWriter()
      .writeString(1, section.name)
      .writeUInt64(2, BigInt(section.data.byteLength))
      .writeUInt64(3, offset);
    summary.writeMessage(4, sectionHeader);
    offset += BigInt(section.data.byteLength);
  }
  const delimitedSummary = summary.toDelimitedBuffer();
  if (delimitedSummary.byteLength > 0xffff_ffff) {
    throw new RangeError('HDFS FSImage summary exceeds the on-disk length limit');
  }
  const footer = Buffer.allocUnsafe(4);
  footer.writeUInt32BE(delimitedSummary.byteLength);
  return Buffer.concat([
    fsImageMagic,
    ...outputSections.map((section) => section.data),
    delimitedSummary,
    footer,
  ]);
}

export function formatHdfsFsImageFileName(transactionId: bigint): string {
  validateUInt64(transactionId, 'transaction ID');
  return `fsimage_${transactionId.toString().padStart(19, '0')}`;
}

export function formatHdfsFsImageMd5(image: Uint8Array, fileName: string): string {
  const digest = createMd5(image);
  return `${digest} *${fileName}\n`;
}

/** Read the Hadoop 3.5 protobuf FSImage subset emitted by this NameNode. */
export function parseHdfsFsImage(
  imageBytes: Uint8Array,
  compressionCodecFactory: CompressionCodecFactory = new CompressionCodecFactory(),
): HdfsFsImageSnapshot {
  const image = Buffer.from(imageBytes);
  if (image.byteLength < fsImageMagic.byteLength + 4
    || !image.subarray(0, fsImageMagic.byteLength).equals(fsImageMagic)) {
    throw new IOException('HDFS FSImage has an invalid magic header');
  }
  const summaryLength = image.readUInt32BE(image.byteLength - 4);
  const summaryOffset = image.byteLength - 4 - summaryLength;
  if (summaryLength === 0 || summaryOffset < fsImageMagic.byteLength) {
    throw new IOException('HDFS FSImage has an invalid summary footer');
  }
  const summaryReader = new ProtobufReader(image.subarray(summaryOffset, image.byteLength - 4));
  const parsedSummary = parseFileSummary(summaryReader.readDelimitedMessage());
  if (!summaryReader.isAtEnd) throw new IOException('HDFS FSImage summary has trailing bytes');
  if (parsedSummary.ondiskVersion !== 1 || parsedSummary.layoutVersion !== fsImageLayoutVersion) {
    throw new IOException(`Unsupported HDFS FSImage version ${parsedSummary.ondiskVersion}/${parsedSummary.layoutVersion}`);
  }
  const compressionCodec = parsedSummary.codec === undefined || parsedSummary.codec.length === 0
    ? undefined
    : compressionCodecFactory.getCodecByClassName(parsedSummary.codec);
  if (parsedSummary.codec !== undefined && parsedSummary.codec.length > 0 && compressionCodec === undefined) {
    throw new IOException(`Unsupported HDFS FSImage compression codec: ${parsedSummary.codec}`);
  }

  const sections = new Map<string, Buffer>();
  for (const section of [...parsedSummary.sections].sort((left, right) => compareBigInt(left.offset, right.offset))) {
    const offset = toSafeNumber(section.offset, 'section offset');
    const length = toSafeNumber(section.length, 'section length');
    const end = offset + length;
    if (offset < fsImageMagic.byteLength || end > summaryOffset || !Number.isSafeInteger(end)) {
      throw new IOException(`HDFS FSImage section is outside the image: ${section.name}`);
    }
    // For parallel loading, Java also lists parts of a section under this suffix. The section itself covers them all.
    if (section.name.endsWith('_SUB')) continue;
    if (sections.has(section.name)) throw new IOException(`HDFS FSImage has duplicate section ${section.name}`);
    const storedData = Buffer.from(image.subarray(offset, end));
    sections.set(section.name, compressionCodec === undefined
      ? storedData : decompressFsImageSection(compressionCodec, section.name, storedData));
  }
  const supportedSections = new Set([
    'NS_INFO', 'ERASURE_CODING', 'INODE', 'INODE_DIR', 'FILES_UNDERCONSTRUCTION', 'SNAPSHOT',
    'SNAPSHOT_DIFF', 'INODE_REFERENCE', 'SECRET_MANAGER', 'CACHE_MANAGER', 'STRING_TABLE',
  ]);
  for (const name of sections.keys()) {
    if (!supportedSections.has(name)) throw new IOException(`HDFS FSImage section ${name} is not supported`);
  }
  for (const name of ['NS_INFO', 'INODE', 'INODE_DIR', 'FILES_UNDERCONSTRUCTION', 'SNAPSHOT',
    'INODE_REFERENCE', 'SECRET_MANAGER', 'CACHE_MANAGER', 'STRING_TABLE', 'ERASURE_CODING']) {
    if (!sections.has(name)) throw new IOException(`HDFS FSImage is missing the ${name} section`);
  }

  const nameSystem = parseNameSystemSection(requireSection(sections, 'NS_INFO'));
  const stringTable = parseStringTable(requireSection(sections, 'STRING_TABLE'));
  const inodeSection = parseINodeSection(requireSection(sections, 'INODE'));
  const metadata = { ...nameSystem, lastInodeId: inodeSection.lastInodeId };
  const references = parseINodeReferenceSection(requireSection(sections, 'INODE_REFERENCE'));
  const directories = parseINodeDirectorySection(requireSection(sections, 'INODE_DIR'), references);
  const filesUnderConstruction = parseFilesUnderConstructionSection(
    requireSection(sections, 'FILES_UNDERCONSTRUCTION'),
  );
  const snapshotSection = parseSnapshotSection(requireSection(sections, 'SNAPSHOT'));
  const erasureCodingPolicies = parseErasureCodingSection(requireSection(sections, 'ERASURE_CODING'));
  const snapshotDiffs = parseSnapshotDiffSections(sections.get('SNAPSHOT_DIFF') ?? Buffer.alloc(0), references);
  const managerSections = {
    secretManager: requireSection(sections, 'SECRET_MANAGER'),
    cacheManager: requireSection(sections, 'CACHE_MANAGER'),
  };
  validateManagerSection(managerSections.secretManager, 'SECRET_MANAGER');
  validateManagerSection(managerSections.cacheManager, 'CACHE_MANAGER');
  const entries = reconstructNamespace(
    inodeSection.inodes,
    directories,
    filesUnderConstruction,
    stringTable,
    snapshotSection.snapshots.length > 0,
  );
  validateErasureCodingReferences(entries, erasureCodingPolicies);
  const snapshots = reconstructSnapshots(
    snapshotSection,
    inodeSection.inodes,
    entries,
    directories,
    snapshotDiffs,
    stringTable,
  );
  validateErasureCodingReferences(snapshots.flatMap((snapshot) => snapshot.entries), erasureCodingPolicies);
  return {
    metadata,
    entries,
    managerSections,
    erasureCodingPolicies,
    snapshotCounter: snapshotSection.snapshotCounter,
    snapshottableDirectories: snapshotSection.snapshottableDirectories,
    snapshots,
  };
}

function serializeINode(
  entry: HdfsNamespaceEntry,
  users: ReadonlyMap<string, number>,
  groups: ReadonlyMap<string, number>,
  xAttrNames: ReadonlyMap<string, number>,
  overrides: { readonly fileId?: bigint; readonly name?: Buffer } = {},
): ProtobufWriter {
  const permission = serializePermission(entry.permission, entry.owner, entry.group, users, groups);
  const name = overrides.name ?? nameOf(entry.path);
  const inode = new ProtobufWriter()
    .writeEnum(1, entry.directory ? 2 : entry.symlink === undefined ? 1 : 3)
    .writeUInt64(2, overrides.fileId ?? entry.fileId)
    .writeBytes(3, name);
  if (entry.directory) {
    const directory = new ProtobufWriter()
      .writeUInt64(1, entry.modificationTime)
      .writeUInt64(2, encodeFsImageQuota(entry.namespaceQuota ?? -1n))
      .writeUInt64(3, encodeFsImageQuota(entry.spaceQuota ?? -1n))
      .writeFixed64(4, permission);
    const acl = serializeAclFeature(entry.aclEntries, users, groups);
    if (acl !== undefined) directory.writeMessage(5, acl);
    const xAttrs = serializeXAttrFeature(entry.xAttrs, xAttrNames);
    if (xAttrs !== undefined) directory.writeMessage(6, xAttrs);
    const typeQuotas = serializeQuotaByStorageType(entry.storageTypeQuotas);
    if (typeQuotas !== undefined) directory.writeMessage(7, typeQuotas);
    inode.writeMessage(5, directory);
  } else if (entry.symlink !== undefined) {
    if (entry.symlink.length === 0 || entry.symlink.includes('\0') || entry.underConstruction
      || entry.clientName !== undefined || entry.blocks.length > 0 || entry.length !== 0n
      || entry.replication !== 0 || entry.blockSize !== 0n) {
      throw new RangeError(`Invalid HDFS FSImage symbolic link: ${entry.path}`);
    }
    const symlink = new ProtobufWriter()
      .writeFixed64(1, permission)
      .writeBytes(2, Buffer.from(entry.symlink, 'utf8'))
      .writeUInt64(3, entry.modificationTime)
      .writeUInt64(4, entry.accessTime);
    inode.writeMessage(6, symlink);
  } else {
    const file = new ProtobufWriter()
      .writeUInt32(1, entry.replication)
      .writeUInt64(2, entry.modificationTime)
      .writeUInt64(3, entry.accessTime)
      .writeUInt64(4, entry.blockSize)
      .writeFixed64(5, permission);
    if (entry.storagePolicyId !== undefined && entry.storagePolicyId !== 0) {
      file.writeUInt32(10, entry.storagePolicyId);
    }
    if (entry.erasureCodingPolicyId !== undefined && entry.erasureCodingPolicyId !== 0) {
      file.writeUInt32(12, entry.erasureCodingPolicyId);
    }
    for (const block of entry.blocks) {
      const blockProto = new ProtobufWriter()
        .writeUInt64(1, block.blockId)
        .writeUInt64(2, block.generationStamp)
        .writeUInt64(3, block.numBytes);
      file.writeMessage(6, blockProto);
    }
    file.writeEnum(11, entry.erasureCodingPolicyId === undefined || entry.erasureCodingPolicyId === 0 ? 0 : 1);
    if (entry.underConstruction) {
      const fileUnderConstruction = new ProtobufWriter()
        .writeString(1, entry.clientName ?? '');
      file.writeMessage(7, fileUnderConstruction);
    }
    const acl = serializeAclFeature(entry.aclEntries, users, groups);
    if (acl !== undefined) file.writeMessage(8, acl);
    const xAttrs = serializeXAttrFeature(entry.xAttrs, xAttrNames);
    if (xAttrs !== undefined) file.writeMessage(9, xAttrs);
    inode.writeMessage(4, file);
  }
  return inode;
}

interface PreparedSnapshotHistory extends HdfsFsImageSnapshotHistory {
  readonly inodeEntries: readonly HdfsNamespaceEntry[];
  readonly currentEntries: readonly HdfsNamespaceEntry[];
  readonly snapshotsByRoot: ReadonlyMap<bigint, readonly HdfsFsImageDirectorySnapshot[]>;
  readonly references: readonly PreparedFsImageReference[];
  readonly withNameReferenceByKey: ReadonlyMap<string, number>;
  readonly dstReferenceByFileId: ReadonlyMap<bigint, number>;
}

interface PreparedFsImageReference {
  readonly referredId: bigint;
  readonly name?: Buffer;
  readonly dstSnapshotId?: number;
  readonly lastSnapshotId?: number;
}

function validateSnapshotHistory(history: HdfsFsImageSnapshotHistory, entries: readonly HdfsNamespaceEntry[]): void {
  if (!Number.isInteger(history.snapshotCounter) || history.snapshotCounter < 0 || history.snapshotCounter > 0x7fff_ffff) {
    throw new RangeError(`Invalid HDFS FSImage snapshot counter: ${history.snapshotCounter}`);
  }
  const currentById = new Map(entries.map((entry) => [entry.fileId, entry]));
  if (currentById.size !== entries.length || new Set(entries.map((entry) => entry.path)).size !== entries.length) {
    throw new RangeError('HDFS FSImage namespace contains duplicate paths or inode IDs');
  }
  const snapshottableIds = new Set<bigint>();
  for (const fileId of history.snapshottableDirectories) {
    validateUInt64(fileId, 'snapshottable directory inode ID');
    const entry = currentById.get(fileId);
    if (entry !== undefined && !entry.directory) {
      throw new RangeError(`HDFS FSImage snapshottable inode is not a directory: ${fileId}`);
    }
    if (snapshottableIds.has(fileId)) throw new RangeError(`Duplicate HDFS FSImage snapshottable directory: ${fileId}`);
    snapshottableIds.add(fileId);
  }
  const ids = new Set<number>();
  const namesByRoot = new Map<bigint, Set<string>>();
  for (const snapshot of history.snapshots) {
    if (!Number.isInteger(snapshot.id) || snapshot.id < 0 || snapshot.id >= history.snapshotCounter || ids.has(snapshot.id)) {
      throw new RangeError(`Invalid or duplicate HDFS FSImage snapshot ID: ${snapshot.id}`);
    }
    if (!snapshottableIds.has(snapshot.rootFileId)) {
      throw new RangeError(`HDFS FSImage snapshot references a non-snapshottable directory: ${snapshot.rootFileId}`);
    }
    validateUInt64(snapshot.rootFileId, 'snapshot root inode ID');
    validateUInt64(snapshot.modificationTime, 'snapshot modification time');
    if (snapshot.rootPath.length === 0 || normalizeFsImagePath(snapshot.rootPath) !== snapshot.rootPath
      || snapshot.name.length === 0 || snapshot.name.includes('/') || snapshot.name.includes('\0')) {
      throw new RangeError(`Invalid HDFS FSImage snapshot path or name: ${snapshot.rootPath}/${snapshot.name}`);
    }
    const names = namesByRoot.get(snapshot.rootFileId) ?? new Set<string>();
    if (names.has(snapshot.name)) throw new RangeError(`Duplicate HDFS FSImage snapshot name: ${snapshot.name}`);
    names.add(snapshot.name);
    namesByRoot.set(snapshot.rootFileId, names);
    const snapshotEntries = new Map(snapshot.entries.map((entry) => [entry.path, entry]));
    const snapshotInodeIds = new Set(snapshot.entries.map((entry) => entry.fileId));
    if (snapshotEntries.size !== snapshot.entries.length || snapshotInodeIds.size !== snapshot.entries.length) {
      throw new RangeError(`HDFS FSImage snapshot has duplicate paths or inode IDs: ${snapshot.name}`);
    }
    const root = snapshotEntries.get(snapshot.rootPath);
    if (root === undefined || !root.directory || root.fileId !== snapshot.rootFileId) {
      throw new RangeError(`HDFS FSImage snapshot is missing its root directory: ${snapshot.name}`);
    }
    for (const entry of snapshot.entries) {
      if (normalizeFsImagePath(entry.path) !== entry.path
        || (entry.path !== snapshot.rootPath && !entry.path.startsWith(`${snapshot.rootPath === '/' ? '' : snapshot.rootPath}/`))) {
        throw new RangeError(`Invalid path in HDFS FSImage snapshot ${snapshot.name}: ${entry.path}`);
      }
      if (entry.path !== snapshot.rootPath && !snapshotEntries.get(parentOf(entry.path))?.directory) {
        throw new RangeError(`HDFS FSImage snapshot has no parent directory for ${entry.path}`);
      }
    }
    ids.add(snapshot.id);
  }
}

function normalizeFsImagePath(path: string): string {
  if (path.length === 0 || path[0] !== '/' || path.includes('\0')) return '';
  if (path === '/') return path;
  if (path.endsWith('/') || path.slice(1).split('/').some((component) => component.length === 0 || component === '.' || component === '..')) {
    return '';
  }
  return path;
}

function prepareSnapshotHistory(
  currentEntries: readonly HdfsNamespaceEntry[],
  history: HdfsFsImageSnapshotHistory,
): PreparedSnapshotHistory {
  const snapshotsByRootMutable = new Map<bigint, HdfsFsImageDirectorySnapshot[]>();
  for (const snapshot of [...history.snapshots].sort((left, right) => left.id - right.id)) {
    const snapshots = snapshotsByRootMutable.get(snapshot.rootFileId) ?? [];
    snapshots.push(snapshot);
    snapshotsByRootMutable.set(snapshot.rootFileId, snapshots);
  }
  const currentById = new Map(currentEntries.map((entry) => [entry.fileId, entry]));
  const currentLocations = indexSnapshotEntryLocations(currentEntries);
  const mappedSnapshotsList = [...history.snapshots].sort((left, right) => left.id - right.id);
  const inodeEntriesById = new Map<bigint, HdfsNamespaceEntry>();
  for (const entry of currentEntries) inodeEntriesById.set(entry.fileId, entry);
  for (const snapshot of mappedSnapshotsList) {
    for (const entry of snapshot.entries) {
      if (currentById.has(entry.fileId)) continue;
      const base = { ...entry, underConstruction: false };
      inodeEntriesById.set(entry.fileId, base);
    }
  }
  const movedSnapshotEntries = new Map<string, HdfsNamespaceEntry>();
  const locationsBySnapshot = new Map<number, ReadonlyMap<bigint, SnapshotEntryLocation>>();
  for (const [rootFileId, snapshots] of snapshotsByRootMutable) {
    const futureById = new Map(currentLocations);
    for (let index = snapshots.length - 1; index >= 0; index--) {
      const snapshot = snapshots[index]!;
      const sourceById = indexSnapshotEntryLocations(snapshot.entries, snapshot.rootPath);
      locationsBySnapshot.set(snapshot.id, sourceById);
      for (const [fileId, location] of sourceById) {
        const entry = location.entry;
        if (entry.path === snapshot.rootPath) continue;
        const future = futureById.get(fileId);
        if (future !== undefined && (future.parentId !== location.parentId || !future.name.equals(location.name))) {
          movedSnapshotEntries.set(snapshotReferenceKey(snapshot.id, entry), entry);
        }
      }
      for (const [fileId, location] of sourceById) futureById.set(fileId, location);
    }
  }
  const references: PreparedFsImageReference[] = [];
  const withNameReferenceByKey = new Map<string, number>();
  const dstReferenceByFileId = new Map<bigint, number>();
  const movedFileIds = new Set([...movedSnapshotEntries.values()].map((entry) => entry.fileId));
  for (const entry of [...currentEntries]
    .filter((candidate) => movedFileIds.has(candidate.fileId))
    .sort((left, right) => compareBigInt(left.fileId, right.fileId))) {
    const dstSnapshotId = findDestinationSnapshotId(
      currentLocations.get(entry.fileId)!, locationsBySnapshot, snapshotsByRootMutable,
    );
    const index = references.length;
    references.push({ referredId: entry.fileId, dstSnapshotId });
    dstReferenceByFileId.set(entry.fileId, index);
  }
  const withNameEntries = [...movedSnapshotEntries]
    .sort((left, right) => {
      const [leftId] = left;
      const [rightId] = right;
      const leftSnapshotId = Number(leftId.slice(0, leftId.indexOf(':')));
      const rightSnapshotId = Number(rightId.slice(0, rightId.indexOf(':')));
      return leftSnapshotId - rightSnapshotId || Buffer.compare(nameOf(left[1].path), nameOf(right[1].path));
    });
  for (const [key, entry] of withNameEntries) {
    const snapshotId = Number(key.slice(0, key.indexOf(':')));
    const index = references.length;
    references.push({ referredId: entry.fileId, name: nameOf(entry.path), lastSnapshotId: snapshotId });
    withNameReferenceByKey.set(key, index);
  }
  const snapshotsByRoot = new Map<bigint, readonly HdfsFsImageDirectorySnapshot[]>(snapshotsByRootMutable);
  return {
    snapshotCounter: history.snapshotCounter,
    snapshottableDirectories: history.snapshottableDirectories,
    snapshots: mappedSnapshotsList,
    inodeEntries: [...inodeEntriesById.values()],
    currentEntries,
    snapshotsByRoot,
    references,
    withNameReferenceByKey,
    dstReferenceByFileId,
  };
}

interface SnapshotEntryLocation {
  readonly entry: HdfsNamespaceEntry;
  readonly parentId?: bigint;
  readonly name: Buffer;
}

function indexSnapshotEntryLocations(
  entries: readonly HdfsNamespaceEntry[],
  rootPath = '/',
): ReadonlyMap<bigint, SnapshotEntryLocation> {
  const byPath = new Map(entries.map((entry) => [entry.path, entry]));
  const locations = new Map<bigint, SnapshotEntryLocation>();
  for (const entry of entries) {
    const parent = entry.path === rootPath ? undefined : byPath.get(parentOf(entry.path));
    if (entry.path !== rootPath && (parent === undefined || !parent.directory)) {
      throw new RangeError(`HDFS FSImage snapshot has no parent directory for ${entry.path}`);
    }
    locations.set(entry.fileId, {
      entry,
      ...(parent === undefined ? {} : { parentId: parent.fileId }),
      name: nameOf(entry.path),
    });
  }
  return locations;
}

function snapshotReferenceKey(snapshotId: number, entry: HdfsNamespaceEntry): string {
  return `${snapshotId}:${entry.fileId}:${entry.path}`;
}

/** Finds the latest snapshot of the directory that a file or directory was moved to, taken before the move. */
function findDestinationSnapshotId(
  location: SnapshotEntryLocation,
  locationsBySnapshot: ReadonlyMap<number, ReadonlyMap<bigint, SnapshotEntryLocation>>,
  snapshotsByRoot: ReadonlyMap<bigint, readonly HdfsFsImageDirectorySnapshot[]>,
): number {
  const parent = parentOf(location.entry.path);
  for (const snapshots of snapshotsByRoot.values()) {
    const rootPath = snapshots[0]?.rootPath;
    if (rootPath === undefined || (parent !== rootPath && !parent.startsWith(`${rootPath === '/' ? '' : rootPath}/`))) continue;
    const beforeMove = [...snapshots].reverse().find((snapshot) => {
      const previous = locationsBySnapshot.get(snapshot.id)!.get(location.entry.fileId);
      return previous === undefined || previous.parentId !== location.parentId || !previous.name.equals(location.name);
    });
    return beforeMove?.id ?? currentStateSnapshotId;
  }
  return currentStateSnapshotId;
}

function serializeSnapshotReferences(history: PreparedSnapshotHistory): Buffer {
  return Buffer.concat(history.references.map((reference) => {
    const record = new ProtobufWriter().writeUInt64(1, reference.referredId);
    if (reference.name !== undefined) {
      record.writeBytes(2, reference.name).writeUInt32(4, reference.lastSnapshotId!);
    } else {
      record.writeUInt32(3, reference.dstSnapshotId!);
    }
    return record.toDelimitedBuffer();
  }));
}

function serializeSnapshotSection(
  history: PreparedSnapshotHistory,
  users: ReadonlyMap<string, number>,
  groups: ReadonlyMap<string, number>,
  xAttrNames: ReadonlyMap<string, number>,
): Buffer {
  const packedSnapshottableIds = Buffer.concat(history.snapshottableDirectories.map(encodeVarint));
  const header = new ProtobufWriter()
    .writeUInt32(1, history.snapshotCounter)
    .writeBytes(2, packedSnapshottableIds)
    .writeUInt32(3, history.snapshots.length);
  const records = history.snapshots.map((snapshot) => {
    const root = snapshot.entries.find((entry) => entry.path === snapshot.rootPath && entry.fileId === snapshot.rootFileId);
    if (root === undefined) throw new RangeError(`HDFS FSImage snapshot root is missing: ${snapshot.name}`);
    const rootInode = serializeINode(root, users, groups, xAttrNames, {
      fileId: snapshot.rootFileId,
      name: Buffer.from(snapshot.name, 'utf8'),
    });
    return new ProtobufWriter()
      .writeUInt32(1, snapshot.id)
      .writeMessage(2, rootInode)
      .toDelimitedBuffer();
  });
  return Buffer.concat([header.toDelimitedBuffer(), ...records]);
}

function serializeSnapshotDiffSection(
  history: PreparedSnapshotHistory,
  users: ReadonlyMap<string, number>,
  groups: ReadonlyMap<string, number>,
  xAttrNames: ReadonlyMap<string, number>,
): Buffer {
  const records: Buffer[] = [];
  const fileDiffs = new Map<bigint, { snapshot: HdfsFsImageDirectorySnapshot; entry: HdfsNamespaceEntry }[]>();
  for (const snapshot of history.snapshots) {
    const following = new Set(snapshot.followingOpenFileIds ?? []);
    for (const entry of snapshot.entries) {
      if (entry.directory || entry.symlink !== undefined || following.has(entry.fileId)) continue;
      const diffs = fileDiffs.get(entry.fileId) ?? [];
      diffs.push({ snapshot, entry });
      fileDiffs.set(entry.fileId, diffs);
    }
  }
  for (const [fileId, diffs] of [...fileDiffs].sort(([left], [right]) => compareBigInt(left, right))) {
    diffs.sort((left, right) => right.snapshot.id - left.snapshot.id);
    records.push(new ProtobufWriter().writeEnum(1, 1).writeUInt64(2, fileId)
      .writeUInt32(3, diffs.length).toDelimitedBuffer());
    for (const { snapshot, entry } of diffs) {
      records.push(serializeSnapshotFileDiff(snapshot, entry, users, groups, xAttrNames));
    }
  }

  const directoryDiffs = new Map<bigint, {
    snapshot: HdfsFsImageDirectorySnapshot;
    entry: HdfsNamespaceEntry;
    beforeChildren: readonly HdfsNamespaceEntry[];
    afterChildren: readonly HdfsNamespaceEntry[];
  }[]>();
  const currentChildrenByParent = indexChildrenByParent(history.currentEntries);
  const currentById = new Map(history.currentEntries.map((entry) => [entry.fileId, entry]));
  const snapshotChildIndexes = history.snapshots.map((snapshot) => indexChildrenByParent(snapshot.entries));
  const directoryOccurrences = new Map<bigint, {
    snapshotIndex: number;
    snapshot: HdfsFsImageDirectorySnapshot;
    entry: HdfsNamespaceEntry;
  }[]>();
  for (let snapshotIndex = 0; snapshotIndex < history.snapshots.length; snapshotIndex++) {
    const snapshot = history.snapshots[snapshotIndex]!;
    for (const entry of snapshot.entries) {
      if (!entry.directory) continue;
      const occurrences = directoryOccurrences.get(entry.fileId) ?? [];
      occurrences.push({ snapshotIndex, snapshot, entry });
      directoryOccurrences.set(entry.fileId, occurrences);
    }
  }
  for (const [directoryId, occurrences] of directoryOccurrences) {
    for (let index = 0; index < occurrences.length; index++) {
      const occurrence = occurrences[index]!;
      const nextOccurrence = occurrences[index + 1];
      const after = nextOccurrence?.entry ?? currentById.get(directoryId);
      const beforeChildren = snapshotChildIndexes[occurrence.snapshotIndex]!.get(occurrence.entry.path) ?? [];
      const afterChildIndex = nextOccurrence === undefined
        ? currentChildrenByParent
        : snapshotChildIndexes[nextOccurrence.snapshotIndex]!;
      const afterChildren = after === undefined ? [] : afterChildIndex.get(after.path) ?? [];
      const diffs = directoryDiffs.get(directoryId) ?? [];
      diffs.push({ snapshot: occurrence.snapshot, entry: occurrence.entry, beforeChildren, afterChildren });
      directoryDiffs.set(directoryId, diffs);
    }
  }
  for (const [directoryId, diffs] of [...directoryDiffs].sort(([left], [right]) => compareBigInt(left, right))) {
    diffs.sort((left, right) => right.snapshot.id - left.snapshot.id);
    records.push(new ProtobufWriter().writeEnum(1, 2).writeUInt64(2, directoryId)
      .writeUInt32(3, diffs.length).toDelimitedBuffer());
    for (const diff of diffs) {
      records.push(serializeSnapshotDirectoryDiff(
        diff.snapshot,
        diff.entry,
        diff.beforeChildren,
        diff.afterChildren,
        users,
        groups,
        xAttrNames,
        history,
      ));
    }
  }
  return Buffer.concat(records);
}

function indexChildrenByParent(entries: readonly HdfsNamespaceEntry[]): ReadonlyMap<string, readonly HdfsNamespaceEntry[]> {
  const children = new Map<string, HdfsNamespaceEntry[]>();
  for (const entry of entries) {
    if (entry.path === '/') continue;
    const parent = parentOf(entry.path);
    const siblings = children.get(parent) ?? [];
    siblings.push(entry);
    children.set(parent, siblings);
  }
  return children;
}

function serializeSnapshotFileDiff(
  snapshot: HdfsFsImageDirectorySnapshot,
  entry: HdfsNamespaceEntry,
  users: ReadonlyMap<string, number>,
  groups: ReadonlyMap<string, number>,
  xAttrNames: ReadonlyMap<string, number>,
): Buffer {
  const snapshotCopy = serializeSnapshotFileAttributes(entry, users, groups, xAttrNames);
  const diff = new ProtobufWriter()
    .writeUInt32(1, snapshot.id)
    .writeUInt64(2, entry.length)
    .writeBytes(3, nameOf(entry.path))
    .writeMessage(4, snapshotCopy);
  for (const block of entry.blocks) {
    diff.writeMessage(5, new ProtobufWriter()
      .writeUInt64(1, block.blockId)
      .writeUInt64(2, block.generationStamp)
      .writeUInt64(3, block.numBytes));
  }
  return diff.toDelimitedBuffer();
}

function serializeSnapshotDirectoryDiff(
  snapshot: HdfsFsImageDirectorySnapshot,
  entry: HdfsNamespaceEntry,
  beforeChildren: readonly HdfsNamespaceEntry[],
  afterChildren: readonly HdfsNamespaceEntry[],
  users: ReadonlyMap<string, number>,
  groups: ReadonlyMap<string, number>,
  xAttrNames: ReadonlyMap<string, number>,
  history: PreparedSnapshotHistory,
): Buffer {
  const afterByName = new Map(afterChildren.map((child) => [nameOf(child.path).toString('hex'), child]));
  const beforeByName = new Map(beforeChildren.map((child) => [nameOf(child.path).toString('hex'), child]));
  const created = afterChildren.filter((child) => beforeByName.get(nameOf(child.path).toString('hex'))?.fileId !== child.fileId)
    .sort((left, right) => compareHdfsNames(nameOf(left.path), nameOf(right.path)));
  const deleted = beforeChildren.filter((child) => afterByName.get(nameOf(child.path).toString('hex'))?.fileId !== child.fileId)
    .sort((left, right) => compareHdfsNames(nameOf(left.path), nameOf(right.path)));
  const snapshotRoot = entry.fileId === snapshot.rootFileId;
  const diff = new ProtobufWriter()
    .writeUInt32(1, snapshot.id)
    .writeUInt32(2, beforeChildren.length)
    .writeBool(3, snapshotRoot);
  if (!snapshotRoot) {
    diff.writeBytes(4, nameOf(entry.path))
      .writeMessage(5, serializeSnapshotDirectoryAttributes(entry, users, groups, xAttrNames));
  }
  diff.writeUInt32(6, created.length);
  for (const child of deleted) {
    const refId = history.withNameReferenceByKey.get(snapshotReferenceKey(snapshot.id, child));
    if (refId === undefined) diff.writeUInt64(7, child.fileId);
    else diff.writeUInt32(8, refId);
  }
  return Buffer.concat([
    diff.toDelimitedBuffer(),
    ...created.map((child) => new ProtobufWriter().writeBytes(1, nameOf(child.path)).toDelimitedBuffer()),
  ]);
}

function serializeSnapshotFileAttributes(
  entry: HdfsNamespaceEntry,
  users: ReadonlyMap<string, number>,
  groups: ReadonlyMap<string, number>,
  xAttrNames: ReadonlyMap<string, number>,
): ProtobufWriter {
  const file = new ProtobufWriter()
    .writeUInt32(1, entry.replication)
    .writeUInt64(2, entry.modificationTime)
    .writeUInt64(3, entry.accessTime)
    .writeUInt64(4, entry.blockSize)
    .writeFixed64(5, serializePermission(entry.permission, entry.owner, entry.group, users, groups));
  if (entry.storagePolicyId !== undefined && entry.storagePolicyId !== 0) {
    file.writeUInt32(10, entry.storagePolicyId);
  }
  if (entry.erasureCodingPolicyId !== undefined && entry.erasureCodingPolicyId !== 0) {
    file.writeUInt32(12, entry.erasureCodingPolicyId);
  }
  file.writeEnum(11, entry.erasureCodingPolicyId === undefined || entry.erasureCodingPolicyId === 0 ? 0 : 1);
  const acl = serializeAclFeature(entry.aclEntries, users, groups);
  if (acl !== undefined) file.writeMessage(8, acl);
  const xAttrs = serializeXAttrFeature(entry.xAttrs, xAttrNames);
  if (xAttrs !== undefined) file.writeMessage(9, xAttrs);
  return file;
}

function serializeSnapshotDirectoryAttributes(
  entry: HdfsNamespaceEntry,
  users: ReadonlyMap<string, number>,
  groups: ReadonlyMap<string, number>,
  xAttrNames: ReadonlyMap<string, number>,
): ProtobufWriter {
  const directory = new ProtobufWriter()
    .writeUInt64(1, entry.modificationTime)
    .writeUInt64(2, encodeFsImageQuota(entry.namespaceQuota ?? -1n))
    .writeUInt64(3, encodeFsImageQuota(entry.spaceQuota ?? -1n))
    .writeFixed64(4, serializePermission(entry.permission, entry.owner, entry.group, users, groups));
  const acl = serializeAclFeature(entry.aclEntries, users, groups);
  if (acl !== undefined) directory.writeMessage(5, acl);
  const xAttrs = serializeXAttrFeature(entry.xAttrs, xAttrNames);
  if (xAttrs !== undefined) directory.writeMessage(6, xAttrs);
  const typeQuotas = serializeQuotaByStorageType(entry.storageTypeQuotas);
  if (typeQuotas !== undefined) directory.writeMessage(7, typeQuotas);
  return directory;
}

function encodeFsImageQuota(quota: bigint): bigint {
  if (quota === -1n) return unlimitedQuota;
  if (quota < 0n || quota > 0x7fff_ffff_ffff_ffffn) {
    throw new RangeError(`HDFS FSImage quota is outside the signed 64-bit range: ${quota}`);
  }
  return quota;
}

function serializeQuotaByStorageType(
  values: HdfsNamespaceEntry['storageTypeQuotas'],
): ProtobufWriter | undefined {
  if (values === undefined || values.length === 0) return undefined;
  const feature = new ProtobufWriter();
  for (const { type, quota } of [...values].sort((left, right) => left.type - right.type)) {
    if (!isQuotaStorageType(type)) throw new RangeError(`HDFS FSImage storage type quota does not support type ${type}`);
    feature.writeMessage(1, new ProtobufWriter()
      .writeEnum(1, type)
      .writeUInt64(2, encodeFsImageQuota(quota)));
  }
  return feature;
}

function serializeXAttrFeature(
  values: readonly XAttr[] | undefined,
  names: ReadonlyMap<string, number>,
): ProtobufWriter | undefined {
  if (values === undefined || values.length === 0) return undefined;
  const feature = new ProtobufWriter();
  const seen = new Set<string>();
  for (const value of values) {
    const xAttr = validateXAttr(value);
    const key = `${xAttr.namespace}\0${xAttr.name}`;
    if (seen.has(key)) throw new RangeError(`HDFS FSImage inode has a duplicate XAttr: ${xAttr.namespace}.${xAttr.name}`);
    seen.add(key);
    const serial = names.get(xAttr.name);
    if (serial === undefined || serial < 1 || serial > maximumStringSerial) {
      throw new RangeError(`HDFS FSImage XAttr name is missing from the string table: ${xAttr.name}`);
    }
    const namespace = xAttrNamespaceToProto[xAttr.namespace];
    const packedName = (((namespace & 3) << 30) | (((namespace >>> 2) & 1) << 5) | (serial << 6)) >>> 0;
    const compact = new ProtobufWriter().writeFixed32(1, packedName);
    if (xAttr.value !== undefined) compact.writeBytes(2, xAttr.value);
    feature.writeMessage(1, compact);
  }
  return feature;
}

function serializeAclFeature(
  aclEntries: readonly AclEntry[] | undefined,
  users: ReadonlyMap<string, number>,
  groups: ReadonlyMap<string, number>,
): ProtobufWriter | undefined {
  if (aclEntries === undefined || aclEntries.length === 0) return undefined;
  const logical = validateAclEntries(aclEntries);
  const access = logical.filter((entry) => entry.scope === AclEntryScope.ACCESS);
  const featureEntries = [
    ...(isMinimalAcl(access) ? [] : access.slice(1, -2)),
    ...logical.filter((entry) => entry.scope === AclEntryScope.DEFAULT),
  ];
  if (featureEntries.length === 0) return undefined;
  const packed = Buffer.allocUnsafe(featureEntries.length * 4);
  featureEntries.forEach((entry, index) => {
    const type = entry.type === AclEntryType.USER ? 0
      : entry.type === AclEntryType.GROUP ? 1
        : entry.type === AclEntryType.MASK ? 2 : 3;
    const scope = entry.scope === AclEntryScope.DEFAULT ? 1 : 0;
    const nameSerial = entry.name === undefined ? 0
      : entry.type === AclEntryType.USER ? users.get(entry.name)
        : entry.type === AclEntryType.GROUP ? groups.get(entry.name) : undefined;
    if (nameSerial === undefined) {
      if (entry.name !== undefined) throw new RangeError(`HDFS FSImage ACL name is missing from the string table: ${entry.name}`);
    } else if (nameSerial > maximumStringSerial) {
      throw new RangeError(`HDFS FSImage ACL name serial is outside 24 bits: ${entry.name}`);
    }
    const permission = entry.permission;
    if (permission === undefined) throw new RangeError('HDFS FSImage ACL entry is missing its permission');
    const packedEntry = ((nameSerial ?? 0) << 6) | (scope << 5) | (type << 3) | permission;
    packed.writeUInt32LE(packedEntry >>> 0, index * 4);
  });
  return new ProtobufWriter().writeBytes(2, packed);
}

function serializePermission(
  mode: number,
  owner: string,
  group: string,
  users: ReadonlyMap<string, number>,
  groups: ReadonlyMap<string, number>,
): bigint {
  const userSerial = users.get(owner);
  const groupSerial = groups.get(group);
  if (userSerial === undefined || groupSerial === undefined) {
    throw new RangeError('HDFS FSImage permission owner or group is missing from the string table');
  }
  if (!Number.isInteger(mode) || mode < 0 || mode > 0xffff) {
    throw new RangeError(`Invalid HDFS FSImage permission mode: ${mode}`);
  }
  return (BigInt(userSerial) << 40n) | (BigInt(groupSerial) << 16n) | BigInt(mode);
}

function serializeStringTable(
  users: ReadonlyMap<string, number>,
  groups: ReadonlyMap<string, number>,
  xAttrs: ReadonlyMap<string, number>,
): Buffer {
  const header = new ProtobufWriter()
    .writeUInt32(1, users.size + groups.size + xAttrs.size)
    .writeUInt32(2, stringTableMaskBits);
  const entries: { readonly id: number; readonly value: string }[] = [];
  for (const [value, serial] of users) entries.push({ id: userStringTableMask | serial, value });
  for (const [value, serial] of groups) entries.push({ id: groupStringTableMask | serial, value });
  for (const [value, serial] of xAttrs) entries.push({ id: xAttrStringTableMask | serial, value });
  entries.sort((left, right) => left.id - right.id);
  return Buffer.concat([
    header.toDelimitedBuffer(),
    ...entries.map(({ id, value }) => new ProtobufWriter()
      .writeUInt32(1, id)
      .writeString(2, value)
      .toDelimitedBuffer()),
  ]);
}

function makeStringSerials(values: readonly string[]): Map<string, number> {
  const names = [...new Set(values)].sort((left, right) => Buffer.compare(Buffer.from(left), Buffer.from(right)));
  if (names.length > maximumStringSerial) throw new RangeError('HDFS FSImage string table is full');
  return new Map(names.map((name, index) => [name, index + 1]));
}

function parentOf(path: string): string {
  if (path === '/') return '/';
  const separator = path.lastIndexOf('/');
  return separator === 0 ? '/' : path.slice(0, separator);
}

function nameOf(path: string): Buffer {
  if (path === '/') return Buffer.alloc(0);
  return Buffer.from(path.slice(path.lastIndexOf('/') + 1), 'utf8');
}

function encodeVarint(value: bigint): Buffer {
  validateUInt64(value, 'protobuf uint64');
  const bytes: number[] = [];
  let remaining = value;
  while (remaining >= 0x80n) {
    bytes.push(Number((remaining & 0x7fn) | 0x80n));
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Buffer.from(bytes);
}

function compareBigInt(left: bigint, right: bigint): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function validateMetadata(metadata: HdfsFsImageMetadata): void {
  if (!Number.isInteger(metadata.namespaceId) || metadata.namespaceId < 0 || metadata.namespaceId > 0xffff_ffff) {
    throw new RangeError(`Invalid HDFS FSImage namespace ID: ${metadata.namespaceId}`);
  }
  validateUInt64(metadata.transactionId, 'transaction ID');
  validateUInt64(metadata.lastInodeId, 'last inode ID');
  validateUInt64(metadata.lastAllocatedBlockId, 'last allocated block ID');
  if (metadata.lastAllocatedStripedBlockId !== undefined) {
    validateUInt64(metadata.lastAllocatedStripedBlockId, 'last allocated striped block ID');
    if ((metadata.lastAllocatedStripedBlockId & 0x8000_0000_0000_000fn) !== initialStripedBlockId) {
      throw new RangeError(`Invalid HDFS FSImage last allocated striped block ID: ${metadata.lastAllocatedStripedBlockId}`);
    }
  }
  validateUInt64(metadata.generationStampV1, 'legacy generation stamp');
  validateUInt64(metadata.generationStampV1Limit, 'legacy generation stamp limit');
  validateUInt64(metadata.generationStampV2, 'generation stamp');
}

function validateUInt64(value: bigint, name: string): void {
  if (value < 0n || value > maximumUInt64) throw new RangeError(`Invalid HDFS FSImage ${name}: ${value}`);
}

function createMd5(value: Uint8Array): string {
  return createHash('md5').update(value).digest('hex');
}

function compressFsImageSection(codec: CompressionCodec, sectionName: string, data: Uint8Array): Buffer {
  const compress = codec.compressBuffer;
  if (compress === undefined) {
    throw new IOException(`Compression codec ${codec.className} cannot compress FSImage sections synchronously`);
  }
  try {
    return Buffer.from(compress.call(codec, data));
  } catch (error) {
    throw new IOException(`Could not compress HDFS FSImage section ${sectionName} with ${codec.className}`, {
      cause: error,
    });
  }
}

function decompressFsImageSection(codec: CompressionCodec, sectionName: string, data: Uint8Array): Buffer {
  const decompress = codec.decompressBuffer;
  if (decompress === undefined) {
    throw new IOException(`Compression codec ${codec.className} cannot decompress FSImage sections synchronously`);
  }
  try {
    return Buffer.from(decompress.call(codec, data));
  } catch (error) {
    throw new IOException(`Could not decompress HDFS FSImage section ${sectionName} with ${codec.className}`, {
      cause: error,
    });
  }
}

function parseFileSummary(reader: ProtobufReader): ParsedFsImageSummary {
  let ondiskVersion: number | undefined;
  let layoutVersion: number | undefined;
  let codec: string | undefined;
  const sections: { name: string; length: bigint; offset: bigint }[] = [];
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) ondiskVersion = reader.readUInt32(tag);
    else if (tag.fieldNumber === 2) layoutVersion = reader.readUInt32(tag);
    else if (tag.fieldNumber === 3) codec = reader.readString(tag);
    else if (tag.fieldNumber === 4) sections.push(parseFileSummarySection(reader.readMessage(tag)));
    else reader.skipField(tag);
  }
  if (ondiskVersion === undefined || layoutVersion === undefined || sections.length === 0) {
    throw new IOException('HDFS FSImage summary is missing required fields');
  }
  return { ondiskVersion, layoutVersion, ...(codec === undefined ? {} : { codec }), sections };
}

function parseFileSummarySection(reader: ProtobufReader): { name: string; length: bigint; offset: bigint } {
  let name: string | undefined;
  let length: bigint | undefined;
  let offset: bigint | undefined;
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) name = reader.readString(tag);
    else if (tag.fieldNumber === 2) length = reader.readUInt64(tag);
    else if (tag.fieldNumber === 3) offset = reader.readUInt64(tag);
    else reader.skipField(tag);
  }
  if (name === undefined || length === undefined || offset === undefined) {
    throw new IOException('HDFS FSImage section summary is missing required fields');
  }
  return { name, length, offset };
}

function parseNameSystemSection(data: Buffer): HdfsFsImageMetadata {
  const reader = readOnlyDelimitedMessage(data, 'NS_INFO');
  let namespaceId: number | undefined;
  let generationStampV1: bigint | undefined;
  let generationStampV2: bigint | undefined;
  let generationStampV1Limit: bigint | undefined;
  let lastAllocatedBlockId: bigint | undefined;
  let lastAllocatedStripedBlockId: bigint | undefined;
  let transactionId: bigint | undefined;
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) namespaceId = reader.readUInt32(tag);
    else if (tag.fieldNumber === 2) generationStampV1 = reader.readUInt64(tag);
    else if (tag.fieldNumber === 3) generationStampV2 = reader.readUInt64(tag);
    else if (tag.fieldNumber === 4) generationStampV1Limit = reader.readUInt64(tag);
    else if (tag.fieldNumber === 5) lastAllocatedBlockId = reader.readUInt64(tag);
    else if (tag.fieldNumber === 6) transactionId = reader.readUInt64(tag);
    else if (tag.fieldNumber === 8) lastAllocatedStripedBlockId = reader.readUInt64(tag);
    else reader.skipField(tag);
  }
  if (namespaceId === undefined || generationStampV1 === undefined || generationStampV2 === undefined
    || generationStampV1Limit === undefined || lastAllocatedBlockId === undefined || transactionId === undefined) {
    throw new IOException('HDFS FSImage namespace info is missing required fields');
  }
  const stripedBlockHighWaterMark = lastAllocatedStripedBlockId ?? initialStripedBlockId;
  if ((stripedBlockHighWaterMark & 0x8000_0000_0000_000fn) !== initialStripedBlockId) {
    throw new IOException(`HDFS FSImage has an invalid last allocated striped block ID: ${stripedBlockHighWaterMark}`);
  }
  return {
    namespaceId,
    transactionId,
    lastInodeId: 0n,
    lastAllocatedBlockId,
    lastAllocatedStripedBlockId: stripedBlockHighWaterMark,
    generationStampV1,
    generationStampV1Limit,
    generationStampV2,
  };
}

function parseINodeSection(data: Buffer): { readonly lastInodeId: bigint; readonly inodes: readonly ParsedFsImageInode[] } {
  const sequence = new ProtobufReader(data);
  const header = sequence.readDelimitedMessage();
  let lastInodeId: bigint | undefined;
  let numInodes: bigint | undefined;
  for (let tag = header.nextField(); tag !== null; tag = header.nextField()) {
    if (tag.fieldNumber === 1) lastInodeId = header.readUInt64(tag);
    else if (tag.fieldNumber === 2) numInodes = header.readUInt64(tag);
    else header.skipField(tag);
  }
  if (lastInodeId === undefined || numInodes === undefined || numInodes > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new IOException('HDFS FSImage inode section header is invalid');
  }
  const inodes: ParsedFsImageInode[] = [];
  while (!sequence.isAtEnd) inodes.push(parseINode(sequence.readDelimitedMessage()));
  if (BigInt(inodes.length) !== numInodes) throw new IOException('HDFS FSImage inode count does not match its section header');
  return { lastInodeId, inodes };
}

function parseINode(reader: ProtobufReader): ParsedFsImageInode {
  let type: number | undefined;
  let id: bigint | undefined;
  let name: Buffer | undefined;
  let directory: Omit<ParsedFsImageInode, 'id' | 'type' | 'name' | 'replication' | 'blockSize' | 'blocks'> | undefined;
  let file: Omit<ParsedFsImageInode, 'id' | 'type' | 'name'> | undefined;
  let symlink: Omit<ParsedFsImageInode, 'id' | 'type' | 'name'> | undefined;
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) type = reader.readEnum(tag);
    else if (tag.fieldNumber === 2) id = reader.readUInt64(tag);
    else if (tag.fieldNumber === 3) name = reader.readBytes(tag);
    else if (tag.fieldNumber === 4) file = parseINodeFile(reader.readMessage(tag));
    else if (tag.fieldNumber === 5) directory = parseINodeDirectory(reader.readMessage(tag));
    else if (tag.fieldNumber === 6) symlink = parseINodeSymlink(reader.readMessage(tag));
    else reader.skipField(tag);
  }
  if (type === undefined || id === undefined || name === undefined) {
    throw new IOException('HDFS FSImage inode is missing required fields');
  }
  if (type === 1 && file !== undefined && directory === undefined) return { id, type, name, ...file };
  if (type === 2 && directory !== undefined && file === undefined) {
    return { id, type, name, ...directory, replication: 0, blockSize: 0n, blocks: [] };
  }
  if (type === 3 && symlink !== undefined && file === undefined && directory === undefined) {
    return { id, type, name, ...symlink };
  }
  throw new IOException(`HDFS FSImage inode ${id} has an unsupported or inconsistent type`);
}

function parseINodeSymlink(reader: ProtobufReader): Omit<ParsedFsImageInode, 'id' | 'type' | 'name'> {
  let permission: bigint | undefined;
  let target: Buffer | undefined;
  let modificationTime: bigint | undefined;
  let accessTime: bigint | undefined;
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) permission = reader.readFixed64(tag);
    else if (tag.fieldNumber === 2) target = reader.readBytes(tag);
    else if (tag.fieldNumber === 3) modificationTime = reader.readUInt64(tag);
    else if (tag.fieldNumber === 4) accessTime = reader.readUInt64(tag);
    else reader.skipField(tag);
  }
  if (permission === undefined || target === undefined || modificationTime === undefined || accessTime === undefined) {
    throw new IOException('HDFS FSImage symbolic link inode is missing required fields');
  }
  let symlink: string;
  try {
    symlink = new TextDecoder('utf-8', { fatal: true }).decode(target);
  } catch (error) {
    throw new IOException('HDFS FSImage symbolic link target is not valid UTF-8', { cause: error });
  }
  if (symlink.length === 0 || symlink.includes('\0')) throw new IOException('HDFS FSImage symbolic link target is invalid');
  return { modificationTime, accessTime, permission, symlink, replication: 0, blockSize: 0n, blocks: [] };
}

function parseINodeFile(reader: ProtobufReader): Omit<ParsedFsImageInode, 'id' | 'type' | 'name'> {
  let replication: number | undefined;
  let modificationTime: bigint | undefined;
  let accessTime: bigint | undefined;
  let blockSize: bigint | undefined;
  let permission: bigint | undefined;
  let storagePolicyId: number | undefined;
  let erasureCodingPolicyId: number | undefined;
  let blockType: number | undefined;
  const blocks: { blockId: bigint; generationStamp: bigint; numBytes: bigint }[] = [];
  let clientName: string | undefined;
  let hasFileUnderConstruction = false;
  let aclFeatureEntries: readonly number[] | undefined;
  let xAttrEntries: ParsedFsImageInode['xAttrEntries'];
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) replication = reader.readUInt32(tag);
    else if (tag.fieldNumber === 2) modificationTime = reader.readUInt64(tag);
    else if (tag.fieldNumber === 3) accessTime = reader.readUInt64(tag);
    else if (tag.fieldNumber === 4) blockSize = reader.readUInt64(tag);
    else if (tag.fieldNumber === 5) permission = reader.readFixed64(tag);
    else if (tag.fieldNumber === 6) blocks.push(parseBlockProto(reader.readMessage(tag)));
    else if (tag.fieldNumber === 7) {
      hasFileUnderConstruction = true;
      clientName = parseFileUnderConstruction(reader.readMessage(tag));
    } else if (tag.fieldNumber === 8) aclFeatureEntries = parseAclFeatureProto(reader.readMessage(tag));
    else if (tag.fieldNumber === 9) xAttrEntries = parseXAttrFeatureProto(reader.readMessage(tag));
    else if (tag.fieldNumber === 10) storagePolicyId = reader.readUInt32(tag);
    else if (tag.fieldNumber === 11) blockType = reader.readEnum(tag);
    else if (tag.fieldNumber === 12) erasureCodingPolicyId = reader.readUInt32(tag);
    else reader.skipField(tag);
  }
  // Java writes no replication for erasure-coded files, and reports 1.
  if (blockType === 1) replication ??= 1;
  if (replication === undefined || modificationTime === undefined || accessTime === undefined
    || blockSize === undefined || permission === undefined) {
    throw new IOException('HDFS FSImage file inode is missing required fields');
  }
  if (storagePolicyId !== undefined && storagePolicyId !== 0 && getHdfsBlockStoragePolicy(storagePolicyId) === undefined) {
    throw new IOException(`HDFS FSImage file has an unknown storage policy ID: ${storagePolicyId}`);
  }
  if (erasureCodingPolicyId === 0) erasureCodingPolicyId = undefined;
  if (erasureCodingPolicyId !== undefined && erasureCodingPolicyId > 0x7f) {
    throw new IOException(`HDFS FSImage file has an invalid erasure coding policy ID: ${erasureCodingPolicyId}`);
  }
  if ((blockType !== undefined && blockType !== (erasureCodingPolicyId === undefined ? 0 : 1))
    || (erasureCodingPolicyId !== undefined && blockType !== 1)) {
    throw new IOException('HDFS FSImage file block type does not match its erasure coding policy');
  }
  return {
    modificationTime,
    accessTime,
    permission,
    replication,
    blockSize,
    blocks,
    ...(storagePolicyId === undefined || storagePolicyId === 0 ? {} : { storagePolicyId }),
    ...(erasureCodingPolicyId === undefined ? {} : { erasureCodingPolicyId }),
    ...(blockType === undefined ? {} : { blockType }),
    ...(aclFeatureEntries === undefined ? {} : { aclFeatureEntries }),
    ...(xAttrEntries === undefined ? {} : { xAttrEntries }),
    ...(hasFileUnderConstruction ? { clientName: clientName ?? '' } : {}),
  };
}

function parseINodeDirectory(reader: ProtobufReader): Omit<ParsedFsImageInode, 'id' | 'type' | 'name' | 'replication' | 'blockSize' | 'blocks'> {
  let modificationTime: bigint | undefined;
  let namespaceQuota = -1n;
  let spaceQuota = -1n;
  let permission: bigint | undefined;
  let aclFeatureEntries: readonly number[] | undefined;
  let xAttrEntries: ParsedFsImageInode['xAttrEntries'];
  let storageTypeQuotas: ParsedFsImageInode['storageTypeQuotas'];
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) modificationTime = reader.readUInt64(tag);
    else if (tag.fieldNumber === 2) namespaceQuota = decodeFsImageQuota(reader.readUInt64(tag));
    else if (tag.fieldNumber === 3) spaceQuota = decodeFsImageQuota(reader.readUInt64(tag));
    else if (tag.fieldNumber === 4) permission = reader.readFixed64(tag);
    else if (tag.fieldNumber === 5) aclFeatureEntries = parseAclFeatureProto(reader.readMessage(tag));
    else if (tag.fieldNumber === 6) xAttrEntries = parseXAttrFeatureProto(reader.readMessage(tag));
    else if (tag.fieldNumber === 7) storageTypeQuotas = parseQuotaByStorageType(reader.readMessage(tag));
    else reader.skipField(tag);
  }
  if (modificationTime === undefined || permission === undefined) {
    throw new IOException('HDFS FSImage directory inode is missing required fields');
  }
  return {
    modificationTime,
    accessTime: 0n,
    permission,
    namespaceQuota,
    spaceQuota,
    ...(storageTypeQuotas === undefined ? {} : { storageTypeQuotas }),
    ...(aclFeatureEntries === undefined ? {} : { aclFeatureEntries }),
    ...(xAttrEntries === undefined ? {} : { xAttrEntries }),
  };
}

function decodeFsImageQuota(value: bigint): bigint {
  if (value === unlimitedQuota) return -1n;
  if (value > 0x7fff_ffff_ffff_ffffn) throw new IOException(`HDFS FSImage quota exceeds the signed 64-bit range: ${value}`);
  return value;
}

function parseQuotaByStorageType(reader: ProtobufReader): NonNullable<ParsedFsImageInode['storageTypeQuotas']> {
  const quotas: { type: number; quota: bigint }[] = [];
  const seen = new Set<number>();
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber !== 1) {
      reader.skipField(field);
      continue;
    }
    const entry = reader.readMessage(field);
    let type: number | undefined;
    let quota: bigint | undefined;
    for (let tag = entry.nextField(); tag !== null; tag = entry.nextField()) {
      if (tag.fieldNumber === 1) type = entry.readEnum(tag);
      else if (tag.fieldNumber === 2) quota = decodeFsImageQuota(entry.readUInt64(tag));
      else entry.skipField(tag);
    }
    if (type === undefined || quota === undefined || !isQuotaStorageType(type) || seen.has(type)) {
      throw new IOException('HDFS FSImage storage type quota entry is invalid');
    }
    if (quota !== -1n) quotas.push({ type, quota });
    seen.add(type);
  }
  return quotas;
}

function isQuotaStorageType(type: number): boolean {
  return type === HdfsStorageType.DISK || type === HdfsStorageType.SSD
    || type === HdfsStorageType.ARCHIVE || type === HdfsStorageType.PROVIDED
    || type === HdfsStorageType.NVDIMM;
}

function parseXAttrFeatureProto(reader: ProtobufReader): ParsedFsImageInode['xAttrEntries'] {
  const entries: { name: number; value?: Buffer }[] = [];
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber !== 1) {
      reader.skipField(tag);
      continue;
    }
    const compact = reader.readMessage(tag);
    let name: number | undefined;
    let value: Buffer | undefined;
    for (let field = compact.nextField(); field !== null; field = compact.nextField()) {
      if (field.fieldNumber === 1) name = compact.readFixed32(field);
      else if (field.fieldNumber === 2) value = Buffer.from(compact.readBytes(field));
      else compact.skipField(field);
    }
    if (name === undefined) throw new IOException('HDFS FSImage compact XAttr is missing its name');
    entries.push({ name, ...(value === undefined ? {} : { value }) });
  }
  return entries;
}

function parseAclFeatureProto(reader: ProtobufReader): readonly number[] {
  const entries: number[] = [];
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber !== 2) {
      reader.skipField(tag);
      continue;
    }
    if (tag.wireType === ProtobufWireType.FIXED32) {
      entries.push(reader.readFixed32(tag));
    } else if (tag.wireType === ProtobufWireType.LENGTH_DELIMITED) {
      const packed = reader.readBytes(tag);
      if (packed.byteLength % 4 !== 0) throw new IOException('HDFS FSImage ACL feature has an invalid packed-entry length');
      for (let offset = 0; offset < packed.byteLength; offset += 4) entries.push(packed.readUInt32LE(offset));
    } else {
      throw new IOException('HDFS FSImage ACL feature has an invalid wire type');
    }
  }
  return entries;
}

function parseBlockProto(reader: ProtobufReader): { readonly blockId: bigint; readonly generationStamp: bigint; readonly numBytes: bigint } {
  let blockId: bigint | undefined;
  let generationStamp: bigint | undefined;
  let numBytes: bigint | undefined;
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) blockId = reader.readUInt64(tag);
    else if (tag.fieldNumber === 2) generationStamp = reader.readUInt64(tag);
    else if (tag.fieldNumber === 3) numBytes = reader.readUInt64(tag);
    else reader.skipField(tag);
  }
  if (blockId === undefined || generationStamp === undefined || numBytes === undefined) {
    throw new IOException('HDFS FSImage block is missing required fields');
  }
  return { blockId, generationStamp, numBytes };
}

function parseFileUnderConstruction(reader: ProtobufReader): string | undefined {
  let clientName: string | undefined;
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) clientName = reader.readString(tag);
    else reader.skipField(tag);
  }
  return clientName;
}

function parseINodeReferenceSection(data: Buffer): readonly ParsedFsImageReference[] {
  const references: ParsedFsImageReference[] = [];
  const sequence = new ProtobufReader(data);
  while (!sequence.isAtEnd) {
    const reader = sequence.readDelimitedMessage();
    let referredId: bigint | undefined;
    let name: Buffer | undefined;
    let dstSnapshotId: number | undefined;
    let lastSnapshotId: number | undefined;
    for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
      if (tag.fieldNumber === 1) referredId = reader.readUInt64(tag);
      else if (tag.fieldNumber === 2) name = reader.readBytes(tag);
      else if (tag.fieldNumber === 3) dstSnapshotId = reader.readUInt32(tag);
      else if (tag.fieldNumber === 4) lastSnapshotId = reader.readUInt32(tag);
      else reader.skipField(tag);
    }
    if (referredId === undefined || (name === undefined) === (dstSnapshotId === undefined)
      || (name !== undefined && lastSnapshotId === undefined)
      || (name === undefined && lastSnapshotId !== undefined)) {
      throw new IOException('HDFS FSImage inode reference is invalid');
    }
    references.push({
      referredId,
      ...(name === undefined ? {} : { name }),
      ...(dstSnapshotId === undefined ? {} : { dstSnapshotId }),
      ...(lastSnapshotId === undefined ? {} : { lastSnapshotId }),
    });
  }
  return references;
}

function parseINodeDirectorySection(
  data: Buffer,
  references: readonly ParsedFsImageReference[],
): ReadonlyMap<bigint, readonly bigint[]> {
  const parents = new Map<bigint, readonly bigint[]>();
  const sequence = new ProtobufReader(data);
  while (!sequence.isAtEnd) {
    const record = sequence.readDelimitedMessage();
    let parent: bigint | undefined;
    const children: bigint[] = [];
    for (let tag = record.nextField(); tag !== null; tag = record.nextField()) {
      if (tag.fieldNumber === 1) parent = record.readUInt64(tag);
      else if (tag.fieldNumber === 2 && tag.wireType === ProtobufWireType.LENGTH_DELIMITED) {
        children.push(...decodePackedUInt64(record.readBytes(tag)));
      } else if (tag.fieldNumber === 2 && tag.wireType === ProtobufWireType.VARINT) {
        children.push(record.readUInt64(tag));
      } else if (tag.fieldNumber === 3) {
        for (const referenceId of readPackedOrSingleUInt32(record, tag)) {
          const reference = references[referenceId];
          if (reference === undefined || reference.name !== undefined) {
            throw new IOException(`HDFS FSImage directory references an invalid inode reference: ${referenceId}`);
          }
          children.push(reference.referredId);
        }
      } else record.skipField(tag);
    }
    if (parent === undefined || parents.has(parent)) throw new IOException('HDFS FSImage directory entry is invalid');
    parents.set(parent, children);
  }
  return parents;
}

function parseFilesUnderConstructionSection(data: Buffer): ReadonlyMap<bigint, string> {
  const files = new Map<bigint, string>();
  const sequence = new ProtobufReader(data);
  while (!sequence.isAtEnd) {
    const record = sequence.readDelimitedMessage();
    let inodeId: bigint | undefined;
    let path: string | undefined;
    for (let tag = record.nextField(); tag !== null; tag = record.nextField()) {
      if (tag.fieldNumber === 1) inodeId = record.readUInt64(tag);
      else if (tag.fieldNumber === 2) path = record.readString(tag);
      else record.skipField(tag);
    }
    if (inodeId === undefined || path === undefined || files.has(inodeId)) {
      throw new IOException('HDFS FSImage under-construction file entry is invalid');
    }
    files.set(inodeId, path);
  }
  return files;
}

function parseStringTable(data: Buffer): ParsedStringTable {
  const sequence = new ProtobufReader(data);
  const header = sequence.readDelimitedMessage();
  let numEntries: number | undefined;
  let maskBits: number | undefined;
  for (let tag = header.nextField(); tag !== null; tag = header.nextField()) {
    if (tag.fieldNumber === 1) numEntries = header.readUInt32(tag);
    else if (tag.fieldNumber === 2) maskBits = header.readUInt32(tag);
    else header.skipField(tag);
  }
  if (numEntries === undefined || maskBits !== stringTableMaskBits) {
    throw new IOException('HDFS FSImage string table header is invalid');
  }
  const entries = new Map<number, string>();
  while (!sequence.isAtEnd) {
    const record = sequence.readDelimitedMessage();
    let id: number | undefined;
    let value: string | undefined;
    for (let tag = record.nextField(); tag !== null; tag = record.nextField()) {
      if (tag.fieldNumber === 1) id = record.readUInt32(tag);
      else if (tag.fieldNumber === 2) value = record.readString(tag);
      else record.skipField(tag);
    }
    if (id === undefined || value === undefined || entries.has(id)) {
      throw new IOException('HDFS FSImage string table entry is invalid');
    }
    entries.set(id, value);
  }
  if (entries.size !== numEntries) throw new IOException('HDFS FSImage string table count does not match its header');
  return { entries, maskBits };
}

function parseSnapshotSection(data: Buffer): ParsedFsImageSnapshotSection {
  const sequence = new ProtobufReader(data);
  const header = sequence.readDelimitedMessage();
  let snapshotCounter: number | undefined;
  let numSnapshots: number | undefined;
  const snapshottableDirectories: bigint[] = [];
  for (let tag = header.nextField(); tag !== null; tag = header.nextField()) {
    if (tag.fieldNumber === 1) snapshotCounter = header.readUInt32(tag);
    else if (tag.fieldNumber === 2 && tag.wireType === ProtobufWireType.LENGTH_DELIMITED) {
      snapshottableDirectories.push(...decodePackedUInt64(header.readBytes(tag)));
    } else if (tag.fieldNumber === 2) snapshottableDirectories.push(header.readUInt64(tag));
    else if (tag.fieldNumber === 3) numSnapshots = header.readUInt32(tag);
    else header.skipField(tag);
  }
  if (snapshotCounter === undefined || numSnapshots === undefined) {
    throw new IOException('HDFS FSImage snapshot section header is missing required fields');
  }
  const roots: ParsedFsImageSnapshotRoot[] = [];
  const seenIds = new Set<number>();
  for (let index = 0; index < numSnapshots; index++) {
    const reader = sequence.readDelimitedMessage();
    let id: number | undefined;
    let root: ParsedFsImageInode | undefined;
    for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
      if (tag.fieldNumber === 1) id = reader.readUInt32(tag);
      else if (tag.fieldNumber === 2) root = parseINode(reader.readMessage(tag));
      else reader.skipField(tag);
    }
    if (id === undefined || root === undefined || root.type !== 2 || seenIds.has(id) || id >= snapshotCounter) {
      throw new IOException('HDFS FSImage snapshot root record is invalid');
    }
    seenIds.add(id);
    roots.push({ id, root });
  }
  if (!sequence.isAtEnd) throw new IOException('HDFS FSImage snapshot section has trailing records');
  const snapshottableIds = new Set<bigint>();
  for (const id of snapshottableDirectories) {
    if (snapshottableIds.has(id)) throw new IOException(`HDFS FSImage has a duplicate snapshottable directory ID: ${id}`);
    snapshottableIds.add(id);
  }
  return { snapshotCounter, snapshottableDirectories, snapshots: roots };
}

function parseSnapshotDiffSections(
  data: Buffer,
  references: readonly ParsedFsImageReference[],
): ParsedFsImageSnapshotDiffs {
  const files = new Map<bigint, ParsedFsImageFileDiff[]>();
  const directories = new Map<bigint, ParsedFsImageDirectoryDiff[]>();
  const sequence = new ProtobufReader(data);
  while (!sequence.isAtEnd) {
    const entry = sequence.readDelimitedMessage();
    let type: number | undefined;
    let inodeId: bigint | undefined;
    let numOfDiff: number | undefined;
    for (let tag = entry.nextField(); tag !== null; tag = entry.nextField()) {
      if (tag.fieldNumber === 1) type = entry.readEnum(tag);
      else if (tag.fieldNumber === 2) inodeId = entry.readUInt64(tag);
      else if (tag.fieldNumber === 3) numOfDiff = entry.readUInt32(tag);
      else entry.skipField(tag);
    }
    if (type === undefined || inodeId === undefined || numOfDiff === undefined) {
      throw new IOException('HDFS FSImage snapshot diff entry is missing required fields');
    }
    if (type === 1) {
      if (files.has(inodeId)) throw new IOException(`HDFS FSImage has duplicate file snapshot diffs: ${inodeId}`);
      const diffs: ParsedFsImageFileDiff[] = [];
      for (let index = 0; index < numOfDiff; index++) diffs.push(parseSnapshotFileDiff(sequence.readDelimitedMessage()));
      files.set(inodeId, diffs);
    } else if (type === 2) {
      if (directories.has(inodeId)) throw new IOException(`HDFS FSImage has duplicate directory snapshot diffs: ${inodeId}`);
      const diffs: ParsedFsImageDirectoryDiff[] = [];
      for (let index = 0; index < numOfDiff; index++) {
        const parsed = parseSnapshotDirectoryDiff(sequence.readDelimitedMessage(), references);
        const createdNames: Buffer[] = [];
        for (let childIndex = 0; childIndex < parsed.createdListSize; childIndex++) {
          const created = sequence.readDelimitedMessage();
          let name: Buffer | undefined;
          for (let tag = created.nextField(); tag !== null; tag = created.nextField()) {
            if (tag.fieldNumber === 1) name = created.readBytes(tag);
            else created.skipField(tag);
          }
          if (name === undefined) throw new IOException('HDFS FSImage created list entry is missing its name');
          createdNames.push(name);
        }
        diffs.push({
          snapshotId: parsed.snapshotId,
          childrenSize: parsed.childrenSize,
          isSnapshotRoot: parsed.isSnapshotRoot,
          ...(parsed.name === undefined ? {} : { name: parsed.name }),
          ...(parsed.snapshotCopy === undefined ? {} : { snapshotCopy: parsed.snapshotCopy }),
          createdNames,
          deletedInodeIds: parsed.deletedInodeIds,
          deletedReferences: parsed.deletedReferences,
        });
      }
      directories.set(inodeId, diffs);
    } else {
      throw new IOException(`HDFS FSImage snapshot diff has an unsupported type: ${type}`);
    }
  }
  return { files, directories };
}

function parseSnapshotFileDiff(reader: ProtobufReader): ParsedFsImageFileDiff {
  let snapshotId: number | undefined;
  let fileSize: bigint | undefined;
  let name: Buffer | undefined;
  let snapshotCopy: ParsedFsImageFileDiff['snapshotCopy'];
  const blocks: ParsedFsImageInode['blocks'][number][] = [];
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) snapshotId = reader.readUInt32(tag);
    else if (tag.fieldNumber === 2) fileSize = reader.readUInt64(tag);
    else if (tag.fieldNumber === 3) name = reader.readBytes(tag);
    else if (tag.fieldNumber === 4) snapshotCopy = parseINodeFile(reader.readMessage(tag));
    else if (tag.fieldNumber === 5) blocks.push(parseBlockProto(reader.readMessage(tag)));
    else reader.skipField(tag);
  }
  if (snapshotId === undefined || fileSize === undefined) {
    throw new IOException('HDFS FSImage file snapshot diff is missing required fields');
  }
  return {
    snapshotId,
    fileSize,
    ...(name === undefined ? {} : { name }),
    ...(snapshotCopy === undefined ? {} : { snapshotCopy }),
    blocks,
  };
}

function parseSnapshotDirectoryDiff(
  reader: ProtobufReader,
  references: readonly ParsedFsImageReference[],
): ParsedFsImageDirectoryDiff & { readonly createdListSize: number } {
  let snapshotId: number | undefined;
  let childrenSize: number | undefined;
  let isSnapshotRoot = false;
  let name: Buffer | undefined;
  let snapshotCopy: ParsedFsImageDirectoryDiff['snapshotCopy'];
  let createdListSize = 0;
  const deletedInodeIds: bigint[] = [];
  const deletedReferences: { inodeId: bigint; name?: Buffer }[] = [];
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) snapshotId = reader.readUInt32(tag);
    else if (tag.fieldNumber === 2) childrenSize = reader.readUInt32(tag);
    else if (tag.fieldNumber === 3) isSnapshotRoot = reader.readBool(tag);
    else if (tag.fieldNumber === 4) name = reader.readBytes(tag);
    else if (tag.fieldNumber === 5) snapshotCopy = parseINodeDirectory(reader.readMessage(tag));
    else if (tag.fieldNumber === 6) createdListSize = reader.readUInt32(tag);
    else if (tag.fieldNumber === 7 && tag.wireType === ProtobufWireType.LENGTH_DELIMITED) {
      deletedInodeIds.push(...decodePackedUInt64(reader.readBytes(tag)));
    } else if (tag.fieldNumber === 7) deletedInodeIds.push(reader.readUInt64(tag));
    else if (tag.fieldNumber === 8) {
      for (const referenceId of readPackedOrSingleUInt32(reader, tag)) {
        const reference = references[referenceId];
        if (reference === undefined) {
          throw new IOException(`HDFS FSImage snapshot diff references an invalid inode reference: ${referenceId}`);
        }
        deletedReferences.push({
          inodeId: reference.referredId,
          ...(reference.name === undefined ? {} : { name: reference.name }),
        });
      }
    } else reader.skipField(tag);
  }
  if (snapshotId === undefined || childrenSize === undefined || (isSnapshotRoot && snapshotCopy !== undefined)
    || (!isSnapshotRoot && snapshotCopy !== undefined && name === undefined)) {
    throw new IOException('HDFS FSImage directory snapshot diff is invalid');
  }
  return {
    snapshotId,
    childrenSize,
    isSnapshotRoot,
    ...(name === undefined ? {} : { name }),
    ...(snapshotCopy === undefined ? {} : { snapshotCopy }),
    createdNames: [],
    deletedInodeIds,
    deletedReferences,
    createdListSize,
  };
}

function validateManagerSection(data: Buffer, name: 'SECRET_MANAGER' | 'CACHE_MANAGER'): void {
  const sequence = new ProtobufReader(data);
  const header = sequence.readDelimitedMessage();
  let firstCount = 0;
  let secondCount = 0;
  let hasNextDirectiveId = false;
  let hasPoolCount = false;
  let hasDirectiveCount = false;
  for (let field = header.nextField(); field !== null; field = header.nextField()) {
    if (name === 'SECRET_MANAGER' && field.fieldNumber === 3) firstCount = header.readUInt32(field);
    else if (name === 'SECRET_MANAGER' && field.fieldNumber === 4) secondCount = header.readUInt32(field);
    else if (name === 'CACHE_MANAGER' && field.fieldNumber === 1) { header.readUInt64(field); hasNextDirectiveId = true; }
    else if (name === 'CACHE_MANAGER' && field.fieldNumber === 2) { firstCount = header.readUInt32(field); hasPoolCount = true; }
    else if (name === 'CACHE_MANAGER' && field.fieldNumber === 3) { secondCount = header.readUInt32(field); hasDirectiveCount = true; }
    else header.skipField(field);
  }
  const count = firstCount + secondCount;
  if ((name === 'CACHE_MANAGER' && (!hasNextDirectiveId || !hasPoolCount || !hasDirectiveCount))
    || count > sequence.remaining) throw new IOException(`Invalid HDFS FSImage ${name} header`);
  for (let index = 0; index < count; index += 1) sequence.readDelimitedMessage();
  if (!sequence.isAtEnd) throw new IOException(`HDFS FSImage ${name} section has extra records`);
}

function reconstructSnapshots(
  section: ParsedFsImageSnapshotSection,
  inodes: readonly ParsedFsImageInode[],
  currentEntries: readonly HdfsNamespaceEntry[],
  currentDirectories: ReadonlyMap<bigint, readonly bigint[]>,
  diffs: ParsedFsImageSnapshotDiffs,
  stringTable: ParsedStringTable,
): HdfsFsImageDirectorySnapshot[] {
  const inodeById = new Map(inodes.map((inode) => [inode.id, inode]));
  const currentById = new Map(currentEntries.map((entry) => [entry.fileId, entry]));
  const snapshottableIds = new Set(section.snapshottableDirectories);
  for (const id of section.snapshottableDirectories) {
    if (inodeById.get(id)?.type !== 2) throw new IOException(`HDFS FSImage snapshottable inode is missing or not a directory: ${id}`);
  }
  for (const id of [...diffs.files.keys(), ...diffs.directories.keys()]) {
    if (!inodeById.has(id)) throw new IOException(`HDFS FSImage snapshot diff references a missing inode: ${id}`);
  }

  const rootPaths = new Map<bigint, string>();
  for (const id of section.snapshottableDirectories) {
    const current = currentById.get(id);
    if (current !== undefined) rootPaths.set(id, current.path);
  }
  const snapshots: HdfsFsImageDirectorySnapshot[] = [];
  for (const stored of section.snapshots) {
    const rootId = stored.root.id;
    if (!snapshottableIds.has(rootId)) {
      throw new IOException(`HDFS FSImage snapshot references a non-snapshottable directory: ${rootId}`);
    }
    const rootPath = rootPaths.get(rootId);
    if (rootPath === undefined) throw new IOException(`HDFS FSImage snapshot root has no current path: ${rootId}`);
    const name = decodeFsImageName(stored.root.name, `snapshot ${stored.id}`);
    if (name.length === 0 || name.includes('/') || name === '.' || name === '..') {
      throw new IOException(`HDFS FSImage snapshot name is invalid: ${name}`);
    }
    const rootAttrs = stored.root;
    const entries: HdfsNamespaceEntry[] = [];
    const followingOpenFileIds: bigint[] = [];
    const visited = new Set<bigint>();
    const visit = (inodeId: bigint, path: string, isRoot: boolean): void => {
      const inode = inodeById.get(inodeId);
      if (inode === undefined) throw new IOException(`HDFS FSImage snapshot references a missing inode: ${inodeId}`);
      if (visited.has(inodeId)) throw new IOException(`HDFS FSImage snapshot inode appears more than once: ${inodeId}`);
      visited.add(inodeId);
      if (path !== rootPath) decodeFsImageName(inode.name, `inode ${inodeId}`);
      const entry = snapshotEntryForInode(
        inode,
        path,
        stored.id,
        isRoot ? rootAttrs : undefined,
        diffs,
        stringTable,
      );
      entries.push(entry);
      if (inode.clientName !== undefined && currentById.has(inodeId)
        && !(diffs.files.get(inodeId) ?? []).some((diff) => diff.snapshotId >= stored.id)) {
        followingOpenFileIds.push(inodeId);
      }
      if (!entry.directory) return;
      const children = snapshotChildren(inodeId, stored.id, inodeById, currentDirectories, diffs);
      const exactDiff = (diffs.directories.get(inodeId) ?? []).find((diff) => diff.snapshotId === stored.id);
      if (exactDiff !== undefined && children.length !== exactDiff.childrenSize) {
        throw new IOException(`HDFS FSImage snapshot child count is invalid for inode ${inodeId}`);
      }
      for (const child of children) {
        const childPath = path === '/' ? `/${child.name}` : `${path}/${child.name}`;
        visit(child.inodeId, childPath, false);
      }
    };
    visit(rootId, rootPath, true);
    snapshots.push({
      id: stored.id,
      rootFileId: rootId,
      rootPath,
      name,
      modificationTime: stored.root.modificationTime,
      entries,
      ...(followingOpenFileIds.length === 0 ? {} : { followingOpenFileIds }),
    });
  }
  return snapshots.sort((left, right) => left.id - right.id);
}

function snapshotChildren(
  directoryId: bigint,
  snapshotId: number,
  inodeById: ReadonlyMap<bigint, ParsedFsImageInode>,
  currentDirectories: ReadonlyMap<bigint, readonly bigint[]>,
  diffs: ParsedFsImageSnapshotDiffs,
): { readonly name: string; readonly inodeId: bigint }[] {
  const children = new Map<string, bigint>();
  for (const childId of currentDirectories.get(directoryId) ?? []) {
    const child = inodeById.get(childId);
    if (child === undefined) throw new IOException(`HDFS FSImage directory references a missing inode: ${childId}`);
    const name = decodeFsImageName(child.name, `inode ${childId}`);
    if (children.has(name)) throw new IOException(`HDFS FSImage directory has duplicate child name: ${name}`);
    children.set(name, childId);
  }
  const history = (diffs.directories.get(directoryId) ?? [])
    .filter((diff) => diff.snapshotId >= snapshotId)
    .sort((left, right) => right.snapshotId - left.snapshotId);
  for (const diff of history) {
    for (const createdName of diff.createdNames) children.delete(decodeFsImageName(createdName, `created child in inode ${directoryId}`));
    for (const deletedId of diff.deletedInodeIds) {
      const deleted = inodeById.get(deletedId);
      if (deleted === undefined) throw new IOException(`HDFS FSImage snapshot diff references a missing deleted inode: ${deletedId}`);
      const name = decodeFsImageName(deleted.name, `deleted inode ${deletedId}`);
      children.set(name, deletedId);
    }
    for (const reference of diff.deletedReferences) {
      // A file that was moved here and then deleted has no name of its own in the reference.
      const nameBytes = reference.name ?? inodeById.get(reference.inodeId)?.name;
      if (nameBytes === undefined) {
        throw new IOException(`HDFS FSImage snapshot diff references a missing deleted inode: ${reference.inodeId}`);
      }
      children.set(decodeFsImageName(nameBytes, `deleted reference in inode ${directoryId}`), reference.inodeId);
    }
  }
  return [...children].map(([name, inodeId]) => ({ name, inodeId }))
    .sort((left, right) => compareHdfsNames(Buffer.from(left.name), Buffer.from(right.name)));
}

/**
 * Returns the diffs that can describe a snapshot, nearest first. Java stores only what changed: anything a diff leaves
 * out is the same as in the next later one, and at last as in the current state.
 */
function findLaterDiffs<T extends { readonly snapshotId: number }>(diffs: readonly T[] | undefined, snapshotId: number): T[] {
  return (diffs ?? []).filter((diff) => diff.snapshotId >= snapshotId)
    .sort((left, right) => left.snapshotId - right.snapshotId);
}

function snapshotEntryForInode(
  inode: ParsedFsImageInode,
  path: string,
  snapshotId: number,
  rootAttributes: ParsedFsImageInode | undefined,
  diffs: ParsedFsImageSnapshotDiffs,
  stringTable: ParsedStringTable,
): HdfsNamespaceEntry {
  if (inode.type === 2) {
    const attrs = rootAttributes
      ?? findLaterDiffs(diffs.directories.get(inode.id), snapshotId).find((diff) => diff.snapshotCopy !== undefined)?.snapshotCopy
      ?? inode;
    const ownerSerial = Number((attrs.permission >> 40n) & 0x00ff_ffffn);
    const groupSerial = Number((attrs.permission >> 16n) & 0x00ff_ffffn);
    const owner = stringTable.entries.get(userStringTableMask | ownerSerial);
    const group = stringTable.entries.get(groupStringTableMask | groupSerial);
    if (owner === undefined || group === undefined) throw new IOException(`HDFS FSImage snapshot permission entry is missing: ${path}`);
    const aclEntries = reconstructAclEntries(attrs, stringTable);
    const xAttrs = reconstructXAttrs(attrs, stringTable);
    const storagePolicyId = storagePolicyIdFromXAttrs(xAttrs);
    return {
      path,
      fileId: inode.id,
      directory: true,
      permission: Number(attrs.permission & 0xffffn),
      owner,
      group,
      ...(storagePolicyId === undefined ? {} : { storagePolicyId }),
      ...(aclEntries === undefined ? {} : { aclEntries }),
      ...(xAttrs === undefined ? {} : { xAttrs }),
      namespaceQuota: attrs.namespaceQuota ?? -1n,
      spaceQuota: attrs.spaceQuota ?? -1n,
      ...(attrs.storageTypeQuotas === undefined ? {} : { storageTypeQuotas: attrs.storageTypeQuotas }),
      modificationTime: attrs.modificationTime,
      accessTime: 0n,
      replication: 0,
      blockSize: 0n,
      length: 0n,
      underConstruction: false,
      blocks: [],
    };
  }

  const fileDiffs = findLaterDiffs(diffs.files.get(inode.id), snapshotId);
  const fileDiff = fileDiffs[0];
  const attrs = fileDiffs.find((diff) => diff.snapshotCopy !== undefined)?.snapshotCopy ?? inode;
  const ownerSerial = Number((attrs.permission >> 40n) & 0x00ff_ffffn);
  const groupSerial = Number((attrs.permission >> 16n) & 0x00ff_ffffn);
  const owner = stringTable.entries.get(userStringTableMask | ownerSerial);
  const group = stringTable.entries.get(groupStringTableMask | groupSerial);
  if (owner === undefined || group === undefined) throw new IOException(`HDFS FSImage snapshot permission entry is missing: ${path}`);
  const aclEntries = reconstructAclEntries(attrs, stringTable);
  const xAttrs = reconstructXAttrs(attrs, stringTable);
  const storagePolicyId = attrs.storagePolicyId;
  const erasureCodingPolicyId = attrs.erasureCodingPolicyId;
  const blocks = fileDiffs.find((diff) => diff.blocks.length > 0)?.blocks ?? inode.blocks;
  const length = fileDiff?.fileSize ?? blocks.reduce((total, block) => total + block.numBytes, 0n);
  let offset = 0n;
  const visibleBlocks = [];
  for (const block of blocks) {
    if (offset >= length) break;
    // An append after the snapshot can make the shared last block longer than the snapshot's file.
    visibleBlocks.push({
      blockId: block.blockId,
      generationStamp: block.generationStamp,
      fileOffset: offset,
      numBytes: block.numBytes,
      complete: true,
    });
    offset += block.numBytes;
  }
  return {
    path,
    fileId: inode.id,
    directory: false,
    ...(inode.symlink === undefined ? {} : { symlink: inode.symlink }),
    permission: Number(attrs.permission & 0xffffn),
    owner,
    group,
    ...(storagePolicyId === undefined ? {} : { storagePolicyId }),
    ...(erasureCodingPolicyId === undefined ? {} : { erasureCodingPolicyId }),
    ...(aclEntries === undefined ? {} : { aclEntries }),
    ...(xAttrs === undefined ? {} : { xAttrs }),
    modificationTime: attrs.modificationTime,
    accessTime: attrs.accessTime,
    replication: attrs.replication,
    blockSize: attrs.blockSize,
    length,
    underConstruction: false,
    ...(attrs.clientName === undefined ? {} : { clientName: attrs.clientName }),
    blocks: visibleBlocks,
  };
}

function reconstructAclEntries(
  inode: Pick<ParsedFsImageInode, 'permission' | 'aclFeatureEntries'>,
  stringTable: ParsedStringTable,
): AclEntry[] | undefined {
  const packedEntries = inode.aclFeatureEntries;
  if (packedEntries === undefined || packedEntries.length === 0) return undefined;
  const featureEntries: AclEntry[] = packedEntries.map((packed) => {
    if ((packed >>> 30) !== 0) throw new IOException('HDFS FSImage ACL entry uses reserved bits');
    const permission = packed & 7;
    const typeValue = (packed >>> 3) & 3;
    const scopeValue = (packed >>> 5) & 1;
    const nameSerial = (packed >>> 6) & maximumStringSerial;
    const types = [AclEntryType.USER, AclEntryType.GROUP, AclEntryType.MASK, AclEntryType.OTHER] as const;
    const scopes = [AclEntryScope.ACCESS, AclEntryScope.DEFAULT] as const;
    const type = types[typeValue];
    const scope = scopes[scopeValue];
    if (type === undefined || scope === undefined) throw new IOException('HDFS FSImage ACL entry has an invalid type or scope');
    if (nameSerial !== 0 && type !== AclEntryType.USER && type !== AclEntryType.GROUP) {
      throw new IOException('HDFS FSImage ACL entry has a name for a nameless type');
    }
    let name: string | undefined;
    if (nameSerial !== 0) {
      const tableId = (type === AclEntryType.USER ? userStringTableMask : groupStringTableMask) | nameSerial;
      name = stringTable.entries.get(tableId);
      if (name === undefined) throw new IOException(`HDFS FSImage ACL name is missing from the string table: ${nameSerial}`);
    }
    if (scope === AclEntryScope.ACCESS
      && ((type === AclEntryType.USER && name === undefined)
        || (type === AclEntryType.MASK)
        || (type === AclEntryType.OTHER))) {
      throw new IOException('HDFS FSImage ACL feature redundantly stores permission bits');
    }
    return { scope, type, permission, ...(name === undefined ? {} : { name }) };
  });
  const access = featureEntries.filter((entry) => entry.scope === AclEntryScope.ACCESS);
  const defaults = featureEntries.filter((entry) => entry.scope === AclEntryScope.DEFAULT);
  const mode = Number(inode.permission & 0xffffn);
  const logical = access.length === 0
    ? [...createMinimalAcl(mode), ...defaults]
    : [
      { scope: AclEntryScope.ACCESS, type: AclEntryType.USER, permission: (mode >> 6) & 7 },
      ...access,
      { scope: AclEntryScope.ACCESS, type: AclEntryType.MASK, permission: (mode >> 3) & 7 },
      { scope: AclEntryScope.ACCESS, type: AclEntryType.OTHER, permission: mode & 7 },
      ...defaults,
    ];
  try {
    return validateAclEntries(logical);
  } catch (error) {
    throw new IOException('HDFS FSImage ACL feature is invalid', { cause: error });
  }
}

function reconstructXAttrs(
  inode: Pick<ParsedFsImageInode, 'xAttrEntries'>,
  stringTable: ParsedStringTable,
): XAttr[] | undefined {
  const packedEntries = inode.xAttrEntries;
  if (packedEntries === undefined || packedEntries.length === 0) return undefined;
  const seen = new Set<string>();
  return packedEntries.map(({ name: packed, value }): XAttr => {
    if ((packed & 0x1f) !== 0) throw new IOException('HDFS FSImage XAttr uses reserved bits');
    const namespaceOrdinal = ((packed >>> 30) & 3) | (((packed >>> 5) & 1) << 2);
    let namespace: XAttrNamespace | undefined = protoToXAttrNamespace[namespaceOrdinal];
    const nameSerial = (packed >>> 6) & maximumStringSerial;
    if (namespace === undefined || nameSerial === 0) {
      throw new IOException('HDFS FSImage XAttr has an invalid namespace or name serial');
    }
    const attrName = stringTable.entries.get(xAttrStringTableMask | nameSerial);
    if (attrName === undefined) throw new IOException(`HDFS FSImage XAttr name is missing from the string table: ${nameSerial}`);
    if (namespace === XAttrNamespace.SYSTEM || namespace === XAttrNamespace.SECURITY) {
      // Older versions wrote these two the wrong way round. HDFS has a single attribute in the security namespace.
      namespace = attrName === 'hdfs.unreadable.by.superuser' ? XAttrNamespace.SECURITY : XAttrNamespace.SYSTEM;
    }
    const xAttr = validateXAttr({ namespace, name: attrName, ...(value === undefined ? {} : { value }) });
    const key = `${xAttr.namespace}\0${xAttr.name}`;
    if (seen.has(key)) throw new IOException(`HDFS FSImage inode has a duplicate XAttr: ${xAttr.namespace}.${xAttr.name}`);
    seen.add(key);
    return xAttr;
  });
}

function storagePolicyIdFromXAttrs(xAttrs: readonly XAttr[] | undefined): number | undefined {
  const policy = xAttrs?.find((xAttr) => xAttr.namespace === XAttrNamespace.SYSTEM
    && xAttr.name === HDFS_STORAGE_POLICY_XATTR_NAME);
  if (policy === undefined) return undefined;
  if (policy.value === undefined || policy.value.length !== 1) {
    throw new IOException('HDFS FSImage storage policy XAttr must contain exactly one policy ID byte');
  }
  const policyId = policy.value[0]!;
  if (policyId !== 0 && getHdfsBlockStoragePolicy(policyId) === undefined) {
    throw new IOException(`HDFS FSImage directory has an unknown storage policy ID: ${policyId}`);
  }
  return policyId === 0 ? undefined : policyId;
}

function decodeFsImageName(bytes: Buffer, description: string): string {
  let name: string;
  try {
    name = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
  } catch (error) {
    throw new IOException(`HDFS FSImage ${description} has an invalid UTF-8 name`, { cause: error });
  }
  if (name.length === 0 || name.includes('/') || name.includes('\0') || name === '.' || name === '..') {
    throw new IOException(`HDFS FSImage ${description} has an invalid local name: ${name}`);
  }
  return name;
}

function reconstructNamespace(
  inodes: readonly ParsedFsImageInode[],
  directories: ReadonlyMap<bigint, readonly bigint[]>,
  filesUnderConstruction: ReadonlyMap<bigint, string>,
  stringTable: ParsedStringTable,
  allowSnapshotOrphans: boolean,
): HdfsNamespaceEntry[] {
  const byId = new Map<bigint, ParsedFsImageInode>();
  for (const inode of inodes) {
    if (byId.has(inode.id)) throw new IOException(`HDFS FSImage has a duplicate inode ID: ${inode.id}`);
    byId.set(inode.id, inode);
  }
  const root = byId.get(16385n);
  if (root === undefined || root.type !== 2 || root.name.byteLength !== 0) {
    throw new IOException('HDFS FSImage is missing the root inode');
  }
  const parentById = new Map<bigint, bigint>();
  for (const [parentId, children] of directories) {
    const parent = byId.get(parentId);
    if (parent === undefined || parent.type !== 2) throw new IOException(`HDFS FSImage directory parent is invalid: ${parentId}`);
    for (const childId of children) {
      if (!byId.has(childId) || parentById.has(childId) || childId === root.id) {
        throw new IOException(`HDFS FSImage directory child is invalid: ${childId}`);
      }
      parentById.set(childId, parentId);
    }
  }
  if (!allowSnapshotOrphans && parentById.size !== inodes.length - 1) {
    throw new IOException('HDFS FSImage contains an inode without a parent');
  }
  const decoder = new TextDecoder('utf-8', { fatal: true });
  const pathById = new Map<bigint, string>([[root.id, '/']]);
  const pending = new Set(inodes.filter((inode) => inode.id !== root.id).map((inode) => inode.id));
  while (pending.size > 0) {
    let madeProgress = false;
    for (const inodeId of pending) {
      const parentId = parentById.get(inodeId);
      const parentPath = parentId === undefined ? undefined : pathById.get(parentId);
      if (parentId === undefined || parentPath === undefined) continue;
      const inode = byId.get(inodeId)!;
      let name: string;
      try {
        name = decoder.decode(inode.name);
      } catch (error) {
        throw new IOException(`HDFS FSImage inode has an invalid UTF-8 name: ${inodeId}`, { cause: error });
      }
      if (name.length === 0 || name.includes('/') || name === '.' || name === '..') {
        throw new IOException(`HDFS FSImage inode has an invalid local name: ${inodeId}`);
      }
      pathById.set(inodeId, parentPath === '/' ? `/${name}` : `${parentPath}/${name}`);
      pending.delete(inodeId);
      madeProgress = true;
    }
    if (!madeProgress) {
      if (!allowSnapshotOrphans) throw new IOException('HDFS FSImage directory tree contains a cycle or a missing parent');
      break;
    }
  }

  const result = inodes.flatMap((inode): HdfsNamespaceEntry[] => {
    const path = pathById.get(inode.id);
    if (path === undefined) return [];
    const userSerial = Number((inode.permission >> 40n) & 0x00ff_ffffn);
    const groupSerial = Number((inode.permission >> 16n) & 0x00ff_ffffn);
    const owner = stringTable.entries.get(userStringTableMask | userSerial);
    const group = stringTable.entries.get(groupStringTableMask | groupSerial);
    if (owner === undefined || group === undefined) throw new IOException(`HDFS FSImage permission entry is missing: ${path}`);
    const aclEntries = reconstructAclEntries(inode, stringTable);
    const xAttrs = reconstructXAttrs(inode, stringTable);
    const storagePolicyId = inode.type === 2 ? storagePolicyIdFromXAttrs(xAttrs) : inode.storagePolicyId;
    const erasureCodingPolicyId = inode.type === 2 ? undefined : inode.erasureCodingPolicyId;
    const clientName = inode.clientName;
    const underConstruction = clientName !== undefined;
    const leasePath = filesUnderConstruction.get(inode.id);
    if (underConstruction !== (leasePath !== undefined) || (leasePath !== undefined && leasePath !== path)) {
      throw new IOException(`HDFS FSImage lease metadata does not match the inode: ${path}`);
    }
    let length = 0n;
    const blocks = inode.blocks.map((block, index) => {
      const complete = !underConstruction || index < inode.blocks.length - 1;
      const fileOffset = length;
      length += block.numBytes;
      return {
        blockId: block.blockId,
        generationStamp: block.generationStamp,
        fileOffset,
        numBytes: block.numBytes,
        complete,
      };
    });
    return [{
      path,
      fileId: inode.id,
      directory: inode.type === 2,
      ...(inode.symlink === undefined ? {} : { symlink: inode.symlink }),
      permission: Number(inode.permission & 0xffffn),
      owner,
      group,
      ...(storagePolicyId === undefined ? {} : { storagePolicyId }),
      ...(erasureCodingPolicyId === undefined ? {} : { erasureCodingPolicyId }),
      ...(aclEntries === undefined ? {} : { aclEntries }),
      ...(xAttrs === undefined ? {} : { xAttrs }),
      namespaceQuota: inode.namespaceQuota ?? -1n,
      spaceQuota: inode.spaceQuota ?? -1n,
      ...(inode.storageTypeQuotas === undefined ? {} : { storageTypeQuotas: inode.storageTypeQuotas }),
      modificationTime: inode.modificationTime,
      accessTime: inode.accessTime,
      replication: inode.replication,
      blockSize: inode.blockSize,
      length,
      underConstruction,
      ...(clientName === undefined ? {} : { clientName }),
      blocks,
    }];
  });
  return result;
}

function readOnlyDelimitedMessage(data: Buffer, sectionName: string): ProtobufReader {
  const sequence = new ProtobufReader(data);
  const message = sequence.readDelimitedMessage();
  if (!sequence.isAtEnd) throw new IOException(`HDFS FSImage ${sectionName} section has extra messages`);
  return message;
}

function serializeErasureCodingSection(policies: readonly HdfsErasureCodingPolicy[]): Buffer {
  const section = new ProtobufWriter();
  for (const policy of policies) section.writeMessage(1, encodeHdfsErasureCodingPolicyProto(policy));
  return section.toDelimitedBuffer();
}

function parseErasureCodingSection(data: Buffer): HdfsErasureCodingPolicy[] {
  const reader = readOnlyDelimitedMessage(data, 'ERASURE_CODING');
  const persistedPolicies: HdfsErasureCodingPolicy[] = [];
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) persistedPolicies.push(decodeHdfsErasureCodingPolicyProto(reader.readBytes(tag)));
    else reader.skipField(tag);
  }
  const validatedPersistedPolicies = validateErasureCodingPolicies(persistedPolicies);
  const policiesById = new Map(HDFS_SYSTEM_ERASURE_CODING_POLICIES.map((policy) => [policy.id, policy]));
  const systemPoliciesByName = new Map(HDFS_SYSTEM_ERASURE_CODING_POLICIES.map((policy) => [policy.name, policy]));
  for (const policy of validatedPersistedPolicies) {
    const builtInById = policiesById.get(policy.id);
    if (builtInById !== undefined && !sameErasureCodingPolicySchema(policy, builtInById)) {
      throw new IOException(`HDFS FSImage changes the schema of system erasure coding policy ${policy.name}`);
    }
    const builtInByName = systemPoliciesByName.get(policy.name);
    if (builtInByName !== undefined && builtInByName.id !== policy.id) {
      throw new IOException(`HDFS FSImage changes the ID of system erasure coding policy ${policy.name}`);
    }
    policiesById.set(policy.id, policy);
  }
  return validateErasureCodingPolicies([...policiesById.values()]);
}

function sameErasureCodingPolicySchema(
  left: HdfsErasureCodingPolicy,
  right: HdfsErasureCodingPolicy,
): boolean {
  if (left.id !== right.id || left.name !== right.name || left.cellSize !== right.cellSize
    || left.schema.codecName !== right.schema.codecName
    || left.schema.dataUnits !== right.schema.dataUnits
    || left.schema.parityUnits !== right.schema.parityUnits) return false;
  const leftOptions = Object.entries(left.schema.options ?? {}).sort(([a], [b]) => a.localeCompare(b));
  const rightOptions = Object.entries(right.schema.options ?? {}).sort(([a], [b]) => a.localeCompare(b));
  return leftOptions.length === rightOptions.length
    && leftOptions.every(([key, value], index) => key === rightOptions[index]![0] && value === rightOptions[index]![1]);
}

function validateErasureCodingPolicies(
  policies: readonly HdfsErasureCodingPolicy[],
): HdfsErasureCodingPolicy[] {
  const ids = new Set<number>();
  const names = new Set<string>();
  const validated: HdfsErasureCodingPolicy[] = [];
  for (const policy of policies) {
    let value: HdfsErasureCodingPolicy;
    try {
      value = validateHdfsErasureCodingPolicy(policy);
    } catch (error) {
      throw new IOException('HDFS FSImage has an invalid erasure coding policy', { cause: error });
    }
    if (ids.has(value.id) || names.has(value.name)) {
      throw new IOException(`HDFS FSImage has duplicate erasure coding policy ${value.name}/${value.id}`);
    }
    ids.add(value.id);
    names.add(value.name);
    validated.push(value);
  }
  return validated.sort((left, right) => left.id - right.id);
}

function validateErasureCodingReferences(
  entries: readonly Pick<HdfsNamespaceEntry, 'path' | 'directory' | 'erasureCodingPolicyId' | 'xAttrs' | 'blocks'>[],
  policies: readonly HdfsErasureCodingPolicy[],
): void {
  const policyIds = new Set(policies.map((policy) => policy.id));
  const policyNames = new Set(policies.map((policy) => policy.name));
  for (const entry of entries) {
    const id = entry.erasureCodingPolicyId;
    if (id !== undefined && id !== 0
      && (!Number.isInteger(id) || id < 1 || id > 0x7f || !policyIds.has(id) || entry.directory)) {
      throw new IOException(`HDFS FSImage entry has an unknown erasure coding policy ID: ${entry.path} (${id})`);
    }
    if (id !== undefined && id !== 0 && entry.blocks.some((block) => (
      block.blockId < initialStripedBlockId
      || (block.blockId & 0x8000_0000_0000_000fn) !== initialStripedBlockId
    ))) {
      throw new IOException(`HDFS FSImage erasure-coded file has an invalid block group ID: ${entry.path}`);
    }
    const policyXAttr = entry.xAttrs?.find((xAttr) => (
      xAttr.namespace === XAttrNamespace.SYSTEM && xAttr.name === HDFS_ERASURE_CODING_POLICY_XATTR_NAME
    ));
    if (policyXAttr !== undefined) {
      if (!entry.directory || policyXAttr.value === undefined) {
        throw new IOException(`HDFS FSImage entry has an invalid erasure coding policy XAttr: ${entry.path}`);
      }
      const policyName = decodeHdfsErasureCodingPolicyXAttrValue(policyXAttr.value);
      if (!policyNames.has(policyName) && !isHdfsReplicationPolicyName(policyName)) {
        throw new IOException(`HDFS FSImage entry has an unknown erasure coding policy: ${entry.path} (${policyName})`);
      }
    }
  }
}

function requireSection(sections: ReadonlyMap<string, Buffer>, name: string): Buffer {
  const section = sections.get(name);
  if (section === undefined) throw new IOException(`HDFS FSImage is missing the ${name} section`);
  return section;
}

function decodePackedUInt64(data: Uint8Array): bigint[] {
  const buffer = Buffer.from(data);
  const values: bigint[] = [];
  let offset = 0;
  while (offset < buffer.byteLength) {
    let value = 0n;
    let shift = 0n;
    let complete = false;
    for (let index = 0; index < 10 && offset < buffer.byteLength; index++) {
      const byte = buffer[offset++]!;
      if (index === 9 && byte > 1) throw new IOException('HDFS FSImage packed integer exceeds uint64');
      value |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) {
        complete = true;
        break;
      }
      shift += 7n;
    }
    if (!complete) throw new IOException('HDFS FSImage packed integer is truncated');
    values.push(value);
  }
  return values;
}

function readPackedOrSingleUInt32(reader: ProtobufReader, tag: ProtobufFieldTag): number[] {
  if (tag.wireType === ProtobufWireType.VARINT) return [reader.readUInt32(tag)];
  if (tag.wireType === ProtobufWireType.LENGTH_DELIMITED) {
    const values = decodePackedUInt64(reader.readBytes(tag));
    return values.map((value) => {
      if (value > 0xffff_ffffn) throw new IOException('HDFS FSImage packed uint32 exceeds uint32');
      return Number(value);
    });
  }
  reader.skipField(tag);
  return [];
}

function toSafeNumber(value: bigint, name: string): number {
  if (value > BigInt(Number.MAX_SAFE_INTEGER)) throw new IOException(`HDFS FSImage ${name} exceeds the safe integer range`);
  return Number(value);
}
