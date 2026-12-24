import { DataInputBuffer, DataOutputBuffer, IOException, Text, WritableUtils } from '../../common/io/index.js';
import { computeCrc32 } from '../../common/io/checksum.js';
import { ProtobufReader, ProtobufWriter } from '../../common/io/protobuf.js';
import { AclEntryScope, AclEntryType, validateAclEntries, type AclEntry } from '../../common/fs/acl.js';
import { validateXAttr, type XAttr, type XAttrName } from '../../common/fs/xattr.js';
import { xAttrKey } from '../../common/fs/xattr.js';
import { decodeXAttrEditLogProto, encodeXAttrEditLogProto } from '../protocol/xattr.js';
import {
  readHdfsDelegationKey, readHdfsDelegationTokenIdentifier, writeHdfsDelegationKey, writeHdfsDelegationTokenIdentifier,
} from '../protocol/delegation-token.js';
import type { HdfsDelegationTokenEdit } from './delegation-token-manager.js';
import type { HdfsCacheManagerEdit } from './cache-manager.js';
import type { HdfsRpcId } from './rpc-retry-cache.js';
import type { HdfsCacheDirectiveInfo, HdfsCachePoolInfo } from '../protocol/cache-directives.js';
import {
  createHdfsErasureCodingPolicyDefinition,
  type HdfsErasureCodingPolicy,
} from '../protocol/erasure-coding-policy.js';

const layoutVersion = -67;
const opcode = {
  add: 0,
  renameOld: 1,
  rename: 15,
  delete: 2,
  mkdir: 3,
  setReplication: 4,
  symlink: 17,
  getDelegationToken: 18,
  renewDelegationToken: 19,
  cancelDelegationToken: 20,
  updateDelegationKey: 21,
  reassignLease: 22,
  concatDelete: 16,
  createSnapshot: 26,
  deleteSnapshot: 27,
  renameSnapshot: 28,
  allowSnapshot: 29,
  disallowSnapshot: 30,
  setPermissions: 7,
  setOwner: 8,
  close: 9,
  times: 13,
  setQuota: 14,
  endLogSegment: 23,
  startLogSegment: 24,
  updateBlocks: 25,
  setGenerationStampV2: 31,
  allocateBlockId: 32,
  addBlock: 33,
  addCacheDirective: 34,
  removeCacheDirective: 35,
  addCachePool: 36,
  modifyCachePool: 37,
  removeCachePool: 38,
  modifyCacheDirective: 39,
  append: 47,
  setAcl: 40,
  setXAttr: 43,
  removeXAttr: 44,
  setStoragePolicy: 45,
  truncate: 46,
  setQuotaByStorageType: 48,
  addErasureCodingPolicy: 49,
  enableErasureCodingPolicy: 50,
  disableErasureCodingPolicy: 51,
  removeErasureCodingPolicy: 52,
} as const;

/**
 * Earlier versions of this library wrote these codes for setXAttr and removeXAttr. In Hadoop they start and finalize a
 * rolling upgrade, and such a record holds only a time.
 */
const oldXAttrOpcodes = new Map<number, number>([[41, opcode.setXAttr], [42, opcode.removeXAttr]]);
const rollingUpgradePayloadLength = 8;

export interface HdfsEditBlock {
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
}

export type HdfsNamespaceEdit = (HdfsDelegationTokenEdit | HdfsCacheManagerEdit
  | {
      readonly kind: 'mkdir';
      readonly inodeId: bigint;
      readonly path: string;
      readonly timestamp: bigint;
      readonly permission: number;
      readonly owner: string;
      readonly group: string;
      readonly aclEntries?: readonly AclEntry[];
      readonly xAttrs?: readonly XAttr[];
    }
  | {
      readonly kind: 'symlink';
      readonly inodeId: bigint;
      readonly path: string;
      readonly target: string;
      readonly modificationTime: bigint;
      readonly accessTime: bigint;
      readonly permission: number;
      readonly owner: string;
      readonly group: string;
    }
  | { readonly kind: 'delete'; readonly path: string; readonly timestamp: bigint }
  | { readonly kind: 'rename'; readonly source: string; readonly destination: string; readonly timestamp: bigint }
  | {
      readonly kind: 'rename2';
      readonly source: string;
      readonly destination: string;
      readonly timestamp: bigint;
      readonly overwrite: boolean;
      readonly moveToTrash: boolean;
    }
  | { readonly kind: 'concat'; readonly target: string; readonly sources: readonly string[]; readonly timestamp: bigint }
  | { readonly kind: 'setPermission'; readonly path: string; readonly permission: number }
  | { readonly kind: 'setOwner'; readonly path: string; readonly owner: string; readonly group: string }
  | { readonly kind: 'setReplication'; readonly path: string; readonly replication: number }
  | { readonly kind: 'setTimes'; readonly path: string; readonly modificationTime: bigint; readonly accessTime: bigint }
  | { readonly kind: 'setQuota'; readonly path: string; readonly namespaceQuota: bigint; readonly spaceQuota: bigint }
  | { readonly kind: 'setQuotaByStorageType'; readonly path: string; readonly storageType: number; readonly quota: bigint }
  | { readonly kind: 'setStoragePolicy'; readonly path: string; readonly policyId: number }
  | { readonly kind: 'addErasureCodingPolicy'; readonly policy: HdfsErasureCodingPolicy }
  | { readonly kind: 'enableErasureCodingPolicy' | 'disableErasureCodingPolicy' | 'removeErasureCodingPolicy'; readonly name: string }
  | { readonly kind: 'setAcl'; readonly path: string; readonly entries: readonly AclEntry[] }
  | { readonly kind: 'setXAttr'; readonly path: string; readonly xAttrs: readonly XAttr[] }
  | { readonly kind: 'removeXAttr'; readonly path: string; readonly xAttrs: readonly XAttrName[] }
  | {
      readonly kind: 'truncate';
      readonly path: string;
      readonly clientName: string;
      readonly clientMachine: string;
      readonly newLength: bigint;
      readonly timestamp: bigint;
      readonly truncateBlock?: HdfsEditBlock;
    }
  | { readonly kind: 'allowSnapshot'; readonly snapshotRoot: string }
  | { readonly kind: 'disallowSnapshot'; readonly snapshotRoot: string }
  | { readonly kind: 'createSnapshot'; readonly snapshotRoot: string; readonly snapshotName: string; readonly modificationTime: bigint }
  | { readonly kind: 'deleteSnapshot'; readonly snapshotRoot: string; readonly snapshotName: string; readonly modificationTime: bigint }
  | {
      readonly kind: 'renameSnapshot';
      readonly snapshotRoot: string;
      readonly oldName: string;
      readonly newName: string;
      readonly modificationTime: bigint;
    }
  | {
      readonly kind: 'add';
      readonly inodeId: bigint;
      readonly path: string;
      readonly replication: number;
      readonly modificationTime: bigint;
      readonly accessTime: bigint;
      readonly blockSize: bigint;
      readonly blocks: readonly HdfsEditBlock[];
      readonly owner: string;
      readonly group: string;
      readonly permission: number;
      readonly clientName: string;
      readonly clientMachine: string;
      readonly overwrite: boolean;
      readonly storagePolicyId?: number;
      readonly erasureCodingPolicyId?: number;
      readonly aclEntries?: readonly AclEntry[];
      readonly xAttrs?: readonly XAttr[];
    }
  | {
      readonly kind: 'close';
      readonly path: string;
      readonly replication: number;
      readonly modificationTime: bigint;
      readonly accessTime: bigint;
      readonly blockSize: bigint;
      readonly blocks: readonly HdfsEditBlock[];
      readonly owner: string;
      readonly group: string;
      readonly permission: number;
    }
  | {
      readonly kind: 'append';
      readonly path: string;
      readonly clientName: string;
      readonly clientMachine: string;
      readonly newBlock: boolean;
    }
  | {
      readonly kind: 'reassignLease';
      readonly path: string;
      readonly leaseHolder: string;
      readonly newHolder: string;
    }
  | { readonly kind: 'allocateBlockId'; readonly blockId: bigint }
  | { readonly kind: 'setGenerationStampV2'; readonly generationStamp: bigint }
  | {
      readonly kind: 'addBlock';
      readonly path: string;
      readonly penultimateBlock: HdfsEditBlock | undefined;
      readonly lastBlock: HdfsEditBlock;
    }
  | { readonly kind: 'updateBlocks'; readonly path: string; readonly blocks: readonly HdfsEditBlock[] }) & { readonly rpc?: HdfsRpcId };

export interface HdfsEditSnapshotEntry {
  readonly path: string;
  readonly fileId: string;
  readonly directory: boolean;
  readonly symlink?: string;
  readonly permission: number;
  readonly owner: string;
  readonly group: string;
  readonly storagePolicyId?: number;
  readonly erasureCodingPolicyId?: number;
  readonly aclEntries?: readonly AclEntry[];
  readonly xAttrs?: readonly XAttr[];
  readonly modificationTime: string;
  readonly accessTime: string;
  readonly replication: number;
  readonly blockSize: string;
  readonly length: string;
  readonly underConstruction: boolean;
  readonly clientName?: string;
  readonly clientMachine?: string;
  readonly clientNewBlock?: boolean;
  readonly blocks: readonly {
    readonly blockId: string;
    readonly generationStamp: string;
    readonly fileOffset: string;
    readonly numBytes: string;
    readonly complete: boolean;
  }[];
}

export interface HdfsEditSnapshot {
  readonly entries: readonly HdfsEditSnapshotEntry[];
}

export interface HdfsEditLogRecord {
  readonly transactionId: bigint;
  readonly opcode: number;
  readonly kind?: 'startLogSegment' | 'endLogSegment';
  readonly operation?: HdfsNamespaceEdit;
}

export interface HdfsEditLogReadResult {
  readonly records: readonly HdfsEditLogRecord[];
  readonly validLength: number;
  readonly incompleteTail: boolean;
}

export function createHdfsEditLogHeader(): Buffer {
  const output = new DataOutputBuffer(8);
  output.writeInt(layoutVersion);
  output.writeInt(0);
  return output.toBuffer();
}

export function encodeHdfsEditLogSegmentStart(transactionId: bigint): Buffer {
  return encodeRecord(opcode.startLogSegment, transactionId, () => undefined);
}

export function encodeHdfsEditLogOperation(transactionId: bigint, operation: HdfsNamespaceEdit): Buffer {
  switch (operation.kind) {
    case 'addCacheDirective':
    case 'modifyCacheDirective':
      return encodeRecord(opcode[operation.kind], transactionId, (out) => {
        writeCacheDirectiveInfo(out, operation.info);
        writeRpcIds(out, operation.rpc);
      });
    case 'removeCacheDirective':
      return encodeRecord(opcode.removeCacheDirective, transactionId, (out) => {
        out.writeLong(operation.id);
        writeRpcIds(out, operation.rpc);
      });
    case 'addCachePool':
    case 'modifyCachePool':
      return encodeRecord(opcode[operation.kind], transactionId, (out) => {
        writeCachePoolInfo(out, operation.info);
        writeRpcIds(out, operation.rpc);
      });
    case 'removeCachePool':
      return encodeRecord(opcode.removeCachePool, transactionId, (out) => {
        writeHdfsString(out, operation.poolName);
        writeRpcIds(out, operation.rpc);
      });
    case 'getDelegationToken':
    case 'renewDelegationToken':
      return encodeRecord(opcode[operation.kind], transactionId, (out) => {
        writeHdfsDelegationTokenIdentifier(out, operation.identifier);
        out.writeLong(operation.expiryDate);
      });
    case 'cancelDelegationToken':
      return encodeRecord(opcode.cancelDelegationToken, transactionId, (out) => {
        writeHdfsDelegationTokenIdentifier(out, operation.identifier);
      });
    case 'updateDelegationKey':
      return encodeRecord(opcode.updateDelegationKey, transactionId, (out) => writeHdfsDelegationKey(out, operation.key));
    case 'mkdir':
      return encodeRecord(opcode.mkdir, transactionId, (out) => {
        out.writeLong(operation.inodeId);
        writeHdfsString(out, operation.path);
        out.writeLong(operation.timestamp);
        out.writeLong(operation.timestamp);
        Text.writeString(out, operation.owner);
        Text.writeString(out, operation.group);
        out.writeShort(operation.permission);
        writeEditLogAclEntries(out, operation.aclEntries);
        out.write(encodeXAttrEditLogProto(undefined, operation.xAttrs ?? []));
      });
    case 'symlink':
      return encodeRecord(opcode.symlink, transactionId, (out) => {
        out.writeLong(operation.inodeId);
        writeHdfsString(out, operation.path);
        writeHdfsString(out, operation.target);
        out.writeLong(operation.modificationTime);
        out.writeLong(operation.accessTime);
        writePermissionStatus(out, operation.owner, operation.group, operation.permission);
        writeRpcIds(out, operation.rpc);
      });
    case 'delete':
      return encodeRecord(opcode.delete, transactionId, (out) => {
        writeHdfsString(out, operation.path);
        out.writeLong(operation.timestamp);
        writeRpcIds(out, operation.rpc);
      });
    case 'rename':
      return encodeRecord(opcode.renameOld, transactionId, (out) => {
        writeHdfsString(out, operation.source);
        writeHdfsString(out, operation.destination);
        out.writeLong(operation.timestamp);
        writeRpcIds(out, operation.rpc);
      });
    case 'rename2':
      return encodeRecord(opcode.rename, transactionId, (out) => {
        writeHdfsString(out, operation.source);
        writeHdfsString(out, operation.destination);
        out.writeLong(operation.timestamp);
        const options = [
          ...(operation.overwrite ? [1] : []),
          ...(operation.moveToTrash ? [2] : []),
        ];
        if (options.length === 0) options.push(0);
        out.writeInt(options.length);
        for (const option of options) out.writeByte(option);
        writeRpcIds(out, operation.rpc);
      });
    case 'concat':
      if (operation.sources.length === 0 || operation.sources.length > 1_048_576) {
        throw new RangeError(`Invalid HDFS concat source count: ${operation.sources.length}`);
      }
      return encodeRecord(opcode.concatDelete, transactionId, (out) => {
        writeHdfsString(out, operation.target);
        out.writeInt(operation.sources.length);
        for (const source of operation.sources) writeHdfsString(out, source);
        out.writeLong(operation.timestamp);
        writeRpcIds(out, operation.rpc);
      });
    case 'setPermission':
      return encodeRecord(opcode.setPermissions, transactionId, (out) => {
        writeHdfsString(out, operation.path);
        out.writeShort(operation.permission);
      });
    case 'setOwner':
      return encodeRecord(opcode.setOwner, transactionId, (out) => {
        writeHdfsString(out, operation.path);
        writeHdfsString(out, operation.owner);
        writeHdfsString(out, operation.group);
      });
    case 'setReplication':
      return encodeRecord(opcode.setReplication, transactionId, (out) => {
        writeHdfsString(out, operation.path);
        out.writeShort(operation.replication);
      });
    case 'setTimes':
      return encodeRecord(opcode.times, transactionId, (out) => {
        writeHdfsString(out, operation.path);
        out.writeLong(operation.modificationTime);
        out.writeLong(operation.accessTime);
      });
    case 'setQuota':
      return encodeRecord(opcode.setQuota, transactionId, (out) => {
        writeHdfsString(out, operation.path);
        out.writeLong(operation.namespaceQuota);
        out.writeLong(operation.spaceQuota);
      });
    case 'setQuotaByStorageType':
      return encodeRecord(opcode.setQuotaByStorageType, transactionId, (out) => {
        writeHdfsString(out, operation.path);
        out.writeInt(storageTypeToEditLogOrdinal(operation.storageType));
        out.writeLong(operation.quota);
      });
    case 'setStoragePolicy':
      return encodeRecord(opcode.setStoragePolicy, transactionId, (out) => {
        writeHdfsString(out, operation.path);
        out.writeByte(operation.policyId);
      });
    case 'addErasureCodingPolicy':
      return encodeRecord(opcode.addErasureCodingPolicy, transactionId, (out) => {
        const { schema, cellSize } = operation.policy;
        writeHdfsString(out, schema.codecName);
        out.writeInt(schema.dataUnits);
        out.writeInt(schema.parityUnits);
        out.writeInt(cellSize);
        const options = Object.entries(schema.options ?? {});
        out.writeInt(options.length);
        for (const [key, value] of options) {
          writeHdfsString(out, key);
          writeHdfsString(out, value);
        }
        writeRpcIds(out, operation.rpc);
      });
    case 'enableErasureCodingPolicy':
    case 'disableErasureCodingPolicy':
    case 'removeErasureCodingPolicy':
      return encodeRecord(opcode[operation.kind], transactionId, (out) => {
        writeHdfsString(out, operation.name);
        writeRpcIds(out, operation.rpc);
      });
    case 'setAcl':
      return encodeRecord(opcode.setAcl, transactionId, (out) => {
        const aclEdit = new ProtobufWriter().writeString(1, operation.path);
        for (const entry of operation.entries) aclEdit.writeMessage(2, serializeAclEntry(entry));
        out.write(aclEdit.toDelimitedBuffer());
      });
    case 'setXAttr':
      return encodeRecord(opcode.setXAttr, transactionId, (out) => {
        out.write(encodeXAttrEditLogProto(operation.path, operation.xAttrs));
        writeRpcIds(out, operation.rpc);
      });
    case 'removeXAttr':
      return encodeRecord(opcode.removeXAttr, transactionId, (out) => {
        out.write(encodeXAttrEditLogProto(operation.path, operation.xAttrs.map((xAttr) => ({ ...xAttr }))));
        writeRpcIds(out, operation.rpc);
      });
    case 'truncate':
      return encodeRecord(opcode.truncate, transactionId, (out) => {
        writeHdfsString(out, operation.path);
        writeHdfsString(out, operation.clientName);
        writeHdfsString(out, operation.clientMachine);
        out.writeLong(operation.newLength);
        out.writeLong(operation.timestamp);
        writeCompactBlockArray(out, operation.truncateBlock === undefined ? [] : [operation.truncateBlock]);
      });
    case 'allowSnapshot':
      return encodeRecord(opcode.allowSnapshot, transactionId, (out) => writeHdfsString(out, operation.snapshotRoot));
    case 'disallowSnapshot':
      return encodeRecord(opcode.disallowSnapshot, transactionId, (out) => writeHdfsString(out, operation.snapshotRoot));
    case 'createSnapshot':
      return encodeRecord(opcode.createSnapshot, transactionId, (out) => {
        writeHdfsString(out, operation.snapshotRoot);
        writeHdfsString(out, operation.snapshotName);
        out.writeLong(operation.modificationTime);
        writeRpcIds(out, operation.rpc);
      });
    case 'deleteSnapshot':
      return encodeRecord(opcode.deleteSnapshot, transactionId, (out) => {
        writeHdfsString(out, operation.snapshotRoot);
        writeHdfsString(out, operation.snapshotName);
        out.writeLong(operation.modificationTime);
        writeRpcIds(out, operation.rpc);
      });
    case 'renameSnapshot':
      return encodeRecord(opcode.renameSnapshot, transactionId, (out) => {
        writeHdfsString(out, operation.snapshotRoot);
        writeHdfsString(out, operation.oldName);
        writeHdfsString(out, operation.newName);
        out.writeLong(operation.modificationTime);
        writeRpcIds(out, operation.rpc);
      });
    case 'add':
      return encodeRecord(opcode.add, transactionId, (out) => {
        out.writeLong(operation.inodeId);
        writeHdfsString(out, operation.path);
        out.writeShort(operation.replication);
        out.writeLong(operation.modificationTime);
        out.writeLong(operation.accessTime);
        out.writeLong(operation.blockSize);
        writeRawBlockArray(out, operation.blocks);
        writePermissionStatus(out, operation.owner, operation.group, operation.permission);
        writeEditLogAclEntries(out, operation.aclEntries);
        out.write(encodeXAttrEditLogProto(undefined, operation.xAttrs ?? []));
        writeHdfsString(out, operation.clientName);
        writeHdfsString(out, operation.clientMachine);
        out.writeBoolean(operation.overwrite);
        out.writeByte(operation.storagePolicyId ?? 0);
        out.writeByte(operation.erasureCodingPolicyId ?? 0);
        writeRpcIds(out, operation.rpc);
      });
    case 'close':
      return encodeRecord(opcode.close, transactionId, (out) => {
        out.writeLong(0n);
        writeHdfsString(out, operation.path);
        out.writeShort(operation.replication);
        out.writeLong(operation.modificationTime);
        out.writeLong(operation.accessTime);
        out.writeLong(operation.blockSize);
        writeRawBlockArray(out, operation.blocks);
        writePermissionStatus(out, operation.owner, operation.group, operation.permission);
      });
    case 'append':
      return encodeRecord(opcode.append, transactionId, (out) => {
        writeHdfsString(out, operation.path);
        writeHdfsString(out, operation.clientName);
        writeHdfsString(out, operation.clientMachine);
        out.writeBoolean(operation.newBlock);
        writeRpcIds(out, operation.rpc);
      });
    case 'reassignLease':
      return encodeRecord(opcode.reassignLease, transactionId, (out) => {
        writeHdfsString(out, operation.leaseHolder);
        writeHdfsString(out, operation.path);
        writeHdfsString(out, operation.newHolder);
      });
    case 'allocateBlockId':
      return encodeRecord(opcode.allocateBlockId, transactionId, (out) => writeBlockId(out, operation.blockId));
    case 'setGenerationStampV2':
      return encodeRecord(opcode.setGenerationStampV2, transactionId, (out) => out.writeLong(operation.generationStamp));
    case 'addBlock':
      return encodeRecord(opcode.addBlock, transactionId, (out) => {
        writeHdfsString(out, operation.path);
        writeCompactBlockArray(out, operation.penultimateBlock === undefined
          ? [operation.lastBlock]
          : [operation.penultimateBlock, operation.lastBlock]);
        writeRpcIds(out, operation.rpc);
      });
    case 'updateBlocks':
      return encodeRecord(opcode.updateBlocks, transactionId, (out) => {
        writeHdfsString(out, operation.path);
        writeCompactBlockArray(out, operation.blocks);
        writeRpcIds(out, operation.rpc);
      });
  }
}

/**
 * Reads the records of an edit log. A log that was still being written when the NameNode stopped can end in bytes that
 * never reached the disk. With `allowDamagedTail` such an ending counts as incomplete if no valid record follows it.
 */
export function readHdfsEditLog(data: Uint8Array, allowDamagedTail = false): HdfsEditLogReadResult {
  const bytes = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  if (bytes.byteLength < 8 || (allowDamagedTail && bytes.every((byte) => byte === 0))) {
    return { records: [], validLength: 0, incompleteTail: true };
  }
  const foundLayoutVersion = bytes.readInt32BE(0);
  if (foundLayoutVersion !== layoutVersion) {
    throw new IOException(`Unsupported HDFS edit log layout version: ${foundLayoutVersion}`);
  }
  const flagsLength = bytes.readInt32BE(4);
  if (flagsLength !== 0) throw new IOException(`Unsupported HDFS edit log feature flag section length: ${flagsLength}`);

  const records: HdfsEditLogRecord[] = [];
  let offset = 8;
  const isDamagedTail = (): boolean => allowDamagedTail && !hasValidRecordAfter(bytes, offset);
  while (offset < bytes.byteLength) {
    if (bytes.readInt8(offset) === -1) {
      for (let index = offset; index < bytes.byteLength; index += 1) {
        if (bytes[index] !== 0xff) throw new IOException(`Invalid HDFS edit log terminator padding at byte ${index}`);
      }
      return { records, validLength: bytes.byteLength, incompleteTail: false };
    }
    if (bytes.byteLength - offset < 13) {
      return { records, validLength: offset, incompleteTail: true };
    }
    const recordOpcode = bytes.readInt8(offset);
    const recordLength = bytes.readInt32BE(offset + 1);
    if (recordLength < 12) {
      if (isDamagedTail()) return { records, validLength: offset, incompleteTail: true };
      throw new IOException(`Invalid HDFS edit log record length: ${recordLength}`);
    }
    const recordEnd = offset + recordLength + 5;
    if (recordEnd > bytes.byteLength) {
      return { records, validLength: offset, incompleteTail: true };
    }
    const expectedChecksum = bytes.readUInt32BE(recordEnd - 4);
    // Hadoop's length excludes the opcode and checksum; CRC covers everything before the checksum.
    const actualChecksum = computeCrc32(bytes.subarray(offset, recordEnd - 4));
    if (actualChecksum !== expectedChecksum) {
      if (isDamagedTail()) return { records, validLength: offset, incompleteTail: true };
      throw new IOException(`HDFS edit log checksum mismatch at byte ${offset}`);
    }
    const transactionId = bytes.readBigInt64BE(offset + 5);
    if (transactionId < 0n) throw new IOException(`Invalid negative HDFS edit log transaction ID: ${transactionId}`);
    const payload = new DataInputBuffer(bytes.subarray(offset + 13, recordEnd - 4));
    const record = readRecord(recordOpcode, transactionId, payload);
    if ((record.operation !== undefined || record.kind !== undefined) && payload.available() !== 0) {
      throw new IOException(`HDFS edit log opcode ${recordOpcode} has ${payload.available()} trailing payload bytes`);
    }
    records.push(record);
    offset = recordEnd;
  }
  return { records, validLength: offset, incompleteTail: false };
}

function hasValidRecordAfter(bytes: Buffer, damagedOffset: number): boolean {
  for (let offset = damagedOffset + 1; offset + 17 <= bytes.byteLength; offset += 1) {
    const recordEnd = offset + bytes.readInt32BE(offset + 1) + 5;
    if (recordEnd < offset + 17 || recordEnd > bytes.byteLength) continue;
    if (computeCrc32(bytes.subarray(offset, recordEnd - 4)) === bytes.readUInt32BE(recordEnd - 4)) return true;
  }
  return false;
}

export function deriveHdfsNamespaceEdits(before: HdfsEditSnapshot, after: HdfsEditSnapshot): readonly HdfsNamespaceEdit[] | undefined {
  const oldById = new Map(before.entries.map((entry) => [entry.fileId, entry]));
  const newById = new Map(after.entries.map((entry) => [entry.fileId, entry]));
  const added = after.entries.filter((entry) => !oldById.has(entry.fileId));
  const removed = before.entries.filter((entry) => !newById.has(entry.fileId));
  const moved = before.entries.flatMap((oldEntry) => {
    const newEntry = newById.get(oldEntry.fileId);
    return newEntry !== undefined && oldEntry.path !== newEntry.path ? [{ oldEntry, newEntry }] : [];
  });
  if (moved.length > 0) {
    if (added.length > 0 || removed.length > 0) return undefined;
    const newPaths = new Map(moved.map(({ oldEntry, newEntry }) => [oldEntry.path, newEntry.path]));
    const roots = moved.filter(({ oldEntry, newEntry }) => (
      `${newPaths.get(pathParent(oldEntry.path))}/${oldEntry.path.slice(pathParent(oldEntry.path).length + 1)}` !== newEntry.path));
    if (roots.length !== 1) return undefined;
    const root = roots[0]!;
    const source = root.oldEntry.path;
    const destination = root.newEntry.path;
    if (moved.some(({ oldEntry, newEntry }) => (
      newEntry.path !== `${destination}${oldEntry.path.slice(source.length)}`
      || !sameEntryExceptPath(oldEntry, newEntry)
    ))) return undefined;
    const parentPaths = new Set([pathParent(source), pathParent(destination)]);
    const parentEntries = new Map<string, HdfsEditSnapshotEntry>();
    for (const parentPath of parentPaths) {
      const oldParent = before.entries.find((entry) => entry.path === parentPath);
      if (oldParent === undefined || !oldParent.directory) return undefined;
      const currentParent = newById.get(oldParent.fileId);
      if (currentParent === undefined || !currentParent.directory) return undefined;
      parentEntries.set(parentPath, currentParent);
    }
    const timestamp = BigInt(parentEntries.get(pathParent(source))!.modificationTime);
    if ([...parentEntries.values()].some((entry) => BigInt(entry.modificationTime) !== timestamp)) return undefined;
    const movedIds = new Set(moved.map(({ oldEntry }) => oldEntry.fileId));
    for (const oldEntry of before.entries) {
      if (movedIds.has(oldEntry.fileId)) continue;
      const current = newById.get(oldEntry.fileId);
      if (current === undefined) return undefined;
      if (parentPaths.has(oldEntry.path)) {
        if (!sameEntryExceptModificationTime(oldEntry, current)) return undefined;
      } else if (!sameEntry(oldEntry, current)) {
        return undefined;
      }
    }
    return [{ kind: 'rename', source, destination, timestamp }];
  }

  if (added.length > 0) {
    const directories = added.filter((entry) => entry.directory);
    const symlinks = added.filter((entry) => !entry.directory && entry.symlink !== undefined);
    const files = added.filter((entry) => !entry.directory && entry.symlink === undefined);
    const overwrite = files.length === 1 && removed.length === 1
      && !removed[0]!.directory && removed[0]!.symlink === undefined && removed[0]!.path === files[0]!.path;
    if ((removed.length > 0 && !overwrite) || files.length > 1 || symlinks.length > 1
      || (files.length > 0 && symlinks.length > 0)
      || directories.some((entry) => !isEmptyDirectory(entry))) {
      return undefined;
    }
    const orderedDirectories = [...directories]
      .sort((left, right) => pathDepth(left.path) - pathDepth(right.path) || left.path.localeCompare(right.path));
    const expectedModificationTimes = new Map(
      before.entries.map((entry) => [entry.path, BigInt(entry.modificationTime)]),
    );
    const modifiedParentPaths = new Set<string>();
    for (const child of [...orderedDirectories, ...files, ...symlinks]) {
      const parentPath = pathParent(child.path);
      const parentModificationTime = expectedModificationTimes.get(parentPath);
      if (parentModificationTime === undefined) return undefined;
      const childTimestamp = BigInt(child.modificationTime);
      modifiedParentPaths.add(parentPath);
      expectedModificationTimes.set(
        parentPath,
        parentModificationTime > childTimestamp ? parentModificationTime : childTimestamp,
      );
      if (child.directory) expectedModificationTimes.set(child.path, childTimestamp);
    }
    if (before.entries.some((entry) => {
      if (overwrite && entry.fileId === removed[0]!.fileId) return false;
      const current = newById.get(entry.fileId);
      if (current === undefined) return true;
      if (modifiedParentPaths.has(entry.path)) {
        const expectedModificationTime = expectedModificationTimes.get(entry.path);
        return expectedModificationTime === undefined
          || !sameEntryExceptModificationTime(entry, current)
          || BigInt(current.modificationTime) !== expectedModificationTime;
      }
      return !sameEntry(entry, current);
    })) return undefined;
    if (orderedDirectories.some((entry) => (
      expectedModificationTimes.get(entry.path) !== BigInt(entry.modificationTime)
    ))) return undefined;
    const edits: HdfsNamespaceEdit[] = orderedDirectories.map((entry) => ({
      kind: 'mkdir' as const,
      inodeId: BigInt(entry.fileId),
      path: entry.path,
      timestamp: BigInt(entry.modificationTime),
      permission: entry.permission,
      owner: entry.owner,
      group: entry.group,
      ...(entry.aclEntries === undefined ? {} : { aclEntries: entry.aclEntries }),
      ...(entry.xAttrs === undefined ? {} : { xAttrs: entry.xAttrs }),
    }));
    if (files.length === 1) {
      const file = files[0]!;
      if (!file.underConstruction || file.clientName === undefined) return undefined;
      edits.push({
        kind: 'add',
        inodeId: BigInt(file.fileId),
        path: file.path,
        replication: file.replication,
        modificationTime: BigInt(file.modificationTime),
        accessTime: BigInt(file.accessTime),
        blockSize: BigInt(file.blockSize),
        blocks: toEditBlocks(file.blocks),
        owner: file.owner,
        group: file.group,
        permission: file.permission,
        clientName: file.clientName,
        clientMachine: file.clientMachine ?? '',
        overwrite,
        ...(file.storagePolicyId === undefined || file.storagePolicyId === 0 ? {} : { storagePolicyId: file.storagePolicyId }),
        ...(file.erasureCodingPolicyId === undefined || file.erasureCodingPolicyId === 0
          ? {} : { erasureCodingPolicyId: file.erasureCodingPolicyId }),
        ...(file.aclEntries === undefined ? {} : { aclEntries: file.aclEntries }),
        ...(file.xAttrs === undefined ? {} : { xAttrs: file.xAttrs }),
      });
    }
    if (symlinks.length === 1) {
      const symlink = symlinks[0]!;
      if (symlink.symlink === undefined || symlink.underConstruction || symlink.blocks.length > 0) return undefined;
      edits.push({
        kind: 'symlink',
        inodeId: BigInt(symlink.fileId),
        path: symlink.path,
        target: symlink.symlink,
        modificationTime: BigInt(symlink.modificationTime),
        accessTime: BigInt(symlink.accessTime),
        permission: symlink.permission,
        owner: symlink.owner,
        group: symlink.group,
      });
    }
    return edits;
  }

  if (removed.length > 0) {
    const removedPaths = new Set(removed.map((entry) => entry.path));
    const roots = removed.filter((entry) => !removedPaths.has(pathParent(entry.path)));
    const parentPaths = new Set(roots.map((entry) => pathParent(entry.path)));
    const parentByPath = new Map<string, HdfsEditSnapshotEntry>();
    for (const parentPath of parentPaths) {
      const oldParent = before.entries.find((entry) => entry.path === parentPath);
      if (oldParent === undefined || !oldParent.directory) return undefined;
      const currentParent = newById.get(oldParent.fileId);
      if (currentParent === undefined || !currentParent.directory
        || !sameEntryExceptModificationTime(oldParent, currentParent)) return undefined;
      parentByPath.set(parentPath, currentParent);
    }
    const removedIds = new Set(removed.map((entry) => entry.fileId));
    for (const oldEntry of before.entries) {
      if (removedIds.has(oldEntry.fileId)) continue;
      const current = newById.get(oldEntry.fileId);
      if (current === undefined) return undefined;
      if (parentPaths.has(oldEntry.path)) {
        if (!sameEntryExceptModificationTime(oldEntry, current)) return undefined;
      } else if (!sameEntry(oldEntry, current)) {
        return undefined;
      }
    }
    return roots
      .sort((left, right) => left.path.localeCompare(right.path))
      .map((entry) => ({
        kind: 'delete' as const,
        path: entry.path,
        timestamp: BigInt(parentByPath.get(pathParent(entry.path))!.modificationTime),
      }));
  }

  const metadataEdits: HdfsNamespaceEdit[] = [];
  let lifecycleEdits: readonly HdfsNamespaceEdit[] | undefined;
  for (const current of after.entries) {
    const previous = oldById.get(current.fileId);
    if (previous === undefined || previous.path !== current.path) return undefined;
    if (sameEntry(previous, current)) continue;
    if (!sameEntryExceptMetadata(previous, current)) {
      if (lifecycleEdits !== undefined || metadataEdits.length > 0) return undefined;
      lifecycleEdits = deriveFileLifecycleEdits(previous, current);
      if (lifecycleEdits === undefined) return undefined;
      continue;
    }
    if (previous.permission !== current.permission) {
      metadataEdits.push({ kind: 'setPermission', path: current.path, permission: current.permission });
    }
    if ((previous.storagePolicyId ?? 0) !== (current.storagePolicyId ?? 0)) {
      metadataEdits.push({ kind: 'setStoragePolicy', path: current.path, policyId: current.storagePolicyId ?? 0 });
    }
    if (previous.owner !== current.owner || previous.group !== current.group) {
      metadataEdits.push({
        kind: 'setOwner',
        path: current.path,
        owner: previous.owner === current.owner ? '' : current.owner,
        group: previous.group === current.group ? '' : current.group,
      });
    }
    if (previous.modificationTime !== current.modificationTime || previous.accessTime !== current.accessTime) {
      metadataEdits.push({
        kind: 'setTimes',
        path: current.path,
        modificationTime: BigInt(current.modificationTime),
        accessTime: BigInt(current.accessTime),
      });
    }
    if (!sameAclEntries(previous.aclEntries, current.aclEntries)) {
      metadataEdits.push({ kind: 'setAcl', path: current.path, entries: current.aclEntries ?? [] });
    }
    const previousXAttrs = previous.xAttrs ?? [];
    const currentXAttrs = current.xAttrs ?? [];
    const currentXAttrsByKey = new Map(currentXAttrs.map((xAttr) => [xAttrKey(xAttr), xAttr] as const));
    const previousXAttrsByKey = new Map(previousXAttrs.map((xAttr) => [xAttrKey(xAttr), xAttr] as const));
    const xAttrsToSet = currentXAttrs.filter((xAttr) => {
      const existing = previousXAttrsByKey.get(xAttrKey(xAttr));
      return existing === undefined || !sameXAttr(existing, xAttr);
    });
    const xAttrsToRemove = previousXAttrs
      .filter((xAttr) => !currentXAttrsByKey.has(xAttrKey(xAttr)))
      .map(({ namespace, name }) => ({ namespace, name }));
    if (xAttrsToSet.length > 0) metadataEdits.push({ kind: 'setXAttr', path: current.path, xAttrs: xAttrsToSet });
    if (xAttrsToRemove.length > 0) metadataEdits.push({ kind: 'removeXAttr', path: current.path, xAttrs: xAttrsToRemove });
  }
  if (lifecycleEdits !== undefined && metadataEdits.length > 0) return undefined;
  return lifecycleEdits ?? metadataEdits;
}

function encodeRecord(recordOpcode: number, transactionId: bigint, writePayload: (output: DataOutputBuffer) => void): Buffer {
  if (transactionId < 0n || transactionId > 0x7fff_ffff_ffff_ffffn) {
    throw new RangeError(`HDFS edit log transaction ID is outside the signed 64-bit range: ${transactionId}`);
  }
  const output = new DataOutputBuffer();
  output.writeByte(recordOpcode);
  output.writeInt(0);
  output.writeLong(transactionId);
  writePayload(output);
  const record = output.toBuffer();
  // Hadoop stores the length from the length field through the payload.
  output.writeInt(record.byteLength - 1, 1);
  const checksum = computeCrc32(output.toBuffer());
  output.writeInt(checksum | 0);
  return output.toBuffer();
}

function writeCacheDirectiveInfo(output: DataOutputBuffer, info: HdfsCacheDirectiveInfo): void {
  if (info.id === undefined) throw new IOException('A cache directive edit requires an ID');
  output.writeLong(info.id);
  const flags = (info.path === undefined ? 0 : 1) | (info.replication === undefined ? 0 : 2)
    | (info.pool === undefined ? 0 : 4) | (info.expiration === undefined ? 0 : 8);
  output.writeInt(flags);
  if (info.path !== undefined) writeHdfsString(output, info.path);
  if (info.replication !== undefined) output.writeShort(info.replication);
  if (info.pool !== undefined) writeHdfsString(output, info.pool);
  if (info.expiration !== undefined) {
    if (info.expiration.relative) throw new IOException('A cache directive edit requires an absolute expiration');
    output.writeLong(info.expiration.millis);
  }
}

function readCacheDirectiveInfo(input: DataInputBuffer): HdfsCacheDirectiveInfo {
  const id = input.readLong();
  const flags = input.readInt();
  if ((flags & ~15) !== 0) throw new IOException('Unknown cache directive edit flags');
  return {
    id, ...((flags & 1) === 0 ? {} : { path: readHdfsString(input) }),
    ...((flags & 2) === 0 ? {} : { replication: input.readShort() }),
    ...((flags & 4) === 0 ? {} : { pool: readHdfsString(input) }),
    ...((flags & 8) === 0 ? {} : { expiration: { millis: input.readLong(), relative: false } }),
  };
}

function writeCachePoolInfo(output: DataOutputBuffer, info: HdfsCachePoolInfo): void {
  writeHdfsString(output, info.poolName);
  const flags = (info.ownerName === undefined ? 0 : 1) | (info.groupName === undefined ? 0 : 2)
    | (info.mode === undefined ? 0 : 4) | (info.limit === undefined ? 0 : 8)
    | (info.maxRelativeExpiryMs === undefined ? 0 : 16) | (info.defaultReplication === undefined ? 0 : 32);
  output.writeInt(flags);
  if (info.ownerName !== undefined) writeHdfsString(output, info.ownerName);
  if (info.groupName !== undefined) writeHdfsString(output, info.groupName);
  if (info.mode !== undefined) output.writeShort(info.mode);
  if (info.limit !== undefined) output.writeLong(info.limit);
  if (info.maxRelativeExpiryMs !== undefined) output.writeLong(info.maxRelativeExpiryMs);
  if (info.defaultReplication !== undefined) output.writeShort(info.defaultReplication);
}

function readCachePoolInfo(input: DataInputBuffer): HdfsCachePoolInfo {
  const poolName = readHdfsString(input);
  const flags = input.readInt();
  if ((flags & ~63) !== 0) throw new IOException('Unknown cache pool edit flags');
  return {
    poolName, ...((flags & 1) === 0 ? {} : { ownerName: readHdfsString(input) }),
    ...((flags & 2) === 0 ? {} : { groupName: readHdfsString(input) }),
    ...((flags & 4) === 0 ? {} : { mode: input.readUnsignedShort() }),
    ...((flags & 8) === 0 ? {} : { limit: input.readLong() }),
    ...((flags & 16) === 0 ? {} : { maxRelativeExpiryMs: input.readLong() }),
    ...((flags & 32) === 0 ? {} : { defaultReplication: input.readShort() }),
  };
}

function writeRpcIds(output: DataOutputBuffer, rpc: HdfsRpcId | undefined): void {
  output.writeShort(rpc?.clientId.length ?? 0);
  if (rpc !== undefined) output.write(rpc.clientId);
  output.writeInt(rpc?.callId ?? -2);
}

function readRecord(writtenOpcode: number, transactionId: bigint, input: DataInputBuffer): HdfsEditLogRecord {
  const recordOpcode = input.available() > rollingUpgradePayloadLength
    ? oldXAttrOpcodes.get(writtenOpcode) ?? writtenOpcode
    : writtenOpcode;
  if (recordOpcode === opcode.startLogSegment) return { transactionId, opcode: recordOpcode, kind: 'startLogSegment' };
  if (recordOpcode === opcode.endLogSegment) return { transactionId, opcode: recordOpcode, kind: 'endLogSegment' };
  switch (recordOpcode) {
    case opcode.addCacheDirective:
    case opcode.modifyCacheDirective: {
      const info = readCacheDirectiveInfo(input);
      const rpc = readRpcIds(input);
      const kind = recordOpcode === opcode.addCacheDirective ? 'addCacheDirective' : 'modifyCacheDirective';
      return { transactionId, opcode: recordOpcode, operation: { kind, info, ...(rpc === undefined ? {} : { rpc }) } };
    }
    case opcode.removeCacheDirective: {
      const id = input.readLong();
      const rpc = readRpcIds(input);
      return { transactionId, opcode: recordOpcode, operation: { kind: 'removeCacheDirective', id, ...(rpc === undefined ? {} : { rpc }) } };
    }
    case opcode.addCachePool:
    case opcode.modifyCachePool: {
      const info = readCachePoolInfo(input);
      const rpc = readRpcIds(input);
      const kind = recordOpcode === opcode.addCachePool ? 'addCachePool' : 'modifyCachePool';
      return { transactionId, opcode: recordOpcode, operation: { kind, info, ...(rpc === undefined ? {} : { rpc }) } };
    }
    case opcode.removeCachePool: {
      const poolName = readHdfsString(input);
      const rpc = readRpcIds(input);
      return { transactionId, opcode: recordOpcode, operation: { kind: 'removeCachePool', poolName, ...(rpc === undefined ? {} : { rpc }) } };
    }
    case opcode.getDelegationToken:
    case opcode.renewDelegationToken: {
      const identifier = readHdfsDelegationTokenIdentifier(input);
      const expiryDate = input.readLong();
      const kind = recordOpcode === opcode.getDelegationToken ? 'getDelegationToken' : 'renewDelegationToken';
      return { transactionId, opcode: recordOpcode, operation: { kind, identifier, expiryDate } };
    }
    case opcode.cancelDelegationToken:
      return { transactionId, opcode: recordOpcode, operation: { kind: 'cancelDelegationToken', identifier: readHdfsDelegationTokenIdentifier(input) } };
    case opcode.updateDelegationKey:
      return { transactionId, opcode: recordOpcode, operation: { kind: 'updateDelegationKey', key: readHdfsDelegationKey(input) } };
    case opcode.mkdir: {
      const inodeId = input.readLong();
      const path = readHdfsString(input);
      const timestamp = input.readLong();
      input.readLong();
      const owner = readTextString(input);
      const group = readTextString(input);
      const permission = input.readShort() & 0xffff;
      const aclEntries = readEditLogAclEntries(input);
      const { xAttrs } = decodeXAttrEditLogProto(readDelimitedProtobuf(input, 'HDFS edit log MKDIR XAttrs'));
      return {
        transactionId,
        opcode: recordOpcode,
        operation: {
          kind: 'mkdir', inodeId, path, timestamp, permission, owner, group,
          ...(aclEntries === undefined ? {} : { aclEntries }),
          ...(xAttrs.length === 0 ? {} : { xAttrs }),
        },
      };
    }
    case opcode.symlink: {
      const inodeId = input.readLong();
      const path = readHdfsString(input);
      const target = readHdfsString(input);
      const modificationTime = input.readLong();
      const accessTime = input.readLong();
      const owner = readTextString(input);
      const group = readTextString(input);
      const permission = input.readShort() & 0xffff;
      const rpc = readRpcIds(input);
      return {
        transactionId,
        opcode: recordOpcode,
        operation: { kind: 'symlink', inodeId, path, target, modificationTime, accessTime, permission, owner, group, ...(rpc === undefined ? {} : { rpc }) },
      };
    }
    case opcode.delete: {
      const path = readHdfsString(input);
      const timestamp = input.readLong();
      const rpc = readRpcIds(input);
      return { transactionId, opcode: recordOpcode, operation: { kind: 'delete', path, timestamp, ...(rpc === undefined ? {} : { rpc }) } };
    }
    case opcode.reassignLease: {
      const leaseHolder = readHdfsString(input);
      const path = readHdfsString(input);
      const newHolder = readHdfsString(input);
      return { transactionId, opcode: recordOpcode, operation: { kind: 'reassignLease', path, leaseHolder, newHolder } };
    }
    case opcode.renameOld: {
      const source = readHdfsString(input);
      const destination = readHdfsString(input);
      const timestamp = input.readLong();
      const rpc = readRpcIds(input);
      return { transactionId, opcode: recordOpcode, operation: { kind: 'rename', source, destination, timestamp, ...(rpc === undefined ? {} : { rpc }) } };
    }
    case opcode.rename: {
      const source = readHdfsString(input);
      const destination = readHdfsString(input);
      const timestamp = input.readLong();
      const optionsLength = input.readInt();
      if (optionsLength < 0 || optionsLength > 16) {
        throw new IOException(`Invalid HDFS edit log RENAME option count: ${optionsLength}`);
      }
      const options = Array.from({ length: optionsLength }, () => input.readUnsignedByte());
      const rpc = readRpcIds(input);
      return {
        transactionId,
        opcode: recordOpcode,
        operation: {
          kind: 'rename2',
          source,
          destination,
          timestamp,
          overwrite: options.includes(1),
          moveToTrash: options.includes(2),
          ...(rpc === undefined ? {} : { rpc }),
        },
      };
    }
    case opcode.concatDelete: {
      const target = readHdfsString(input);
      const sourceCount = input.readInt();
      if (sourceCount < 1 || sourceCount > 1_048_576) {
        throw new IOException(`Invalid HDFS edit log CONCAT_DELETE source count: ${sourceCount}`);
      }
      const sources = Array.from({ length: sourceCount }, () => readHdfsString(input));
      const timestamp = input.readLong();
      const rpc = readRpcIds(input);
      return { transactionId, opcode: recordOpcode, operation: { kind: 'concat', target, sources, timestamp, ...(rpc === undefined ? {} : { rpc }) } };
    }
    case opcode.setPermissions: {
      const path = readHdfsString(input);
      const permission = input.readShort() & 0xffff;
      return { transactionId, opcode: recordOpcode, operation: { kind: 'setPermission', path, permission } };
    }
    case opcode.setOwner: {
      const path = readHdfsString(input);
      const owner = readHdfsString(input);
      const group = readHdfsString(input);
      return { transactionId, opcode: recordOpcode, operation: { kind: 'setOwner', path, owner, group } };
    }
    case opcode.setReplication: {
      const path = readHdfsString(input);
      const replication = input.readShort() & 0xffff;
      return { transactionId, opcode: recordOpcode, operation: { kind: 'setReplication', path, replication } };
    }
    case opcode.times: {
      const path = readHdfsString(input);
      const modificationTime = input.readLong();
      const accessTime = input.readLong();
      return { transactionId, opcode: recordOpcode, operation: { kind: 'setTimes', path, modificationTime, accessTime } };
    }
    case opcode.setQuota: {
      const path = readHdfsString(input);
      const namespaceQuota = input.readLong();
      const spaceQuota = input.readLong();
      return {
        transactionId,
        opcode: recordOpcode,
        operation: { kind: 'setQuota', path, namespaceQuota, spaceQuota },
      };
    }
    case opcode.setQuotaByStorageType: {
      const path = readHdfsString(input);
      const storageType = storageTypeFromEditLogOrdinal(input.readInt());
      const quota = input.readLong();
      return {
        transactionId,
        opcode: recordOpcode,
        operation: { kind: 'setQuotaByStorageType', path, storageType, quota },
      };
    }
    case opcode.setStoragePolicy: {
      const path = readHdfsString(input);
      const policyId = input.readByte();
      return { transactionId, opcode: recordOpcode, operation: { kind: 'setStoragePolicy', path, policyId } };
    }
    case opcode.addErasureCodingPolicy: {
      const codecName = readHdfsString(input);
      const dataUnits = input.readInt();
      const parityUnits = input.readInt();
      const cellSize = input.readInt();
      const optionCount = input.readInt();
      if (optionCount < 0 || optionCount > 1024) throw new IOException('Invalid HDFS erasure coding schema option count');
      const options = Object.create(null) as Record<string, string>;
      for (let index = 0; index < optionCount; index += 1) {
        const key = readHdfsString(input);
        if (Object.hasOwn(options, key)) throw new IOException(`Duplicate HDFS erasure coding schema option: ${key}`);
        options[key] = readHdfsString(input);
      }
      const rpc = readRpcIds(input);
      try {
        const policy = createHdfsErasureCodingPolicyDefinition({
          schema: { codecName, dataUnits, parityUnits, ...(optionCount === 0 ? {} : { options }) }, cellSize,
        });
        return {
          transactionId, opcode: recordOpcode,
          operation: { kind: 'addErasureCodingPolicy', policy, ...(rpc === undefined ? {} : { rpc }) },
        };
      } catch (error) {
        throw new IOException('Invalid HDFS erasure coding policy in edit log', { cause: error });
      }
    }
    case opcode.enableErasureCodingPolicy:
    case opcode.disableErasureCodingPolicy:
    case opcode.removeErasureCodingPolicy: {
      const name = readHdfsString(input);
      const rpc = readRpcIds(input);
      const kind = recordOpcode === opcode.enableErasureCodingPolicy ? 'enableErasureCodingPolicy'
        : recordOpcode === opcode.disableErasureCodingPolicy ? 'disableErasureCodingPolicy' : 'removeErasureCodingPolicy';
      return { transactionId, opcode: recordOpcode, operation: { kind, name, ...(rpc === undefined ? {} : { rpc }) } };
    }
    case opcode.setAcl: {
      const aclEdit = readDelimitedProtobuf(input, 'ACL edit log record');
      let path: string | undefined;
      const entries: AclEntry[] = [];
      for (let field = aclEdit.nextField(); field !== null; field = aclEdit.nextField()) {
        if (field.fieldNumber === 1) path = aclEdit.readString(field);
        else if (field.fieldNumber === 2) entries.push(parseAclEntryProto(aclEdit.readMessage(field)));
        else aclEdit.skipField(field);
      }
      if (path === undefined) throw new IOException('HDFS edit log SET_ACL is missing its path');
      return { transactionId, opcode: recordOpcode, operation: { kind: 'setAcl', path, entries } };
    }
    case opcode.setXAttr:
    case opcode.removeXAttr: {
      const parsed = decodeXAttrEditLogProto(readDelimitedProtobuf(input, 'HDFS edit log XAttr operation'));
      if (parsed.src === undefined || parsed.src.length === 0 || parsed.xAttrs.length === 0) {
        throw new IOException('HDFS edit log XAttr operation is missing src or XAttrs');
      }
      const rpc = readRpcIds(input);
      return {
        transactionId,
        opcode: recordOpcode,
        operation: recordOpcode === opcode.setXAttr
          ? { kind: 'setXAttr', path: parsed.src, xAttrs: parsed.xAttrs, ...(rpc === undefined ? {} : { rpc }) }
          : { kind: 'removeXAttr', path: parsed.src, xAttrs: parsed.xAttrs.map(({ namespace, name }) => ({ namespace, name })), ...(rpc === undefined ? {} : { rpc }) },
      };
    }
    case opcode.truncate: {
      const path = readHdfsString(input);
      const clientName = readHdfsString(input);
      const clientMachine = readHdfsString(input);
      const newLength = input.readLong();
      const timestamp = input.readLong();
      const blocks = readCompactBlockArray(input);
      if (blocks.length > 1) throw new IOException(`Invalid HDFS edit log TRUNCATE block count: ${blocks.length}`);
      return {
        transactionId,
        opcode: recordOpcode,
        operation: {
          kind: 'truncate',
          path,
          clientName,
          clientMachine,
          newLength,
          timestamp,
          ...(blocks.length === 0 ? {} : { truncateBlock: blocks[0]! }),
        },
      };
    }
    case opcode.allowSnapshot:
      return {
        transactionId,
        opcode: recordOpcode,
        operation: { kind: 'allowSnapshot', snapshotRoot: readHdfsString(input) },
      };
    case opcode.disallowSnapshot:
      return {
        transactionId,
        opcode: recordOpcode,
        operation: { kind: 'disallowSnapshot', snapshotRoot: readHdfsString(input) },
      };
    case opcode.createSnapshot: {
      const snapshotRoot = readHdfsString(input);
      const snapshotName = readHdfsString(input);
      const modificationTime = input.readLong();
      const rpc = readRpcIds(input);
      return {
        transactionId,
        opcode: recordOpcode,
        operation: { kind: 'createSnapshot', snapshotRoot, snapshotName, modificationTime, ...(rpc === undefined ? {} : { rpc }) },
      };
    }
    case opcode.deleteSnapshot: {
      const snapshotRoot = readHdfsString(input);
      const snapshotName = readHdfsString(input);
      const modificationTime = input.readLong();
      const rpc = readRpcIds(input);
      return {
        transactionId,
        opcode: recordOpcode,
        operation: { kind: 'deleteSnapshot', snapshotRoot, snapshotName, modificationTime, ...(rpc === undefined ? {} : { rpc }) },
      };
    }
    case opcode.renameSnapshot: {
      const snapshotRoot = readHdfsString(input);
      const oldName = readHdfsString(input);
      const newName = readHdfsString(input);
      const modificationTime = input.readLong();
      const rpc = readRpcIds(input);
      return {
        transactionId,
        opcode: recordOpcode,
        operation: { kind: 'renameSnapshot', snapshotRoot, oldName, newName, modificationTime, ...(rpc === undefined ? {} : { rpc }) },
      };
    }
    case opcode.add: {
      const inodeId = input.readLong();
      const path = readHdfsString(input);
      const replication = input.readShort() & 0xffff;
      const modificationTime = input.readLong();
      const accessTime = input.readLong();
      const blockSize = input.readLong();
      const blocks = readRawBlockArray(input);
      const owner = readTextString(input);
      const group = readTextString(input);
      const permission = input.readShort() & 0xffff;
      const aclEntries = readEditLogAclEntries(input);
      const { xAttrs } = decodeXAttrEditLogProto(readDelimitedProtobuf(input, 'HDFS edit log ADD XAttrs'));
      const clientName = readHdfsString(input);
      const clientMachine = readHdfsString(input);
      const overwrite = input.readBoolean();
      const storagePolicyId = input.readByte();
      if (storagePolicyId !== 0 && storagePolicyId !== 1 && storagePolicyId !== 2 && storagePolicyId !== 5
        && storagePolicyId !== 7 && storagePolicyId !== 10 && storagePolicyId !== 12
        && storagePolicyId !== 14 && storagePolicyId !== 15) {
        throw new IOException(`HDFS edit log ADD has an unknown storage policy ID: ${storagePolicyId}`);
      }
      const erasureCodingPolicyId = input.readByte();
      if (erasureCodingPolicyId < 0 || erasureCodingPolicyId > 0x7f) {
        throw new IOException(`HDFS edit log ADD has an invalid erasure coding policy ID: ${erasureCodingPolicyId}`);
      }
      const rpc = readRpcIds(input);
      return {
        transactionId,
        opcode: recordOpcode,
        operation: {
          kind: 'add', inodeId, path, replication, modificationTime, accessTime, blockSize,
          blocks, owner, group, permission, clientName, clientMachine, overwrite,
          ...(rpc === undefined ? {} : { rpc }),
          ...(storagePolicyId === 0 ? {} : { storagePolicyId }),
          ...(erasureCodingPolicyId === 0 ? {} : { erasureCodingPolicyId }),
          ...(aclEntries === undefined ? {} : { aclEntries }),
          ...(xAttrs.length === 0 ? {} : { xAttrs }),
        },
      };
    }
    case opcode.close: {
      input.readLong();
      const path = readHdfsString(input);
      const replication = input.readShort() & 0xffff;
      const modificationTime = input.readLong();
      const accessTime = input.readLong();
      const blockSize = input.readLong();
      const blocks = readRawBlockArray(input);
      const owner = readTextString(input);
      const group = readTextString(input);
      const permission = input.readShort() & 0xffff;
      return {
        transactionId,
        opcode: recordOpcode,
        operation: { kind: 'close', path, replication, modificationTime, accessTime, blockSize, blocks, owner, group, permission },
      };
    }
    case opcode.append: {
      const path = readHdfsString(input);
      const clientName = readHdfsString(input);
      const clientMachine = readHdfsString(input);
      const newBlock = input.readBoolean();
      const rpc = readRpcIds(input);
      return {
        transactionId, opcode: recordOpcode,
        operation: { kind: 'append', path, clientName, clientMachine, newBlock, ...(rpc === undefined ? {} : { rpc }) },
      };
    }
    case opcode.allocateBlockId:
      return { transactionId, opcode: recordOpcode, operation: { kind: 'allocateBlockId', blockId: readBlockId(input) } };
    case opcode.setGenerationStampV2:
      return { transactionId, opcode: recordOpcode, operation: { kind: 'setGenerationStampV2', generationStamp: input.readLong() } };
    case opcode.addBlock: {
      const path = readHdfsString(input);
      const blocks = readCompactBlockArray(input);
      if (blocks.length !== 1 && blocks.length !== 2) throw new IOException(`Invalid HDFS edit log ADD_BLOCK block count: ${blocks.length}`);
      readRpcIds(input);
      return {
        transactionId,
        opcode: recordOpcode,
        operation: { kind: 'addBlock', path, penultimateBlock: blocks.length === 1 ? undefined : blocks[0]!, lastBlock: blocks.at(-1)! },
      };
    }
    case opcode.updateBlocks: {
      const path = readHdfsString(input);
      const blocks = readCompactBlockArray(input);
      const rpc = readRpcIds(input);
      return {
        transactionId, opcode: recordOpcode,
        operation: { kind: 'updateBlocks', path, blocks, ...(rpc === undefined ? {} : { rpc }) },
      };
    }
    default:
      return { transactionId, opcode: recordOpcode };
  }
}

function storageTypeToEditLogOrdinal(type: number): number {
  switch (type) {
    case 4: return 0;
    case 2: return 1;
    case 1: return 2;
    case 3: return 3;
    case 5: return 4;
    case 6: return 5;
    default: throw new RangeError(`Unsupported HDFS storage type for edit log: ${type}`);
  }
}

function storageTypeFromEditLogOrdinal(ordinal: number): number {
  const types = [4, 2, 1, 3, 5, 6] as const;
  const type = types[ordinal];
  if (type === undefined) throw new IOException(`Invalid HDFS edit log storage type ordinal: ${ordinal}`);
  return type;
}

function readRpcIds(input: DataInputBuffer): HdfsRpcId | undefined {
  const length = input.readShort() & 0xffff;
  if (length > 1024) throw new IOException(`Invalid edit log RPC client ID length: ${length}`);
  const clientId = Buffer.alloc(length);
  input.readFully(clientId);
  const callId = input.readInt();
  return length === 16 && callId >= 0 ? { clientId, callId } : undefined;
}

function readHdfsString(input: DataInputBuffer): string {
  const length = input.readShort() & 0xffff;
  if (length > input.available()) throw new IOException(`Truncated HDFS edit log string: expected ${length} bytes`);
  const bytes = Buffer.alloc(length);
  input.readFully(bytes);
  return bytes.toString('utf8');
}

function readTextString(input: DataInputBuffer): string {
  return WritableUtils.readStringSafely(input, 1_048_576);
}

function readEditLogAclEntries(input: DataInputBuffer): readonly AclEntry[] | undefined {
  const count = input.readInt();
  if (count === 0) return undefined;
  if (count < 0 || count > 64) throw new IOException(`Invalid HDFS edit log ACL entry count: ${count}`);
  const entries: AclEntry[] = [];
  for (let index = 0; index < count; index += 1) {
    const value = input.readByte() & 0xff;
    const permission = value & 0x07;
    const type = (value >> 3) & 0x03;
    const scope = (value >> 5) & 0x01;
    const hasName = (value & 0x40) !== 0;
    if ((value & 0x80) !== 0) throw new IOException('HDFS edit log ACL entry has reserved bits set');
    const name = hasName ? WritableUtils.readStringSafely(input, 1_048_576) : undefined;
    entries.push({
      scope: scope === 0 ? AclEntryScope.ACCESS : AclEntryScope.DEFAULT,
      type: [AclEntryType.USER, AclEntryType.GROUP, AclEntryType.MASK, AclEntryType.OTHER][type]!,
      permission,
      ...(name === undefined ? {} : { name }),
    });
  }
  try {
    return validateAclEntries(entries);
  } catch (error) {
    throw new IOException('HDFS edit log contains an invalid ACL', { cause: error });
  }
}

function writeEditLogAclEntries(output: DataOutputBuffer, entries: readonly AclEntry[] | undefined): void {
  const aclEntries = entries === undefined ? [] : validateAclEntries(entries);
  output.writeInt(aclEntries.length);
  const types: Readonly<Record<AclEntry['type'], number>> = {
    [AclEntryType.USER]: 0,
    [AclEntryType.GROUP]: 1,
    [AclEntryType.MASK]: 2,
    [AclEntryType.OTHER]: 3,
  };
  const scopes: Readonly<Record<AclEntry['scope'], number>> = {
    [AclEntryScope.ACCESS]: 0,
    [AclEntryScope.DEFAULT]: 1,
  };
  for (const entry of aclEntries) {
    if (entry.permission === undefined) throw new IOException('HDFS edit log ACL entry is missing its permission');
    const value = entry.permission
      | (types[entry.type] << 3)
      | (scopes[entry.scope] << 5)
      | (entry.name === undefined ? 0 : 0x40);
    output.writeByte(value);
    if (entry.name !== undefined) Text.writeString(output, entry.name);
  }
}

function writeHdfsString(output: DataOutputBuffer, value: string): void {
  const bytes = Buffer.from(value, 'utf8');
  if (bytes.byteLength > 0xffff) throw new RangeError(`HDFS edit log string exceeds the UTF8 length limit: ${bytes.byteLength}`);
  output.writeShort(bytes.byteLength);
  output.write(bytes);
}

function writePermissionStatus(output: DataOutputBuffer, owner: string, group: string, permission: number): void {
  Text.writeString(output, owner);
  Text.writeString(output, group);
  output.writeShort(permission);
}

function writeBlockId(output: DataOutputBuffer, blockId: bigint): void {
  if (blockId < -(1n << 63n) || blockId > (1n << 64n) - 1n) {
    throw new RangeError(`HDFS block ID is outside the 64-bit range: ${blockId}`);
  }
  output.writeLong(BigInt.asIntN(64, blockId));
}

function readBlockId(input: DataInputBuffer): bigint {
  return BigInt.asUintN(64, input.readLong());
}

function writeRawBlockArray(output: DataOutputBuffer, blocks: readonly HdfsEditBlock[]): void {
  output.writeInt(blocks.length);
  for (const block of blocks) {
    writeBlockId(output, block.blockId);
    output.writeLong(block.numBytes);
    output.writeLong(block.generationStamp);
  }
}

function writeCompactBlockArray(output: DataOutputBuffer, blocks: readonly HdfsEditBlock[]): void {
  WritableUtils.writeVInt(output, blocks.length);
  let previousSize = 0n;
  let previousGenerationStamp = 0n;
  for (const block of blocks) {
    writeBlockId(output, block.blockId);
    WritableUtils.writeVLong(output, block.numBytes - previousSize);
    WritableUtils.writeVLong(output, block.generationStamp - previousGenerationStamp);
    previousSize = block.numBytes;
    previousGenerationStamp = block.generationStamp;
  }
}

function readRawBlockArray(input: DataInputBuffer): HdfsEditBlock[] {
  const count = input.readInt();
  if (count < 0 || count > Math.floor(input.available() / 24)) {
    throw new IOException(`Invalid HDFS edit log block array length: ${count}`);
  }
  const blocks: HdfsEditBlock[] = [];
  for (let index = 0; index < count; index += 1) {
    blocks.push({ blockId: readBlockId(input), numBytes: input.readLong(), generationStamp: input.readLong() });
  }
  return blocks;
}

function readCompactBlockArray(input: DataInputBuffer): HdfsEditBlock[] {
  const count = WritableUtils.readVInt(input);
  if (count < 0 || count > Math.floor(input.available() / 10)) {
    throw new IOException(`Invalid HDFS edit log compact block array length: ${count}`);
  }
  const blocks: HdfsEditBlock[] = [];
  let previousSize = 0n;
  let previousGenerationStamp = 0n;
  for (let index = 0; index < count; index += 1) {
    const blockId = readBlockId(input);
    previousSize += WritableUtils.readVLong(input);
    previousGenerationStamp += WritableUtils.readVLong(input);
    blocks.push({ blockId, numBytes: previousSize, generationStamp: previousGenerationStamp });
  }
  return blocks;
}

function toEditBlocks(blocks: HdfsEditSnapshotEntry['blocks']): HdfsEditBlock[] {
  return blocks.map((block) => ({
    blockId: BigInt(block.blockId),
    generationStamp: BigInt(block.generationStamp),
    numBytes: BigInt(block.numBytes),
  }));
}

function deriveFileLifecycleEdits(
  previous: HdfsEditSnapshotEntry,
  current: HdfsEditSnapshotEntry,
): readonly HdfsNamespaceEdit[] | undefined {
  if (!sameFileConfiguration(previous, current)) return undefined;
  const times = previous.modificationTime !== current.modificationTime || previous.accessTime !== current.accessTime
    ? [{
        kind: 'setTimes' as const,
        path: current.path,
        modificationTime: BigInt(current.modificationTime),
        accessTime: BigInt(current.accessTime),
      }]
    : [];

  if (!previous.underConstruction && current.underConstruction) {
    if (previous.clientName !== undefined || current.clientName === undefined
      || previous.length !== current.length || !isValidAppendTransition(previous, current)) return undefined;
    return [{
      kind: 'append',
      path: current.path,
      clientName: current.clientName,
      clientMachine: current.clientMachine ?? '',
      newBlock: current.clientNewBlock ?? false,
    }, ...times];
  }

  if (previous.underConstruction && !current.underConstruction) {
    if (current.clientName !== undefined || !isValidCloseTransition(previous, current)) return undefined;
    return [{
      kind: 'close',
      path: current.path,
      replication: current.replication,
      modificationTime: BigInt(current.modificationTime),
      accessTime: BigInt(current.accessTime),
      blockSize: BigInt(current.blockSize),
      blocks: toEditBlocks(current.blocks),
      owner: current.owner,
      group: current.group,
      permission: current.permission,
    }];
  }

  if (!previous.underConstruction || !current.underConstruction
    || previous.clientName !== current.clientName) return undefined;

  if (isValidAddBlockTransition(previous, current)) {
    const blocks = toEditBlocks(current.blocks);
    const lastBlock = blocks.at(-1)!;
    const penultimateBlock = blocks.length > 1 ? blocks.at(-2)! : undefined;
    return [
      { kind: 'allocateBlockId', blockId: lastBlock.blockId },
      { kind: 'setGenerationStampV2', generationStamp: lastBlock.generationStamp },
      { kind: 'addBlock', path: current.path, penultimateBlock, lastBlock },
      ...times,
    ];
  }

  if (isValidAbandonBlockTransition(previous, current)) {
    return [
      { kind: 'updateBlocks', path: current.path, blocks: toEditBlocks(current.blocks) },
      ...times,
    ];
  }
  return undefined;
}

function isValidAppendTransition(previous: HdfsEditSnapshotEntry, current: HdfsEditSnapshotEntry): boolean {
  if (sameBlocks(previous.blocks, current.blocks)) return true;
  const oldLast = previous.blocks.at(-1);
  const newLast = current.blocks.at(-1);
  return current.clientNewBlock !== true && oldLast !== undefined && newLast !== undefined
    && previous.blocks.length === current.blocks.length
    && sameBlocks(previous.blocks.slice(0, -1), current.blocks.slice(0, -1))
    && oldLast.complete && !newLast.complete
    && oldLast.blockId === newLast.blockId && oldLast.generationStamp === newLast.generationStamp
    && oldLast.fileOffset === newLast.fileOffset && oldLast.numBytes === newLast.numBytes
    && BigInt(oldLast.numBytes) < BigInt(previous.blockSize);
}

function sameFileConfiguration(left: HdfsEditSnapshotEntry, right: HdfsEditSnapshotEntry): boolean {
  return !left.directory && !right.directory && left.symlink === undefined && right.symlink === undefined
    && left.path === right.path
    && left.fileId === right.fileId
    && left.permission === right.permission
    && left.owner === right.owner
    && left.group === right.group
    && left.replication === right.replication
    && left.blockSize === right.blockSize;
}

function isValidAddBlockTransition(previous: HdfsEditSnapshotEntry, current: HdfsEditSnapshotEntry): boolean {
  if (current.blocks.length !== previous.blocks.length + 1
    || !hasValidBlockLayout(previous)
    || !hasValidBlockLayout(current)) return false;
  for (let index = 0; index < previous.blocks.length - 1; index += 1) {
    if (!sameBlock(previous.blocks[index]!, current.blocks[index]!)) return false;
  }
  if (previous.blocks.length > 0) {
    const oldLast = previous.blocks.at(-1)!;
    const newPenultimate = current.blocks.at(-2)!;
    if (oldLast.blockId !== newPenultimate.blockId
      || oldLast.generationStamp !== newPenultimate.generationStamp
      || oldLast.fileOffset !== newPenultimate.fileOffset
      || (oldLast.complete
        ? !sameBlock(oldLast, newPenultimate)
        : !newPenultimate.complete)) return false;
  }
  const last = current.blocks.at(-1)!;
  return !last.complete
    && last.numBytes === '0'
    && BigInt(last.fileOffset) === BigInt(current.length)
    && current.blocks.every((block, index) => index === current.blocks.length - 1 || block.complete);
}

function isValidAbandonBlockTransition(previous: HdfsEditSnapshotEntry, current: HdfsEditSnapshotEntry): boolean {
  const previousLast = previous.blocks.at(-1);
  return previousLast !== undefined
    && !previousLast.complete
    && current.blocks.length === previous.blocks.length - 1
    && BigInt(current.length) === BigInt(previous.length) - BigInt(previousLast.numBytes)
    && sameBlocks(previous.blocks.slice(0, -1), current.blocks)
    && hasValidBlockLayout(previous)
    && hasValidBlockLayout(current);
}

function isValidCloseTransition(previous: HdfsEditSnapshotEntry, current: HdfsEditSnapshotEntry): boolean {
  if (!hasValidBlockLayout(previous) || !hasValidBlockLayout(current)) return false;
  if (previous.blocks.length === current.blocks.length + 1) {
    const removedBlock = previous.blocks.at(-1);
    return removedBlock !== undefined
      && !removedBlock.complete
      && removedBlock.numBytes === '0'
      && previous.length === current.length
      && sameBlocks(previous.blocks.slice(0, -1), current.blocks);
  }
  if (previous.blocks.length !== current.blocks.length) return false;
  for (let index = 0; index < previous.blocks.length; index += 1) {
    const oldBlock = previous.blocks[index]!;
    const newBlock = current.blocks[index]!;
    if (oldBlock.blockId !== newBlock.blockId
      || oldBlock.generationStamp !== newBlock.generationStamp
      || oldBlock.fileOffset !== newBlock.fileOffset) return false;
    if (index < previous.blocks.length - 1 || oldBlock.complete) {
      if (!sameBlock(oldBlock, newBlock)) return false;
    } else if (!newBlock.complete
      || BigInt(newBlock.numBytes) < BigInt(oldBlock.numBytes)
      || BigInt(newBlock.generationStamp) < BigInt(oldBlock.generationStamp)) {
      return false;
    }
  }
  return true;
}

function hasValidBlockLayout(entry: HdfsEditSnapshotEntry): boolean {
  let offset = 0n;
  for (const block of entry.blocks) {
    if (BigInt(block.fileOffset) !== offset || BigInt(block.numBytes) < 0n) return false;
    offset += BigInt(block.numBytes);
  }
  return offset === BigInt(entry.length);
}

function sameBlock(
  left: HdfsEditSnapshotEntry['blocks'][number],
  right: HdfsEditSnapshotEntry['blocks'][number],
): boolean {
  return left.blockId === right.blockId
    && left.generationStamp === right.generationStamp
    && left.fileOffset === right.fileOffset
    && left.numBytes === right.numBytes
    && left.complete === right.complete;
}

function sameEntry(left: HdfsEditSnapshotEntry, right: HdfsEditSnapshotEntry): boolean {
  return left.path === right.path
    && left.fileId === right.fileId
    && left.directory === right.directory
    && left.symlink === right.symlink
    && left.permission === right.permission
    && left.owner === right.owner
    && left.group === right.group
    && (left.storagePolicyId ?? 0) === (right.storagePolicyId ?? 0)
    && (left.erasureCodingPolicyId ?? 0) === (right.erasureCodingPolicyId ?? 0)
    && left.modificationTime === right.modificationTime
    && left.accessTime === right.accessTime
    && left.replication === right.replication
    && left.blockSize === right.blockSize
    && left.length === right.length
    && left.underConstruction === right.underConstruction
    && left.clientName === right.clientName
    && left.clientMachine === right.clientMachine
    && left.clientNewBlock === right.clientNewBlock
    && sameAclEntries(left.aclEntries, right.aclEntries)
    && sameXAttrs(left.xAttrs, right.xAttrs)
    && sameBlocks(left.blocks, right.blocks);
}

function sameEntryExceptMetadata(left: HdfsEditSnapshotEntry, right: HdfsEditSnapshotEntry): boolean {
  return left.path === right.path
    && left.fileId === right.fileId
    && left.directory === right.directory
    && left.symlink === right.symlink
    && (left.erasureCodingPolicyId ?? 0) === (right.erasureCodingPolicyId ?? 0)
    && left.replication === right.replication
    && left.blockSize === right.blockSize
    && left.length === right.length
    && left.underConstruction === right.underConstruction
    && left.clientName === right.clientName
    && left.clientMachine === right.clientMachine
    && left.clientNewBlock === right.clientNewBlock
    && sameBlocks(left.blocks, right.blocks);
}

function sameEntryExceptPath(left: HdfsEditSnapshotEntry, right: HdfsEditSnapshotEntry): boolean {
  return left.fileId === right.fileId
    && left.directory === right.directory
    && left.symlink === right.symlink
    && left.permission === right.permission
    && left.owner === right.owner
    && left.group === right.group
    && (left.storagePolicyId ?? 0) === (right.storagePolicyId ?? 0)
    && (left.erasureCodingPolicyId ?? 0) === (right.erasureCodingPolicyId ?? 0)
    && left.modificationTime === right.modificationTime
    && left.accessTime === right.accessTime
    && left.replication === right.replication
    && left.blockSize === right.blockSize
    && left.length === right.length
    && left.underConstruction === right.underConstruction
    && left.clientName === right.clientName
    && left.clientMachine === right.clientMachine
    && left.clientNewBlock === right.clientNewBlock
    && sameAclEntries(left.aclEntries, right.aclEntries)
    && sameXAttrs(left.xAttrs, right.xAttrs)
    && sameBlocks(left.blocks, right.blocks);
}

function sameEntryExceptModificationTime(left: HdfsEditSnapshotEntry, right: HdfsEditSnapshotEntry): boolean {
  return left.path === right.path
    && left.fileId === right.fileId
    && left.directory === right.directory
    && left.symlink === right.symlink
    && left.permission === right.permission
    && left.owner === right.owner
    && left.group === right.group
    && (left.storagePolicyId ?? 0) === (right.storagePolicyId ?? 0)
    && (left.erasureCodingPolicyId ?? 0) === (right.erasureCodingPolicyId ?? 0)
    && left.accessTime === right.accessTime
    && left.replication === right.replication
    && left.blockSize === right.blockSize
    && left.length === right.length
    && left.underConstruction === right.underConstruction
    && left.clientName === right.clientName
    && left.clientMachine === right.clientMachine
    && left.clientNewBlock === right.clientNewBlock
    && sameAclEntries(left.aclEntries, right.aclEntries)
    && sameXAttrs(left.xAttrs, right.xAttrs)
    && sameBlocks(left.blocks, right.blocks);
}

function sameAclEntries(left: readonly AclEntry[] | undefined, right: readonly AclEntry[] | undefined): boolean {
  if (left === undefined || right === undefined) return left === right;
  return left.length === right.length && left.every((entry, index) => {
    const other = right[index];
    return other !== undefined
      && entry.scope === other.scope
      && entry.type === other.type
      && entry.name === other.name
      && entry.permission === other.permission;
  });
}

function sameXAttrs(left: readonly XAttr[] | undefined, right: readonly XAttr[] | undefined): boolean {
  const leftValues = left ?? [];
  const rightValues = right ?? [];
  if (leftValues.length !== rightValues.length) return false;
  const rightByKey = new Map(rightValues.map((xAttr) => [xAttrKey(xAttr), xAttr] as const));
  return leftValues.every((xAttr) => {
    const other = rightByKey.get(xAttrKey(xAttr));
    return other !== undefined && sameXAttr(xAttr, other);
  });
}

function sameXAttr(left: XAttr, right: XAttr): boolean {
  return left.namespace === right.namespace && left.name === right.name
    && (left.value === undefined || right.value === undefined
      ? left.value === right.value
      : left.value.equals(right.value));
}

function serializeAclEntry(entry: AclEntry): Buffer {
  if (entry.permission === undefined) throw new IOException('HDFS edit log ACL entry is missing its permission');
  const types: Readonly<Record<AclEntryType, number>> = {
    [AclEntryType.USER]: 0,
    [AclEntryType.GROUP]: 1,
    [AclEntryType.MASK]: 2,
    [AclEntryType.OTHER]: 3,
  };
  const scopes: Readonly<Record<AclEntryScope, number>> = {
    [AclEntryScope.ACCESS]: 0,
    [AclEntryScope.DEFAULT]: 1,
  };
  const writer = new ProtobufWriter()
    .writeEnum(1, types[entry.type])
    .writeEnum(2, scopes[entry.scope])
    .writeEnum(3, entry.permission);
  if (entry.name !== undefined) writer.writeString(4, entry.name);
  return writer.toBuffer();
}

function parseAclEntryProto(reader: ProtobufReader): AclEntry {
  let type: number | undefined;
  let scope: number | undefined;
  let permission: number | undefined;
  let name: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) type = reader.readEnum(field);
    else if (field.fieldNumber === 2) scope = reader.readEnum(field);
    else if (field.fieldNumber === 3) permission = reader.readEnum(field);
    else if (field.fieldNumber === 4) name = reader.readString(field);
    else reader.skipField(field);
  }
  const types = [AclEntryType.USER, AclEntryType.GROUP, AclEntryType.MASK, AclEntryType.OTHER] as const;
  const scopes = [AclEntryScope.ACCESS, AclEntryScope.DEFAULT] as const;
  if (type === undefined || types[type] === undefined || scope === undefined || scopes[scope] === undefined
    || permission === undefined || permission < 0 || permission > 7) {
    throw new IOException('HDFS ACL entry protobuf is missing a required or valid field');
  }
  if (name === '') throw new IOException('HDFS ACL entry protobuf contains an empty name');
  return {
    type: types[type]!,
    scope: scopes[scope]!,
    permission,
    ...(name === undefined ? {} : { name }),
  };
}

function readDelimitedProtobuf(input: DataInputBuffer, name: string): ProtobufReader {
  const length = WritableUtils.readVInt(input);
  if (length < 0 || length > input.getLength() - input.getPosition()) {
    throw new IOException(`${name} has an invalid length: ${length}`);
  }
  const bytes = Buffer.allocUnsafe(length);
  input.readFully(bytes);
  return new ProtobufReader(bytes);
}

function sameBlocks(left: HdfsEditSnapshotEntry['blocks'], right: HdfsEditSnapshotEntry['blocks']): boolean {
  return left.length === right.length && left.every((block, index) => {
    const other = right[index];
    return other !== undefined
      && block.blockId === other.blockId
      && block.generationStamp === other.generationStamp
      && block.fileOffset === other.fileOffset
      && block.numBytes === other.numBytes
      && block.complete === other.complete;
  });
}

function isEmptyDirectory(entry: HdfsEditSnapshotEntry): boolean {
  return entry.directory
    && entry.blocks.length === 0
    && entry.length === '0'
    && !entry.underConstruction
    && entry.clientName === undefined;
}

function pathDepth(path: string): number {
  return path === '/' ? 0 : path.split('/').length - 1;
}

function pathParent(path: string): string {
  if (path === '/') return '/';
  const separator = path.lastIndexOf('/');
  return separator <= 0 ? '/' : path.slice(0, separator);
}
