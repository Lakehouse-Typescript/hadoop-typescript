import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import type { BlockStoragePolicy } from '../../common/fs/storage-policy.js';
import { HdfsStorageType } from './block-locations.js';

export const HDFS_STORAGE_POLICY_XATTR_NAME = 'hsm.block.storage.policy.id';
export const HDFS_STORAGE_POLICY_XATTR_NAMESPACE = 'system' as const;
export const HDFS_DEFAULT_STORAGE_POLICY_ID = 7;

export interface HdfsBlockStoragePolicy extends BlockStoragePolicy {
  readonly storageTypes: readonly HdfsStorageType[];
  readonly creationFallbacks: readonly HdfsStorageType[];
  readonly replicationFallbacks: readonly HdfsStorageType[];
}

export const HDFS_BLOCK_STORAGE_POLICIES: readonly HdfsBlockStoragePolicy[] = Object.freeze([
  {
    id: 1,
    name: 'PROVIDED',
    storageTypes: [HdfsStorageType.PROVIDED, HdfsStorageType.DISK],
    creationFallbacks: [HdfsStorageType.PROVIDED, HdfsStorageType.DISK],
    replicationFallbacks: [HdfsStorageType.PROVIDED, HdfsStorageType.DISK],
  },
  {
    id: 2,
    name: 'COLD',
    storageTypes: [HdfsStorageType.ARCHIVE],
    creationFallbacks: [],
    replicationFallbacks: [],
  },
  {
    id: 5,
    name: 'WARM',
    storageTypes: [HdfsStorageType.DISK, HdfsStorageType.ARCHIVE],
    creationFallbacks: [HdfsStorageType.DISK, HdfsStorageType.ARCHIVE],
    replicationFallbacks: [HdfsStorageType.DISK, HdfsStorageType.ARCHIVE],
  },
  {
    id: 7,
    name: 'HOT',
    storageTypes: [HdfsStorageType.DISK],
    creationFallbacks: [],
    replicationFallbacks: [HdfsStorageType.ARCHIVE],
  },
  {
    id: 10,
    name: 'ONE_SSD',
    storageTypes: [HdfsStorageType.SSD, HdfsStorageType.DISK],
    creationFallbacks: [HdfsStorageType.SSD, HdfsStorageType.DISK],
    replicationFallbacks: [HdfsStorageType.SSD, HdfsStorageType.DISK],
  },
  {
    id: 12,
    name: 'ALL_SSD',
    storageTypes: [HdfsStorageType.SSD],
    creationFallbacks: [HdfsStorageType.DISK],
    replicationFallbacks: [HdfsStorageType.DISK],
  },
  {
    id: 14,
    name: 'ALL_NVDIMM',
    storageTypes: [HdfsStorageType.NVDIMM],
    creationFallbacks: [HdfsStorageType.DISK],
    replicationFallbacks: [HdfsStorageType.DISK],
  },
  {
    id: 15,
    name: 'LAZY_PERSIST',
    storageTypes: [HdfsStorageType.RAM_DISK, HdfsStorageType.DISK],
    creationFallbacks: [HdfsStorageType.DISK],
    replicationFallbacks: [HdfsStorageType.DISK],
  },
]);

export function getHdfsBlockStoragePolicy(id: number): HdfsBlockStoragePolicy | undefined {
  return HDFS_BLOCK_STORAGE_POLICIES.find((policy) => policy.id === id);
}

export function getHdfsBlockStoragePolicyByName(name: string): HdfsBlockStoragePolicy | undefined {
  const normalized = name.trim().toUpperCase();
  return HDFS_BLOCK_STORAGE_POLICIES.find((policy) => policy.name === normalized);
}

/** Selects the missing replica storage types using Hadoop's policy fallback rules. */
export function chooseHdfsStorageTypes(
  policy: HdfsBlockStoragePolicy,
  replication: number,
  chosen: readonly HdfsStorageType[],
  unavailable: ReadonlySet<HdfsStorageType>,
  isNewBlock: boolean,
): HdfsStorageType[] {
  if (!Number.isInteger(replication) || replication < 0 || replication > 0x7fff) {
    throw new RangeError(`Invalid HDFS replication factor: ${replication}`);
  }
  if (policy.storageTypes.length === 0) return [];

  const types: HdfsStorageType[] = [];
  for (const storageType of policy.storageTypes) {
    if (types.length >= replication) break;
    if (storageType !== HdfsStorageType.RAM_DISK) types.push(storageType);
  }
  const lastStorageType = policy.storageTypes.at(-1)!;
  if (lastStorageType !== HdfsStorageType.RAM_DISK) {
    while (types.length < replication) types.push(lastStorageType);
  }

  const excess: HdfsStorageType[] = [];
  for (const storageType of chosen) {
    const index = types.indexOf(storageType);
    if (index >= 0) types.splice(index, 1);
    else excess.push(storageType);
  }
  const fallbacks = isNewBlock ? policy.creationFallbacks : policy.replicationFallbacks;
  for (let index = types.length - 1; index >= 0; index -= 1) {
    if (!unavailable.has(types[index]!)) continue;
    const fallback = fallbacks.find((storageType) => !unavailable.has(storageType));
    if (fallback === undefined) types.splice(index, 1);
    else types[index] = fallback;
  }
  for (const storageType of excess) {
    const index = types.indexOf(storageType);
    if (index >= 0) types.splice(index, 1);
  }
  return types;
}

/** Returns chosen replica storage types that exceed the policy's desired layout. */
export function chooseHdfsExcessStorageTypes(
  policy: HdfsBlockStoragePolicy,
  replication: number,
  chosen: readonly HdfsStorageType[],
): HdfsStorageType[] {
  if (!Number.isInteger(replication) || replication < 0 || replication > 0x7fff) {
    throw new RangeError(`Invalid HDFS replication factor: ${replication}`);
  }
  if (policy.storageTypes.length === 0) return [...chosen];
  const desired: HdfsStorageType[] = [];
  for (const storageType of policy.storageTypes) {
    if (desired.length >= replication) break;
    if (storageType !== HdfsStorageType.RAM_DISK) desired.push(storageType);
  }
  const lastStorageType = policy.storageTypes.at(-1)!;
  if (lastStorageType !== HdfsStorageType.RAM_DISK) {
    while (desired.length < replication) desired.push(lastStorageType);
  }
  const excess: HdfsStorageType[] = [];
  for (const storageType of chosen) {
    const index = desired.indexOf(storageType);
    if (index >= 0) desired.splice(index, 1);
    else excess.push(storageType);
  }
  return excess;
}

export function encodeBlockStoragePolicyProto(policy: HdfsBlockStoragePolicy): Buffer {
  const message = new ProtobufWriter()
    .writeUInt32(1, policy.id)
    .writeString(2, policy.name)
    .writeMessage(3, encodeStorageTypes(policy.storageTypes));
  if (policy.creationFallbacks.length > 0) {
    message.writeMessage(4, encodeStorageTypes(policy.creationFallbacks));
  }
  if (policy.replicationFallbacks.length > 0) {
    message.writeMessage(5, encodeStorageTypes(policy.replicationFallbacks));
  }
  return message.toBuffer();
}

export function decodeBlockStoragePolicyProto(data: Uint8Array): HdfsBlockStoragePolicy {
  const reader = new ProtobufReader(data);
  let id: number | undefined;
  let name: string | undefined;
  let storageTypes: HdfsStorageType[] | undefined;
  let creationFallbacks: HdfsStorageType[] = [];
  let replicationFallbacks: HdfsStorageType[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) id = reader.readUInt32(field);
    else if (field.fieldNumber === 2) name = reader.readString(field);
    else if (field.fieldNumber === 3) storageTypes = decodeStorageTypes(reader.readMessage(field));
    else if (field.fieldNumber === 4) creationFallbacks = decodeStorageTypes(reader.readMessage(field));
    else if (field.fieldNumber === 5) replicationFallbacks = decodeStorageTypes(reader.readMessage(field));
    else reader.skipField(field);
  }
  if (id === undefined || name === undefined || storageTypes === undefined) {
    throw new IOException('BlockStoragePolicyProto is missing a required field');
  }
  return { id, name, storageTypes, creationFallbacks, replicationFallbacks };
}

function encodeStorageTypes(storageTypes: readonly HdfsStorageType[]): Buffer {
  const message = new ProtobufWriter();
  for (const storageType of storageTypes) message.writeEnum(1, storageType);
  return message.toBuffer();
}

function decodeStorageTypes(reader: ProtobufReader): HdfsStorageType[] {
  const values: HdfsStorageType[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      const storageType = reader.readEnum(field);
      if (!Object.values(HdfsStorageType).some((candidate) => typeof candidate === 'number' && candidate === storageType)) {
        throw new IOException(`BlockStoragePolicyProto contains an invalid storage type: ${storageType}`);
      }
      values.push(storageType as HdfsStorageType);
    } else reader.skipField(field);
  }
  return values;
}
