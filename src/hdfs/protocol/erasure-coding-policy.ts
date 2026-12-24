import { DataInputBuffer, DataOutputBuffer, IOException, Text, WritableUtils } from '../../common/io/index.js';
import { ProtobufReader, ProtobufWriter } from '../../common/io/protobuf.js';

export enum HdfsErasureCodingPolicyState {
  DISABLED = 1,
  ENABLED = 2,
  REMOVED = 3,
}

export const HDFS_MAX_ERASURE_CODING_BLOCKS_PER_GROUP = 16;

export interface HdfsErasureCodingSchema {
  readonly codecName: string;
  readonly dataUnits: number;
  readonly parityUnits: number;
  readonly options?: Readonly<Record<string, string>>;
}

export interface HdfsErasureCodingPolicy {
  readonly name: string;
  readonly schema: HdfsErasureCodingSchema;
  readonly cellSize: number;
  readonly id: number;
  readonly state: HdfsErasureCodingPolicyState;
}

export type HdfsErasureCodingPolicyDefinition = Pick<HdfsErasureCodingPolicy, 'schema' | 'cellSize'>;

export interface HdfsAddErasureCodingPolicyResult {
  readonly policy: HdfsErasureCodingPolicy;
  readonly succeed: boolean;
  readonly errorMessage?: string;
}

export interface HdfsErasureCodingTopologyResult {
  readonly isSupported: boolean;
  readonly resultMessage: string;
}

const defaultCellSize = 1024 * 1024;
export const HDFS_ERASURE_CODING_POLICY_XATTR_NAME = 'hdfs.erasurecoding.policy';
export const HDFS_REPLICATION_POLICY_NAME = 'replication';

export function isHdfsReplicationPolicyName(name: string): boolean {
  return name.toLowerCase() === HDFS_REPLICATION_POLICY_NAME;
}

/** Returns the name that HDFS gives to a policy, for example `RS-6-3-1024k`. */
export function getHdfsErasureCodingPolicyName({ schema, cellSize }: HdfsErasureCodingPolicyDefinition): string {
  return `${schema.codecName.toUpperCase()}-${schema.dataUnits}-${schema.parityUnits}-${cellSize / 1024}k`;
}

export function createHdfsErasureCodingPolicyDefinition(
  definition: HdfsErasureCodingPolicyDefinition,
  id = 64,
): HdfsErasureCodingPolicy {
  const { schema, cellSize } = definition;
  return validateHdfsErasureCodingPolicy({
    name: getHdfsErasureCodingPolicyName(definition),
    schema, cellSize, id, state: HdfsErasureCodingPolicyState.DISABLED,
  });
}

export const HDFS_SYSTEM_ERASURE_CODING_POLICIES: readonly HdfsErasureCodingPolicy[] = [
  createPolicy('RS-6-3-1024k', 'rs', 6, 3, 1),
  createPolicy('RS-3-2-1024k', 'rs', 3, 2, 2),
  createPolicy('RS-LEGACY-6-3-1024k', 'rs-legacy', 6, 3, 3),
  createPolicy('XOR-2-1-1024k', 'xor', 2, 1, 4),
  createPolicy('RS-10-4-1024k', 'rs', 10, 4, 5),
];

export function getHdfsErasureCodingPolicyById(
  id: number,
  policies: readonly HdfsErasureCodingPolicy[] = HDFS_SYSTEM_ERASURE_CODING_POLICIES,
): HdfsErasureCodingPolicy | undefined {
  return policies.find((policy) => policy.id === id);
}

export function getHdfsErasureCodingPolicyByName(
  name: string,
  policies: readonly HdfsErasureCodingPolicy[] = HDFS_SYSTEM_ERASURE_CODING_POLICIES,
): HdfsErasureCodingPolicy | undefined {
  return policies.find((policy) => policy.name === name);
}

export function validateHdfsErasureCodingPolicy(
  policy: HdfsErasureCodingPolicy,
): HdfsErasureCodingPolicy {
  if (policy.name.length === 0 || policy.name.includes('\0')) {
    throw new RangeError('HDFS erasure coding policy name must be non-empty and contain no NUL characters');
  }
  if (!Number.isSafeInteger(policy.id) || policy.id < 1 || policy.id > 0x7f) {
    throw new RangeError(`Invalid HDFS erasure coding policy ID: ${policy.id}`);
  }
  if (!Number.isSafeInteger(policy.cellSize) || policy.cellSize <= 0 || policy.cellSize % 1024 !== 0) {
    throw new RangeError(`Invalid HDFS erasure coding cell size: ${policy.cellSize}`);
  }
  if (policy.schema.codecName.length === 0 || policy.schema.codecName.includes('\0')
    || !Number.isSafeInteger(policy.schema.dataUnits) || policy.schema.dataUnits < 1
    || !Number.isSafeInteger(policy.schema.parityUnits) || policy.schema.parityUnits < 1
    || policy.schema.dataUnits + policy.schema.parityUnits > HDFS_MAX_ERASURE_CODING_BLOCKS_PER_GROUP) {
    throw new RangeError(`Invalid HDFS erasure coding schema for policy ${policy.name}`);
  }
  if (policy.state !== HdfsErasureCodingPolicyState.DISABLED
    && policy.state !== HdfsErasureCodingPolicyState.ENABLED
    && policy.state !== HdfsErasureCodingPolicyState.REMOVED) {
    throw new RangeError(`Invalid HDFS erasure coding policy state: ${policy.state}`);
  }
  for (const [key, value] of Object.entries(policy.schema.options ?? {})) {
    if (key.length === 0 || key.includes('\0') || value.includes('\0')) {
      throw new RangeError(`Invalid erasure coding schema option in policy ${policy.name}`);
    }
  }
  return {
    ...policy,
    schema: {
      ...policy.schema,
      ...(policy.schema.options === undefined ? {} : { options: { ...policy.schema.options } }),
    },
  };
}

export function encodeHdfsErasureCodingPolicyProto(
  policyValue: HdfsErasureCodingPolicy,
  options: { readonly includeState?: boolean; readonly validate?: boolean } = {},
): Buffer {
  const policy = options.validate === false ? policyValue : validateHdfsErasureCodingPolicy(policyValue);
  const writer = new ProtobufWriter();
  const finish = (): Buffer => (options.includeState === false ? writer : writer.writeEnum(5, policy.state)).toBuffer();
  if (HDFS_SYSTEM_ERASURE_CODING_POLICIES.some((system) => system.id === policy.id
    && system.name === policy.name)) {
    writer.writeUInt32(4, policy.id);
    return finish();
  }
  const schema = new ProtobufWriter()
    .writeString(1, policy.schema.codecName)
    .writeUInt32(2, policy.schema.dataUnits)
    .writeUInt32(3, policy.schema.parityUnits);
  for (const [key, value] of Object.entries(policy.schema.options ?? {}).sort(([left], [right]) => left.localeCompare(right))) {
    schema.writeMessage(4, new ProtobufWriter().writeString(1, key).writeString(2, value));
  }
  writer
    .writeString(1, policy.name)
    .writeMessage(2, schema)
    .writeUInt32(3, policy.cellSize)
    .writeUInt32(4, policy.id);
  return finish();
}

function readPolicyFields(data: Uint8Array) {
  const reader = new ProtobufReader(data);
  let name: string | undefined;
  let schema: HdfsErasureCodingSchema | undefined;
  let cellSize: number | undefined;
  let id: number | undefined;
  let state = HdfsErasureCodingPolicyState.ENABLED;
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) name = reader.readString(tag);
    else if (tag.fieldNumber === 2) schema = decodeHdfsErasureCodingSchema(reader.readMessage(tag));
    else if (tag.fieldNumber === 3) cellSize = reader.readUInt32(tag);
    else if (tag.fieldNumber === 4) id = reader.readUInt32(tag);
    else if (tag.fieldNumber === 5) state = reader.readEnum(tag) as HdfsErasureCodingPolicyState;
    else reader.skipField(tag);
  }
  return { name, schema, cellSize, id, state };
}

/** Reads a policy to add. The caller has to validate it. */
export function decodeHdfsErasureCodingPolicyDefinition(data: Uint8Array): HdfsErasureCodingPolicyDefinition {
  const { schema, cellSize } = readPolicyFields(data);
  return schema === undefined || cellSize === undefined ? decodeHdfsErasureCodingPolicyProto(data) : { schema, cellSize };
}

export function decodeHdfsErasureCodingPolicyProto(
  data: Uint8Array,
  options: { readonly unassignedId?: boolean } = {},
): HdfsErasureCodingPolicy {
  const { name, schema, cellSize, id, state } = readPolicyFields(data);
  if (options.unassignedId && schema !== undefined && cellSize !== undefined) {
    try { return createHdfsErasureCodingPolicyDefinition({ schema, cellSize }); }
    catch (error) { throw new IOException('HDFS erasure coding policy definition is invalid', { cause: error }); }
  }
  if (id !== undefined) {
    const systemPolicy = getHdfsErasureCodingPolicyById(id);
    if (systemPolicy !== undefined) {
      try { return validateHdfsErasureCodingPolicy({ ...systemPolicy, state }); }
      catch (error) { throw new IOException('HDFS erasure coding policy proto is invalid', { cause: error }); }
    }
  }
  if (name === undefined || schema === undefined || cellSize === undefined || id === undefined) {
    throw new IOException('HDFS erasure coding policy proto is missing required fields');
  }
  try {
    return validateHdfsErasureCodingPolicy({ name, schema, cellSize, id, state });
  } catch (error) {
    throw new IOException('HDFS erasure coding policy proto is invalid', { cause: error });
  }
}

export function encodeHdfsErasureCodingPolicyXAttrValue(name: string): Buffer {
  if (name.length === 0 || name.includes('\0')) throw new RangeError('Invalid HDFS erasure coding policy name');
  const output = new DataOutputBuffer();
  WritableUtils.writeString(output, name);
  return output.toBuffer();
}

export function decodeHdfsErasureCodingPolicyXAttrValue(value: Uint8Array): string {
  const input = new DataInputBuffer(value);
  try {
    // Java writes a 4-byte length, so the first byte is 0. Earlier versions of this library wrote a variable-length one.
    const name = value[0] === 0
      ? WritableUtils.readString(input, 1_048_576)
      : WritableUtils.readStringSafely(input, 1_048_576);
    if (name === null || name.length === 0 || name.includes('\0') || input.available() !== 0) {
      throw new IOException('HDFS erasure coding policy XAttr contains an invalid policy name');
    }
    return name;
  } catch (error) {
    if (error instanceof IOException) throw error;
    throw new IOException('HDFS erasure coding policy XAttr is invalid', { cause: error });
  }
}

function decodeHdfsErasureCodingSchema(reader: ProtobufReader): HdfsErasureCodingSchema {
  let codecName: string | undefined;
  let dataUnits: number | undefined;
  let parityUnits: number | undefined;
  const options = Object.create(null) as Record<string, string>;
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) codecName = reader.readString(tag);
    else if (tag.fieldNumber === 2) dataUnits = reader.readUInt32(tag);
    else if (tag.fieldNumber === 3) parityUnits = reader.readUInt32(tag);
    else if (tag.fieldNumber === 4) {
      const option = decodeHdfsErasureCodingSchemaOption(reader.readMessage(tag));
      if (Object.hasOwn(options, option.key)) throw new IOException(`Duplicate HDFS erasure coding schema option: ${option.key}`);
      options[option.key] = option.value;
    } else reader.skipField(tag);
  }
  if (codecName === undefined || dataUnits === undefined || parityUnits === undefined) {
    throw new IOException('HDFS erasure coding schema proto is missing required fields');
  }
  return { codecName, dataUnits, parityUnits, ...(Object.keys(options).length === 0 ? {} : { options }) };
}

function decodeHdfsErasureCodingSchemaOption(reader: ProtobufReader): { readonly key: string; readonly value: string } {
  let key: string | undefined;
  let value: string | undefined;
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    if (tag.fieldNumber === 1) key = reader.readString(tag);
    else if (tag.fieldNumber === 2) value = reader.readString(tag);
    else reader.skipField(tag);
  }
  if (key === undefined || value === undefined) throw new IOException('HDFS erasure coding schema option is missing required fields');
  return { key, value };
}

function createPolicy(
  name: string,
  codecName: string,
  dataUnits: number,
  parityUnits: number,
  id: number,
): HdfsErasureCodingPolicy {
  return {
    name,
    schema: { codecName, dataUnits, parityUnits },
    cellSize: defaultCellSize,
    id,
    state: HdfsErasureCodingPolicyState.DISABLED,
  };
}
