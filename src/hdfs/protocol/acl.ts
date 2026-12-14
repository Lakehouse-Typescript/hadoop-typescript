import { IOException } from '../../common/io/index.js';
import { ProtobufReader, ProtobufWriter } from '../../common/io/protobuf.js';
import {
  AclEntryScope,
  AclEntryType,
  validateAclEntries,
  type AclEntry,
  type AclStatus,
} from '../../common/fs/acl.js';

export function encodeAclEntryProto(entry: AclEntry): Buffer {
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
    .writeEnum(3, entry.permission ?? 0);
  if (entry.name !== undefined) writer.writeString(4, entry.name);
  return writer.toBuffer();
}

export function decodeAclEntryProto(bytes: Uint8Array): AclEntry {
  return decodeAclEntryProtoReader(new ProtobufReader(bytes));
}

export function decodeAclEntryProtoReader(reader: ProtobufReader): AclEntry {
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
    || permission === undefined || permission < 0 || permission > 7 || name === '') {
    throw new IOException('AclEntryProto is missing a required or valid field');
  }
  const entry = {
    type: types[type]!,
    scope: scopes[scope]!,
    permission,
    ...(name === undefined ? {} : { name }),
  };
  try {
    return validateAclEntries([entry], false)[0]!;
  } catch (error) {
    throw new IOException('AclEntryProto contains an invalid name or type', { cause: error });
  }
}

export function encodeAclStatusProto(status: AclStatus): Buffer {
  const proto = new ProtobufWriter()
    .writeString(1, status.owner)
    .writeString(2, status.group)
    .writeBool(3, status.stickyBit);
  for (const entry of status.entries) proto.writeMessage(4, encodeAclEntryProto(entry));
  if (status.permission !== undefined) {
    proto.writeMessage(5, new ProtobufWriter().writeUInt32(1, status.permission));
  }
  return proto.toBuffer();
}

export function decodeAclStatusProto(bytes: Uint8Array): AclStatus {
  const reader = new ProtobufReader(bytes);
  let owner: string | undefined;
  let group: string | undefined;
  let stickyBit: boolean | undefined;
  let permission: number | undefined;
  const entries: AclEntry[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) owner = reader.readString(field);
    else if (field.fieldNumber === 2) group = reader.readString(field);
    else if (field.fieldNumber === 3) stickyBit = reader.readBool(field);
    else if (field.fieldNumber === 4) entries.push(decodeAclEntryProtoReader(reader.readMessage(field)));
    else if (field.fieldNumber === 5) permission = readFsPermission(reader.readMessage(field));
    else reader.skipField(field);
  }
  if (owner === undefined || group === undefined || stickyBit === undefined) {
    throw new IOException('AclStatusProto is missing a required field');
  }
  return { owner, group, stickyBit, entries, ...(permission === undefined ? {} : { permission }) };
}

function readFsPermission(reader: ProtobufReader): number {
  let permission: number | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) permission = reader.readUInt32(field);
    else reader.skipField(field);
  }
  if (permission === undefined) throw new IOException('FsPermissionProto is missing perm');
  return permission;
}
