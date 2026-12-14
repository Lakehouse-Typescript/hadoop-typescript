import { createHmac } from 'node:crypto';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  decodeApplicationAttemptId,
  encodeApplicationAttemptId,
  formatApplicationAttemptId,
  type YarnApplicationAttemptId,
} from './application-client-protocol.js';
import {
  decodeNodeId,
  encodeNodeId,
  type YarnNodeId,
  type YarnMasterKey,
} from './resource-tracker-protocol.js';

export const YARN_NM_TOKEN_KIND = 'NMToken';

export interface YarnNMTokenIdentifier {
  readonly applicationAttemptId: YarnApplicationAttemptId;
  readonly nodeId: YarnNodeId;
  readonly appSubmitter: string;
  readonly keyId: number;
}

export interface YarnNMTokenValue {
  readonly identifier: Uint8Array;
  readonly password: Uint8Array;
  readonly kind: string;
  readonly service: string;
}

export interface YarnNMToken {
  readonly nodeId: YarnNodeId;
  readonly token: YarnNMTokenValue;
}

export function encodeYarnNMTokenIdentifier(identifier: YarnNMTokenIdentifier): Buffer {
  return new ProtobufWriter()
    .writeMessage(1, encodeApplicationAttemptId(identifier.applicationAttemptId))
    .writeMessage(2, encodeNodeId(identifier.nodeId))
    .writeString(3, identifier.appSubmitter)
    .writeInt32(4, identifier.keyId)
    .toBuffer();
}

export function decodeYarnNMTokenIdentifier(bytes: Uint8Array): YarnNMTokenIdentifier {
  const reader = new ProtobufReader(bytes);
  let applicationAttemptId: YarnApplicationAttemptId | undefined;
  let nodeId: YarnNodeId | undefined;
  let appSubmitter: string | undefined;
  let keyId: number | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) applicationAttemptId = decodeApplicationAttemptId(reader.readBytes(field));
    else if (field.fieldNumber === 2) nodeId = decodeNodeId(reader.readBytes(field));
    else if (field.fieldNumber === 3) appSubmitter = reader.readString(field);
    else if (field.fieldNumber === 4) keyId = reader.readInt32(field);
    else reader.skipField(field);
  }
  if (applicationAttemptId === undefined || nodeId === undefined || appSubmitter === undefined || keyId === undefined) {
    throw new IOException('NMTokenIdentifierProto is missing appAttemptId, nodeId, appSubmitter, or keyId');
  }
  return { applicationAttemptId, nodeId, appSubmitter, keyId };
}

export function createYarnNMToken(
  identifier: YarnNMTokenIdentifier,
  masterKey: Uint8Array,
): YarnNMToken {
  const encodedIdentifier = encodeYarnNMTokenIdentifier(identifier);
  return {
    nodeId: identifier.nodeId,
    token: {
      identifier: encodedIdentifier,
      password: createYarnNMTokenPassword(encodedIdentifier, masterKey),
      kind: YARN_NM_TOKEN_KIND,
      service: `${identifier.nodeId.host}:${identifier.nodeId.port}`,
    },
  };
}

export function createYarnNMTokenPassword(identifier: Uint8Array, masterKey: Uint8Array): Buffer {
  return createHmac('sha1', Buffer.from(masterKey)).update(identifier).digest();
}

export function encodeYarnNMToken(nmToken: YarnNMToken): Buffer {
  return new ProtobufWriter()
    .writeMessage(1, encodeNodeId(nmToken.nodeId))
    .writeMessage(2, encodeToken(nmToken.token))
    .toBuffer();
}

export function decodeYarnNMToken(bytes: Uint8Array): YarnNMToken {
  const reader = new ProtobufReader(bytes);
  let nodeId: YarnNodeId | undefined;
  let token: YarnNMTokenValue | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) nodeId = decodeNodeId(reader.readBytes(field));
    else if (field.fieldNumber === 2) token = decodeToken(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (nodeId === undefined || token === undefined) throw new IOException('NMTokenProto is missing node_id or token');
  return { nodeId, token };
}

export function resolveYarnNMTokenCredentials(
  identifierBytes: Uint8Array,
  masterKey: YarnMasterKey | undefined,
  nodeId: YarnNodeId | undefined,
): { readonly password: Buffer; readonly effectiveUser: string } | undefined {
  if (masterKey === undefined || nodeId === undefined) return undefined;
  try {
    const identifier = decodeYarnNMTokenIdentifier(identifierBytes);
    if (identifier.keyId !== masterKey.keyId
      || identifier.nodeId.host !== nodeId.host
      || identifier.nodeId.port !== nodeId.port) return undefined;
    const password = createYarnNMTokenPassword(identifierBytes, masterKey.bytes);
    return { password, effectiveUser: formatApplicationAttemptId(identifier.applicationAttemptId) };
  } catch {
    return undefined;
  }
}

function encodeToken(token: YarnNMTokenValue): Buffer {
  return new ProtobufWriter()
    .writeBytes(1, token.identifier)
    .writeBytes(2, token.password)
    .writeString(3, token.kind)
    .writeString(4, token.service)
    .toBuffer();
}

function decodeToken(bytes: Uint8Array): YarnNMTokenValue {
  const reader = new ProtobufReader(bytes);
  let identifier: Buffer | undefined;
  let password: Buffer | undefined;
  let kind: string | undefined;
  let service: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) identifier = reader.readBytes(field);
    else if (field.fieldNumber === 2) password = reader.readBytes(field);
    else if (field.fieldNumber === 3) kind = reader.readString(field);
    else if (field.fieldNumber === 4) service = reader.readString(field);
    else reader.skipField(field);
  }
  if (identifier === undefined || password === undefined || kind === undefined || service === undefined) {
    throw new IOException('TokenProto is missing identifier, password, kind, or service');
  }
  return { identifier, password, kind, service };
}
