import { createHmac } from 'node:crypto';
import { TextDecoder } from 'node:util';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import type { HadoopRpcToken } from '../../common/ipc/rpc-sasl.js';
import {
  decodeApplicationAttemptId,
  encodeApplicationAttemptId,
  formatApplicationAttemptId,
  type YarnApplicationAttemptId,
} from './application-client-protocol.js';

const credentialsMagic = Buffer.from('HDTS', 'ascii');
const writableCredentialsFormat = 0;
const protobufCredentialsFormat = 1;
const utf8Decoder = new TextDecoder('utf-8', { fatal: true });

export const YARN_AMRM_TOKEN_KIND = 'YARN_AM_RM_TOKEN';
export const YARN_APPLICATION_SUBMIT_TIME_ENV = 'APP_SUBMIT_TIME_ENV';
export const YARN_APPLICATION_WEB_PROXY_BASE_ENV = 'APPLICATION_WEB_PROXY_BASE';
export const HADOOP_TOKEN_FILE_LOCATION_ENV = 'HADOOP_TOKEN_FILE_LOCATION';

export interface YarnAMRMTokenIdentifier {
  readonly applicationAttemptId: YarnApplicationAttemptId;
  readonly keyId: number;
}

export interface YarnCredentialToken {
  readonly alias: string;
  readonly identifier: Uint8Array;
  readonly password: Uint8Array;
  readonly kind: string;
  readonly service: string;
}

export interface YarnCredentials {
  readonly tokens: ReadonlyMap<string, YarnCredentialToken>;
  readonly secretKeys: ReadonlyMap<string, Buffer>;
}

interface WritableCredentialsState {
  readonly tokens: Map<string, YarnCredentialToken>;
  readonly secretKeys: Map<string, Buffer>;
}

export function encodeYarnAMRMTokenIdentifier(identifier: YarnAMRMTokenIdentifier): Buffer {
  return new ProtobufWriter()
    .writeMessage(1, encodeApplicationAttemptId(identifier.applicationAttemptId))
    .writeInt32(2, identifier.keyId)
    .toBuffer();
}

export function decodeYarnAMRMTokenIdentifier(bytes: Uint8Array): YarnAMRMTokenIdentifier {
  const reader = new ProtobufReader(bytes);
  let applicationAttemptId: YarnApplicationAttemptId | undefined;
  let keyId: number | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) applicationAttemptId = decodeApplicationAttemptId(reader.readBytes(field));
    else if (field.fieldNumber === 2) keyId = reader.readInt32(field);
    else reader.skipField(field);
  }
  if (applicationAttemptId === undefined || keyId === undefined) {
    throw new IOException('AMRMTokenIdentifierProto is missing appAttemptId or keyId');
  }
  return { applicationAttemptId, keyId };
}

export function createYarnAMRMToken(
  applicationAttemptId: YarnApplicationAttemptId,
  keyId: number,
  masterKey: Uint8Array,
): YarnCredentialToken {
  const identifier = encodeYarnAMRMTokenIdentifier({ applicationAttemptId, keyId });
  return {
    alias: '',
    identifier,
    password: createYarnAMRMTokenPassword(identifier, masterKey),
    kind: YARN_AMRM_TOKEN_KIND,
    service: '',
  };
}

export function createYarnAMRMTokenPassword(identifier: Uint8Array, masterKey: Uint8Array): Buffer {
  return createHmac('sha1', Buffer.from(masterKey)).update(identifier).digest();
}

export function decodeYarnCredentials(bytes: Uint8Array): YarnCredentials {
  return decodeCredentialsStorage(Buffer.from(bytes));
}

export function getYarnAMRMTokenFromCredentials(
  bytes: Uint8Array,
  expectedAttemptId?: YarnApplicationAttemptId,
): HadoopRpcToken | undefined {
  const candidates = [...decodeYarnCredentials(bytes).tokens.values()]
    .filter((token) => token.kind === YARN_AMRM_TOKEN_KIND)
    .filter((token) => expectedAttemptId === undefined
      || sameApplicationAttempt(decodeYarnAMRMTokenIdentifier(token.identifier).applicationAttemptId, expectedAttemptId));
  if (candidates.length === 0) return undefined;
  if (candidates.length > 1) {
    throw new IOException('Hadoop credentials contain multiple YARN AMRM tokens for the requested application attempt');
  }
  const token = candidates[0]!;
  const identifier = decodeYarnAMRMTokenIdentifier(token.identifier);
  return {
    identifier: Buffer.from(token.identifier),
    password: Buffer.from(token.password),
    effectiveUser: formatApplicationAttemptId(identifier.applicationAttemptId),
  };
}

export function addYarnCredentialToken(
  credentialsBytes: Uint8Array | undefined,
  token: YarnCredentialToken,
): Buffer {
  const credentials = credentialsBytes === undefined
    ? { tokens: new Map<string, YarnCredentialToken>(), secretKeys: new Map<string, Buffer>() }
    : decodeCredentialsStorage(Buffer.from(credentialsBytes));
  credentials.tokens.set(token.alias, copyCredentialToken(token));
  return encodeWritableCredentials(credentials);
}

/** Adds AMRM credentials and Hadoop launch environment values while retaining other protobuf fields. */
export function injectYarnAMRMToken(
  launchContextBytes: Uint8Array,
  token: YarnCredentialToken,
  environmentOverrides: Readonly<Record<string, string>> = {},
): Buffer {
  const source = Buffer.from(launchContextBytes);
  const reader = new ProtobufReader(source);
  const fields: (Buffer | undefined)[] = [];
  let credentialsBytes: Buffer | undefined;
  let hasTokensField = false;
  for (let fieldStart = reader.position, field = reader.nextField(); field !== null;
    fieldStart = reader.position, field = reader.nextField()) {
    if (field.fieldNumber === 2) {
      credentialsBytes = reader.readBytes(field);
      fields.push(undefined);
      hasTokensField = true;
    } else {
      reader.skipField(field);
      fields.push(Buffer.from(source.subarray(fieldStart, reader.position)));
    }
  }

  const tokenStorage = addYarnCredentialToken(credentialsBytes, token);
  const encodedTokensField = new ProtobufWriter().writeBytes(2, tokenStorage).toBuffer();
  for (const [key, value] of Object.entries(environmentOverrides)) {
    fields.push(new ProtobufWriter().writeMessage(4, new ProtobufWriter()
      .writeString(1, key)
      .writeString(2, value)
      .toBuffer()).toBuffer());
  }
  if (hasTokensField) {
    const tokenFieldIndex = fields.lastIndexOf(undefined);
    return Buffer.concat(fields.flatMap((field, index) => index === tokenFieldIndex
      ? [encodedTokensField]
      : field === undefined ? [] : [field]));
  }
  const preservedFields = fields.filter((field): field is Buffer => field !== undefined);
  return Buffer.concat([...preservedFields, encodedTokensField]);
}

function decodeCredentialsStorage(bytes: Buffer): WritableCredentialsState {
  if (bytes.byteLength < credentialsMagic.byteLength + 1
    || !bytes.subarray(0, credentialsMagic.byteLength).equals(credentialsMagic)) {
    throw new IOException('Hadoop credential storage is missing its HDTS header');
  }
  const format = bytes[credentialsMagic.byteLength]!;
  if (format === writableCredentialsFormat) return decodeWritableCredentials(bytes);
  if (format === protobufCredentialsFormat) return decodeProtobufCredentials(bytes);
  throw new IOException(`Unsupported Hadoop credential storage format: ${format}`);
}

function decodeWritableCredentials(bytes: Buffer): WritableCredentialsState {
  const state: WritableCredentialsState = { tokens: new Map(), secretKeys: new Map() };
  const cursor = { offset: credentialsMagic.byteLength + 1 };
  const tokenCount = readWritableCount(bytes, cursor, 'token');
  for (let index = 0; index < tokenCount; index += 1) {
    const alias = readWritableText(bytes, cursor);
    const identifier = readWritableBytes(bytes, cursor);
    const password = readWritableBytes(bytes, cursor);
    const kind = readWritableText(bytes, cursor);
    const service = readWritableText(bytes, cursor);
    state.tokens.set(alias, { alias, identifier, password, kind, service });
  }
  const secretKeyCount = readWritableCount(bytes, cursor, 'secret key');
  for (let index = 0; index < secretKeyCount; index += 1) {
    const alias = readWritableText(bytes, cursor);
    state.secretKeys.set(alias, readWritableBytes(bytes, cursor));
  }
  if (cursor.offset !== bytes.byteLength) throw new IOException('Hadoop credential storage contains trailing bytes');
  return state;
}

function decodeProtobufCredentials(bytes: Buffer): WritableCredentialsState {
  const state: WritableCredentialsState = { tokens: new Map(), secretKeys: new Map() };
  const reader = new ProtobufReader(bytes.subarray(credentialsMagic.byteLength + 1));
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      const entry = decodeCredentialEntry(reader.readBytes(field));
      if (entry.token !== undefined) state.tokens.set(entry.alias, entry.token);
      if (entry.secret !== undefined) state.secretKeys.set(entry.alias, entry.secret);
    } else if (field.fieldNumber === 2) {
      const entry = decodeCredentialEntry(reader.readBytes(field));
      if (entry.secret !== undefined) state.secretKeys.set(entry.alias, entry.secret);
    } else {
      reader.skipField(field);
    }
  }
  return state;
}

function decodeCredentialEntry(bytes: Uint8Array): {
  readonly alias: string;
  readonly token?: YarnCredentialToken;
  readonly secret?: Buffer;
} {
  const reader = new ProtobufReader(bytes);
  let alias: string | undefined;
  let token: YarnCredentialToken | undefined;
  let secret: Buffer | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) alias = reader.readString(field);
    else if (field.fieldNumber === 2) token = decodeCredentialToken(reader.readBytes(field), alias ?? '');
    else if (field.fieldNumber === 3) secret = reader.readBytes(field);
    else reader.skipField(field);
  }
  if (alias === undefined) throw new IOException('CredentialsKVProto is missing alias');
  if (token !== undefined) token = { ...token, alias };
  return {
    alias,
    ...(token === undefined ? {} : { token }),
    ...(secret === undefined ? {} : { secret }),
  };
}

function decodeCredentialToken(bytes: Uint8Array, alias: string): YarnCredentialToken {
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
  return { alias, identifier, password, kind, service };
}

function encodeWritableCredentials(credentials: WritableCredentialsState): Buffer {
  const chunks: Buffer[] = [credentialsMagic, Buffer.from([writableCredentialsFormat]), encodeWritableVInt(credentials.tokens.size)];
  for (const token of credentials.tokens.values()) {
    chunks.push(
      encodeWritableText(token.alias),
      encodeWritableBytes(token.identifier),
      encodeWritableBytes(token.password),
      encodeWritableText(token.kind),
      encodeWritableText(token.service),
    );
  }
  chunks.push(encodeWritableVInt(credentials.secretKeys.size));
  for (const [alias, secret] of credentials.secretKeys) {
    chunks.push(encodeWritableText(alias), encodeWritableBytes(secret));
  }
  return Buffer.concat(chunks);
}

function readWritableCount(bytes: Buffer, cursor: { offset: number }, label: string): number {
  const value = readWritableVInt(bytes, cursor);
  if (value < 0 || value > bytes.byteLength - cursor.offset) {
    throw new IOException(`Invalid Hadoop credential ${label} count: ${value}`);
  }
  return value;
}

function readWritableText(bytes: Buffer, cursor: { offset: number }): string {
  const value = readWritableBytes(bytes, cursor);
  try {
    return utf8Decoder.decode(value);
  } catch (error) {
    throw new IOException('Hadoop credential Text value is not valid UTF-8', { cause: error });
  }
}

function readWritableBytes(bytes: Buffer, cursor: { offset: number }): Buffer {
  const length = readWritableVInt(bytes, cursor);
  if (length < 0 || length > bytes.byteLength - cursor.offset) {
    throw new IOException(`Invalid Hadoop credential byte length: ${length}`);
  }
  const value = Buffer.from(bytes.subarray(cursor.offset, cursor.offset + length));
  cursor.offset += length;
  return value;
}

function readWritableVInt(bytes: Buffer, cursor: { offset: number }): number {
  if (cursor.offset >= bytes.byteLength) throw new IOException('Truncated Hadoop credential VInt');
  const firstByte = bytes.readInt8(cursor.offset++);
  const size = decodeWritableVIntSize(firstByte);
  if (size === 1) return firstByte;
  if (size - 1 > bytes.byteLength - cursor.offset) throw new IOException('Truncated Hadoop credential VInt');
  let value = 0n;
  for (let index = 0; index < size - 1; index += 1) {
    value = (value << 8n) | BigInt(bytes[cursor.offset++]!);
  }
  if (isNegativeWritableVInt(firstByte)) value = ~value;
  if (value < BigInt(Number.MIN_SAFE_INTEGER) || value > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new IOException(`Hadoop credential VInt is outside the safe integer range: ${value}`);
  }
  return Number(value);
}

function decodeWritableVIntSize(value: number): number {
  if (value >= -112) return 1;
  return value < -120 ? -119 - value : -111 - value;
}

function isNegativeWritableVInt(value: number): boolean {
  return value < -120 || (value >= -112 && value < 0);
}

function encodeWritableText(value: string): Buffer {
  return encodeWritableBytes(Buffer.from(value, 'utf8'));
}

function encodeWritableBytes(value: Uint8Array): Buffer {
  const bytes = Buffer.from(value);
  return Buffer.concat([encodeWritableVInt(bytes.byteLength), bytes]);
}

function encodeWritableVInt(value: number): Buffer {
  if (!Number.isSafeInteger(value)) throw new RangeError(`Hadoop credential VInt is not a safe integer: ${value}`);
  if (value >= -112 && value <= 127) return Buffer.from([value & 0xff]);

  let encoded = BigInt(value);
  let firstByte = -112;
  if (encoded < 0n) {
    encoded ^= -1n;
    firstByte = -120;
  }
  let remaining = encoded;
  while (remaining !== 0n) {
    remaining >>= 8n;
    firstByte -= 1;
  }
  const byteCount = firstByte < -120 ? -(firstByte + 120) : -(firstByte + 112);
  const output = Buffer.allocUnsafe(byteCount + 1);
  output[0] = firstByte & 0xff;
  for (let index = byteCount; index > 0; index -= 1) {
    output[index] = Number(encoded & 0xffn);
    encoded >>= 8n;
  }
  return output;
}

function copyCredentialToken(token: YarnCredentialToken): YarnCredentialToken {
  return {
    alias: token.alias,
    identifier: Buffer.from(token.identifier),
    password: Buffer.from(token.password),
    kind: token.kind,
    service: token.service,
  };
}

function sameApplicationAttempt(left: YarnApplicationAttemptId, right: YarnApplicationAttemptId): boolean {
  return left.attemptId === right.attemptId
    && left.applicationId.id === right.applicationId.id
    && left.applicationId.clusterTimestamp === right.applicationId.clusterTimestamp;
}
