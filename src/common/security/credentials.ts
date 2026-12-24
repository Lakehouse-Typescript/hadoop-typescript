import { AsyncLocalStorage } from 'node:async_hooks';
import { open } from 'node:fs/promises';
import { TextDecoder } from 'node:util';
import { IOException, ProtobufReader } from '../io/index.js';

const credentialsMagic = Buffer.from('HDTS', 'ascii');
const writableCredentialsFormat = 0;
const protobufCredentialsFormat = 1;
const utf8Decoder = new TextDecoder('utf-8', { fatal: true });
const credentialScope = new AsyncLocalStorage<() => Promise<HadoopCredentials | undefined>>();
export const HADOOP_TOKEN_FILE_LOCATION_ENV = 'HADOOP_TOKEN_FILE_LOCATION';

export interface HadoopCredentialToken {
  readonly alias: string;
  readonly identifier: Uint8Array;
  readonly password: Uint8Array;
  readonly kind: string;
  readonly service: string;
}

export interface HadoopCredentials {
  readonly tokens: ReadonlyMap<string, HadoopCredentialToken>;
  readonly secretKeys: ReadonlyMap<string, Buffer>;
}

export interface HadoopCredentialStorage {
  readonly tokens: Map<string, HadoopCredentialToken>;
  readonly secretKeys: Map<string, Buffer>;
}

export function decodeHadoopCredentials(bytes: Uint8Array): HadoopCredentials {
  return decodeHadoopCredentialStorage(Buffer.from(bytes));
}

/** Uses supplied credentials, or the container credential file, for one operation. */
export function withHadoopCredentials<T>(bytes: Uint8Array | undefined, operation: () => Promise<T>): Promise<T> {
  const current = credentialScope.getStore();
  if (bytes === undefined && current !== undefined) return operation();
  let credentials: Promise<HadoopCredentials | undefined> | undefined;
  const load = (): Promise<HadoopCredentials | undefined> => {
    credentials ??= bytes === undefined
      ? readHadoopCredentialsFromEnvironment() : Promise.resolve(decodeHadoopCredentials(bytes));
    return credentials;
  };
  return credentialScope.run(load, operation);
}

export async function getHadoopCredentials(): Promise<HadoopCredentials | undefined> {
  return credentialScope.getStore()?.() ?? readHadoopCredentialsFromEnvironment();
}

async function readHadoopCredentialsFromEnvironment(): Promise<HadoopCredentials | undefined> {
  const path = process.env[HADOOP_TOKEN_FILE_LOCATION_ENV];
  if (path === undefined) return undefined;
  const file = await open(path, 'r');
  try {
    const size = (await file.stat()).size;
    if (size > 16 * 1024 * 1024) throw new IOException('Hadoop credential file exceeds the size limit');
    return decodeHadoopCredentials(await file.readFile());
  } finally {
    await file.close();
  }
}

export function decodeHadoopCredentialStorage(bytes: Buffer): HadoopCredentialStorage {
  if (bytes.byteLength < credentialsMagic.byteLength + 1
    || !bytes.subarray(0, credentialsMagic.byteLength).equals(credentialsMagic)) {
    throw new IOException('Hadoop credential storage is missing its HDTS header');
  }
  const format = bytes[credentialsMagic.byteLength]!;
  if (format === writableCredentialsFormat) return decodeWritableCredentials(bytes);
  if (format === protobufCredentialsFormat) return decodeProtobufCredentials(bytes);
  throw new IOException(`Unsupported Hadoop credential storage format: ${format}`);
}

function decodeWritableCredentials(bytes: Buffer): HadoopCredentialStorage {
  const state: HadoopCredentialStorage = { tokens: new Map(), secretKeys: new Map() };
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

function decodeProtobufCredentials(bytes: Buffer): HadoopCredentialStorage {
  const state: HadoopCredentialStorage = { tokens: new Map(), secretKeys: new Map() };
  const storage = new ProtobufReader(bytes.subarray(credentialsMagic.byteLength + 1));
  const reader = storage.readDelimitedMessage();
  if (!storage.isAtEnd) throw new IOException('Hadoop credential storage contains trailing bytes');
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
  readonly token?: HadoopCredentialToken;
  readonly secret?: Buffer;
} {
  const reader = new ProtobufReader(bytes);
  let alias: string | undefined;
  let token: HadoopCredentialToken | undefined;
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

function decodeCredentialToken(bytes: Uint8Array, alias: string): HadoopCredentialToken {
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

export function encodeHadoopCredentials(credentials: HadoopCredentialStorage): Buffer {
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

