import { createHmac, randomBytes, randomInt, timingSafeEqual } from 'node:crypto';
import type { HdfsConfiguration } from '../../common/config/index.js';
import {
  DataInputBuffer, DataOutputBuffer, IOException, ProtobufReader, ProtobufWriter, WritableUtils,
} from '../../common/io/index.js';
import { HdfsStorageType, type HdfsBlockToken, type HdfsLocatedBlock } from './block-locations.js';

export enum HdfsBlockAccessMode {
  READ = 1,
  WRITE = 2,
  COPY = 3,
  REPLACE = 4,
}

export interface HdfsBlockKey {
  readonly id: number;
  readonly expiryDate: bigint;
  readonly key: Buffer;
}

export interface HdfsExportedBlockKeys {
  readonly enabled: boolean;
  readonly updateInterval: bigint;
  readonly tokenLifetime: bigint;
  readonly currentKey: HdfsBlockKey;
  readonly allKeys: readonly HdfsBlockKey[];
}

export interface HdfsDataTransferEncryptionKey {
  readonly keyId: number;
  readonly blockPoolId: string;
  readonly nonce: Buffer;
  readonly encryptionKey: Buffer;
  readonly expiryDate: bigint;
  readonly encryptionAlgorithm?: string;
}

interface BlockTokenIdentifier {
  readonly expiryDate: bigint;
  readonly keyId: number;
  readonly userId?: string;
  readonly blockPoolId: string;
  readonly blockId: bigint;
  readonly modes: readonly HdfsBlockAccessMode[];
  readonly storageTypes: readonly number[];
  readonly storageIds: readonly string[];
  readonly handshakeSecret?: Buffer;
}

const emptyKey: HdfsBlockKey = { id: 0, expiryDate: 0n, key: Buffer.alloc(0) };
const emptyToken: HdfsBlockToken = {
  identifier: Buffer.alloc(0), password: Buffer.alloc(0), kind: '', service: '',
};
const maximumIdentifierLength = 64 * 1024;
const maximumListLength = 4096;

/** Generates and verifies Hadoop block tokens and distributes their rotating keys. */
export class HdfsBlockTokenManager {
  readonly #poolId: string;
  readonly #master: boolean;
  readonly #required: boolean;
  readonly #protobuf: boolean;
  readonly #algorithm: string;
  readonly #keyBytes: number;
  readonly #updateInterval: bigint;
  #tokenLifetime: bigint;
  readonly #encryptionAlgorithm: string | undefined;
  readonly #keys = new Map<number, HdfsBlockKey>();
  #enabled: boolean;
  #current: HdfsBlockKey = emptyKey;
  #next: HdfsBlockKey = emptyKey;
  #serial = 0;
  #lastUpdate = 0n;

  constructor(configuration: HdfsConfiguration, poolId: string, master: boolean) {
    this.#poolId = poolId;
    this.#master = master;
    this.#required = configuration.getBoolean('dfs.block.access.token.enable', false);
    this.#enabled = this.#required;
    this.#protobuf = configuration.getBoolean('dfs.block.access.token.protobuf.enable', false);
    const algorithm = configuration.getTrimmed('hadoop.security.secret-manager.key-generator.algorithm', 'HmacSHA1');
    const algorithms: Record<string, string> = { HMACSHA1: 'sha1', HMACSHA256: 'sha256', HMACSHA512: 'sha512' };
    const hash = algorithms[algorithm.toUpperCase()];
    if (hash === undefined) throw new IOException('Unsupported Hadoop secret manager algorithm: ' + algorithm);
    this.#algorithm = hash;
    const keyBits = configuration.getInt('hadoop.security.secret-manager.key-length', 64);
    if (!Number.isSafeInteger(keyBits) || keyBits < 8 || keyBits > 4096 || keyBits % 8 !== 0) {
      throw new RangeError('Invalid Hadoop secret manager key length: ' + keyBits);
    }
    this.#keyBytes = keyBits / 8;
    this.#updateInterval = durationMinutes(configuration, 'dfs.block.access.key.update.interval');
    this.#tokenLifetime = durationMinutes(configuration, 'dfs.block.access.token.lifetime');
    this.#encryptionAlgorithm = configuration.getTrimmed('dfs.encrypt.data.transfer.algorithm') || undefined;
    if (master && this.#enabled) {
      this.#serial = randomInt(0x7ffffffe);
      this.#lastUpdate = BigInt(Date.now());
      this.#current = this.newKey(this.#lastUpdate + 2n * this.#updateInterval + this.#tokenLifetime);
      this.#next = this.newKey(this.#lastUpdate + 3n * this.#updateInterval + this.#tokenLifetime);
    }
  }

  get enabled(): boolean { return this.#enabled; }

  rotateIfDue(): boolean {
    if (!this.#master || !this.#enabled) return false;
    const now = BigInt(Date.now());
    if (now - this.#lastUpdate <= this.#updateInterval) return false;
    for (const [id, key] of this.#keys) {
      if (key.expiryDate < now) this.#keys.delete(id);
    }
    this.#keys.set(this.#current.id, { ...this.#current, expiryDate: now + this.#updateInterval + this.#tokenLifetime });
    this.#current = { ...this.#next, expiryDate: now + 2n * this.#updateInterval + this.#tokenLifetime };
    this.#keys.set(this.#current.id, this.#current);
    this.#next = this.newKey(now + 3n * this.#updateInterval + this.#tokenLifetime);
    this.#lastUpdate = now;
    return true;
  }

  exportKeys(): HdfsExportedBlockKeys {
    if (!this.#enabled) {
      return { enabled: false, updateInterval: 0n, tokenLifetime: 0n, currentKey: emptyKey, allKeys: [] };
    }
    if (!this.#master) throw new IOException('Only the NameNode can export block keys');
    return {
      enabled: true, updateInterval: this.#updateInterval, tokenLifetime: this.#tokenLifetime,
      currentKey: this.#current, allKeys: [...this.#keys.values()],
    };
  }

  importKeys(keys: HdfsExportedBlockKeys): void {
    if (this.#master) throw new IOException('The NameNode cannot import DataNode block keys');
    if (!keys.enabled) {
      if (this.#required) throw new IOException('The NameNode has disabled required HDFS block tokens');
      this.#enabled = false;
      this.#keys.clear();
      this.#current = emptyKey;
      return;
    }
    if (keys.currentKey.key.byteLength === 0) throw new IOException('HDFS block key is empty');
    this.#enabled = true;
    this.#tokenLifetime = keys.tokenLifetime;
    const now = BigInt(Date.now());
    for (const [id, key] of this.#keys) {
      if (key.expiryDate < now) this.#keys.delete(id);
    }
    for (const key of [...keys.allKeys, keys.currentKey]) {
      if (key.key.byteLength !== 0 && key.expiryDate >= now) {
        this.#keys.set(key.id, { ...key, key: Buffer.from(key.key) });
      }
    }
    this.#current = this.#keys.get(keys.currentKey.id) ?? emptyKey;
  }

  issueToken(
    blockId: bigint, mode: HdfsBlockAccessMode | readonly HdfsBlockAccessMode[], userId?: string,
    storageTypes: readonly number[] = [], storageIds: readonly string[] = [],
  ): HdfsBlockToken {
    if (!this.#enabled) return { ...emptyToken };
    const key = this.#current;
    if (key.key.byteLength === 0 || key.expiryDate < BigInt(Date.now())) {
      throw new IOException('No current HDFS block key is available');
    }
    const id: BlockTokenIdentifier = {
      expiryDate: BigInt(Date.now()) + this.#tokenLifetime, keyId: key.id,
      ...(userId === undefined ? {} : { userId }), blockPoolId: this.#poolId, blockId,
      modes: typeof mode === 'number' ? [mode] : mode, storageTypes, storageIds,
    };
    const identifier = encodeIdentifier(id, this.#protobuf);
    return { identifier, password: this.password(identifier, key), kind: 'HDFS_BLOCK_TOKEN', service: '' };
  }

  resolvePassword(identifier: Buffer): { readonly password: Buffer; readonly effectiveUser?: string } | undefined {
    try {
      const id = decodeIdentifier(identifier);
      const key = this.#keys.get(id.keyId);
      if (!this.#enabled || id.blockPoolId !== this.#poolId || id.expiryDate < BigInt(Date.now()) || key === undefined) {
        return undefined;
      }
      return { password: this.password(identifier, key), ...(id.userId ? { effectiveUser: id.userId } : {}) };
    } catch {
      return undefined;
    }
  }

  verifyToken(
    token: HdfsBlockToken, mode: HdfsBlockAccessMode,
    block: Pick<HdfsLocatedBlock, 'blockPoolId' | 'blockId'>,
    storageTypes: readonly number[] = [], storageIds: readonly string[] = [],
  ): boolean {
    try {
      const id = decodeIdentifier(token.identifier);
      if (id.blockPoolId !== block.blockPoolId || id.blockId !== BigInt.asUintN(64, block.blockId)
        || !id.modes.includes(mode) || !containsValues(id.storageTypes, storageTypes)
        || !containsValues(id.storageIds, storageIds)) return false;
      const credentials = this.resolvePassword(token.identifier);
      return credentials !== undefined && token.password.byteLength === credentials.password.byteLength
        && timingSafeEqual(token.password, credentials.password);
    } catch {
      return false;
    }
  }

  generateDataEncryptionKey(): HdfsDataTransferEncryptionKey {
    const key = this.#current;
    if (!this.#enabled || key.key.byteLength === 0) throw new IOException('HDFS block keys are unavailable');
    const nonce = randomBytes(8);
    return {
      keyId: key.id, blockPoolId: this.#poolId, nonce, encryptionKey: this.password(nonce, key),
      expiryDate: BigInt(Date.now()) + this.#tokenLifetime,
      ...(this.#encryptionAlgorithm === undefined ? {} : { encryptionAlgorithm: this.#encryptionAlgorithm }),
    };
  }

  retrieveDataEncryptionKey(keyId: number, nonce: Buffer, blockPoolId: string): Buffer | undefined {
    const key = this.#keys.get(keyId);
    return this.#enabled && blockPoolId === this.#poolId && key !== undefined ? this.password(nonce, key) : undefined;
  }

  getTokenHandshakeSecret(identifier: Buffer): { readonly blockPoolId: string; readonly secret: Buffer } | undefined {
    try {
      if (this.resolvePassword(identifier) === undefined) return undefined;
      const token = decodeIdentifier(identifier);
      return token.handshakeSecret === undefined ? undefined : { blockPoolId: token.blockPoolId, secret: token.handshakeSecret };
    } catch {
      return undefined;
    }
  }

  private newKey(expiryDate: bigint): HdfsBlockKey {
    this.#serial = (this.#serial + 1) % 0x7fffffff;
    const key = { id: this.#serial, expiryDate, key: randomBytes(this.#keyBytes) };
    this.#keys.set(key.id, key);
    return key;
  }

  private password(identifier: Buffer, key: HdfsBlockKey): Buffer {
    return createHmac(this.#algorithm, key.key).update(identifier).digest();
  }
}

export function encodeHdfsExportedBlockKeys(keys: HdfsExportedBlockKeys): Buffer {
  const writer = new ProtobufWriter().writeBool(1, keys.enabled)
    .writeUInt64(2, keys.updateInterval).writeUInt64(3, keys.tokenLifetime)
    .writeMessage(4, encodeKey(keys.currentKey));
  for (const key of keys.allKeys) writer.writeMessage(5, encodeKey(key));
  return writer.toBuffer();
}

export function decodeHdfsExportedBlockKeys(data: Uint8Array): HdfsExportedBlockKeys {
  const reader = new ProtobufReader(data);
  let enabled: boolean | undefined;
  let updateInterval: bigint | undefined;
  let tokenLifetime: bigint | undefined;
  let currentKey: HdfsBlockKey | undefined;
  const allKeys: HdfsBlockKey[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) enabled = reader.readBool(field);
    else if (field.fieldNumber === 2) updateInterval = reader.readUInt64(field);
    else if (field.fieldNumber === 3) tokenLifetime = reader.readUInt64(field);
    else if (field.fieldNumber === 4) currentKey = decodeKey(reader.readMessage(field));
    else if (field.fieldNumber === 5) allKeys.push(decodeKey(reader.readMessage(field)));
    else reader.skipField(field);
  }
  if (enabled === undefined || updateInterval === undefined || tokenLifetime === undefined || currentKey === undefined) {
    throw new IOException('ExportedBlockKeysProto is missing required fields');
  }
  return { enabled, updateInterval, tokenLifetime, currentKey, allKeys };
}

export function encodeHdfsDataTransferEncryptionKey(key: HdfsDataTransferEncryptionKey): Buffer {
  const writer = new ProtobufWriter().writeUInt32(1, key.keyId).writeString(2, key.blockPoolId)
    .writeBytes(3, key.nonce).writeBytes(4, key.encryptionKey).writeUInt64(5, key.expiryDate);
  if (key.encryptionAlgorithm !== undefined) writer.writeString(6, key.encryptionAlgorithm);
  return writer.toBuffer();
}

export function decodeHdfsBlockTokenHandshake(
  identifier: Uint8Array,
): { readonly blockPoolId: string; readonly secret: Buffer } | undefined {
  try {
    const token = decodeIdentifier(Buffer.from(identifier));
    if (token.handshakeSecret === undefined || token.handshakeSecret.length === 0) return undefined;
    return { blockPoolId: token.blockPoolId, secret: token.handshakeSecret };
  } catch {
    return undefined;
  }
}

export function decodeHdfsDataTransferEncryptionKey(data: Uint8Array): HdfsDataTransferEncryptionKey {
  const reader = new ProtobufReader(data);
  let keyId: number | undefined;
  let blockPoolId: string | undefined;
  let nonce: Buffer | undefined;
  let encryptionKey: Buffer | undefined;
  let expiryDate: bigint | undefined;
  let encryptionAlgorithm: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) keyId = reader.readUInt32(field);
    else if (field.fieldNumber === 2) blockPoolId = reader.readString(field);
    else if (field.fieldNumber === 3) nonce = reader.readBytes(field);
    else if (field.fieldNumber === 4) encryptionKey = reader.readBytes(field);
    else if (field.fieldNumber === 5) expiryDate = reader.readUInt64(field);
    else if (field.fieldNumber === 6) encryptionAlgorithm = reader.readString(field);
    else reader.skipField(field);
  }
  if (keyId === undefined || blockPoolId === undefined || nonce === undefined
    || encryptionKey === undefined || expiryDate === undefined) {
    throw new IOException('DataEncryptionKeyProto is missing required fields');
  }
  return { keyId, blockPoolId, nonce, encryptionKey, expiryDate,
    ...(encryptionAlgorithm === undefined ? {} : { encryptionAlgorithm }) };
}

function durationMinutes(configuration: HdfsConfiguration, name: string): bigint {
  const minutes = configuration.getLong(name, 600n);
  if (minutes < 1n || minutes > 1_000_000_000n) throw new RangeError('Invalid ' + name + ': ' + minutes);
  return minutes * 60_000n;
}

function encodeKey(key: HdfsBlockKey): Buffer {
  const writer = new ProtobufWriter().writeUInt32(1, key.id).writeUInt64(2, key.expiryDate);
  if (key.key.byteLength !== 0) writer.writeBytes(3, key.key);
  return writer.toBuffer();
}

function decodeKey(reader: ProtobufReader): HdfsBlockKey {
  let id: number | undefined;
  let expiryDate: bigint | undefined;
  let key: Buffer = Buffer.alloc(0);
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) id = reader.readUInt32(field);
    else if (field.fieldNumber === 2) expiryDate = reader.readUInt64(field);
    else if (field.fieldNumber === 3) key = reader.readBytes(field);
    else reader.skipField(field);
  }
  if (id === undefined || expiryDate === undefined) throw new IOException('BlockKeyProto is missing required fields');
  return { id, expiryDate, key };
}

function encodeIdentifier(id: BlockTokenIdentifier, protobuf: boolean): Buffer {
  if (protobuf) {
    const writer = new ProtobufWriter().writeUInt64(1, id.expiryDate).writeUInt32(2, id.keyId);
    if (id.userId !== undefined) writer.writeString(3, id.userId);
    writer.writeString(4, id.blockPoolId).writeUInt64(5, BigInt.asUintN(64, id.blockId));
    for (const mode of id.modes) writer.writeEnum(6, mode);
    for (const type of id.storageTypes) writer.writeEnum(7, type);
    for (const storageId of id.storageIds) writer.writeString(8, storageId);
    return writer.toBuffer();
  }
  const writer = new DataOutputBuffer();
  WritableUtils.writeVLong(writer, id.expiryDate);
  WritableUtils.writeVInt(writer, id.keyId);
  if (id.userId === undefined) WritableUtils.writeVInt(writer, -1);
  else WritableUtils.writeString(writer, id.userId);
  WritableUtils.writeString(writer, id.blockPoolId);
  WritableUtils.writeVLong(writer, BigInt.asIntN(64, id.blockId));
  WritableUtils.writeVInt(writer, id.modes.length);
  for (const mode of id.modes) WritableUtils.writeString(writer, HdfsBlockAccessMode[mode]!);
  WritableUtils.writeVInt(writer, id.storageTypes.length);
  for (const type of id.storageTypes) {
    const name = HdfsStorageType[type];
    if (name === undefined) throw new IOException('Unknown HDFS storage type: ' + type);
    WritableUtils.writeString(writer, name);
  }
  WritableUtils.writeVInt(writer, id.storageIds.length);
  for (const storageId of id.storageIds) WritableUtils.writeString(writer, storageId);
  return writer.toBuffer();
}

function decodeIdentifier(bytes: Buffer): BlockTokenIdentifier {
  if (bytes.byteLength === 0 || bytes.byteLength > maximumIdentifierLength) throw new IOException('Invalid block token');
  if (bytes[0]! > 0 && bytes[0]! < 128) {
    const reader = new ProtobufReader(bytes);
    let expiryDate = 0n;
    let keyId = 0;
    let userId: string | undefined;
    let blockPoolId = '';
    let blockId = 0n;
    const modes: HdfsBlockAccessMode[] = [];
    const storageTypes: number[] = [];
    const storageIds: string[] = [];
    let handshakeSecret: Buffer | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) expiryDate = reader.readUInt64(field);
      else if (field.fieldNumber === 2) keyId = reader.readUInt32(field);
      else if (field.fieldNumber === 3) userId = reader.readString(field);
      else if (field.fieldNumber === 4) blockPoolId = reader.readString(field);
      else if (field.fieldNumber === 5) blockId = reader.readUInt64(field);
      else if (field.fieldNumber === 6) modes.push(reader.readEnum(field) as HdfsBlockAccessMode);
      else if (field.fieldNumber === 7) storageTypes.push(reader.readEnum(field));
      else if (field.fieldNumber === 8) storageIds.push(reader.readString(field));
      else if (field.fieldNumber === 9) handshakeSecret = reader.readBytes(field);
      else reader.skipField(field);
    }
    return { expiryDate, keyId, ...(userId === undefined ? {} : { userId }), blockPoolId, blockId, modes, storageTypes, storageIds,
      ...(handshakeSecret === undefined ? {} : { handshakeSecret }) };
  }
  const input = new DataInputBuffer(bytes);
  const expiryDate = WritableUtils.readVLong(input);
  const keyId = WritableUtils.readVInt(input);
  const userId = readNullableString(input);
  const blockPoolId = readNullableString(input);
  if (blockPoolId === undefined) throw new IOException('Block token is missing its block pool');
  const blockId = BigInt.asUintN(64, WritableUtils.readVLong(input));
  const modes: HdfsBlockAccessMode[] = [];
  const modeCount = WritableUtils.readVIntInRange(input, 0, 4);
  for (let index = 0; index < modeCount; index += 1) {
    const name = WritableUtils.readStringSafely(input, 64);
    const mode = HdfsBlockAccessMode[name as keyof typeof HdfsBlockAccessMode];
    if (typeof mode !== 'number') throw new IOException('Unknown HDFS block access mode');
    modes.push(mode);
  }
  const storageTypes: number[] = [];
  if (input.available() > 0) {
    const count = WritableUtils.readVIntInRange(input, 0, maximumListLength);
    for (let index = 0; index < count; index += 1) {
      const name = WritableUtils.readStringSafely(input, 64);
      const type = HdfsStorageType[name as keyof typeof HdfsStorageType];
      if (typeof type !== 'number') throw new IOException('Unknown HDFS storage type');
      storageTypes.push(type);
    }
  }
  const storageIds: string[] = [];
  if (input.available() > 0) {
    const count = WritableUtils.readVIntInRange(input, 0, maximumListLength);
    for (let index = 0; index < count; index += 1) storageIds.push(WritableUtils.readStringSafely(input, maximumIdentifierLength));
  }
  let handshakeSecret: Buffer | undefined;
  if (input.available() > 0) {
    const length = WritableUtils.readVIntInRange(input, 0, maximumIdentifierLength);
    handshakeSecret = Buffer.alloc(length);
    input.readFully(handshakeSecret);
  }
  return { expiryDate, keyId, ...(userId === undefined ? {} : { userId }), blockPoolId, blockId, modes, storageTypes, storageIds,
    ...(handshakeSecret === undefined ? {} : { handshakeSecret }) };
}

function readNullableString(input: DataInputBuffer): string | undefined {
  const length = WritableUtils.readVIntInRange(input, -1, maximumIdentifierLength);
  if (length === -1) return undefined;
  const bytes = Buffer.alloc(length);
  input.readFully(bytes);
  return bytes.toString('utf8');
}

function containsValues(allowed: readonly (string | number)[], requested: readonly (string | number)[]): boolean {
  if (allowed.length === 0 || requested.length === 0) return true;
  const remaining = [...allowed];
  for (const value of requested) {
    const index = remaining.indexOf(value);
    if (index < 0) return false;
    remaining.splice(index, 1);
  }
  return true;
}
