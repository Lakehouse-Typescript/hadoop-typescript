import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import type { Configuration } from '../../common/config/index.js';
import { createHadoopUserNameMapper, type HadoopUserNameMapper } from '../../common/security/kerberos-name.js';
import { AccessControlException } from '../../common/fs/errors.js';
import type { HadoopRpcTokenCredentials } from '../../common/ipc/rpc-sasl.js';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  decodeHdfsDelegationTokenIdentifier, encodeHdfsDelegationTokenIdentifier, HDFS_DELEGATION_TOKEN_KIND,
  type HdfsDelegationKey, type HdfsDelegationToken, type HdfsDelegationTokenIdentifier,
} from '../protocol/delegation-token.js';

export type HdfsDelegationTokenEdit =
  | { readonly kind: 'updateDelegationKey'; readonly key: HdfsDelegationKey }
  | { readonly kind: 'getDelegationToken' | 'renewDelegationToken'; readonly identifier: HdfsDelegationTokenIdentifier; readonly expiryDate: bigint }
  | { readonly kind: 'cancelDelegationToken'; readonly identifier: HdfsDelegationTokenIdentifier };

interface StoredToken {
  readonly identifier: HdfsDelegationTokenIdentifier;
  readonly expiryDate: bigint;
}

/** Maintains the Hadoop delegation-token keys and the active token set. */
export class HdfsDelegationTokenManager {
  readonly #keyUpdateInterval: bigint;
  readonly #tokenRenewInterval: bigint;
  readonly #tokenMaxLifetime: bigint;
  readonly #mapUserName: HadoopUserNameMapper;
  readonly #keys = new Map<number, HdfsDelegationKey>();
  readonly #tokens = new Map<number, StoredToken>();
  #currentKeyId = 0;
  #sequenceNumber = 0;
  #nextKeyUpdate = 0n;
  #nextTokenCleanup = 0n;

  constructor(configuration: Configuration, mapUserName?: HadoopUserNameMapper) {
    this.#mapUserName = mapUserName ?? createHadoopUserNameMapper(
      configuration, configuration.getTrimmed('hadoop.security.authentication', 'simple') === 'kerberos',
      configuration.getTrimmed('dfs.namenode.kerberos.principal', '').match(/@([^@/]+)$/)?.[1],
    );
    this.#keyUpdateInterval = positiveInterval(configuration, 'dfs.namenode.delegation.key.update-interval', 86_400_000n);
    this.#tokenRenewInterval = positiveInterval(configuration, 'dfs.namenode.delegation.token.renew-interval', 86_400_000n);
    this.#tokenMaxLifetime = positiveInterval(configuration, 'dfs.namenode.delegation.token.max-lifetime', 604_800_000n);
  }

  restore(section: Uint8Array): void {
    const input = new ProtobufReader(section);
    const header = input.readDelimitedMessage();
    let keyCount = 0;
    let tokenCount = 0;
    let currentKeyId = 0;
    let sequenceNumber = 0;
    for (let field = header.nextField(); field !== null; field = header.nextField()) {
      switch (field.fieldNumber) {
        case 1: currentKeyId = header.readUInt32(field); break;
        case 2: sequenceNumber = header.readUInt32(field); break;
        case 3: keyCount = header.readUInt32(field); break;
        case 4: tokenCount = header.readUInt32(field); break;
        default: header.skipField(field);
      }
    }
    if (keyCount + tokenCount > input.remaining) throw new IOException('Invalid HDFS delegation-token section');
    const keys = new Map<number, HdfsDelegationKey>();
    const tokens = new Map<number, StoredToken>();
    for (let index = 0; index < keyCount; index += 1) {
      const key = decodeKey(input.readDelimitedMessage());
      if (keys.has(key.id)) throw new IOException('Duplicate HDFS delegation key');
      keys.set(key.id, key);
    }
    for (let index = 0; index < tokenCount; index += 1) {
      const token = decodeStoredToken(input.readDelimitedMessage());
      if (tokens.has(token.identifier.sequenceNumber)) throw new IOException('Duplicate HDFS delegation token');
      tokens.set(token.identifier.sequenceNumber, token);
    }
    if (!input.isAtEnd) throw new IOException('HDFS delegation-token section has trailing records');
    this.#keys.clear();
    this.#tokens.clear();
    for (const [id, key] of keys) this.#keys.set(id, key);
    for (const [id, token] of tokens) this.#tokens.set(id, token);
    this.#currentKeyId = currentKeyId;
    this.#sequenceNumber = sequenceNumber;
    this.#nextKeyUpdate = 0n;
  }

  serialize(): Buffer {
    const keys = [...this.#keys.values()].sort((left, right) => left.id - right.id);
    const tokens = [...this.#tokens.values()].sort((left, right) => left.identifier.sequenceNumber - right.identifier.sequenceNumber);
    const header = new ProtobufWriter().writeUInt32(1, this.#currentKeyId).writeUInt32(2, this.#sequenceNumber)
      .writeUInt32(3, keys.length).writeUInt32(4, tokens.length).toDelimitedBuffer();
    return Buffer.concat([
      header,
      ...keys.map((key) => {
        const out = new ProtobufWriter().writeUInt32(1, key.id).writeUInt64(2, key.expiryDate);
        if (key.key !== undefined) out.writeBytes(3, key.key);
        return out.toDelimitedBuffer();
      }),
      ...tokens.map(({ identifier: id, expiryDate }) => new ProtobufWriter().writeUInt32(1, 0)
        .writeString(2, id.owner).writeString(3, id.renewer).writeString(4, id.realUser)
        .writeUInt64(5, id.issueDate).writeUInt64(6, id.maxDate).writeUInt32(7, id.sequenceNumber)
        .writeUInt32(8, id.masterKeyId).writeUInt64(9, expiryDate).toDelimitedBuffer()),
    ]);
  }

  createKeyUpdate(now = BigInt(Date.now()), force = false): HdfsDelegationTokenEdit | undefined {
    if (!force && this.#nextKeyUpdate > now && this.#keys.has(this.#currentKeyId)) return undefined;
    if (this.#currentKeyId >= 0x7fffffff) throw new IOException('HDFS delegation key IDs are exhausted');
    const key: HdfsDelegationKey = {
      id: this.#currentKeyId + 1,
      expiryDate: now + this.#keyUpdateInterval + this.#tokenMaxLifetime,
      key: randomBytes(8),
    };
    return { kind: 'updateDelegationKey', key };
  }

  createExpirationEdits(now = BigInt(Date.now())): readonly HdfsDelegationTokenEdit[] {
    if (now < this.#nextTokenCleanup) return [];
    this.#nextTokenCleanup = now + 3_600_000n;
    return [...this.#tokens.values()].filter((token) => token.expiryDate < now)
      .map((token) => ({ kind: 'cancelDelegationToken', identifier: token.identifier }));
  }

  pruneExpiredKeys(now = BigInt(Date.now())): void {
    for (const [id, key] of this.#keys) {
      if (id !== this.#currentKeyId && key.expiryDate < now) this.#keys.delete(id);
    }
  }

  createToken(owner: string, renewer: string, realUser: string, now = BigInt(Date.now())): {
    readonly token: HdfsDelegationToken;
    readonly edit: HdfsDelegationTokenEdit;
  } {
    if (owner.length === 0) throw new AccessControlException('An authenticated user is required to issue a delegation token');
    const key = this.#keys.get(this.#currentKeyId)?.key;
    if (key === undefined) throw new IOException('HDFS delegation key is unavailable');
    if (this.#sequenceNumber >= 0x7fffffff) throw new IOException('HDFS delegation token IDs are exhausted');
    const identifier: HdfsDelegationTokenIdentifier = {
      owner, renewer: renewer.length === 0 ? '' : this.#mapUserName(renewer), realUser,
      issueDate: now, maxDate: now + this.#tokenMaxLifetime,
      sequenceNumber: this.#sequenceNumber + 1, masterKeyId: this.#currentKeyId,
    };
    const bytes = encodeHdfsDelegationTokenIdentifier(identifier);
    const token = { identifier: bytes, password: passwordFor(bytes, key), kind: HDFS_DELEGATION_TOKEN_KIND, service: '' };
    const expiryDate = min(identifier.maxDate, now + this.#tokenRenewInterval);
    return { token, edit: { kind: 'getDelegationToken', identifier, expiryDate } };
  }

  renewToken(token: HdfsDelegationToken, renewer: string, now = BigInt(Date.now())): {
    readonly expiryDate: bigint;
    readonly edit: HdfsDelegationTokenEdit;
  } {
    const identifier = this.checkToken(token);
    if (identifier.maxDate < now) throw invalidToken('HDFS delegation token has expired');
    if (identifier.renewer.length === 0 || identifier.renewer !== this.#mapUserName(renewer)) {
      throw new AccessControlException('The caller is not the renewer of this HDFS delegation token');
    }
    const key = this.#keys.get(identifier.masterKeyId)?.key;
    if (key === undefined || !equalBytes(passwordFor(token.identifier, key), token.password)) {
      throw invalidToken('HDFS delegation token password is invalid');
    }
    const expiryDate = min(identifier.maxDate, now + this.#tokenRenewInterval);
    return { expiryDate, edit: { kind: 'renewDelegationToken', identifier, expiryDate } };
  }

  cancelToken(token: HdfsDelegationToken, caller: string): HdfsDelegationTokenEdit {
    const identifier = this.checkToken(token);
    if (caller !== identifier.owner && (identifier.renewer.length === 0 || this.#mapUserName(caller) !== identifier.renewer)) {
      throw new AccessControlException('The caller cannot cancel this HDFS delegation token');
    }
    return { kind: 'cancelDelegationToken', identifier };
  }

  resolve(identifierBytes: Buffer, now = BigInt(Date.now())): HadoopRpcTokenCredentials | undefined {
    try {
      const identifier = decodeHdfsDelegationTokenIdentifier(identifierBytes);
      const stored = this.#tokens.get(identifier.sequenceNumber);
      const key = this.#keys.get(identifier.masterKeyId)?.key;
      if (stored === undefined || key === undefined || stored.expiryDate < now || identifier.maxDate < now
        || !encodeHdfsDelegationTokenIdentifier(stored.identifier).equals(identifierBytes)) return undefined;
      return {
        password: passwordFor(identifierBytes, key), effectiveUser: identifier.owner,
        ...(identifier.realUser.length === 0 ? {} : { realUser: identifier.realUser }),
      };
    } catch {
      return undefined;
    }
  }

  apply(edit: HdfsDelegationTokenEdit): void {
    switch (edit.kind) {
      case 'updateDelegationKey':
        this.#keys.set(edit.key.id, edit.key);
        this.#currentKeyId = Math.max(this.#currentKeyId, edit.key.id);
        this.#nextKeyUpdate = edit.key.expiryDate - this.#tokenMaxLifetime;
        return;
      case 'getDelegationToken':
        this.#sequenceNumber = Math.max(this.#sequenceNumber, edit.identifier.sequenceNumber);
        if (this.#keys.has(edit.identifier.masterKeyId)) {
          this.#tokens.set(edit.identifier.sequenceNumber, { identifier: edit.identifier, expiryDate: edit.expiryDate });
        }
        return;
      case 'renewDelegationToken': {
        const current = this.#tokens.get(edit.identifier.sequenceNumber);
        if (current !== undefined && sameIdentifier(current.identifier, edit.identifier)) {
          this.#tokens.set(edit.identifier.sequenceNumber, { identifier: current.identifier, expiryDate: edit.expiryDate });
        }
        return;
      }
      case 'cancelDelegationToken': {
        const current = this.#tokens.get(edit.identifier.sequenceNumber);
        if (current !== undefined && sameIdentifier(current.identifier, edit.identifier)) this.#tokens.delete(edit.identifier.sequenceNumber);
        return;
      }
    }
  }

  private checkToken(token: HdfsDelegationToken): HdfsDelegationTokenIdentifier {
    if (token.kind !== HDFS_DELEGATION_TOKEN_KIND) throw invalidToken('Unexpected HDFS delegation token kind');
    const identifier = decodeHdfsDelegationTokenIdentifier(token.identifier);
    const stored = this.#tokens.get(identifier.sequenceNumber);
    if (stored === undefined || !sameIdentifier(stored.identifier, identifier)) throw invalidToken('Unknown HDFS delegation token');
    return identifier;
  }
}

function decodeKey(reader: ProtobufReader): HdfsDelegationKey {
  let id = 0;
  let expiryDate = 0n;
  let key: Buffer | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) id = reader.readUInt32(field);
    else if (field.fieldNumber === 2) expiryDate = reader.readUInt64(field);
    else if (field.fieldNumber === 3) key = reader.readBytes(field);
    else reader.skipField(field);
  }
  return { id, expiryDate, ...(key === undefined ? {} : { key }) };
}

function decodeStoredToken(reader: ProtobufReader): StoredToken {
  let version = 0;
  let owner = '';
  let renewer = '';
  let realUser = '';
  let issueDate = 0n;
  let maxDate = 0n;
  let sequenceNumber = 0;
  let masterKeyId = 0;
  let expiryDate = 0n;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    switch (field.fieldNumber) {
      case 1: version = reader.readUInt32(field); break;
      case 2: owner = reader.readString(field); break;
      case 3: renewer = reader.readString(field); break;
      case 4: realUser = reader.readString(field); break;
      case 5: issueDate = reader.readUInt64(field); break;
      case 6: maxDate = reader.readUInt64(field); break;
      case 7: sequenceNumber = reader.readUInt32(field); break;
      case 8: masterKeyId = reader.readUInt32(field); break;
      case 9: expiryDate = reader.readUInt64(field); break;
      default: reader.skipField(field);
    }
  }
  if (version !== 0) throw new IOException('Unsupported HDFS delegation token version');
  return { identifier: { owner, renewer, realUser, issueDate, maxDate, sequenceNumber, masterKeyId }, expiryDate };
}

function positiveInterval(configuration: Configuration, name: string, fallback: bigint): bigint {
  const value = configuration.getLong(name, fallback);
  if (value < 1n || value > 0x7fff_ffff_ffff_ffffn / 3n) throw new RangeError(`Invalid ${name}: ${value}`);
  return value;
}

function passwordFor(identifier: Uint8Array, key: Uint8Array): Buffer {
  return createHmac('sha1', key).update(identifier).digest();
}

function equalBytes(left: Uint8Array, right: Uint8Array): boolean {
  return left.byteLength === right.byteLength && timingSafeEqual(left, right);
}

function sameIdentifier(left: HdfsDelegationTokenIdentifier, right: HdfsDelegationTokenIdentifier): boolean {
  return encodeHdfsDelegationTokenIdentifier(left).equals(encodeHdfsDelegationTokenIdentifier(right));
}


function min(left: bigint, right: bigint): bigint {
  return left < right ? left : right;
}

function invalidToken(message: string): IOException {
  const error = new IOException(message);
  error.name = 'org.apache.hadoop.security.token.SecretManager$InvalidToken';
  return error;
}
