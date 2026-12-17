import { createHmac } from 'node:crypto';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  decodeHadoopCredentials, decodeHadoopCredentialStorage, encodeHadoopCredentials,
  type HadoopCredentialToken, type HadoopCredentials,
} from '../../common/security/credentials.js';
import type { HadoopRpcToken } from '../../common/ipc/rpc-sasl.js';
import {
  decodeApplicationAttemptId,
  encodeApplicationAttemptId,
  formatApplicationAttemptId,
  type YarnApplicationAttemptId,
} from './application-client-protocol.js';

export const YARN_AMRM_TOKEN_KIND = 'YARN_AM_RM_TOKEN';
export const YARN_APPLICATION_SUBMIT_TIME_ENV = 'APP_SUBMIT_TIME_ENV';
export const YARN_APPLICATION_WEB_PROXY_BASE_ENV = 'APPLICATION_WEB_PROXY_BASE';
export { HADOOP_TOKEN_FILE_LOCATION_ENV } from '../../common/security/credentials.js';

export interface YarnAMRMTokenIdentifier {
  readonly applicationAttemptId: YarnApplicationAttemptId;
  readonly keyId: number;
}

export type YarnCredentialToken = HadoopCredentialToken;
export type YarnCredentials = HadoopCredentials;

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
  return decodeHadoopCredentials(bytes);
}

/** Copies explicitly permitted delegation tokens into a task credential store. */
export function selectYarnCredentialTokens(source: Uint8Array | HadoopCredentials, kinds: readonly string[]): Buffer | undefined {
  const allowed = new Set(kinds);
  const credentials = source instanceof Uint8Array ? decodeHadoopCredentialStorage(Buffer.from(source)) : source;
  const tokens = new Map<string, YarnCredentialToken>();
  for (const [alias, token] of credentials.tokens) {
    if (!/(?:AMRMTOKEN|NMTOKEN|CONTAINERTOKEN)/i.test(token.kind.replace(/[^a-z0-9]/gi, '')) && allowed.has(token.kind)) {
      tokens.set(alias, token);
    }
  }
  return tokens.size === 0 ? undefined : encodeHadoopCredentials({ tokens, secretKeys: new Map() });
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
    : decodeHadoopCredentialStorage(Buffer.from(credentialsBytes));
  credentials.tokens.set(token.alias, copyCredentialToken(token));
  return encodeHadoopCredentials(credentials);
}

/** Adds AMRM credentials and Hadoop launch environment values while retaining other protobuf fields. */
export function injectYarnAMRMToken(
  launchContextBytes: Uint8Array,
  token: YarnCredentialToken,
  environmentOverrides: Readonly<Record<string, string>> = {},
): Buffer {
  const source = Buffer.from(launchContextBytes);
  const reader = new ProtobufReader(source);
  const overrides = new Map(Object.entries(environmentOverrides));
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
      if (field.fieldNumber === 4 && overrides.size > 0) {
        const entry = new ProtobufReader(reader.readBytes(field));
        let key: string | undefined;
        for (let part = entry.nextField(); part !== null; part = entry.nextField()) {
          if (part.fieldNumber === 1) key = entry.readString(part);
          else entry.skipField(part);
        }
        if (key !== undefined && overrides.has(key)) continue;
      } else {
        reader.skipField(field);
      }
      fields.push(Buffer.from(source.subarray(fieldStart, reader.position)));
    }
  }

  const tokenStorage = addYarnCredentialToken(credentialsBytes, token);
  const encodedTokensField = new ProtobufWriter().writeBytes(2, tokenStorage).toBuffer();
  for (const [key, value] of overrides) {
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
