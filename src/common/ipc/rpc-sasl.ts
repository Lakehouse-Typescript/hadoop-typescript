import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';
import { IOException } from '../io/index.js';

export interface HadoopRpcToken {
  readonly identifier: Uint8Array;
  readonly password: Uint8Array;
  readonly effectiveUser?: string;
}

export interface HadoopRpcTokenCredentials {
  readonly password: Uint8Array;
  readonly effectiveUser?: string;
}

export type HadoopRpcTokenResolver = (identifier: Buffer) => HadoopRpcTokenCredentials | undefined;

export interface DigestMd5ClientState {
  readonly nonce: string;
  readonly realm: string;
  readonly cnonce: string;
  readonly nonceCount: string;
  readonly digestUri: string;
  readonly ha1: string;
  readonly expectedServerProof: string;
}

export interface DigestMd5ServerChallenge {
  readonly nonce: string;
  readonly token: Buffer;
}

export interface DigestMd5ServerResult {
  readonly serverProof: Buffer;
  readonly effectiveUser?: string;
}

const tokenSaslRealm = 'default';
const tokenSaslProtocol = '';
const tokenSaslMechanism = 'DIGEST-MD5';

export function createDigestMd5ServerChallenge(): DigestMd5ServerChallenge {
  const nonce = randomBytes(24).toString('hex');
  const challenge = [
    `nonce=${quote(nonce)}`,
    `realm=${quote(tokenSaslRealm)}`,
    'qop="auth"',
    'charset=utf-8',
    'algorithm=md5-sess',
  ].join(',');
  return { nonce, token: Buffer.from(challenge, 'utf8') };
}

export function createDigestMd5ClientResponse(
  challengeToken: Uint8Array,
  token: HadoopRpcToken,
  protocol = tokenSaslProtocol,
  serverId = tokenSaslRealm,
): { readonly responseToken: Buffer; readonly state: DigestMd5ClientState } {
  if (protocol !== tokenSaslProtocol || serverId !== tokenSaslRealm) {
    throw new IOException(`Unsupported Hadoop token SASL server identity: ${protocol}/${serverId}`);
  }
  const challenge = parseDigestDirectives(Buffer.from(challengeToken).toString('utf8'));
  const nonce = requiredDirective(challenge, 'nonce');
  const realm = requiredDirective(challenge, 'realm');
  const qop = requiredDirective(challenge, 'qop');
  if (!qop.split(',').some((value) => value.trim().toLowerCase() === 'auth')) {
    throw new IOException(`Hadoop token SASL server does not offer qop=auth: ${qop}`);
  }
  const algorithm = (challenge.get('algorithm') ?? 'md5-sess').toLowerCase();
  if (algorithm !== 'md5-sess') throw new IOException(`Unsupported Hadoop token SASL algorithm: ${algorithm}`);
  if ((challenge.get('charset') ?? 'utf-8').toLowerCase() !== 'utf-8') {
    throw new IOException('Hadoop token SASL server must use UTF-8');
  }

  const username = Buffer.from(token.identifier).toString('base64');
  const password = Buffer.from(token.password).toString('base64');
  const cnonce = randomBytes(18).toString('hex');
  const nonceCount = '00000001';
  const digestUri = `${protocol}/${serverId}`;
  const ha1 = createHa1(username, realm, password, nonce, cnonce);
  const response = calculateDigestResponse(ha1, 'AUTHENTICATE', digestUri, nonce, nonceCount, cnonce);
  const expectedServerProof = calculateDigestResponse(ha1, '', digestUri, nonce, nonceCount, cnonce);
  const responseToken = Buffer.from([
    `username=${quote(username)}`,
    `realm=${quote(realm)}`,
    `nonce=${quote(nonce)}`,
    `cnonce=${quote(cnonce)}`,
    `nc=${nonceCount}`,
    'qop=auth',
    `digest-uri=${quote(digestUri)}`,
    `response=${response}`,
    'charset=utf-8',
  ].join(','), 'utf8');
  return {
    responseToken,
    state: { nonce, realm, cnonce, nonceCount, digestUri, ha1, expectedServerProof },
  };
}

export function continueDigestMd5Client(
  state: DigestMd5ClientState,
  challengeToken: Uint8Array,
): Buffer {
  const challenge = parseDigestDirectives(Buffer.from(challengeToken).toString('utf8'));
  const serverProof = requiredDirective(challenge, 'rspauth');
  const actual = decodeHexDigest(serverProof, 'server rspauth');
  const expected = Buffer.from(state.expectedServerProof, 'hex');
  if (!timingSafeEqual(actual, expected)) throw new IOException('Hadoop token SASL server proof did not match');
  return Buffer.alloc(0);
}

export function verifyDigestMd5ServerResponse(
  responseToken: Uint8Array,
  expectedNonce: string,
  resolveToken: HadoopRpcTokenResolver,
): DigestMd5ServerResult {
  const response = parseDigestDirectives(Buffer.from(responseToken).toString('utf8'));
  const username = requiredDirective(response, 'username');
  const realm = requiredDirective(response, 'realm');
  const nonce = requiredDirective(response, 'nonce');
  const cnonce = requiredDirective(response, 'cnonce');
  const nonceCount = requiredDirective(response, 'nc');
  const qop = requiredDirective(response, 'qop').toLowerCase();
  const digestUri = requiredDirective(response, 'digest-uri');
  const providedDigest = decodeHexDigest(requiredDirective(response, 'response'), 'client response');
  if (nonce !== expectedNonce) throw new IOException('Hadoop token SASL nonce did not match');
  if (realm !== tokenSaslRealm) throw new IOException(`Unsupported Hadoop token SASL realm: ${realm}`);
  if (qop !== 'auth') throw new IOException(`Unsupported Hadoop token SASL qop: ${qop}`);
  if (digestUri !== `${tokenSaslProtocol}/${tokenSaslRealm}`) {
    throw new IOException(`Unsupported Hadoop token SASL digest URI: ${digestUri}`);
  }
  if (!/^[0-9a-fA-F]{8}$/.test(nonceCount) || nonceCount !== '00000001') {
    throw new IOException(`Invalid Hadoop token SASL nonce count: ${nonceCount}`);
  }
  if (cnonce.length === 0) throw new IOException('Hadoop token SASL client nonce must not be empty');
  if (response.has('authzid') && response.get('authzid') !== username) {
    throw new IOException('Hadoop token SASL authorization ID must match its authentication ID');
  }
  if ((response.get('charset') ?? 'utf-8').toLowerCase() !== 'utf-8') {
    throw new IOException('Hadoop token SASL client must use UTF-8');
  }

  const identifier = decodeBase64Identifier(username);
  const credentials = resolveToken(identifier);
  if (credentials === undefined) throw new IOException('Hadoop token SASL identifier is unknown or expired');
  const password = Buffer.from(credentials.password).toString('base64');
  const ha1 = createHa1(username, realm, password, nonce, cnonce);
  const expectedDigest = Buffer.from(
    calculateDigestResponse(ha1, 'AUTHENTICATE', digestUri, nonce, nonceCount, cnonce),
    'hex',
  );
  if (!timingSafeEqual(providedDigest, expectedDigest)) {
    throw new IOException('Hadoop token SASL client proof did not match');
  }
  const serverProof = Buffer.from(
    calculateDigestResponse(ha1, '', digestUri, nonce, nonceCount, cnonce),
    'ascii',
  );
  return {
    serverProof,
    ...(credentials.effectiveUser === undefined ? {} : { effectiveUser: credentials.effectiveUser }),
  };
}

export function createDigestMd5ServerProofChallenge(serverProof: Uint8Array): Buffer {
  return Buffer.from(`rspauth=${Buffer.from(serverProof).toString('ascii')}`, 'utf8');
}

export function isDigestMd5Mechanism(mechanism: string): boolean {
  return mechanism === tokenSaslMechanism;
}

function createHa1(username: string, realm: string, password: string, nonce: string, cnonce: string): string {
  const initialHash = hash(Buffer.from(`${username}:${realm}:${password}`, 'utf8'));
  return hash(Buffer.concat([initialHash, Buffer.from(`:${nonce}:${cnonce}`, 'utf8')])).toString('hex');
}

function calculateDigestResponse(
  ha1: string,
  method: string,
  digestUri: string,
  nonce: string,
  nonceCount: string,
  cnonce: string,
): string {
  const a2 = method.length === 0 ? `:${digestUri}` : `${method}:${digestUri}`;
  const ha2 = hash(Buffer.from(a2, 'utf8')).toString('hex');
  const kd = `${ha1}:${nonce}:${nonceCount}:${cnonce}:auth:${ha2}`;
  return hash(Buffer.from(kd, 'utf8')).toString('hex');
}

function hash(value: Uint8Array): Buffer {
  return createHash('md5').update(value).digest();
}

function parseDigestDirectives(input: string): Map<string, string> {
  const directives = new Map<string, string>();
  let offset = 0;
  while (offset < input.length) {
    while (input[offset] === ',' || isWhitespace(input[offset])) offset += 1;
    if (offset >= input.length) break;
    const keyStart = offset;
    while (offset < input.length && isDirectiveCharacter(input[offset])) offset += 1;
    if (offset === keyStart) throw new IOException('Malformed DIGEST-MD5 directive name');
    const key = input.slice(keyStart, offset).toLowerCase();
    while (isWhitespace(input[offset])) offset += 1;
    if (input[offset] !== '=') throw new IOException(`Malformed DIGEST-MD5 directive: ${key}`);
    offset += 1;
    while (isWhitespace(input[offset])) offset += 1;
    let value = '';
    if (input[offset] === '"') {
      offset += 1;
      let closed = false;
      while (offset < input.length) {
        const character = input[offset]!;
        offset += 1;
        if (character === '"') {
          closed = true;
          break;
        }
        if (character === '\\') {
          if (offset >= input.length) throw new IOException('Malformed DIGEST-MD5 quoted escape');
          value += input[offset]!;
          offset += 1;
        } else {
          value += character;
        }
      }
      if (!closed) throw new IOException(`Unterminated DIGEST-MD5 value for ${key}`);
      while (isWhitespace(input[offset])) offset += 1;
      if (offset < input.length && input[offset] !== ',') {
        throw new IOException(`Unexpected characters after DIGEST-MD5 directive ${key}`);
      }
    } else {
      const valueStart = offset;
      while (offset < input.length && input[offset] !== ',') offset += 1;
      value = input.slice(valueStart, offset).trim();
    }
    if (directives.has(key)) throw new IOException(`Duplicate DIGEST-MD5 directive: ${key}`);
    directives.set(key, value);
    if (input[offset] === ',') offset += 1;
  }
  if (directives.size === 0) throw new IOException('DIGEST-MD5 message is empty');
  return directives;
}

function requiredDirective(directives: ReadonlyMap<string, string>, name: string): string {
  const value = directives.get(name);
  if (value === undefined || value.length === 0) throw new IOException(`DIGEST-MD5 message is missing ${name}`);
  return value;
}

function decodeHexDigest(value: string, label: string): Buffer {
  if (!/^[0-9a-fA-F]{32}$/.test(value)) throw new IOException(`Invalid DIGEST-MD5 ${label}`);
  return Buffer.from(value, 'hex');
}

function decodeBase64Identifier(value: string): Buffer {
  if (value.length === 0 || !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value)) {
    throw new IOException('Hadoop token SASL identifier is not valid base64');
  }
  const identifier = Buffer.from(value, 'base64');
  if (identifier.toString('base64') !== value) throw new IOException('Hadoop token SASL identifier is not canonical base64');
  return identifier;
}

function quote(value: string): string {
  return `"${value.replaceAll('\\', '\\\\').replaceAll('"', '\\"')}"`;
}

function isDirectiveCharacter(character: string | undefined): boolean {
  return character !== undefined && /[A-Za-z0-9_*-]/.test(character);
}

function isWhitespace(character: string | undefined): boolean {
  return character === ' ' || character === '\t';
}
