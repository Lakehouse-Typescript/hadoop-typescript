import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';
import { parseDigestDirectives, quote, requiredDirective } from '../../common/ipc/rpc-sasl.js';
import { IOException } from '../../common/io/index.js';

export type HdfsSaslQop = 'auth' | 'auth-int' | 'auth-conf';
type DigestCipher = '3des' | 'des' | 'rc4' | 'rc4-56' | 'rc4-40';
const digestCiphers: readonly DigestCipher[] = ['3des', 'rc4', 'des', 'rc4-56', 'rc4-40'];
const digestUri = 'hdfs/0';
const realm = '0';
const maximumBuffer = 65_536;

export interface HdfsDigestParameters {
  readonly qop: HdfsSaslQop;
  readonly cipher?: DigestCipher;
  readonly maxBuffer: number;
  readonly ha1: Buffer;
}

export interface HdfsDigestChallenge {
  readonly nonce: string;
  readonly qops: readonly HdfsSaslQop[];
  readonly ciphers: readonly DigestCipher[];
  readonly payload: Buffer;
}

export function createHdfsDigestChallenge(
  qops: readonly HdfsSaslQop[], cipher?: string,
): HdfsDigestChallenge {
  validateQops(qops);
  const ciphers = qops.includes('auth-conf') ? cipherList(cipher) : [];
  const nonce = randomBytes(30).toString('base64');
  const directives = [`realm=${quote(realm)}`, `nonce=${quote(nonce)}`, `qop=${quote(qops.join(','))}`, 'charset=utf-8'];
  if (ciphers.length !== 0) directives.push(`cipher=${quote(ciphers.join(','))}`);
  directives.push('algorithm=md5-sess');
  return { nonce, qops, ciphers, payload: Buffer.from(directives.join(','), 'utf8') };
}

export function createHdfsDigestResponse(
  challenge: Uint8Array, username: string, password: string, qops: readonly HdfsSaslQop[], cipher?: string,
): { readonly payload: Buffer; readonly proof: Buffer; readonly parameters: HdfsDigestParameters } {
  validateQops(qops);
  const fields = parseDigestDirectives(Buffer.from(challenge).toString('utf8'));
  const nonce = requiredDirective(fields, 'nonce');
  if (requiredDirective(fields, 'realm') !== realm || (fields.get('algorithm') ?? '').toLowerCase() !== 'md5-sess'
    || (fields.get('charset') ?? '').toLowerCase() !== 'utf-8') throw new IOException('Unsupported HDFS SASL challenge');
  const offered = (fields.get('qop') ?? 'auth').split(',').map((value) => value.trim().toLowerCase());
  const qop = qops.find((value) => offered.includes(value));
  if (qop === undefined) throw new IOException('No common HDFS SASL quality of protection');
  const ciphers = (fields.get('cipher') ?? '').split(',').map((value) => value.trim().toLowerCase());
  const selectedCipher = qop === 'auth-conf' ? cipherList(cipher).find((value) => ciphers.includes(value)) : undefined;
  if (qop === 'auth-conf' && selectedCipher === undefined) throw new IOException('No common HDFS SASL cipher');
  const maxBuffer = parseMaxBuffer(fields.get('maxbuf'));
  const cnonce = randomBytes(30).toString('base64');
  const ha1 = digestHa1(username, password, nonce, cnonce, username);
  const response = digestResponse(ha1, 'AUTHENTICATE', nonce, cnonce, qop);
  const proof = Buffer.from(digestResponse(ha1, '', nonce, cnonce, qop), 'ascii');
  const directives = ['charset=utf-8', `username=${quote(username)}`, `realm=${quote(realm)}`, `nonce=${quote(nonce)}`,
    'nc=00000001', `cnonce=${quote(cnonce)}`, `digest-uri=${quote(digestUri)}`, `maxbuf=${maximumBuffer}`,
    `response=${response}`, `qop=${qop}`, `authzid=${quote(username)}`];
  if (selectedCipher !== undefined) directives.push(`cipher=${quote(selectedCipher)}`);
  return { payload: Buffer.from(directives.join(','), 'utf8'), proof,
    parameters: { qop, maxBuffer, ha1, ...(selectedCipher === undefined ? {} : { cipher: selectedCipher }) } };
}

export function verifyHdfsDigestResponse(
  challenge: HdfsDigestChallenge, response: Uint8Array, resolvePassword: (username: string) => string | undefined,
): { readonly proof: Buffer; readonly parameters: HdfsDigestParameters; readonly username: string } {
  const fields = parseDigestDirectives(Buffer.from(response).toString('utf8'));
  const username = requiredDirective(fields, 'username');
  const nonce = requiredDirective(fields, 'nonce');
  const cnonce = requiredDirective(fields, 'cnonce');
  const qop = (fields.get('qop') ?? 'auth').toLowerCase() as HdfsSaslQop;
  const cipher = fields.get('cipher') as DigestCipher | undefined;
  if (nonce !== challenge.nonce || requiredDirective(fields, 'realm') !== realm
    || requiredDirective(fields, 'nc') !== '00000001' || requiredDirective(fields, 'digest-uri') !== digestUri
    || !challenge.qops.includes(qop) || (fields.get('charset') ?? '').toLowerCase() !== 'utf-8'
    || (fields.has('authzid') && fields.get('authzid') !== username)
    || (qop === 'auth-conf' && (cipher === undefined || !challenge.ciphers.includes(cipher)))
    || (qop !== 'auth-conf' && cipher !== undefined)) throw new IOException('Invalid HDFS SASL response');
  const password = resolvePassword(username);
  if (password === undefined) throw new IOException('Unknown HDFS SASL credentials');
  const ha1 = digestHa1(username, password, nonce, cnonce, fields.get('authzid'));
  const actual = requiredDirective(fields, 'response');
  const expected = digestResponse(ha1, 'AUTHENTICATE', nonce, cnonce, qop);
  if (!/^[0-9a-fA-F]{32}$/.test(actual) || !timingSafeEqual(Buffer.from(actual, 'hex'), Buffer.from(expected, 'hex'))) {
    throw new IOException('HDFS SASL client proof did not match');
  }
  return { username, proof: Buffer.from(digestResponse(ha1, '', nonce, cnonce, qop), 'ascii'),
    parameters: { qop, maxBuffer: parseMaxBuffer(fields.get('maxbuf')), ha1, ...(cipher === undefined ? {} : { cipher }) } };
}

export function verifyHdfsDigestProof(payload: Uint8Array, expected: Buffer): void {
  const fields = parseDigestDirectives(Buffer.from(payload).toString('utf8'));
  const proof = requiredDirective(fields, 'rspauth');
  if (!/^[0-9a-fA-F]{32}$/.test(proof) || !timingSafeEqual(Buffer.from(proof, 'hex'), Buffer.from(expected.toString('ascii'), 'hex'))) {
    throw new IOException('HDFS SASL server proof did not match');
  }
}

function validateQops(qops: readonly HdfsSaslQop[]): void {
  if (qops.length === 0 || qops.some((qop) => !['auth', 'auth-int', 'auth-conf'].includes(qop))) {
    throw new IOException('Invalid HDFS SASL quality of protection');
  }
}

function cipherList(cipher?: string): readonly DigestCipher[] {
  if (cipher === undefined || cipher.length === 0) return digestCiphers;
  const values = cipher.split(',').map((value) => value.trim().toLowerCase());
  if (values.some((value) => !digestCiphers.includes(value as DigestCipher))) throw new IOException('Unsupported HDFS SASL cipher: ' + cipher);
  return values as DigestCipher[];
}

function parseMaxBuffer(value: string | undefined): number {
  if (value === undefined) return maximumBuffer;
  if (!/^\d+$/.test(value)) throw new IOException('Invalid HDFS SASL maximum buffer size');
  const size = Number(value);
  if (!Number.isSafeInteger(size) || size < 32 || size > 0xffffff) throw new IOException('Invalid HDFS SASL maximum buffer size');
  return size;
}

function md5(data: Uint8Array): Buffer { return createHash('md5').update(data).digest(); }

function digestHa1(username: string, password: string, nonce: string, cnonce: string, authzid?: string): Buffer {
  const initial = md5(Buffer.from(`${username}:${realm}:${password}`, 'latin1'));
  const suffix = authzid === undefined ? `:${nonce}:${cnonce}` : `:${nonce}:${cnonce}:${authzid}`;
  return md5(Buffer.concat([initial, Buffer.from(suffix, 'utf8')]));
}

function digestResponse(ha1: Buffer, method: string, nonce: string, cnonce: string, qop: HdfsSaslQop): string {
  const marker = qop === 'auth' ? '' : ':00000000000000000000000000000000';
  const ha2 = md5(Buffer.from(`${method}:${digestUri}${marker}`, 'utf8')).toString('hex');
  return md5(Buffer.from(`${ha1.toString('hex')}:${nonce}:00000001:${cnonce}:${qop}:${ha2}`, 'utf8')).toString('hex');
}

export { HadoopDigestSecurityLayer as HdfsDigestSecurityLayer } from '../../common/security/digest-md5-layer.js';
