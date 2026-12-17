import type { Configuration } from '../common/config/configuration.js';
import { isHadoopRpcSecurityEnabled } from '../common/ipc/index.js';
import { IOException } from '../common/io/index.js';
import { getHadoopKerberosHttpAuthenticator } from '../common/security/kerberos-http.js';
import type { HdfsFileEncryptionInfo } from './protocol/file-encryption-info.js';

export function decodeHdfsBase64(value: string, description: string): Buffer {
  if (!/^[A-Za-z0-9+/_-]+={0,2}$/.test(value) || (/[+/]/.test(value) && /[-_]/.test(value))) {
    throw new IOException(`${description} is not valid base64`);
  }
  const unpadded = value.replace(/=+$/, '').replace(/-/g, '+').replace(/_/g, '/');
  const padding = (4 - unpadded.length % 4) % 4;
  if (padding === 3 || (value.includes('=') && value.length !== unpadded.length + padding)) {
    throw new IOException(`${description} is not valid base64`);
  }
  const decoded = Buffer.from(unpadded, 'base64');
  if (decoded.toString('base64').replace(/=+$/, '') !== unpadded) {
    throw new IOException(`${description} is not valid base64`);
  }
  return decoded;
}

export function encodeHdfsKmsName(name: string): string {
  if (name.length === 0 || name === '.' || name === '..' || name.includes('/') || name.includes('\0')) {
    throw new IOException('Invalid Hadoop KMS key name');
  }
  return encodeURIComponent(name);
}

interface HdfsKmsRequest {
  readonly method?: 'GET' | 'POST';
  readonly query?: Readonly<Record<string, string>>;
  readonly body?: Readonly<Record<string, string>>;
  readonly signal?: AbortSignal;
}

export class HdfsKmsUnavailableException extends IOException {}

export async function requestHdfsKmsJson(
  providerUri: string, configuration: Configuration, effectiveUser: string,
  path: string, description: string, request: HdfsKmsRequest = {},
): Promise<unknown> {
  const endpoints = parseKmsProviderUri(providerUri);
  const kerberos = isHadoopRpcSecurityEnabled(configuration)
    ? getHadoopKerberosHttpAuthenticator(configuration) : undefined;
  const timeoutSeconds = configuration.getInt('hadoop.security.kms.client.timeout', 60);
  if (!Number.isSafeInteger(timeoutSeconds) || timeoutSeconds < 0 || timeoutSeconds > 2_147_483) {
    throw new RangeError(`Invalid hadoop.security.kms.client.timeout: ${timeoutSeconds}`);
  }
  let lastError: unknown;
  for (const endpoint of endpoints) {
    request.signal?.throwIfAborted();
    const url = new URL(path, endpoint);
    for (const [name, value] of Object.entries(request.query ?? {})) url.searchParams.set(name, value);
    if (kerberos === undefined) url.searchParams.set('user.name', effectiveUser);
    const controller = new AbortController();
    const timer = timeoutSeconds === 0 ? undefined : setTimeout(
      () => controller.abort(new IOException(`Hadoop KMS request timed out after ${timeoutSeconds} seconds`)),
      timeoutSeconds * 1_000,
    );
    try {
      const options: RequestInit = {
        method: request.method ?? 'GET',
        headers: { accept: 'application/json', ...(request.body === undefined ? {} : { 'content-type': 'application/json' }) },
        ...(request.body === undefined ? {} : { body: JSON.stringify(request.body) }),
        redirect: 'error', signal: request.signal === undefined
          ? controller.signal : AbortSignal.any([controller.signal, request.signal]),
      };
      const response = await (kerberos === undefined ? fetch(url, options) : kerberos.fetch(url, options, effectiveUser));
      if (!response.ok) {
        const error = new IOException(`${description} failed with HTTP ${response.status}`);
        await response.body?.cancel();
        if (response.status >= 500) {
          lastError = error;
          continue;
        }
        throw error;
      }
      try {
        return await response.json() as unknown;
      } catch (error) {
        throw new IOException(`${description} returned invalid JSON`, { cause: error });
      }
    } catch (error) {
      request.signal?.throwIfAborted();
      if (error instanceof IOException && !controller.signal.aborted) throw error;
      lastError = error;
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }
  throw new HdfsKmsUnavailableException(`${description} failed through all configured KMS endpoints`, { cause: lastError });
}

export async function getHdfsKmsCipherSuite(
  providerUri: string, configuration: Configuration, user: string, keyName: string,
): Promise<number> {
  const result = await requestHdfsKmsJson(providerUri, configuration, user,
    `key/${encodeHdfsKmsName(keyName)}/_metadata`, 'Hadoop KMS key metadata lookup');
  if (result === null || typeof result !== 'object' || typeof (result as { cipher?: unknown }).cipher !== 'string') {
    throw new IOException(`Hadoop KMS returned no cipher metadata for ${keyName}`);
  }
  const cipher = (result as { cipher: string }).cipher.toLowerCase();
  if (cipher === 'aes/ctr/nopadding') return 2;
  if (cipher === 'sm4/ctr/nopadding') return 3;
  throw new IOException(`Unsupported Hadoop KMS cipher: ${cipher}`);
}

export async function generateHdfsEncryptedKey(
  providerUri: string, configuration: Configuration, user: string, keyName: string, cipherSuite: number, signal?: AbortSignal,
): Promise<HdfsFileEncryptionInfo> {
  const result = await requestHdfsKmsJson(providerUri, configuration, user,
    `key/${encodeHdfsKmsName(keyName)}/_eek`, 'Hadoop KMS EDEK generation',
    { query: { eek_op: 'generate', num_keys: '1' }, ...(signal === undefined ? {} : { signal }) });
  if (!Array.isArray(result) || result.length !== 1 || result[0] === null || typeof result[0] !== 'object') {
    throw new IOException('Hadoop KMS returned an invalid EDEK response');
  }
  return decodeHdfsKmsEncryptedKey(result[0], keyName, cipherSuite);
}

export async function reencryptHdfsEncryptedKey(
  info: HdfsFileEncryptionInfo, providerUri: string, configuration: Configuration, user: string, signal: AbortSignal,
): Promise<HdfsFileEncryptionInfo> {
  const result = await requestHdfsKmsJson(providerUri, configuration, user,
    `keyversion/${encodeHdfsKmsName(info.ezKeyVersionName)}/_eek`, 'Hadoop KMS EDEK re-encryption', {
      method: 'POST', query: { eek_op: 'reencrypt' }, signal,
      body: { name: info.keyName, iv: info.iv.toString('base64'), material: info.encryptedDataEncryptionKey.toString('base64') },
    });
  const updated = decodeHdfsKmsEncryptedKey(result, info.keyName, info.cipherSuite);
  if (!updated.iv.equals(info.iv)) throw new IOException('Hadoop KMS changed the HDFS data cipher IV during re-encryption');
  return updated;
}

function decodeHdfsKmsEncryptedKey(result: unknown, keyName: string, cipherSuite: number): HdfsFileEncryptionInfo {
  if (result === null || typeof result !== 'object') throw new IOException('Hadoop KMS returned an invalid EDEK response');
  const value = result as { versionName?: unknown; iv?: unknown; encryptedKeyVersion?: unknown };
  const encrypted = value.encryptedKeyVersion as { versionName?: unknown; material?: unknown } | undefined;
  if (typeof value.versionName !== 'string' || value.versionName.length === 0 || typeof value.iv !== 'string'
    || encrypted === undefined || encrypted === null || typeof encrypted !== 'object'
    || encrypted.versionName !== 'EEK' || typeof encrypted.material !== 'string') {
    throw new IOException('Hadoop KMS EDEK response is missing encrypted key metadata');
  }
  const iv = decodeHdfsBase64(value.iv, 'Hadoop KMS EDEK IV');
  const encryptedDataEncryptionKey = decodeHdfsBase64(encrypted.material, 'Hadoop KMS encrypted key material');
  if (iv.byteLength !== 16 || !(cipherSuite === 2 ? [16, 24, 32] : cipherSuite === 3 ? [16] : [])
    .includes(encryptedDataEncryptionKey.byteLength)) {
    throw new IOException('Hadoop KMS returned an invalid EDEK or IV length');
  }
  return {
    cipherSuite, cryptoProtocolVersion: 2, encryptedDataEncryptionKey, iv,
    keyName, ezKeyVersionName: value.versionName,
  };
}

function parseKmsProviderUri(value: string): URL[] {
  const match = /^kms:\/\/(http|https)@([^/?#]+)(\/[^?#]*)?\/?$/i.exec(value.trim());
  if (match === null) throw new IOException('HDFS encryption requires a KMS key provider URI');
  const protocol = match[1]!.toLowerCase();
  const authority = match[2]!;
  if (authority.includes('@')) throw new IOException('Hadoop KMS provider URI must not contain credentials');
  let hostsText = authority;
  let port: string | undefined;
  const lastColon = authority.lastIndexOf(':');
  if (lastColon > authority.lastIndexOf(']')) {
    const candidate = authority.slice(lastColon + 1);
    if (/^\d+$/.test(candidate)) {
      const number = Number(candidate);
      if (number < 1 || number > 65_535) throw new IOException(`Invalid Hadoop KMS port: ${candidate}`);
      hostsText = authority.slice(0, lastColon);
      port = String(number);
    }
  }
  const hosts = hostsText.split(';').map((host) => host.trim()).filter((host) => host.length > 0);
  if (hosts.length === 0) throw new IOException('Hadoop KMS provider URI does not contain a host');
  const basePath = (match[3] ?? '').replace(/\/+$/, '');
  return hosts.map((host) => {
    try {
      const url = new URL(`${protocol}://${host}${port === undefined ? '' : `:${port}`}${basePath}/v1/`);
      if (url.username.length > 0 || url.password.length > 0 || url.search.length > 0 || url.hash.length > 0) {
        throw new IOException('Hadoop KMS provider URI contains unsupported credentials or parameters');
      }
      return url;
    } catch (error) {
      if (error instanceof IOException) throw error;
      throw new IOException('Invalid Hadoop KMS provider URI', { cause: error });
    }
  });
}
