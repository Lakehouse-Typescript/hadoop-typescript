import { afterEach, expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import {
  decodeHdfsBase64, encodeHdfsKmsName, generateHdfsEncryptedKey, getHdfsKmsCipherSuite,
  HdfsKmsUnavailableException, reencryptHdfsEncryptedKey, requestHdfsKmsJson,
} from '../src/hdfs/kms-client.js';

const uri = 'kms://http@first;second:1234/kms';
const config = () => new HdfsConfiguration();
const json = (value, status = 200) => new Response(JSON.stringify(value), { status });
const iv = Buffer.alloc(16, 1).toString('base64');
const material = Buffer.alloc(32, 2).toString('base64');
const edek = { versionName: 'zone@1', iv, encryptedKeyVersion: { versionName: 'EEK', material } };

afterEach(() => { vi.unstubAllGlobals(); vi.useRealTimers(); });

it('retries unavailable KMS endpoints and reports HTTP and response errors', async () => {
  const fetch = vi.fn().mockResolvedValueOnce(json({}, 503)).mockResolvedValueOnce(json({ cipher: 'SM4/CTR/NoPadding' }));
  vi.stubGlobal('fetch', fetch);
  expect(await getHdfsKmsCipherSuite(uri, config(), 'user03', 'zone key')).toBe(3);
  expect(fetch.mock.calls.map(([url]) => url.host)).toEqual(['first:1234', 'second:1234']);
  expect(fetch.mock.calls[0][0].pathname).toBe('/kms/v1/key/zone%20key/_metadata');
  expect(fetch.mock.calls[0][0].searchParams.get('user.name')).toBe('user03');

  fetch.mockReset().mockResolvedValueOnce(json({}, 404));
  await expect(requestHdfsKmsJson(uri, config(), 'user03', 'key/x', 'lookup')).rejects.toThrow(/HTTP 404/);
  expect(fetch).toHaveBeenCalledTimes(1);
  fetch.mockReset().mockResolvedValueOnce(new Response('invalid JSON'));
  await expect(requestHdfsKmsJson(uri, config(), 'user03', 'key/x', 'lookup')).rejects.toThrow(/invalid JSON/);
  fetch.mockReset().mockRejectedValue(new TypeError('connection unavailable'));
  await expect(requestHdfsKmsJson(uri, config(), 'user03', 'key/x', 'lookup')).rejects.toBeInstanceOf(HdfsKmsUnavailableException);
  expect(fetch).toHaveBeenCalledTimes(2);
});

it('validates generated and re-encrypted key metadata', async () => {
  const fetch = vi.fn().mockResolvedValueOnce(json([edek])).mockResolvedValueOnce(json({ ...edek, versionName: 'zone@2' }));
  vi.stubGlobal('fetch', fetch);
  const info = await generateHdfsEncryptedKey(uri, config(), 'user03', 'zone', 2);
  expect(info).toMatchObject({ cipherSuite: 2, keyName: 'zone', ezKeyVersionName: 'zone@1', iv: Buffer.alloc(16, 1) });
  const next = await reencryptHdfsEncryptedKey(info, uri, config(), 'user03', new AbortController().signal);
  expect(next.ezKeyVersionName).toBe('zone@2');
  const [url, options] = fetch.mock.calls[1];
  expect(url.searchParams.get('eek_op')).toBe('reencrypt');
  expect(options.method).toBe('POST');
  expect(JSON.parse(options.body)).toEqual({ name: 'zone', iv, material });

  for (const value of [[], [null], [{}], [{ ...edek, iv: 'AQ==' }], [{ ...edek, encryptedKeyVersion: { versionName: 'EEK', material: 'AQ==' } }]]) {
    fetch.mockReset().mockResolvedValueOnce(json(value));
    await expect(generateHdfsEncryptedKey(uri, config(), 'user03', 'zone', 2)).rejects.toThrow();
  }
  fetch.mockReset().mockResolvedValueOnce(json({ ...edek, iv: Buffer.alloc(16, 3).toString('base64') }));
  await expect(reencryptHdfsEncryptedKey(info, uri, config(), 'user03', new AbortController().signal)).rejects.toThrow(/changed.*IV/);
  for (const metadata of [{}, { cipher: 'unsupported' }]) {
    fetch.mockReset().mockResolvedValueOnce(json(metadata));
    await expect(getHdfsKmsCipherSuite(uri, config(), 'user03', 'zone')).rejects.toThrow();
  }
});

it('honors cancellation and timeouts and validates KMS names and encodings', async () => {
  vi.useFakeTimers();
  const fetch = vi.fn((_url, { signal }) => new Promise((_resolve, reject) => {
    signal.addEventListener('abort', () => reject(signal.reason), { once: true });
  }));
  vi.stubGlobal('fetch', fetch);
  const configuration = config();
  configuration.setInt('hadoop.security.kms.client.timeout', 1);
  const timeout = requestHdfsKmsJson('kms://http@first:1234/kms', configuration, 'user03', 'key/x', 'lookup');
  const timedOut = expect(timeout).rejects.toBeInstanceOf(HdfsKmsUnavailableException);
  await vi.advanceTimersByTimeAsync(1000);
  await timedOut;
  const controller = new AbortController();
  const cancelled = requestHdfsKmsJson(uri, configuration, 'user03', 'key/x', 'lookup', { signal: controller.signal });
  const cancellation = expect(cancelled).rejects.toThrow('cancelled');
  controller.abort(new Error('cancelled'));
  await cancellation;
  for (const name of ['', '.', '..', 'a/b', 'a\0b']) expect(() => encodeHdfsKmsName(name)).toThrow();
  for (const value of ['a', 'a=', 'a+b_', 'AB==', '!!']) expect(() => decodeHdfsBase64(value, 'value')).toThrow();
  expect(decodeHdfsBase64('aGk', 'value').toString()).toBe('hi');
  for (const invalid of ['invalid', 'kms://http@host:70000/kms', 'kms://http@;/', 'kms://http@[/kms']) {
    await expect(requestHdfsKmsJson(invalid, configuration, 'user03', 'key/x', 'lookup')).rejects.toThrow();
  }
});
