import { createCipheriv } from 'node:crypto';
import type { Configuration } from '../../common/config/configuration.js';
import { IOException } from '../../common/io/index.js';
import { decodeHdfsBase64, encodeHdfsKmsName, requestHdfsKmsJson } from '../kms-client.js';
import type { HdfsFileEncryptionInfo } from '../protocol/file-encryption-info.js';

export { decodeHdfsBase64 } from '../kms-client.js';

export async function decryptHdfsDataEncryptionKey(
  info: HdfsFileEncryptionInfo,
  providerUri: string,
  configuration: Configuration,
  effectiveUser: string,
): Promise<Buffer> {
  validateHdfsCipher(info);
  const result = await requestHdfsKmsJson(providerUri, configuration, effectiveUser,
    `keyversion/${encodeHdfsKmsName(info.ezKeyVersionName)}/_eek`, 'Hadoop KMS EDEK decryption', {
      method: 'POST', query: { eek_op: 'decrypt' },
      body: {
        name: info.keyName, iv: info.iv.toString('base64'),
        material: info.encryptedDataEncryptionKey.toString('base64'),
      },
    });
  if (result === null || typeof result !== 'object' || typeof (result as { material?: unknown }).material !== 'string') {
    throw new IOException('Hadoop KMS EDEK response is missing key material');
  }
  const key = decodeHdfsBase64((result as { material: string }).material, 'Hadoop KMS key material');
  if (!(info.cipherSuite === 2 ? [16, 24, 32] : [16]).includes(key.byteLength)) {
    key.fill(0);
    throw new IOException(`Hadoop KMS returned an invalid key length for cipher suite ${info.cipherSuite}`);
  }
  return key;
}

export function createHdfsCtrCipher(info: HdfsFileEncryptionInfo, key: Buffer, offset: bigint): ReturnType<typeof createCipheriv> {
  validateHdfsCipher(info);
  if (offset < 0n) throw new RangeError(`Invalid HDFS cipher offset: ${offset}`);
  if (!(info.cipherSuite === 2 ? [16, 24, 32] : [16]).includes(key.byteLength)) {
    throw new IOException(`Invalid HDFS key length for cipher suite ${info.cipherSuite}`);
  }
  const counter = (BigInt(`0x${info.iv.toString('hex')}`) + offset / 16n) & ((1n << 128n) - 1n);
  const iv = Buffer.from(counter.toString(16).padStart(32, '0'), 'hex');
  try {
    const algorithm = info.cipherSuite === 2 ? `aes-${key.byteLength * 8}-ctr` : 'sm4-ctr';
    const cipher = createCipheriv(algorithm, key, iv);
    const skip = Number(offset % 16n);
    if (skip !== 0) cipher.update(Buffer.alloc(skip));
    return cipher;
  } catch (error) {
    throw new IOException('Could not initialize the HDFS CTR cipher', { cause: error });
  }
}

export function transformHdfsCtrRange(bytes: Uint8Array, offset: bigint, info: HdfsFileEncryptionInfo, key: Buffer): Buffer {
  const cipher = createHdfsCtrCipher(info, key, offset);
  return Buffer.concat([cipher.update(bytes), cipher.final()]);
}

function validateHdfsCipher(info: HdfsFileEncryptionInfo): void {
  if ((info.cipherSuite !== 2 && info.cipherSuite !== 3) || info.cryptoProtocolVersion !== 2 || info.iv.byteLength !== 16) {
    throw new IOException(`Unsupported HDFS encryption suite or protocol: ${info.cipherSuite}/${info.cryptoProtocolVersion}`);
  }
}
