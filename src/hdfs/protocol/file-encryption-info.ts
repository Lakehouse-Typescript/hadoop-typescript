import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import type { HdfsEncryptionZone } from './encryption-zone.js';

export interface HdfsFileEncryptionInfo {
  readonly cipherSuite: number;
  readonly cryptoProtocolVersion: number;
  readonly encryptedDataEncryptionKey: Buffer;
  readonly iv: Buffer;
  readonly keyName: string;
  readonly ezKeyVersionName: string;
}

export function sameHdfsFileEncryptionInfo(left: HdfsFileEncryptionInfo, right: HdfsFileEncryptionInfo): boolean {
  return left.cipherSuite === right.cipherSuite && left.cryptoProtocolVersion === right.cryptoProtocolVersion
    && left.keyName === right.keyName && left.ezKeyVersionName === right.ezKeyVersionName
    && left.iv.equals(right.iv) && left.encryptedDataEncryptionKey.equals(right.encryptedDataEncryptionKey);
}

export function decodeHdfsFileEncryptionInfo(data: Uint8Array): HdfsFileEncryptionInfo {
  const reader = new ProtobufReader(data);
  let cipherSuite: number | undefined;
  let cryptoProtocolVersion: number | undefined;
  let encryptedDataEncryptionKey: Buffer | undefined;
  let iv: Buffer | undefined;
  let keyName: string | undefined;
  let ezKeyVersionName: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    switch (field.fieldNumber) {
      case 1: cipherSuite = reader.readEnum(field); break;
      case 2: cryptoProtocolVersion = reader.readEnum(field); break;
      case 3: encryptedDataEncryptionKey = reader.readBytes(field); break;
      case 4: iv = reader.readBytes(field); break;
      case 5: keyName = reader.readString(field); break;
      case 6: ezKeyVersionName = reader.readString(field); break;
      default: reader.skipField(field);
    }
  }
  if (cipherSuite === undefined || cryptoProtocolVersion === undefined || encryptedDataEncryptionKey === undefined
    || iv === undefined || keyName === undefined || ezKeyVersionName === undefined
    || encryptedDataEncryptionKey.byteLength === 0 || iv.byteLength !== 16 || keyName.length === 0 || ezKeyVersionName.length === 0) {
    throw new IOException('Invalid HDFS file encryption information');
  }
  return { cipherSuite, cryptoProtocolVersion, encryptedDataEncryptionKey, iv, keyName, ezKeyVersionName };
}

export function encodeHdfsFileEncryptionInfo(info: HdfsFileEncryptionInfo): Buffer {
  return new ProtobufWriter()
    .writeEnum(1, info.cipherSuite).writeEnum(2, info.cryptoProtocolVersion)
    .writeBytes(3, info.encryptedDataEncryptionKey).writeBytes(4, info.iv)
    .writeString(5, info.keyName).writeString(6, info.ezKeyVersionName).toBuffer();
}

export function encodeHdfsPerFileEncryptionInfo(info: HdfsFileEncryptionInfo): Buffer {
  return new ProtobufWriter().writeBytes(1, info.encryptedDataEncryptionKey)
    .writeBytes(2, info.iv).writeString(3, info.ezKeyVersionName).toBuffer();
}

export function decodeHdfsPerFileEncryptionInfo(
  data: Uint8Array,
  zone: Pick<HdfsEncryptionZone, 'cipherSuite' | 'cryptoProtocolVersion' | 'keyName'>,
): HdfsFileEncryptionInfo {
  const reader = new ProtobufReader(data);
  let encryptedDataEncryptionKey: Buffer | undefined;
  let iv: Buffer | undefined;
  let ezKeyVersionName: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) encryptedDataEncryptionKey = reader.readBytes(field);
    else if (field.fieldNumber === 2) iv = reader.readBytes(field);
    else if (field.fieldNumber === 3) ezKeyVersionName = reader.readString(field);
    else reader.skipField(field);
  }
  if (encryptedDataEncryptionKey === undefined || encryptedDataEncryptionKey.byteLength === 0
    || iv === undefined || iv.byteLength !== 16 || ezKeyVersionName === undefined || ezKeyVersionName.length === 0
    || zone.keyName.length === 0) throw new IOException('Invalid HDFS per-file encryption information');
  return {
    cipherSuite: zone.cipherSuite, cryptoProtocolVersion: zone.cryptoProtocolVersion, keyName: zone.keyName,
    encryptedDataEncryptionKey, iv, ezKeyVersionName,
  };
}
