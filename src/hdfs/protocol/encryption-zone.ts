import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  decodeHdfsZoneReencryptionInfo, encodeHdfsZoneReencryptionInfo, type HdfsZoneReencryptionInfo,
} from './reencryption.js';

export interface HdfsEncryptionZone {
  readonly id: bigint;
  readonly path: string;
  readonly cipherSuite: number;
  readonly cryptoProtocolVersion: number;
  readonly keyName: string;
}

export function encodeHdfsZoneEncryptionInfo(
  zone: Pick<HdfsEncryptionZone, 'cipherSuite' | 'cryptoProtocolVersion' | 'keyName'> & {
    readonly reencryption?: HdfsZoneReencryptionInfo;
  },
): Buffer {
  const writer = new ProtobufWriter().writeEnum(1, zone.cipherSuite)
    .writeEnum(2, zone.cryptoProtocolVersion).writeString(3, zone.keyName);
  if (zone.reencryption !== undefined) writer.writeBytes(4, encodeHdfsZoneReencryptionInfo(zone.reencryption));
  return writer.toBuffer();
}

export function encodeHdfsEncryptionZoneProto(zone: HdfsEncryptionZone): Buffer {
  return new ProtobufWriter()
    .writeInt64(1, zone.id).writeString(2, zone.path).writeEnum(3, zone.cipherSuite)
    .writeEnum(4, zone.cryptoProtocolVersion).writeString(5, zone.keyName).toBuffer();
}

export function decodeHdfsEncryptionZoneProto(data: Uint8Array): HdfsEncryptionZone {
  const reader = new ProtobufReader(data);
  let id: bigint | undefined;
  let path: string | undefined;
  let cipherSuite: number | undefined;
  let cryptoProtocolVersion: number | undefined;
  let keyName: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) id = reader.readInt64(field);
    else if (field.fieldNumber === 2) path = reader.readString(field);
    else if (field.fieldNumber === 3) cipherSuite = reader.readEnum(field);
    else if (field.fieldNumber === 4) cryptoProtocolVersion = reader.readEnum(field);
    else if (field.fieldNumber === 5) keyName = reader.readString(field);
    else reader.skipField(field);
  }
  if (id === undefined || path === undefined || cipherSuite === undefined || cryptoProtocolVersion === undefined || keyName === undefined) {
    throw new IOException('EncryptionZoneProto is missing a required field');
  }
  return { id, path, cipherSuite, cryptoProtocolVersion, keyName };
}

export function decodeHdfsZoneEncryptionInfo(data: Uint8Array): Omit<HdfsEncryptionZone, 'id' | 'path'> & {
  readonly reencryption?: HdfsZoneReencryptionInfo;
} {
  const reader = new ProtobufReader(data);
  let cipherSuite: number | undefined;
  let cryptoProtocolVersion: number | undefined;
  let keyName: string | undefined;
  let reencryption: HdfsZoneReencryptionInfo | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) cipherSuite = reader.readEnum(field);
    else if (field.fieldNumber === 2) cryptoProtocolVersion = reader.readEnum(field);
    else if (field.fieldNumber === 3) keyName = reader.readString(field);
    else if (field.fieldNumber === 4) reencryption = decodeHdfsZoneReencryptionInfo(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (cipherSuite === undefined || cryptoProtocolVersion === undefined || keyName === undefined) {
    throw new IOException('ZoneEncryptionInfoProto is missing a required field');
  }
  return { cipherSuite, cryptoProtocolVersion, keyName, ...(reencryption === undefined ? {} : { reencryption }) };
}
