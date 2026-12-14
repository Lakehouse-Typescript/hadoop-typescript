import type { StorageTypeQuotaInfo } from '../../common/fs/content-summary.js';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { QuotaUsage } from '../../common/fs/quota-usage.js';

export function encodeQuotaUsageProto(usage: QuotaUsage): Buffer {
  const writer = new ProtobufWriter()
    .writeUInt64(1, usage.getFileAndDirectoryCount())
    .writeUInt64(2, BigInt.asUintN(64, usage.getQuota()))
    .writeUInt64(3, usage.getSpaceConsumed())
    .writeUInt64(4, BigInt.asUintN(64, usage.getSpaceQuota()));
  const typeQuotaInfos = usage.getStorageTypeQuotaInfos();
  if (typeQuotaInfos.length > 0) {
    const infos = new ProtobufWriter();
    for (const info of typeQuotaInfos) {
      infos.writeMessage(1, new ProtobufWriter()
        .writeEnum(1, info.type)
        .writeUInt64(2, BigInt.asUintN(64, info.quota))
        .writeUInt64(3, info.consumed));
    }
    writer.writeMessage(5, infos);
  }
  return writer.toBuffer();
}

export function decodeGetQuotaUsageResponse(data: Uint8Array): QuotaUsage {
  const response = new ProtobufReader(data);
  let usage: QuotaUsage | undefined;
  for (let field = response.nextField(); field !== null; field = response.nextField()) {
    if (field.fieldNumber === 1) usage = decodeQuotaUsageProtoReader(response.readMessage(field));
    else response.skipField(field);
  }
  if (usage === undefined) throw new IOException('GetQuotaUsageResponseProto is missing usage');
  return usage;
}

export function decodeQuotaUsageProto(data: Uint8Array): QuotaUsage {
  return decodeQuotaUsageProtoReader(new ProtobufReader(data));
}

function decodeQuotaUsageProtoReader(reader: ProtobufReader): QuotaUsage {
  let fileAndDirectoryCount: bigint | undefined;
  let quota: bigint | undefined;
  let spaceConsumed: bigint | undefined;
  let spaceQuota: bigint | undefined;
  const storageTypeQuotaInfos: StorageTypeQuotaInfo[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    switch (field.fieldNumber) {
      case 1: fileAndDirectoryCount = reader.readUInt64(field); break;
      case 2: quota = signedLong(reader.readUInt64(field)); break;
      case 3: spaceConsumed = reader.readUInt64(field); break;
      case 4: spaceQuota = signedLong(reader.readUInt64(field)); break;
      case 5: storageTypeQuotaInfos.push(...decodeStorageTypeQuotaInfos(reader.readMessage(field))); break;
      default: reader.skipField(field);
    }
  }
  if (fileAndDirectoryCount === undefined || quota === undefined
    || spaceConsumed === undefined || spaceQuota === undefined) {
    throw new IOException('QuotaUsageProto is missing a required field');
  }
  return new QuotaUsage({ fileAndDirectoryCount, quota, spaceConsumed, spaceQuota, storageTypeQuotaInfos });
}

function decodeStorageTypeQuotaInfos(reader: ProtobufReader): StorageTypeQuotaInfo[] {
  const infos: StorageTypeQuotaInfo[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) infos.push(decodeStorageTypeQuotaInfo(reader.readMessage(field)));
    else reader.skipField(field);
  }
  return infos;
}

function decodeStorageTypeQuotaInfo(reader: ProtobufReader): StorageTypeQuotaInfo {
  let type = 1;
  let quota: bigint | undefined;
  let consumed: bigint | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) type = reader.readEnum(field);
    else if (field.fieldNumber === 2) quota = signedLong(reader.readUInt64(field));
    else if (field.fieldNumber === 3) consumed = reader.readUInt64(field);
    else reader.skipField(field);
  }
  if (quota === undefined || consumed === undefined) {
    throw new IOException('StorageTypeQuotaInfoProto is missing a required field');
  }
  return { type, quota, consumed };
}

function signedLong(value: bigint): bigint {
  return BigInt.asIntN(64, value);
}
