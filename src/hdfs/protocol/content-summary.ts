import { ContentSummary, type StorageTypeQuotaInfo } from '../../common/fs/content-summary.js';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';

export function encodeContentSummaryProto(summary: ContentSummary): Buffer {
  const writer = new ProtobufWriter()
    .writeUInt64(1, summary.getLength())
    .writeUInt64(2, summary.getFileCount())
    .writeUInt64(3, summary.getDirectoryCount())
    .writeUInt64(4, BigInt.asUintN(64, summary.getQuota()))
    .writeUInt64(5, summary.getSpaceConsumed())
    .writeUInt64(6, BigInt.asUintN(64, summary.getSpaceQuota()));

  const typeQuotaInfos = summary.getStorageTypeQuotaInfos();
  if (typeQuotaInfos.length > 0) {
    const infos = new ProtobufWriter();
    for (const info of typeQuotaInfos) {
      infos.writeMessage(1, new ProtobufWriter()
        .writeEnum(1, info.type)
        .writeUInt64(2, BigInt.asUintN(64, info.quota))
        .writeUInt64(3, info.consumed));
    }
    writer.writeMessage(7, infos);
  }
  if (summary.getSnapshotLength() !== 0n) writer.writeUInt64(8, summary.getSnapshotLength());
  if (summary.getSnapshotFileCount() !== 0n) writer.writeUInt64(9, summary.getSnapshotFileCount());
  if (summary.getSnapshotDirectoryCount() !== 0n) writer.writeUInt64(10, summary.getSnapshotDirectoryCount());
  if (summary.getSnapshotSpaceConsumed() !== 0n) writer.writeUInt64(11, summary.getSnapshotSpaceConsumed());
  const erasureCodingPolicy = summary.getErasureCodingPolicy();
  if (erasureCodingPolicy !== undefined) writer.writeString(12, erasureCodingPolicy);
  return writer.toBuffer();
}

export function decodeGetContentSummaryResponse(data: Uint8Array): ContentSummary {
  const response = new ProtobufReader(data);
  let summary: ContentSummary | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = response.nextField()) !== null) {
    if (field.fieldNumber === 1) summary = decodeContentSummaryProtoReader(response.readMessage(field));
    else response.skipField(field);
  }
  if (summary === undefined) throw new IOException('GetContentSummaryResponseProto is missing summary');
  return summary;
}

export function decodeContentSummaryProto(data: Uint8Array): ContentSummary {
  return decodeContentSummaryProtoReader(new ProtobufReader(data));
}

function decodeContentSummaryProtoReader(reader: ProtobufReader): ContentSummary {
  const values: {
    length?: bigint;
    fileCount?: bigint;
    directoryCount?: bigint;
    quota?: bigint;
    spaceConsumed?: bigint;
    spaceQuota?: bigint;
    storageTypeQuotaInfos: StorageTypeQuotaInfo[];
    snapshotLength: bigint;
    snapshotFileCount: bigint;
    snapshotDirectoryCount: bigint;
    snapshotSpaceConsumed: bigint;
    erasureCodingPolicy?: string;
  } = {
    storageTypeQuotaInfos: [],
    snapshotLength: 0n,
    snapshotFileCount: 0n,
    snapshotDirectoryCount: 0n,
    snapshotSpaceConsumed: 0n,
  };

  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: values.length = signedLong(reader.readUInt64(field)); break;
      case 2: values.fileCount = signedLong(reader.readUInt64(field)); break;
      case 3: values.directoryCount = signedLong(reader.readUInt64(field)); break;
      case 4: values.quota = signedLong(reader.readUInt64(field)); break;
      case 5: values.spaceConsumed = signedLong(reader.readUInt64(field)); break;
      case 6: values.spaceQuota = signedLong(reader.readUInt64(field)); break;
      case 7: values.storageTypeQuotaInfos.push(...decodeStorageTypeQuotaInfos(reader.readMessage(field))); break;
      case 8: values.snapshotLength = signedLong(reader.readUInt64(field)); break;
      case 9: values.snapshotFileCount = signedLong(reader.readUInt64(field)); break;
      case 10: values.snapshotDirectoryCount = signedLong(reader.readUInt64(field)); break;
      case 11: values.snapshotSpaceConsumed = signedLong(reader.readUInt64(field)); break;
      case 12: values.erasureCodingPolicy = reader.readString(field); break;
      default: reader.skipField(field);
    }
  }

  if (values.length === undefined || values.fileCount === undefined || values.directoryCount === undefined
    || values.quota === undefined || values.spaceConsumed === undefined || values.spaceQuota === undefined) {
    throw new IOException('ContentSummaryProto is missing a required field');
  }
  return new ContentSummary({
    length: values.length,
    fileCount: values.fileCount,
    directoryCount: values.directoryCount,
    quota: values.quota,
    spaceConsumed: values.spaceConsumed,
    spaceQuota: values.spaceQuota,
    storageTypeQuotaInfos: values.storageTypeQuotaInfos,
    snapshotLength: values.snapshotLength,
    snapshotFileCount: values.snapshotFileCount,
    snapshotDirectoryCount: values.snapshotDirectoryCount,
    snapshotSpaceConsumed: values.snapshotSpaceConsumed,
    ...(values.erasureCodingPolicy === undefined ? {} : { erasureCodingPolicy: values.erasureCodingPolicy }),
  });
}

function decodeStorageTypeQuotaInfos(reader: ProtobufReader): StorageTypeQuotaInfo[] {
  const infos: StorageTypeQuotaInfo[] = [];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) infos.push(decodeStorageTypeQuotaInfo(reader.readMessage(field)));
    else reader.skipField(field);
  }
  return infos;
}

function decodeStorageTypeQuotaInfo(reader: ProtobufReader): StorageTypeQuotaInfo {
  let type = 1;
  let quota: bigint | undefined;
  let consumed: bigint | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) type = reader.readEnum(field);
    else if (field.fieldNumber === 2) quota = signedLong(reader.readUInt64(field));
    else if (field.fieldNumber === 3) consumed = signedLong(reader.readUInt64(field));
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
