import { expect, it } from 'vitest';
import { ContentSummary, QuotaUsage } from '../src/common/fs/index.js';
import { ProtobufWriter } from '../src/common/io/index.js';
import {
  decodeContentSummaryProto, decodeGetContentSummaryResponse, encodeContentSummaryProto,
} from '../src/hdfs/protocol/content-summary.js';
import { decodeGetQuotaUsageResponse, decodeQuotaUsageProto, encodeQuotaUsageProto } from '../src/hdfs/protocol/quota-usage.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';

it('round trips snapshot, erasure coding and storage type quota summaries', () => {
  const types = [{ type: HdfsStorageType.SSD, quota: -1n, consumed: 100n },
    { type: HdfsStorageType.DISK, quota: 5000n, consumed: 200n }];
  const summary = new ContentSummary({ length: 300n, fileCount: 2n, directoryCount: 1n, quota: -1n,
    spaceConsumed: 600n, spaceQuota: 10000n, storageTypeQuotaInfos: types,
    snapshotLength: 20n, snapshotFileCount: 1n, snapshotDirectoryCount: 2n,
    snapshotSpaceConsumed: 40n, erasureCodingPolicy: 'RS-3-2-1024k' });
  const bytes = Buffer.concat([encodeContentSummaryProto(summary), new ProtobufWriter().writeUInt32(100, 1).toBuffer()]);
  for (const decoded of [decodeContentSummaryProto(bytes),
    decodeGetContentSummaryResponse(new ProtobufWriter().writeMessage(1, bytes).toBuffer())]) {
    expect([decoded.getLength(), decoded.getFileCount(), decoded.getDirectoryCount(), decoded.getQuota(),
      decoded.getSpaceConsumed(), decoded.getSpaceQuota()]).toEqual([300n, 2n, 1n, -1n, 600n, 10000n]);
    expect([decoded.getSnapshotLength(), decoded.getSnapshotFileCount(), decoded.getSnapshotDirectoryCount(),
      decoded.getSnapshotSpaceConsumed()]).toEqual([20n, 1n, 2n, 40n]);
    expect(decoded.getErasureCodingPolicy()).toBe('RS-3-2-1024k');
    expect(decoded.getStorageTypeQuotaInfos()).toEqual(types);
  }
  const usage = new QuotaUsage({ fileAndDirectoryCount: 3n, quota: -1n, spaceConsumed: 600n,
    spaceQuota: 10000n, storageTypeQuotaInfos: types });
  const encoded = encodeQuotaUsageProto(usage);
  for (const decoded of [decodeQuotaUsageProto(encoded),
    decodeGetQuotaUsageResponse(new ProtobufWriter().writeMessage(1, encoded).toBuffer())]) {
    expect([decoded.getFileAndDirectoryCount(), decoded.getQuota(), decoded.getSpaceConsumed(),
      decoded.getSpaceQuota()]).toEqual([3n, -1n, 600n, 10000n]);
    expect(decoded.getStorageTypeQuotaInfos()).toEqual(types);
  }
});

it('rejects incomplete summary and quota responses', () => {
  expect(() => decodeGetContentSummaryResponse(Buffer.alloc(0))).toThrow(/missing summary/);
  expect(() => decodeContentSummaryProto(Buffer.alloc(0))).toThrow(/required field/);
  expect(() => decodeGetQuotaUsageResponse(Buffer.alloc(0))).toThrow(/missing usage/);
  expect(() => decodeQuotaUsageProto(Buffer.alloc(0))).toThrow(/required field/);
  const partial = new ProtobufWriter().writeMessage(1, new ProtobufWriter().writeEnum(1, HdfsStorageType.DISK));
  const summary = new ProtobufWriter().writeUInt64(1, 0).writeUInt64(2, 0).writeUInt64(3, 0)
    .writeUInt64(4, 0).writeUInt64(5, 0).writeUInt64(6, 0).writeMessage(7, partial);
  expect(() => decodeContentSummaryProto(summary.toBuffer())).toThrow(/StorageTypeQuotaInfo/);
});
