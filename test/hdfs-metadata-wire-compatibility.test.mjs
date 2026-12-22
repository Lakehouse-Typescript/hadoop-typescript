import { expect, it } from 'vitest';
import { AclEntryScope, AclEntryType, ContentSummary, QuotaUsage, XAttrNamespace } from '../src/common/fs/index.js';
import { ChecksumType, ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { decodeAclEntryProto, decodeAclStatusProto, encodeAclEntryProto, encodeAclStatusProto } from '../src/hdfs/protocol/acl.js';
import { decodeHdfsBlockChecksum, decodeHdfsBlockChecksumOptions, encodeHdfsBlockChecksum,
  encodeHdfsBlockChecksumOptions } from '../src/hdfs/protocol/block-checksum.js';
import { decodeHdfsCacheDirectiveInfo, encodeHdfsCacheDirectiveInfo } from '../src/hdfs/protocol/cache-directives.js';
import { decodeGetContentSummaryResponse, encodeContentSummaryProto } from '../src/hdfs/protocol/content-summary.js';
import { decodeHdfsEncryptionZoneProto, decodeHdfsZoneEncryptionInfo, encodeHdfsEncryptionZoneProto,
  encodeHdfsZoneEncryptionInfo } from '../src/hdfs/protocol/encryption-zone.js';
import { decodeHdfsFileEncryptionInfo, decodeHdfsPerFileEncryptionInfo, encodeHdfsFileEncryptionInfo,
  encodeHdfsPerFileEncryptionInfo } from '../src/hdfs/protocol/file-encryption-info.js';
import { decodeHaServiceStatus, encodeHaServiceStatus } from '../src/hdfs/protocol/ha-service-protocol.js';
import { decodeGetQuotaUsageResponse, encodeQuotaUsageProto } from '../src/hdfs/protocol/quota-usage.js';
import { decodeHdfsZoneReencryptionInfo, decodeHdfsZoneReencryptionStatus, encodeHdfsZoneReencryptionInfo,
  encodeHdfsZoneReencryptionStatus, HdfsReencryptionState } from '../src/hdfs/protocol/reencryption.js';
import { decodeSnapshotDiffListingResponse, decodeSnapshotDiffReportResponse, encodeSnapshotDiffListing,
  encodeSnapshotDiffReport } from '../src/hdfs/protocol/snapshot-diff.js';
import { decodeXAttrEditLogProto, decodeXAttrProto, encodeXAttrEditLogProto, encodeXAttrProto } from '../src/hdfs/protocol/xattr.js';
import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';

const future = addProtobufForwardFields;
const wrap = bytes => future(new ProtobufWriter().writeMessage(1, bytes).toBuffer());

it('reads newer ACL, attribute and checksum messages at each nesting level', () => {
  const entry = { scope: AclEntryScope.DEFAULT, type: AclEntryType.USER, name: 'user03', permission: 5 };
  const status = { owner: 'user03', group: 'staff', stickyBit: true, entries: [entry], permission: 0o1750 };
  expect(decodeAclEntryProto(future(encodeAclEntryProto(entry)))).toEqual(entry);
  expect(decodeAclStatusProto(future(encodeAclStatusProto(status), { 4: {}, 5: {} }))).toEqual(status);
  const attr = { namespace: XAttrNamespace.USER, name: 'color', value: Buffer.from('blue') };
  expect(decodeXAttrProto(future(encodeXAttrProto(attr)))).toEqual(attr);
  const edit = future(new ProtobufWriter().writeString(1, '/data').writeMessage(2, encodeXAttrProto(attr)).toBuffer(), { 2: {} });
  const original = new ProtobufReader(encodeXAttrEditLogProto('/data', [attr])).readDelimitedMessage();
  expect(decodeXAttrEditLogProto(new ProtobufReader(edit))).toEqual(decodeXAttrEditLogProto(original));
  const checksum = { bytesPerCrc: 512, crcPerBlock: 3n, crcType: ChecksumType.CRC32C,
    checksum: Buffer.from([1, 2, 3, 4]), mode: 'COMPOSITE_CRC' };
  expect(decodeHdfsBlockChecksumOptions(future(encodeHdfsBlockChecksumOptions('COMPOSITE_CRC', 1024n))))
    .toEqual({ mode: 'COMPOSITE_CRC', stripeLength: 1024n });
  expect(decodeHdfsBlockChecksum(future(encodeHdfsBlockChecksum(checksum), { 5: {} }))).toEqual(checksum);
});

it('reads newer encryption, re-encryption and cache metadata', () => {
  const zone = { id: 3n, path: '/secure', cipherSuite: 1, cryptoProtocolVersion: 2, keyName: 'key' };
  const info = { ezKeyVersionName: 'key@2', submissionTime: 10n, canceled: false, numReencrypted: 3n,
    numFailures: 1n, completionTime: 20n, lastFile: '/secure/file' };
  const status = { ...info, id: 3n, path: '/secure', state: HdfsReencryptionState.COMPLETED };
  expect(decodeHdfsEncryptionZoneProto(future(encodeHdfsEncryptionZoneProto(zone)))).toEqual(zone);
  expect(decodeHdfsZoneReencryptionInfo(future(encodeHdfsZoneReencryptionInfo(info)))).toEqual(info);
  expect(decodeHdfsZoneReencryptionStatus(future(encodeHdfsZoneReencryptionStatus(status)))).toEqual(status);
  const zoneInfo = { cipherSuite: 1, cryptoProtocolVersion: 2, keyName: 'key', reencryption: info };
  expect(decodeHdfsZoneEncryptionInfo(future(encodeHdfsZoneEncryptionInfo(zoneInfo), { 4: {} }))).toEqual(zoneInfo);
  const file = { cipherSuite: 1, cryptoProtocolVersion: 2, keyName: 'key', ezKeyVersionName: 'key@2',
    encryptedDataEncryptionKey: Buffer.from('encrypted'), iv: Buffer.alloc(16, 7) };
  expect(decodeHdfsFileEncryptionInfo(future(encodeHdfsFileEncryptionInfo(file)))).toEqual(file);
  expect(decodeHdfsPerFileEncryptionInfo(future(encodeHdfsPerFileEncryptionInfo(file)), zone)).toEqual(file);
  const directive = { id: 5n, path: '/data', replication: 2, pool: 'fast', expiration: { millis: 60000n, relative: true } };
  expect(decodeHdfsCacheDirectiveInfo(future(encodeHdfsCacheDirectiveInfo(directive), { 5: {} }))).toEqual(directive);
  expect(decodeHaServiceStatus(future(encodeHaServiceStatus('observer')))).toBe('observer');
});

it('reads newer summary and quota storage type entries', () => {
  const types = [{ type: 1, quota: -1n, consumed: 100n }, { type: 2, quota: 500n, consumed: 20n }];
  const summary = new ContentSummary({ length: 100n, fileCount: 1n, directoryCount: 1n, quota: -1n,
    spaceConsumed: 120n, spaceQuota: 500n, storageTypeQuotaInfos: types });
  const usage = new QuotaUsage({ fileAndDirectoryCount: 2n, quota: -1n, spaceConsumed: 120n,
    spaceQuota: 500n, storageTypeQuotaInfos: types });
  const summaryWire = future(encodeContentSummaryProto(summary), { 7: { 1: {} } });
  const usageWire = future(encodeQuotaUsageProto(usage), { 5: { 1: {} } });
  expect(decodeGetContentSummaryResponse(wrap(summaryWire)).getStorageTypeQuotaInfos()).toEqual(types);
  expect(decodeGetQuotaUsageResponse(wrap(usageWire)).getStorageTypeQuotaInfos()).toEqual(types);
});

it('reads newer snapshot report and paginated listing entries', () => {
  const report = { snapshotRoot: '/data', fromSnapshot: 'before', toSnapshot: 'after', entries: [
    { type: 'MODIFY', sourcePath: Buffer.from('a') },
    { type: 'RENAME', sourcePath: Buffer.from('b'), targetPath: Buffer.from('c') },
  ] };
  const reportWire = future(encodeSnapshotDiffReport(report), { 4: {} });
  expect(decodeSnapshotDiffReportResponse(wrap(reportWire))).toEqual(report);
  const entry = { sourcePath: Buffer.from('a'), dirId: 10n, fileId: 20n, isReference: true, targetPath: Buffer.from('b') };
  const listing = { modified: [entry], created: [entry], deleted: [entry], isFromEarlier: false,
    cursor: { startPath: Buffer.from('a'), index: 2 } };
  const listingWire = future(encodeSnapshotDiffListing(listing), { 1: {}, 2: {}, 3: {}, 5: {} });
  expect(decodeSnapshotDiffListingResponse(wrap(listingWire))).toEqual(listing);
});
