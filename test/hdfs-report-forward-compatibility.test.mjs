import { expect, it } from 'vitest';
import { ProtobufWriter } from '../src/common/io/index.js';
import { decodeBatchedListingKey, encodeBatchedListingKey } from '../src/hdfs/protocol/batched-listing.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import { HdfsDataNodeStorageState, HdfsReceivedDeletedBlockStatus, decodeBlockReceivedAndDeletedRequest,
  encodeBlockReceivedAndDeletedRequest } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsDataNodeAdminState, HdfsDataNodeReportType, decodeDataNodeReportRequest, decodeDataNodeReports,
  decodeDataNodeStorageReports, encodeDataNodeReportRequest, encodeDataNodeReports,
  encodeDataNodeStorageReports } from '../src/hdfs/protocol/data-node-report.js';
import { decodeNodeIdRequest, decodeYarnResourceUtilization, encodeYarnResourceUtilization }
  from '../src/yarn/protocol/resource-tracker-protocol.js';
import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';

it('reads future fields in DataNode storage and incremental reports', () => {
  const info = { ipAddress: '127.0.0.1', hostName: 'localhost', datanodeUuid: 'node-1',
    xferPort: 1001, infoPort: 1002, ipcPort: 1003, networkLocation: '/rack' };
  const report = { ...info, capacity: 1000n, dfsUsed: 100n, remaining: 900n, blockPoolUsed: 100n,
    lastUpdate: 1n, xceiverCount: 2, nonDfsUsed: 0n, adminState: HdfsDataNodeAdminState.NORMAL,
    cacheCapacity: 0n, cacheUsed: 0n, lastUpdateMonotonic: 1n, lastBlockReportTime: 1n,
    lastBlockReportMonotonic: 1n, numBlocks: 1, softwareVersion: '3.5.0' };
  const storage = { storageUuid: 'volume-1', storageType: HdfsStorageType.DISK,
    storageState: HdfsDataNodeStorageState.NORMAL, capacity: 1000n, dfsUsed: 100n,
    remaining: 900n, blockPoolUsed: 100n, failed: false };
  const compare = (decode, bytes, fields) => expect(decode(addProtobufForwardFields(bytes, fields))).toEqual(decode(bytes));
  compare(decodeDataNodeReportRequest, encodeDataNodeReportRequest(HdfsDataNodeReportType.LIVE), {});
  compare(decodeDataNodeReports, encodeDataNodeReports([report]), { 1: { 1: {} } });
  compare(decodeDataNodeStorageReports, encodeDataNodeStorageReports([{ dataNode: report, storageReports: [storage] }]),
    { 1: { 1: { 1: {} }, 2: { 7: {} } } });
  const namespace = { buildVersion: 'build', blockPoolId: 'BP-report', softwareVersion: '3.5.0', capabilities: 1n,
    storageInfo: { layoutVersion: -57, namespaceId: 1, clusterId: 'cluster', cTime: 0n } };
  const changes = [{ storageUuid: storage.storageUuid, storageType: storage.storageType, storageState: storage.storageState,
    blocks: [{ block: { blockId: 123n, generationStamp: 1001n, numBytes: 100n },
      status: HdfsReceivedDeletedBlockStatus.RECEIVED, deleteHint: 'node-2' }] }];
  compare(decodeBlockReceivedAndDeletedRequest, encodeBlockReceivedAndDeletedRequest(info, namespace, namespace.blockPoolId, changes),
    { 3: { 2: { 1: {} }, 3: {} } });
});

it('reads future fields in listing cursors and YARN node reports', () => {
  const paths = ['/one', '/two'];
  const key = encodeBatchedListingKey(paths, 0, Buffer.from('file'));
  expect(decodeBatchedListingKey(paths, addProtobufForwardFields(key))).toEqual({ index: 0, startAfter: Buffer.from('file') });
  const nodeId = new ProtobufWriter().writeString(1, 'worker').writeInt32(2, 8041);
  const request = new ProtobufWriter().writeMessage(1, nodeId).toBuffer();
  expect(decodeNodeIdRequest(addProtobufForwardFields(request, { 1: {} }))).toEqual({ host: 'worker', port: 8041 });
  const utilization = { physicalMemoryMb: 1024, virtualMemoryMb: 2048, cpu: 0.5, customResources: new Map([['gpu', 1]]) };
  const bytes = encodeYarnResourceUtilization(utilization);
  expect(decodeYarnResourceUtilization(addProtobufForwardFields(bytes, { 4: {} }))).toEqual(decodeYarnResourceUtilization(bytes));
});
