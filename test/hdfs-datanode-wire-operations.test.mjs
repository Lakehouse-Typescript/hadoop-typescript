import { expect, it } from 'vitest';
import { ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import {
  decodeBlockReceivedAndDeletedRequest, decodeBlockReportRequest, decodeDataNodeCacheReportRequest,
  decodeDataNodeCacheReportResponse, decodeDataNodeErrorReportRequest, decodeRegisterDatanodeRequest,
  decodeSendHeartbeatResponse, decodeVersionResponse, encodeBlockReceivedAndDeletedRequest,
  encodeBlockReportRequest, encodeDataNodeCacheReportRequest, encodeRegisterDatanodeRequest,
  encodeRegisterDatanodeResponse, encodeSendHeartbeatResponse, encodeVersionResponse,
  HdfsDataNodeStorageState, HdfsReceivedDeletedBlockStatus,
} from '../src/hdfs/protocol/data-node-protocol.js';

const info = { ipAddress: '127.0.0.1', hostName: 'localhost', datanodeUuid: 'node-1',
  xferPort: 1234, infoPort: 1235, ipcPort: 1236 };
const namespace = { buildVersion: 'build', blockPoolId: 'BP-wire', softwareVersion: '3.5.0', capabilities: 3n,
  state: 1, storageInfo: { layoutVersion: -57, namespaceId: 123, clusterId: 'cluster', cTime: 42n } };
const block = { blockId: 123n, generationStamp: 1001n, numBytes: 42n };
const futureField = new ProtobufWriter().writeString(99, 'future').toBuffer();
const future = bytes => Buffer.concat([bytes, futureField]);

it('round trips registration, version, and incremental block reports', () => {
  expect(decodeVersionResponse(future(encodeVersionResponse(namespace)))).toEqual(namespace);
  const request = encodeRegisterDatanodeRequest(info, namespace);
  const registration = decodeRegisterDatanodeRequest(future(request));
  expect(registration).toMatchObject({ info, softwareVersion: '3.5.0', storageInfo: namespace.storageInfo });
  expect(decodeRegisterDatanodeRequest(encodeRegisterDatanodeResponse(future(request)))).toEqual(registration);
  const withKeys = encodeRegisterDatanodeResponse(request, registration.blockKeys);
  expect(decodeRegisterDatanodeRequest(withKeys)).toEqual(registration);
  const reports = [{ storageUuid: 'storage-1', storageType: HdfsStorageType.SSD,
    storageState: HdfsDataNodeStorageState.NORMAL, blocks: [
      { block, status: HdfsReceivedDeletedBlockStatus.RECEIVED, deleteHint: 'node-2' },
      { block: { ...block, blockId: 124n }, status: HdfsReceivedDeletedBlockStatus.DELETED },
    ] }];
  expect(decodeBlockReceivedAndDeletedRequest(future(encodeBlockReceivedAndDeletedRequest(info, namespace,
    namespace.blockPoolId, reports)))).toMatchObject({ info, blockPoolId: namespace.blockPoolId, reports });

  const reader = new ProtobufReader(request);
  const registrationBytes = reader.readBytes(reader.nextField());
  const error = new ProtobufWriter().writeBytes(1, registrationBytes).writeUInt32(2, 1).writeString(3, 'disk notice');
  expect(decodeDataNodeErrorReportRequest(future(error.toBuffer()))).toMatchObject({ registration, errorCode: 1, message: 'disk notice' });
});

it('round trips cached block reports and key updates', () => {
  const ids = [0n, 127n, 128n, 0xffff_ffff_ffff_ffffn];
  const report = encodeDataNodeCacheReportRequest(info, namespace.blockPoolId, ids, namespace);
  expect(decodeDataNodeCacheReportRequest(future(report))).toMatchObject({
    registration: { info }, blockPoolId: namespace.blockPoolId, blockIds: ids });
  const empty = encodeDataNodeCacheReportRequest(info, namespace.blockPoolId, [], namespace);
  expect(decodeDataNodeCacheReportRequest(empty).blockIds).toEqual([]);
  const keys = decodeRegisterDatanodeRequest(encodeRegisterDatanodeRequest(info, namespace)).blockKeys;
  const command = { action: 'UNCACHE', blockPoolId: namespace.blockPoolId, blockIds: ids };
  const response = encodeSendHeartbeatResponse([], [], [], false, [], keys, [command]);
  expect(decodeSendHeartbeatResponse(future(response))).toMatchObject({ blockKeys: keys, cacheCommands: [command] });
  expect(decodeDataNodeCacheReportResponse(future(response))).toEqual(command);
  expect(decodeDataNodeCacheReportResponse(encodeSendHeartbeatResponse([], [], [], true))).toBeUndefined();
});

it('rejects incomplete reports and repeated storage identifiers', () => {
  const empty = Buffer.alloc(0);
  for (const decode of [decodeVersionResponse, decodeRegisterDatanodeRequest, decodeDataNodeCacheReportRequest,
    decodeDataNodeErrorReportRequest, decodeBlockReceivedAndDeletedRequest, decodeBlockReportRequest, decodeSendHeartbeatResponse]) {
    expect(() => decode(empty)).toThrow();
  }
  expect(() => decodeRegisterDatanodeRequest(new ProtobufWriter().writeMessage(1, empty).toBuffer())).toThrow(/required fields/);
  const report = new ProtobufReader(encodeBlockReportRequest(info, namespace.blockPoolId, 'storage-1', [block], namespace));
  const fields = [];
  for (let field = report.nextField(); field !== null; field = report.nextField()) {
    fields.push([field.fieldNumber, report.readBytes(field)]);
  }
  const duplicate = new ProtobufWriter();
  for (const [number, bytes] of fields) duplicate.writeBytes(number, bytes);
  duplicate.writeBytes(3, fields.find(([number]) => number === 3)[1]);
  expect(() => decodeBlockReportRequest(duplicate.toBuffer())).toThrow(/repeats a storage UUID/);
});
