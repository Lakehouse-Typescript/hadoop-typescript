import { expect, it } from 'vitest';
import { ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { HDFS_SYSTEM_ERASURE_CODING_POLICIES } from '../src/hdfs/protocol/erasure-coding-policy.js';
import {
  decodeBlockReportRequest, decodeDataNodeCacheReportRequest, decodeDataNodeErrorReportRequest,
  decodeRegisterDatanodeRequest, decodeSendHeartbeatRequest, decodeSendHeartbeatResponse, decodeStorageReport,
  decodeVersionResponse, encodeBlockReportRequest, encodeSendHeartbeatResponse,
} from '../src/hdfs/protocol/data-node-protocol.js';

const node = { ipAddress: '127.0.0.1', hostName: 'localhost', datanodeUuid: 'node-1',
  xferPort: 1001, infoPort: 1002, ipcPort: 1003 };
const namespace = { buildVersion: 'build', blockPoolId: 'BP-validation', softwareVersion: '3.5.0', capabilities: 1n,
  storageInfo: { layoutVersion: -57, namespaceId: 123, clusterId: 'cluster', cTime: 0n } };
const block = { blockId: 123n, generationStamp: 1001n, numBytes: 1024n };
const message = () => new ProtobufWriter();
const heartbeat = command => message().writeMessage(1, command)
  .writeMessage(2, message().writeEnum(1, 0).writeUInt64(2, 0n)).toBuffer();

function rewrite(bytes, path, edit) {
  const reader = new ProtobufReader(bytes);
  const parts = [];
  for (;;) {
    const start = reader.position;
    const field = reader.nextField();
    if (field === null) break;
    if (field.fieldNumber === path[0]) {
      const payload = reader.readBytes(field);
      const replacement = path.length === 1 ? edit(payload) : rewrite(payload, path.slice(1), edit);
      if (replacement !== undefined) parts.push(message().writeBytes(field.fieldNumber, replacement).toBuffer());
    } else {
      reader.skipField(field);
      parts.push(Buffer.from(bytes).subarray(start, reader.position));
    }
  }
  return Buffer.concat(parts);
}

it('reports missing DataNode request and response fields', () => {
  for (const [decode, error] of [
    [decodeRegisterDatanodeRequest, /missing registration/],
    [decodeSendHeartbeatRequest, /missing registration/],
    [decodeDataNodeCacheReportRequest, /incomplete/],
    [decodeDataNodeErrorReportRequest, /missing required fields/],
    [decodeBlockReportRequest, /missing required fields/],
    [decodeVersionResponse, /missing namespace info/],
    [decodeSendHeartbeatResponse, /missing haStatus/],
  ]) expect(() => decode(Buffer.alloc(0))).toThrow(error);
  expect(() => decodeSendHeartbeatResponse(message().writeMessage(2, message().writeEnum(1, 0)).toBuffer()))
    .toThrow(/missing required fields/);
});

it('validates storage descriptors and repeated storage reports', () => {
  const descriptor = (state, type) => message().writeString(1, 'disk').writeEnum(2, state).writeEnum(3, type);
  const report = storage => new ProtobufReader(message().writeMessage(7, storage).toBuffer());
  expect(() => decodeStorageReport(report(message()))).toThrow(/missing storageUuid/);
  expect(() => decodeStorageReport(report(descriptor(99, 1)))).toThrow(/invalid storage state/);
  expect(() => decodeStorageReport(report(descriptor(0, 99)))).toThrow(/invalid storage type/);
  const blockReport = encodeBlockReportRequest(node, namespace.blockPoolId, 'disk', [block], namespace, 1);
  const reader = new ProtobufReader(blockReport);
  let storage;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 3) storage = reader.readBytes(field);
    else reader.skipField(field);
  }
  const repeated = Buffer.concat([blockReport, message().writeBytes(3, storage).toBuffer()]);
  expect(() => decodeBlockReportRequest(repeated)).toThrow(/repeats a storage UUID/);
});

it('validates transfer command target groups and key updates', () => {
  const blockMessage = message().writeUInt64(1, block.blockId)
    .writeUInt64(2, block.generationStamp).writeUInt64(3, block.numBytes);
  const transfer = () => message().writeEnum(1, 1).writeString(2, namespace.blockPoolId)
    .writeMessage(3, blockMessage);
  const wrap = command => heartbeat(message().writeEnum(1, 1).writeMessage(3, command));
  expect(() => decodeSendHeartbeatResponse(wrap(transfer()))).toThrow(/different number of target groups/);
  const excess = transfer().writeMessage(4, message()).writeMessage(5, message().writeString(1, 'disk'));
  expect(() => decodeSendHeartbeatResponse(wrap(excess))).toThrow(/more target properties/);
  const noKeys = heartbeat(message().writeEnum(1, 4).writeMessage(6, message()));
  expect(() => decodeSendHeartbeatResponse(noKeys)).toThrow(/missing block keys/);
});

it('validates erasure reconstruction command indices and required fields', () => {
  const policy = HDFS_SYSTEM_ERASURE_CODING_POLICIES.find(value => value.name === 'RS-3-2-1024k');
  const reconstruction = { ...block, blockPoolId: namespace.blockPoolId, numBytes: 8388608n, policy,
    sources: [{ index: 0, info: node }, { index: 1, info: node }, { index: 3, info: node }],
    targets: [{ index: 2, info: node, storageUuid: 'disk', storageType: 1 }] };
  const bytes = encodeSendHeartbeatResponse([], [], [], false, [reconstruction]);
  expect(decodeSendHeartbeatResponse(bytes).reconstructions).toHaveLength(1);
  const missingPolicy = rewrite(bytes, [1, 9, 1, 7], () => undefined);
  expect(() => decodeSendHeartbeatResponse(missingPolicy)).toThrow(/inconsistent required fields/);
  const badIndex = rewrite(bytes, [1, 9, 1, 6], () => Buffer.from([0, 1, 99]));
  expect(() => decodeSendHeartbeatResponse(badIndex)).toThrow(/invalid block index/);
  const noTarget = rewrite(bytes, [1, 9, 1, 8], () => Buffer.from([0, 1, 2, 3, 4]));
  expect(() => decodeSendHeartbeatResponse(noTarget)).toThrow(/too few missing block indices/);
});
