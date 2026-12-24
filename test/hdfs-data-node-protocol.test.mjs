import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import {
  HdfsDataNodeReplicaState, HdfsDataNodeStorageState, decodeBlockReportRequest, decodeSendHeartbeatRequest,
  decodeSendHeartbeatResponse, decodeVersionResponse, encodeBlockReportRequest, encodeCommitBlockSynchronizationRequest,
  encodeDataNodeReportBadBlocksRequest,
  encodeRegisterDatanodeRequest, encodeVersionResponse,
  encodeSendHeartbeatRequest, encodeSendHeartbeatResponse,
} from '../src/hdfs/protocol/data-node-protocol.js';
import { decodeInitReplicaRecoveryResponse, decodeRecoveringBlockProto, encodeInitReplicaRecoveryResponse,
  encodeRecoveringBlockProto } from '../src/hdfs/protocol/inter-datanode-protocol.js';
import { HDFS_SYSTEM_ERASURE_CODING_POLICIES } from '../src/hdfs/protocol/erasure-coding-policy.js';
import {
  HdfsBlockAccessMode, HdfsBlockTokenManager, decodeHdfsDataTransferEncryptionKey,
  decodeHdfsExportedBlockKeys, encodeHdfsDataTransferEncryptionKey, encodeHdfsExportedBlockKeys,
} from '../src/hdfs/protocol/block-token.js';

const info = { ipAddress: '127.0.0.1', hostName: 'localhost', datanodeUuid: 'dn-one',
  xferPort: 1001, infoPort: 1002, ipcPort: 1003 };
const other = { ...info, datanodeUuid: 'dn-two', xferPort: 2001 };
const namespace = { buildVersion: 'build', blockPoolId: 'BP-wire', softwareVersion: '3.5.0', capabilities: 1n,
  storageInfo: { layoutVersion: -57, namespaceId: 123, clusterId: 'cluster', cTime: 0n } };
const block = { blockId: 1234n, generationStamp: 1001n, numBytes: 1024n };
const report = { storageUuid: 'storage-one', storageType: HdfsStorageType.SSD, capacity: 10000n,
  dfsUsed: 1024n, remaining: 8900n, blockPoolUsed: 1024n, failed: false,
  storageState: HdfsDataNodeStorageState.READ_ONLY_SHARED, nonDfsUsed: 76n, mount: '/volume' };

function varint(value) {
  let n = BigInt.asUintN(64, value);
  const bytes = [];
  while (n > 127n) { bytes.push(Number(n & 127n) | 128); n >>= 7n; }
  bytes.push(Number(n));
  return Buffer.from(bytes);
}

/** Reads a message as a list of field numbers and values, where `nested` fields are read as messages too. */
function fieldsOf(data, nested = {}) {
  const fields = [], reader = new ProtobufReader(data);
  for (let tag = reader.nextField(); tag !== null; tag = reader.nextField()) {
    const value = tag.wireType === 2 ? reader.readBytes(tag) : reader.readUInt64(tag);
    const inner = nested[tag.fieldNumber];
    fields.push([tag.fieldNumber, inner === undefined ? tag.wireType === 2 ? value.toString() : value : fieldsOf(value, inner)]);
  }
  return fields;
}

it('writes recovery results and registration commands with the fields of the Java protocol', () => {
  // The new targets are DatanodeIDProto messages, unlike the DatanodeInfoProto messages of most other requests.
  const id = [[1, info.ipAddress], [2, info.hostName], [3, info.datanodeUuid], [4, 1001n], [5, 1002n], [6, 1003n]];
  expect(fieldsOf(encodeCommitBlockSynchronizationRequest({ ...block, blockPoolId: 'BP-wire', newGenerationStamp: 1005n,
    newLength: 10n, closeFile: true, deleteBlock: false, targets: [{ info, storageUuid: 'storage-one' }] }), { 1: {}, 6: {} })).toEqual([
    [1, [[1, 'BP-wire'], [2, 1234n], [3, 1001n], [4, 1024n]]], [2, 1005n], [3, 10n], [4, 1n], [5, 0n], [6, id], [7, 'storage-one'],
  ]);
  // RegisterCommandProto is empty; an empty KeyUpdateCommandProto would make Java reject the whole response.
  const response = encodeSendHeartbeatResponse([], [], [], true);
  expect(fieldsOf(response, { 1: { 7: {} } }).find(([field]) => field === 1)).toEqual([1, [[1, 5n], [7, []]]]);
  expect(decodeSendHeartbeatResponse(response).register).toBe(true);
  // BlockProto has the generation stamp before the length, and ExtendedBlockProto has them in the same order after the pool ID.
  const truncateBlock = { blockId: 1240n, generationStamp: 1005n, numBytes: 10n };
  const recovering = encodeRecoveringBlockProto({ ...block, blockPoolId: 'BP-wire', newGenerationStamp: 1005n, locations: [info], truncateBlock });
  expect(fieldsOf(recovering, { 3: {} }).filter(([field]) => field !== 2)).toEqual([[1, 1005n], [3, [[1, 1240n], [2, 1005n], [3, 10n]]]]);
  expect(decodeRecoveringBlockProto(recovering)).toMatchObject({ block, newGenerationStamp: 1005n, truncateBlock });
  const found = encodeInitReplicaRecoveryResponse({ replicaFound: true, state: HdfsDataNodeReplicaState.RBW, block });
  expect(fieldsOf(found, { 3: {} })).toEqual([[1, 1n], [2, 1n], [3, [[1, 1234n], [2, 1001n], [3, 1024n]]]]);
  expect(decodeInitReplicaRecoveryResponse(found)).toEqual({ replicaFound: true, state: HdfsDataNodeReplicaState.RBW, block });
});

it('round trips heartbeat storage and both block report encodings', () => {
  const heartbeat = decodeSendHeartbeatRequest(addProtobufForwardFields(encodeSendHeartbeatRequest(info, [report], namespace,
    { xceiverCount: 3, xmitsInProgress: 2, cacheCapacity: 500n, cacheUsed: 100n })));
  expect(heartbeat).toMatchObject({ info, reports: [report], xceiverCount: 3, xmitsInProgress: 2,
    cacheCapacity: 500n, cacheUsed: 100n });
  const blocks = [block, { blockId: 0xffff_ffff_ffff_fff0n, generationStamp: 1002n, numBytes: 17n,
    state: HdfsDataNodeReplicaState.RBW }];
  const legacy = decodeBlockReportRequest(encodeBlockReportRequest(info, namespace.blockPoolId,
    report.storageUuid, blocks, namespace, report.storageType));
  expect(legacy.reports[0]).toMatchObject({ storageUuid: report.storageUuid, storageType: report.storageType });
  expect(legacy.reports[0].blocks).toEqual(blocks);

  const packed = [];
  for (const b of blocks) {
    const signed = BigInt.asIntN(64, b.blockId);
    const zigzag = BigInt.asUintN(64, (signed << 1n) ^ (signed >> 63n));
    for (const value of [zigzag, b.numBytes, b.generationStamp, BigInt(b.state ?? 0)]) packed.push(varint(value));
  }
  const storage = new ProtobufWriter().writeString(1, report.storageUuid)
    .writeEnum(2, report.storageState).writeEnum(3, report.storageType);
  const storageReport = new ProtobufWriter().writeMessage(1, storage).writeUInt64(3, blocks.length)
    .writeBytes(4, Buffer.concat(packed).subarray(0, 3)).writeBytes(4, Buffer.concat(packed).subarray(3));
  const registration = new ProtobufReader(encodeRegisterDatanodeRequest(info, namespace));
  const request = new ProtobufWriter().writeBytes(1, registration.readBytes(registration.nextField()))
    .writeString(2, namespace.blockPoolId).writeMessage(3, storageReport);
  expect(decodeBlockReportRequest(request.toBuffer()).reports[0]).toEqual({
    storageUuid: report.storageUuid, storageType: report.storageType, storageState: report.storageState,
    blocks: [{ ...block, state: HdfsDataNodeReplicaState.FINALIZED }, blocks[1]],
  });
});

it('reads packed legacy block reports and validates their counts and states', () => {
  const registration = new ProtobufReader(encodeRegisterDatanodeRequest(info, namespace));
  const registrationBytes = registration.readBytes(registration.nextField());
  const storage = new ProtobufWriter().writeString(1, report.storageUuid).writeEnum(3, report.storageType);
  const request = storageReport => new ProtobufWriter().writeBytes(1, registrationBytes)
    .writeString(2, namespace.blockPoolId).writeMessage(3, storageReport).toBuffer();
  const packed = values => new ProtobufWriter().writeMessage(1, storage)
    .writeBytes(2, Buffer.concat(values.map(varint))).writeUInt32(99, 1);
  const values = [1n, 1n, block.blockId, block.numBytes, block.generationStamp, -1n, -1n, -1n,
    2345n, 512n, 1002n, BigInt(HdfsDataNodeReplicaState.RBW)];
  expect(decodeBlockReportRequest(request(packed(values))).reports[0].blocks).toEqual([
    block, { blockId: 2345n, numBytes: 512n, generationStamp: 1002n, state: HdfsDataNodeReplicaState.RBW },
  ]);
  expect(decodeBlockReportRequest(request(packed([0n, 0n]))).reports[0].blocks).toEqual([]);
  for (const [invalid, message] of [
    [[-1n, 0n], /invalid block counts/],
    [[1n, 0n], /expected/],
    [[0n, 1n, 0n, -1n, -1n, 2345n, 512n, 1002n, 1n], /delimiter/],
    [[0n, 1n, -1n, -1n, -1n, 2345n, 512n, 1002n, 15n], /replica state/],
  ]) expect(() => decodeBlockReportRequest(request(packed(invalid)))).toThrow(message);
  expect(() => decodeBlockReportRequest(request(packed([0n, 0n]).writeUInt64(3, 1n)))).toThrow(/inconsistent buffer/);
  expect(() => decodeBlockReportRequest(request(new ProtobufWriter().writeMessage(1, storage)
    .writeUInt64(3, 1n).writeBytes(4, Buffer.alloc(0))))).toThrow(/invalid block count/);
  expect(() => decodeBlockReportRequest(request(new ProtobufWriter().writeMessage(1, storage)
    .writeBytes(4, Buffer.alloc(0))))).toThrow(/missing numberOfBlocks/);
});

it('reads version responses with future fields and encodes bad block reports', () => {
  const future = new ProtobufWriter().writeString(99, 'future').toBuffer();
  const version = encodeVersionResponse({ ...namespace, state: 1 });
  expect(decodeVersionResponse(Buffer.concat([version, future]))).toEqual({ ...namespace, state: 1 });
  expect(() => decodeVersionResponse(future)).toThrow(/missing namespace info/);
  const root = new ProtobufReader(version);
  const extended = Buffer.concat([root.readBytes(root.nextField()), future]);
  expect(decodeVersionResponse(new ProtobufWriter().writeBytes(1, extended).toBuffer())).toEqual({ ...namespace, state: 1 });
  const located = { ...block, blockPoolId: namespace.blockPoolId, fileOffset: 0n, corrupt: false,
    blockToken: { identifier: Buffer.from('id'), password: Buffer.from('p'), kind: 'kind', service: 'pool' },
    locations: [], storageTypes: [], storageIds: [] };
  const reports = new ProtobufReader(encodeDataNodeReportBadBlocksRequest([located, located]));
  let count = 0;
  for (let field = reports.nextField(); field !== null; field = reports.nextField()) {
    expect(field.fieldNumber).toBe(1);
    expect(reports.readBytes(field).length).toBeGreaterThan(0);
    count++;
  }
  expect(count).toBe(2);
});

it('round trips NameNode commands for transfers, recovery, caching and reconstruction', () => {
  const pool = namespace.blockPoolId;
  const invalidations = [{ blockPoolId: pool, blocks: [block] }];
  const transfers = [{ blockPoolId: pool, blocks: [{ block, targets: [
    { info: other, storageUuid: 'storage-two', storageType: HdfsStorageType.SSD },
  ] }] }];
  const recoveries = [{ ...block, blockPoolId: pool, newGenerationStamp: 1003n, locations: [info, other],
    truncateBlock: { blockId: 1235n, generationStamp: 1003n, numBytes: 512n } }];
  const policy = HDFS_SYSTEM_ERASURE_CODING_POLICIES.find(p => p.name === 'RS-3-2-1024k');
  const reconstructions = [{ ...block, blockPoolId: pool, numBytes: 8388608n, policy,
    sources: [{ index: 0, info }, { index: 1, info: other }, { index: 3, info }],
    targets: [{ index: 2, info: other, storageUuid: 'storage-two', storageType: HdfsStorageType.SSD },
      { index: 4, info, storageUuid: 'storage-one', storageType: HdfsStorageType.DISK }] }];
  const cacheCommands = [{ action: 'CACHE', blockPoolId: pool, blockIds: [1n, 200n] },
    { action: 'UNCACHE', blockPoolId: pool, blockIds: [300n] }];
  const decoded = decodeSendHeartbeatResponse(addProtobufForwardFields(encodeSendHeartbeatResponse(invalidations, transfers, recoveries,
    false, reconstructions, undefined, cacheCommands)));
  expect(decoded).toMatchObject({ register: false, invalidations, transfers, recoveries, reconstructions, cacheCommands });
  expect(decodeSendHeartbeatResponse(addProtobufForwardFields(encodeSendHeartbeatResponse([], [], [], true))).register).toBe(true);
});

it.each([false, true])('round trips block tokens using protobuf=%s', protobuf => {
  const config = new HdfsConfiguration();
  config.set('dfs.block.access.token.enable', 'true');
  config.set('dfs.block.access.token.protobuf.enable', String(protobuf));
  config.set('dfs.block.access.key.update.interval', '1');
  config.set('dfs.block.access.token.lifetime', '2');
  const now = Date.now();
  const clock = vi.spyOn(Date, 'now').mockReturnValue(now);
  try {
    const master = new HdfsBlockTokenManager(config, namespace.blockPoolId, true);
    const worker = new HdfsBlockTokenManager(config, namespace.blockPoolId, false);
    const keys = master.exportKeys();
    expect(decodeHdfsExportedBlockKeys(encodeHdfsExportedBlockKeys(keys))).toEqual(keys);
    worker.importKeys(keys);
    const token = master.issueToken(block.blockId, [HdfsBlockAccessMode.READ, HdfsBlockAccessMode.COPY],
      'reader', [HdfsStorageType.SSD], ['storage-two']);
    expect(worker.verifyToken(token, HdfsBlockAccessMode.READ, { blockPoolId: namespace.blockPoolId, ...block },
      [HdfsStorageType.SSD], ['storage-two'])).toBe(true);
    expect(worker.resolvePassword(token.identifier)?.effectiveUser).toBe('reader');
    const encryptionKey = worker.generateDataEncryptionKey();
    expect(decodeHdfsDataTransferEncryptionKey(encodeHdfsDataTransferEncryptionKey(encryptionKey))).toEqual(encryptionKey);
    expect(master.retrieveDataEncryptionKey(encryptionKey.keyId, encryptionKey.nonce, encryptionKey.blockPoolId))
      .toEqual(encryptionKey.encryptionKey);
    clock.mockReturnValue(now + 60_001);
    expect(master.rotateIfDue()).toBe(true);
    worker.importKeys(master.exportKeys());
    expect(worker.verifyToken(token, HdfsBlockAccessMode.READ, { blockPoolId: namespace.blockPoolId, ...block },
      [HdfsStorageType.SSD], ['storage-two'])).toBe(true);
    clock.mockReturnValue(now + 120_001);
    expect(worker.resolvePassword(token.identifier)).toBeUndefined();
  } finally { clock.mockRestore(); }
});
