import { expect, it } from 'vitest';
import { ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { checkHdfsBlockMoveResponse } from '../src/hdfs/protocol/block-move.js';
import {
  decodeGetBlockLocationsResponse, decodeLocatedBlock, encodeBlockToken, encodeDatanodeId,
  encodeExtendedBlock, encodeLocatedBlockProto, expandHdfsStripedBlockGroup,
} from '../src/hdfs/protocol/block-locations.js';
import {
  HDFS_SYSTEM_ERASURE_CODING_POLICIES, createHdfsErasureCodingPolicyDefinition,
  decodeHdfsErasureCodingPolicyProto, decodeHdfsErasureCodingPolicyXAttrValue,
  encodeHdfsErasureCodingPolicyProto, encodeHdfsErasureCodingPolicyXAttrValue, validateHdfsErasureCodingPolicy,
} from '../src/hdfs/protocol/erasure-coding-policy.js';
import {
  decodeInitReplicaRecoveryRequest, decodeInitReplicaRecoveryResponse, decodeUpdateReplicaUnderRecoveryRequest,
  decodeUpdateReplicaUnderRecoveryResponse, encodeInitReplicaRecoveryRequest, encodeInitReplicaRecoveryResponse,
  encodeUpdateReplicaUnderRecoveryRequest, encodeUpdateReplicaUnderRecoveryResponse,
} from '../src/hdfs/protocol/inter-datanode-protocol.js';

const futureField = new ProtobufWriter().writeUInt32(99, 42).toBuffer();
const withFutureField = bytes => Buffer.concat([bytes, futureField]);
const node = { ipAddress: '127.0.0.1', hostName: 'localhost', datanodeUuid: 'one',
  xferPort: 1001, infoPort: 1002, ipcPort: 1003, networkLocation: '/rack', upgradeDomain: 'ud1' };
const token = { identifier: Buffer.from('id'), password: Buffer.from('value'), kind: 'block', service: 'pool' };
const block = { blockPoolId: 'BP-wire', blockId: 0x8000000000000010n, generationStamp: 7n,
  numBytes: 2048n, fileOffset: 0n, corrupt: false, blockToken: token, locations: [node],
  cachedLocations: [true], storageTypes: [1], storageIds: ['storage-one'] };

it('reads block movement responses and preserves failure diagnostics', () => {
  const response = (status, message) => withFutureField(new ProtobufWriter().writeEnum(1, status)
    .writeString(5, message).toBuffer());
  expect(checkHdfsBlockMoveResponse(response(0, ''))).toBe('complete');
  expect(checkHdfsBlockMoveResponse(response(12, ''))).toBe('inProgress');
  expect(() => checkHdfsBlockMoveResponse(response(1, 'Storage unavailable'))).toThrow(/Storage unavailable/);
  expect(() => checkHdfsBlockMoveResponse(futureField)).toThrow(/missing status/);
});

it('reads newer block-location messages and both cached-location encodings', () => {
  expect(decodeLocatedBlock(withFutureField(encodeLocatedBlockProto(block)))).toEqual(block);
  const id = withFutureField(encodeDatanodeId(node));
  const location = withFutureField(new ProtobufWriter().writeMessage(1, id)
    .writeString(8, node.networkLocation).writeString(14, node.upgradeDomain).toBuffer());
  const message = new ProtobufWriter().writeMessage(1, withFutureField(encodeExtendedBlock(block)))
    .writeUInt64(2, block.fileOffset).writeMessage(3, location).writeBool(4, false)
    .writeMessage(5, withFutureField(encodeBlockToken(token))).writeBool(6, true)
    .writeEnum(7, 1).writeString(8, 'storage-one').toBuffer();
  expect(decodeLocatedBlock(message)).toEqual(block);
  const locations = withFutureField(new ProtobufWriter().writeUInt64(1, 2048n)
    .writeMessage(2, message).writeBool(3, false).writeBool(5, true).toBuffer());
  const response = withFutureField(new ProtobufWriter().writeMessage(1, locations).toBuffer());
  expect(decodeGetBlockLocationsResponse(response)).toEqual({ fileLength: 2048n, blocks: [block],
    underConstruction: false, isLastBlockComplete: true });
  expect(decodeGetBlockLocationsResponse(futureField)).toBeUndefined();
});

it('expands striped locations with duplicate replicas and validates their metadata', () => {
  const policy = HDFS_SYSTEM_ERASURE_CODING_POLICIES[1];
  const second = { ...node, datanodeUuid: 'two' };
  const secondToken = { ...token, identifier: Buffer.from('two') };
  const group = { ...block, blockIndices: Buffer.from([0, 0, 3]),
    blockTokens: [token, secondToken, token], locations: [node, second, node],
    cachedLocations: [true, false, true], storageTypes: [1, 2, 1], storageIds: ['a', 'b', 'c'] };
  const expanded = expandHdfsStripedBlockGroup(decodeLocatedBlock(encodeLocatedBlockProto(group)), policy);
  expect(expanded).toHaveLength(5);
  expect(expanded[0]).toMatchObject({ blockId: block.blockId, locations: [node, second],
    blockTokens: [token, secondToken], cachedLocations: [true, false], storageIds: ['a', 'b'], numBytes: 2048n });
  expect(expanded[1]).toBeUndefined();
  expect(expanded[3]).toMatchObject({ blockId: block.blockId + 3n, locations: [node], numBytes: 2048n });
  expect(() => expandHdfsStripedBlockGroup(block, policy)).toThrow(/striped block indexes/);
  expect(() => expandHdfsStripedBlockGroup({ ...group, storageIds: ['a'] }, policy)).toThrow(/inconsistent/);
  expect(() => expandHdfsStripedBlockGroup({ ...block, blockIndices: Buffer.from([5]) }, policy)).toThrow(/invalid internal/);
  expect(() => decodeLocatedBlock(encodeLocatedBlockProto({ ...block, blockIndices: Buffer.from([0, 1]) })))
    .toThrow(/inconsistent/);
  expect(() => decodeLocatedBlock(new ProtobufWriter().writeMessage(1, new ProtobufWriter()).toBuffer()))
    .toThrow(/missing required/);
});

it('round trips replica recovery requests and responses with optional fields', () => {
  const recovery = { blockPoolId: block.blockPoolId, blockId: block.blockId, generationStamp: 7n,
    numBytes: 2048n, newGenerationStamp: 8n, locations: [node],
    truncateBlock: { blockId: block.blockId + 1n, generationStamp: 8n, numBytes: 1024n } };
  const decoded = decodeInitReplicaRecoveryRequest(withFutureField(encodeInitReplicaRecoveryRequest(recovery)));
  expect(decoded).toMatchObject({ newGenerationStamp: 8n, truncateBlock: recovery.truncateBlock,
    block: { blockPoolId: block.blockPoolId, blockId: block.blockId, locations: [node] } });
  const result = { replicaFound: true, state: 1, block: recovery.truncateBlock };
  expect(decodeInitReplicaRecoveryResponse(withFutureField(encodeInitReplicaRecoveryResponse(result)))).toEqual(result);
  expect(decodeInitReplicaRecoveryResponse(encodeInitReplicaRecoveryResponse({ replicaFound: false })))
    .toEqual({ replicaFound: false });
  expect(() => encodeInitReplicaRecoveryResponse({ replicaFound: true })).toThrow(/requires state/);
  expect(() => decodeInitReplicaRecoveryResponse(new ProtobufWriter().writeBool(1, true).toBuffer()))
    .toThrow(/missing replica state or block/);
  const update = { blockPoolId: block.blockPoolId, blockId: block.blockId, generationStamp: 7n,
    numBytes: 2048n, recoveryId: 8n, newLength: 1024n, newBlockId: block.blockId + 1n };
  expect(decodeUpdateReplicaUnderRecoveryRequest(withFutureField(encodeUpdateReplicaUnderRecoveryRequest(update))))
    .toEqual(update);
  expect(decodeUpdateReplicaUnderRecoveryResponse(withFutureField(encodeUpdateReplicaUnderRecoveryResponse('storage-one'))))
    .toBe('storage-one');
  expect(() => decodeUpdateReplicaUnderRecoveryRequest(new ProtobufWriter().writeUInt64(2, 8n).toBuffer()))
    .toThrow(/missing a required field/);
});

it('validates custom erasure coding policy definitions and their stored names', () => {
  const policy = createHdfsErasureCodingPolicyDefinition({ schema: {
    codecName: 'rs', dataUnits: 4, parityUnits: 2, options: { level: 'fast' },
  }, cellSize: 4096 });
  expect(decodeHdfsErasureCodingPolicyProto(withFutureField(encodeHdfsErasureCodingPolicyProto(policy)))).toEqual(policy);
  expect(() => validateHdfsErasureCodingPolicy({ ...policy, schema: { ...policy.schema, options: { '': 'fast' } } }))
    .toThrow(/schema option/);
  const schema = new ProtobufWriter().writeString(1, 'rs').writeUInt32(2, 4).writeUInt32(3, 2);
  const definition = new ProtobufWriter().writeString(1, 'custom').writeMessage(2, schema)
    .writeUInt32(3, 5).writeUInt32(4, 64).writeEnum(5, 2).toBuffer();
  expect(() => decodeHdfsErasureCodingPolicyProto(definition)).toThrow(/proto is invalid/);
  expect(() => decodeHdfsErasureCodingPolicyProto(definition, { unassignedId: true })).toThrow(/definition is invalid/);
  expect(() => decodeHdfsErasureCodingPolicyProto(new ProtobufWriter().writeUInt32(4, 1).writeEnum(5, 99).toBuffer()))
    .toThrow(/proto is invalid/);
  expect(() => decodeHdfsErasureCodingPolicyProto(new ProtobufWriter().writeString(1, 'custom').toBuffer()))
    .toThrow(/missing required/);
  const name = encodeHdfsErasureCodingPolicyXAttrValue(policy.name);
  expect(decodeHdfsErasureCodingPolicyXAttrValue(name)).toBe(policy.name);
  expect(() => decodeHdfsErasureCodingPolicyXAttrValue(Buffer.concat([name, Buffer.from([1])]))).toThrow(/invalid policy name/);
  expect(() => decodeHdfsErasureCodingPolicyXAttrValue(Buffer.alloc(0))).toThrow();
});
