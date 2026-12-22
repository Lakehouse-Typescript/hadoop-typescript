import { expect, it } from 'vitest';
import { decodeSendHeartbeatResponse, encodeSendHeartbeatResponse } from '../src/hdfs/protocol/data-node-protocol.js';
import { createHdfsErasureCodingPolicyDefinition, HdfsErasureCodingPolicyState } from '../src/hdfs/protocol/erasure-coding-policy.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';

const node = { ipAddress: '127.0.0.1', hostName: 'localhost', datanodeUuid: 'node-1',
  xferPort: 1001, infoPort: 1002, ipcPort: 1003, networkLocation: '/rack-a' };
const other = { ...node, datanodeUuid: 'node-2', xferPort: 2001 };
const pool = 'BP-command';
const block = { blockId: 123n, generationStamp: 1001n, numBytes: 8388608n };

it('reads nested future fields in DataNode heartbeat commands', () => {
  const policy = { ...createHdfsErasureCodingPolicyDefinition({ schema: {
    codecName: 'rs', dataUnits: 3, parityUnits: 2, options: { implementation: 'native' },
  }, cellSize: 1024 }), state: HdfsErasureCodingPolicyState.ENABLED };
  const keys = { enabled: true, updateInterval: 100n, tokenLifetime: 200n,
    currentKey: { id: 1, expiryDate: 300n, key: Buffer.from('current') },
    allKeys: [{ id: 2, expiryDate: 400n, key: Buffer.from('next') }] };
  const invalidations = [{ blockPoolId: pool, blocks: [block] }];
  const transfers = [{ blockPoolId: pool, blocks: [{ block, targets: [
    { info: other, storageUuid: 'storage-2', storageType: HdfsStorageType.SSD },
  ] }] }];
  const recoveries = [{ ...block, blockPoolId: pool, newGenerationStamp: 1002n, locations: [node, other],
    truncateBlock: { ...block, blockId: 124n } }];
  const reconstructions = [{ ...block, blockPoolId: pool, policy,
    sources: [{ index: 0, info: node }, { index: 1, info: other }, { index: 3, info: node }],
    targets: [{ index: 2, info: other, storageUuid: 'storage-2', storageType: HdfsStorageType.SSD },
      { index: 4, info: node, storageUuid: 'storage-1', storageType: HdfsStorageType.DISK }] }];
  const cache = [{ action: 'CACHE', blockPoolId: pool, blockIds: [123n, 456n] }];
  const bytes = encodeSendHeartbeatResponse(invalidations, transfers, recoveries, false, reconstructions, keys, cache);
  const nodeFields = { 1: {} };
  const fields = { 1: {
    3: { 3: {}, 4: { 1: nodeFields }, 5: {}, 6: {} },
    4: { 1: { 2: { 1: {}, 3: nodeFields, 5: {} }, 3: {} } },
    6: { 1: { 4: {}, 5: {} } }, 8: {},
    9: { 1: { 1: {}, 2: { 1: nodeFields }, 3: { 1: nodeFields }, 4: {}, 5: {}, 7: { 2: { 4: {} } } } },
  }, 2: {} };
  expect(decodeSendHeartbeatResponse(addProtobufForwardFields(bytes, fields)))
    .toEqual(decodeSendHeartbeatResponse(bytes));
});
