import { expect, it } from 'vitest';
import { planHdfsStoragePolicyPlacement } from '../src/hdfs/client/storage-policy-placement.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import { HdfsDataNodeAdminState } from '../src/hdfs/protocol/data-node-report.js';
import { HdfsDataNodeStorageState } from '../src/hdfs/protocol/data-node-protocol.js';
import { HDFS_SYSTEM_ERASURE_CODING_POLICIES } from '../src/hdfs/protocol/erasure-coding-policy.js';
import { getHdfsBlockStoragePolicyByName } from '../src/hdfs/protocol/storage-policy.js';

const { DISK, SSD, ARCHIVE } = HdfsStorageType;
const node = (id, rack = '/rack-a', adminState = HdfsDataNodeAdminState.NORMAL) => ({
  datanodeUuid: id, networkLocation: rack, adminState,
});
const volume = (id, storageType, remaining = 1000n, extra = {}) => ({
  storageUuid: id, storageType, remaining, ...extra,
});
const report = (dataNode, ...storageReports) => ({ dataNode, storageReports });
const a = node('a'), b = node('b'), c = node('c', '/rack-b');
const block = { blockPoolId: 'BP-test', blockId: 16n, generationStamp: 1n, numBytes: 100n,
  fileOffset: 0n, corrupt: false, blockToken: { identifier: Buffer.alloc(0), password: Buffer.alloc(0) },
  locations: [a, b], storageTypes: [DISK, DISK], storageIds: ['a-disk', 'b-disk'] };
const policy = name => getHdfsBlockStoragePolicyByName(name);

it('prefers local volumes and reserves space across block moves', () => {
  const reserved = new Map();
  const reports = [
    report(a, volume('a-disk', DISK), volume('a-ssd', SSD)),
    report(b, volume('b-disk', DISK), volume('b-ssd', SSD)),
    report(c, volume('c-ssd', SSD)),
  ];
  const first = planHdfsStoragePolicyPlacement(block, policy('ONE_SSD'), 2, reports, reserved);
  expect(first.satisfied).toBe(false);
  expect(first.moves).toEqual([{ block, source: b, target: b, storageType: SSD, storageId: 'b-ssd' }]);
  expect(reserved.get('b\0b-ssd')).toBe(100n);
  const second = planHdfsStoragePolicyPlacement(block, policy('ONE_SSD'), 2, reports, reserved);
  expect(second.moves[0].storageId).toBe('b-ssd');
  expect(reserved.get('b\0b-ssd')).toBe(200n);

  const moved = { ...block, storageTypes: [DISK, SSD], storageIds: ['a-disk', 'b-ssd'] };
  expect(planHdfsStoragePolicyPlacement(moved, policy('ONE_SSD'), 2, reports, new Map()))
    .toEqual({ satisfied: true, moves: [] });
  expect(planHdfsStoragePolicyPlacement(moved, policy('ONE_SSD'), 3, reports, new Map()))
    .toEqual({ satisfied: false, moves: [] });
});

it('uses a different rack when local volumes cannot accept a replica', () => {
  const reports = [
    report(a, volume('a-disk', DISK), volume('a-ssd', SSD, 50n)),
    report(b, volume('b-disk', DISK), volume('b-ssd', SSD, 1000n, { failed: true })),
    report(node('retired', '/rack-a', HdfsDataNodeAdminState.DECOMMISSIONED), volume('retired-ssd', SSD)),
    report(c, volume('c-readonly', SSD, 1000n, { storageState: HdfsDataNodeStorageState.READ_ONLY_SHARED }),
      volume('c-ssd', SSD)),
  ];
  const reserved = new Map();
  const result = planHdfsStoragePolicyPlacement(block, policy('ONE_SSD'), 2, reports, reserved);
  expect(result.moves).toEqual([{ block, source: b, target: c, storageType: SSD, storageId: 'c-ssd' }]);
  expect(reserved.get('c\0c-ssd')).toBe(100n);
  expect(planHdfsStoragePolicyPlacement(block, policy('ONE_SSD'), 2, reports.slice(0, 2), new Map()))
    .toEqual({ satisfied: false, moves: [] });
  expect(planHdfsStoragePolicyPlacement({ ...block, corrupt: true }, policy('HOT'), 2, reports, new Map()))
    .toEqual({ satisfied: false, moves: [] });
  expect(planHdfsStoragePolicyPlacement({ ...block, storageTypes: [] }, policy('HOT'), 2, reports, new Map()))
    .toEqual({ satisfied: false, moves: [] });
});

it('plans striped internal blocks and handles incomplete groups', () => {
  const ec = HDFS_SYSTEM_ERASURE_CODING_POLICIES[1];
  const striped = { ...block, blockId: 0x8000000000000010n, numBytes: BigInt(ec.cellSize) + 100n,
    blockIndices: Buffer.from([0, 3]), blockTokens: [{ kind: 'first' }, { kind: 'parity' }] };
  const reports = [report(a, volume('a-ssd', SSD, 10_000_000n)), report(b, volume('b-ssd', SSD, 10_000_000n))];
  const result = planHdfsStoragePolicyPlacement(striped, policy('ALL_SSD'), 4, reports, new Map(), ec);
  expect(result.satisfied).toBe(false);
  expect(result.moves.map(move => [move.block.blockId, move.block.numBytes, move.block.blockToken])).toEqual([
    [striped.blockId, BigInt(ec.cellSize), striped.blockTokens[0]],
    [striped.blockId + 3n, BigInt(ec.cellSize), striped.blockTokens[1]],
  ]);
  expect(planHdfsStoragePolicyPlacement(striped, policy('ONE_SSD'), 4, reports, new Map(), ec))
    .toEqual({ satisfied: true, moves: [] });
  expect(planHdfsStoragePolicyPlacement(striped, policy('ALL_SSD'), 4, reports, new Map()))
    .toEqual({ satisfied: false, moves: [] });
  expect(planHdfsStoragePolicyPlacement({ ...striped, blockIndices: Buffer.from([0, 99]) },
    policy('ALL_SSD'), 4, reports, new Map(), ec)).toEqual({ satisfied: false, moves: [] });
  expect(policy('COLD').storageTypes).toEqual([ARCHIVE]);
});
