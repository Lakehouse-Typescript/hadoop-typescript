import { expect, it } from 'vitest';
import { computeCrc32 } from '../src/common/io/checksum.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import { createHdfsErasureCodingPolicyDefinition } from '../src/hdfs/protocol/erasure-coding-policy.js';
import { createHdfsEditLogHeader, encodeHdfsEditLogOperation, encodeHdfsEditLogSegmentStart,
  readHdfsEditLog } from '../src/hdfs/server/editlog.js';

function roundTrip(operations) {
  const bytes = Buffer.concat([createHdfsEditLogHeader(), encodeHdfsEditLogSegmentStart(1n),
    ...operations.map((operation, index) => encodeHdfsEditLogOperation(BigInt(index + 2), operation))]);
  const result = readHdfsEditLog(bytes);
  expect(result.incompleteTail).toBe(false);
  expect(result.validLength).toBe(bytes.length);
  return result.records.slice(1).map(record => record.operation);
}

it('round trips quotas for every HDFS storage type', () => {
  const operations = [HdfsStorageType.RAM_DISK, HdfsStorageType.SSD, HdfsStorageType.DISK,
    HdfsStorageType.ARCHIVE, HdfsStorageType.PROVIDED, HdfsStorageType.NVDIMM]
    .map(storageType => ({ kind: 'setQuotaByStorageType', path: '/data', storageType, quota: 4096n }));
  expect(roundTrip(operations)).toEqual(operations);
  expect(() => encodeHdfsEditLogOperation(1n, { ...operations[0], storageType: 99 })).toThrow(RangeError);
});

it('preserves cache edits and their RPC identities across log replay', () => {
  const rpc = { clientId: Buffer.alloc(16, 7), callId: 42 };
  const operations = [
    { kind: 'addCachePool', info: { poolName: 'pool', ownerName: 'user03', groupName: 'staff', mode: 0o750,
      limit: 8192n, maxRelativeExpiryMs: 60000n, defaultReplication: 2 }, rpc },
    { kind: 'modifyCachePool', info: { poolName: 'pool', limit: 16384n } },
    { kind: 'addCacheDirective', info: { id: 1n, path: '/data', replication: 2, pool: 'pool',
      expiration: { millis: 1700000000000n, relative: false } }, rpc },
    { kind: 'modifyCacheDirective', info: { id: 1n, replication: 3 } },
    { kind: 'removeCacheDirective', id: 1n, rpc },
    { kind: 'removeCachePool', poolName: 'pool', rpc },
  ];
  expect(roundTrip(operations)).toEqual(operations);
});

it('preserves custom erasure coding options and delegation edit metadata', () => {
  const policy = createHdfsErasureCodingPolicyDefinition({ schema: {
    codecName: 'rs', dataUnits: 4, parityUnits: 2, options: { first: 'one', second: 'two' },
  }, cellSize: 1024 * 1024 });
  const identifier = { owner: 'user03', renewer: 'service', realUser: '', issueDate: 100n, maxDate: 500n,
    sequenceNumber: 1, masterKeyId: 2 };
  const operations = [
    { kind: 'addErasureCodingPolicy', policy },
    { kind: 'getDelegationToken', identifier, expiryDate: 200n },
    { kind: 'renewDelegationToken', identifier, expiryDate: 300n },
    { kind: 'cancelDelegationToken', identifier },
    { kind: 'updateDelegationKey', key: { id: 2, expiryDate: 500n, key: Buffer.from([1, 2, 3]) } },
    { kind: 'updateDelegationKey', key: { id: 3, expiryDate: 600n } },
  ];
  expect(roundTrip(operations)).toEqual(operations);
});

it('reports damaged edit records and distinguishes padding from a partial tail', () => {
  const header = createHdfsEditLogHeader();
  const encode = operation => encodeHdfsEditLogOperation(1n, operation);
  const read = record => readHdfsEditLog(Buffer.concat([header, record]));
  const rewrite = (record, change) => {
    const copy = Buffer.from(record);
    change(copy);
    copy.writeUInt32BE(computeCrc32(copy.subarray(0, -4)), copy.length - 4);
    return copy;
  };
  const rename = { kind: 'rename2', source: '/a', destination: '/b', timestamp: 1n, overwrite: true, moveToTrash: false };
  const concat = { kind: 'concat', target: '/a', sources: ['/b'], timestamp: 1n };
  const file = { kind: 'add', inodeId: 16386n, path: '/a', replication: 1, modificationTime: 1n,
    accessTime: 1n, blockSize: 1024n, blocks: [], owner: 'root', group: 'root', permission: 0o644,
    clientName: 'writer', clientMachine: 'localhost', overwrite: false };
  const cases = [
    [rename, b => b.writeInt32BE(17, 13 + 2 + 2 + 2 + 2 + 8), /RENAME option count/],
    [concat, b => b.writeInt32BE(0, 13 + 2 + 2), /CONCAT_DELETE source count/],
    [file, b => b.writeInt32BE(-1, 13 + 8 + 2 + 2 + 2 + 8 + 8 + 8), /block array length/],
    [file, b => { b[b.length - 12] = 99; }, /unknown storage policy ID/],
    [file, b => { b[b.length - 11] = 255; }, /invalid erasure coding policy ID/],
    [{ kind: 'updateBlocks', path: '/a', blocks: [] }, b => { b[17] = 255; }, /compact block array length/],
    [rename, b => b.writeBigInt64BE(-1n, 5), /negative HDFS edit log transaction ID/],
  ];
  for (const [operation, change, message] of cases) expect(() => read(rewrite(encode(operation), change))).toThrow(message);
  const record = encode(rename);
  expect(read(Buffer.concat([record, Buffer.alloc(3, 255)])).incompleteTail).toBe(false);
  expect(() => read(Buffer.concat([record, Buffer.from([255, 0])]))).toThrow(/terminator padding/);
  expect(read(record.subarray(0, -1)).incompleteTail).toBe(true);
  const trailing = Buffer.concat([record.subarray(0, -4), Buffer.from([0]), Buffer.alloc(4)]);
  const changed = rewrite(trailing, b => b.writeInt32BE(b.length - 5, 1));
  expect(() => read(changed)).toThrow(/trailing payload bytes/);
  expect(() => encode({ ...concat, sources: [] })).toThrow(/concat source count/);
  expect(() => encodeHdfsEditLogOperation(-1n, rename)).toThrow(/transaction ID/);
});
