import { expect, it } from 'vitest';
import { ProtobufWriter } from '../src/common/io/index.js';
import {
  decodeHdfsCacheDirectiveInfo, decodeHdfsCacheDirectiveListRequest, decodeHdfsCacheDirectivePage,
  decodeHdfsCacheDirectiveRequest, decodeHdfsCachePoolInfo, decodeHdfsCachePoolPage, decodeHdfsCachePoolRequest,
  encodeHdfsCacheDirectiveInfo, encodeHdfsCacheDirectiveListRequest, encodeHdfsCacheDirectivePage,
  encodeHdfsCacheDirectiveRequest, encodeHdfsCachePoolInfo, encodeHdfsCachePoolPage, encodeHdfsCachePoolRequest,
} from '../src/hdfs/protocol/cache-directives.js';

const future = new ProtobufWriter().writeUInt32(99, 42).toBuffer();
const extended = bytes => Buffer.concat([bytes, future]);
const directive = { id: 5n, path: '/data', pool: 'fast', replication: 2,
  expiration: { millis: 60000n, relative: true } };
const pool = { poolName: 'fast', ownerName: 'user03', groupName: 'staff', mode: 0o750,
  limit: 1000n, maxRelativeExpiryMs: 60000n, defaultReplication: 2 };
const directiveStats = { bytesNeeded: 20n, bytesCached: 10n, filesNeeded: 2n, filesCached: 1n, hasExpired: false };
const poolStats = { bytesNeeded: 20n, bytesCached: 10n, bytesOverlimit: 0n, filesNeeded: 2n, filesCached: 1n };

it('preserves cache requests and filters across message versions', () => {
  expect(decodeHdfsCacheDirectiveInfo(extended(encodeHdfsCacheDirectiveInfo(directive)))).toEqual(directive);
  expect(decodeHdfsCachePoolInfo(extended(encodeHdfsCachePoolInfo(pool)))).toEqual(pool);
  expect(decodeHdfsCacheDirectiveRequest(extended(encodeHdfsCacheDirectiveRequest(directive, true))))
    .toEqual({ info: directive, force: true });
  expect(decodeHdfsCacheDirectiveRequest(encodeHdfsCacheDirectiveRequest({ path: '/data' })))
    .toEqual({ info: { path: '/data' }, force: false });
  expect(decodeHdfsCacheDirectiveListRequest(extended(encodeHdfsCacheDirectiveListRequest(5n, { pool: 'fast' }))))
    .toEqual({ previous: 5n, filter: { pool: 'fast' } });
  expect(decodeHdfsCachePoolRequest(extended(encodeHdfsCachePoolRequest(pool)))).toEqual(pool);
  expect(() => decodeHdfsCacheDirectiveRequest(new ProtobufWriter()
    .writeMessage(1, encodeHdfsCacheDirectiveInfo(directive)).writeUInt32(2, 2).toBuffer())).toThrow(/Invalid cache directive/);
  expect(() => decodeHdfsCacheDirectiveListRequest(Buffer.alloc(0))).toThrow(/incomplete/);
  expect(() => decodeHdfsCachePoolRequest(Buffer.alloc(0))).toThrow(/missing/);
});

it('reads paginated cache statistics with additional fields at every level', () => {
  const directivePage = { entries: [{ info: directive, stats: directiveStats }], hasMore: true };
  const poolPage = { entries: [{ info: pool, stats: poolStats }], hasMore: false };
  expect(decodeHdfsCacheDirectivePage(extended(encodeHdfsCacheDirectivePage(directivePage)))).toEqual(directivePage);
  expect(decodeHdfsCachePoolPage(extended(encodeHdfsCachePoolPage(poolPage)))).toEqual(poolPage);
  const directiveStatsWire = extended(new ProtobufWriter().writeInt64(1, 20n).writeInt64(2, 10n)
    .writeInt64(3, 2n).writeInt64(4, 1n).writeBool(5, false).toBuffer());
  const poolStatsWire = extended(new ProtobufWriter().writeInt64(1, 20n).writeInt64(2, 10n)
    .writeInt64(3, 0n).writeInt64(4, 2n).writeInt64(5, 1n).toBuffer());
  const entry = (info, stats) => extended(new ProtobufWriter().writeMessage(1, extended(info))
    .writeMessage(2, stats).toBuffer());
  const page = value => extended(new ProtobufWriter().writeMessage(1, value).writeBool(2, true).toBuffer());
  expect(decodeHdfsCacheDirectivePage(page(entry(encodeHdfsCacheDirectiveInfo(directive), directiveStatsWire))))
    .toEqual(directivePage);
  expect(decodeHdfsCachePoolPage(page(entry(encodeHdfsCachePoolInfo(pool), poolStatsWire))))
    .toEqual({ ...poolPage, hasMore: true });
  expect(() => decodeHdfsCacheDirectivePage(new ProtobufWriter().writeMessage(1, Buffer.alloc(0)).toBuffer()))
    .toThrow(/incomplete/);
  expect(() => decodeHdfsCachePoolPage(new ProtobufWriter().writeMessage(1, Buffer.alloc(0)).toBuffer()))
    .toThrow(/incomplete/);
});
