import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { ProtobufWriter } from '../src/common/io/index.js';
import { HdfsCacheManager } from '../src/hdfs/server/cache-manager.js';

const root = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const user03 = { name: 'user03', groups: ['staff'], isSuperuser: false, permissionsEnabled: true };
const outsider = { name: 'guest', groups: [], isSuperuser: false, permissionsEnabled: true };
const block = { blockId: 10n, generationStamp: 5n, numBytes: 60n, complete: true };
const files = new Map([
  ['/data', [{ length: 100n, blocks: [block, { ...block, blockId: 11n, numBytes: 40n, complete: false }] }]],
  ['/striped', [{ length: 20n, blocks: [{ ...block, blockId: 20n, numBytes: 20n, internalBlocks: [
    { blockId: 20n, generationStamp: 5n, numBytes: 12n, data: true },
    { blockId: 21n, generationStamp: 5n, numBytes: 8n, data: false },
  ] }] }]],
]);
function manager() {
  const config = new HdfsConfiguration();
  config.set('dfs.namenode.list.cache.directives.num.responses', '1');
  config.set('dfs.namenode.list.cache.pools.num.responses', '1');
  return new HdfsCacheManager(config, path => files.get(path) ?? []);
}

it('tracks pool permissions, limits, pagination, cached replicas and expiration', () => {
  const cache = manager();
  const pool = cache.addPool({ poolName: 'fast', ownerName: 'user03', groupName: 'staff', mode: 0o660,
    limit: 100n, maxRelativeExpiryMs: 60_000n, defaultReplication: 2 }, root);
  cache.addPool({ poolName: 'slow', ownerName: 'user03', groupName: 'staff', mode: 0o660, limit: 500n }, root);
  expect(() => cache.addPool({ poolName: 'bad', limit: -1n }, root)).toThrow(/Limit is negative/);
  expect(() => cache.addPool({ poolName: 'guest' }, outsider)).toThrow(/Superuser privilege is required/);
  expect(() => cache.addPool(pool, root)).toThrow(/already exists/);
  expect(cache.listPools('', outsider)).toEqual({ entries: [{ info: { poolName: 'fast' },
    stats: { bytesNeeded: 0n, bytesCached: 0n, bytesOverlimit: 0n, filesNeeded: 0n, filesCached: 0n } }], hasMore: true });
  expect(cache.listPools('fast', user03).entries[0].info.poolName).toBe('slow');
  expect(() => cache.addDirective({ path: '/data', pool: 'fast' }, outsider)).toThrow(/Permission denied/);
  expect(() => cache.addDirective({ path: '/data', pool: 'fast' }, user03)).toThrow(/exceed/);
  const first = cache.addDirective({ path: '/data', pool: 'fast', replication: 1,
    expiration: { millis: 30_000n, relative: true } }, user03);
  const second = cache.addDirective({ path: '/striped', pool: 'fast', replication: 2 }, user03);
  cache.processCacheReport('a', [10n, 20n]);
  cache.processCacheReport('b', [20n, 21n]);
  expect(cache.cachedNodes(20n).sort()).toEqual(['a', 'b']);
  expect(cache.listDirectives(0n, {}, user03)).toMatchObject({ hasMore: true, entries: [
    { info: { id: first.id }, stats: { bytesNeeded: 60n, bytesCached: 60n, filesCached: 1n } },
  ] });
  expect(cache.listDirectives(first.id, {}, user03)).toMatchObject({ hasMore: false, entries: [
    { info: { id: second.id }, stats: { bytesNeeded: 40n, bytesCached: 24n } },
  ] });
  expect(cache.listDirectives(0n, {}, outsider).entries).toEqual([]);
  cache.modifyPool({ poolName: 'fast', limit: 70n }, root);
  expect(cache.listPools('', user03).entries[0].stats.bytesOverlimit).toBe(30n);
  expect(cache.desiredBlocks().has(20n)).toBe(false);
  cache.modifyDirective({ id: second.id, pool: 'slow' }, user03);
  expect(cache.desiredBlocks().get(21n)).toMatchObject({ replication: 2, numBytes: 8n });
  cache.processCacheReport('a', [10n]);
  cache.forgetDataNode('b');
  expect(cache.cachedNodes(20n)).toEqual([]);
  cache.modifyDirective({ id: first.id, expiration: { millis: 1n, relative: false } }, user03);
  expect(cache.listDirectives(0n, { id: first.id }, user03).entries[0].stats)
    .toMatchObject({ hasExpired: true, bytesNeeded: 0n });
  cache.removePool('slow', root);
  expect(cache.listDirectives(0n, {}, user03).entries).toHaveLength(1);
  cache.removeDirective(first.id, user03);
  expect(cache.desiredBlocks().size).toBe(0);
});

it('restores and replays cache records while preserving the next directive ID', () => {
  const original = manager();
  const pool = original.addPool({ poolName: 'pool', limit: 500n }, root);
  const directive = original.addDirective({ path: '/data', pool: 'pool', replication: 1 }, root);
  const restored = manager();
  restored.restore(original.serialize());
  expect(restored.listDirectives(0n, {}, root).entries[0].info).toEqual(directive);
  const next = restored.addDirective({ path: '/striped', pool: 'pool', replication: 1 }, root);
  expect(next.id).toBe(directive.id + 1n);

  const replay = manager();
  replay.apply({ kind: 'addCachePool', info: pool });
  replay.apply({ kind: 'addCacheDirective', info: directive });
  replay.apply({ kind: 'modifyCacheDirective', info: { id: directive.id, path: '/striped' } });
  replay.apply({ kind: 'modifyCachePool', info: { poolName: 'pool', limit: 800n } });
  expect(replay.listDirectives(0n, {}, root).entries[0].info.path).toBe('/striped');
  expect(() => replay.apply({ kind: 'addCacheDirective', info: directive })).toThrow(/Duplicate/);
  replay.apply({ kind: 'removeCacheDirective', id: directive.id });
  replay.apply({ kind: 'removeCachePool', poolName: 'pool' });
  expect(replay.listPools('', root).entries).toEqual([]);

  const invalidHeader = new ProtobufWriter().writeUInt64(1, 0n).writeUInt32(2, 0).writeUInt32(3, 0).toDelimitedBuffer();
  expect(() => restored.restore(invalidHeader)).toThrow(/cache manager section/);
  expect(() => restored.restore(Buffer.concat([original.serialize(), Buffer.from([0])]))).toThrow(/Trailing bytes/);
  expect(restored.listDirectives(0n, {}, root).entries).toHaveLength(1);
});
