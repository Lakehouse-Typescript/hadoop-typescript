import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';
import { HdfsDataNodeCache } from '../src/hdfs/server/data-node-cache.js';

it('retries cancelled cache jobs and releases failed allocations', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-cache-queue-'));
  const store = new HdfsDataNodeBlockStore(root, 4096n);
  const pool = 'BP-queue', generation = 7n, ids = [10n, 11n, 12n];
  const bytes = Buffer.from('cached block');
  const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
  let unblock;
  const gate = new Promise(resolve => { unblock = resolve; });
  const open = vi.fn(async id => {
    if (id === ids[0]) await gate;
    return store.openBlock(pool, id, generation);
  });
  const release = vi.fn();
  let failAllocation = false;
  const provider = { pageSize: 1, allocate: size => ({ buffer: Buffer.alloc(failAllocation ? size - 1 : size) }), release };
  const cache = new HdfsDataNodeCache(1024n, 1, provider, open, async () => true, () => {});
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
  try {
    for (const blockId of ids) {
      const writer = await store.beginWrite({ blockPoolId: pool, blockId, generationStamp: generation }, checksum);
      await writer.write(bytes, 0n, true);
      await writer.finish();
    }
    cache.cache(ids[0]);
    cache.cache(ids[1]);
    cache.uncache(ids[1]);
    cache.cache(ids[1]);
    unblock();
    await vi.waitFor(() => expect(cache.blockIds().sort()).toEqual(ids.slice(0, 2)), { timeout: 10_000 });
    expect(open.mock.calls.map(([id]) => id)).toEqual(ids.slice(0, 2));
    failAllocation = true;
    cache.cache(ids[2]);
    await vi.waitFor(() => expect(warn).toHaveBeenCalled(), { timeout: 10_000 });
    expect(release).toHaveBeenCalledOnce();
    expect(cache.used).toBe(BigInt(bytes.length * 2));
    failAllocation = false;
    cache.cache(ids[2]);
    await vi.waitFor(() => expect(cache.get(ids[2], generation, BigInt(bytes.length))).toEqual(bytes), { timeout: 10_000 });
    expect(() => new HdfsDataNodeCache(1n, 0, provider, open, async () => true, () => {})).toThrow(/capacity or thread/);
    expect(() => new HdfsDataNodeCache(1n, 1, { ...provider, pageSize: 0 }, open, async () => true, () => {}))
      .toThrow(/page size/);
  } finally {
    unblock();
    await cache.close();
    warn.mockRestore();
    await rm(root, { recursive: true, force: true });
  }
});
