import { expect, it, vi } from 'vitest';

const bridge = vi.hoisted(() => ({
  available: true,
  limit: 4096n,
  allocate: vi.fn(size => ({ buffer: Buffer.alloc(size) })),
  release: vi.fn(),
}));

vi.mock('node:module', async importOriginal => ({
  ...await importOriginal(),
  createRequire: () => () => {
    if (!bridge.available) throw new Error('Bridge unavailable');
    return { pageSize: () => 4096, lockedMemoryLimit: () => bridge.limit, allocate: bridge.allocate, release: bridge.release };
  },
}));

import { loadHdfsLockedMemoryProvider } from '../src/hdfs/server/data-node-cache.js';

it('adapts the native cache lock bridge and reports missing installations', () => {
  const provider = loadHdfsLockedMemoryProvider();
  expect(provider).toMatchObject({ pageSize: 4096, lockedMemoryLimit: 4096n });
  const allocation = provider.allocate(16);
  expect(allocation.buffer.length).toBe(16);
  provider.release(allocation);
  expect(bridge.release).toHaveBeenCalledWith(allocation);
  bridge.limit = null;
  expect(loadHdfsLockedMemoryProvider().lockedMemoryLimit).toBeUndefined();
  bridge.available = false;
  try { expect(() => loadHdfsLockedMemoryProvider()).toThrow(/cache lock bridge/); }
  finally { bridge.available = true; bridge.limit = 4096n; }
});
