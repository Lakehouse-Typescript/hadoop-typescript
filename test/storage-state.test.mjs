import { chmod, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';
import { HdfsDataNodeCache } from '../src/hdfs/server/data-node-cache.js';
import { HdfsPersistentCacheStore } from '../src/hdfs/server/persistent-cache-store.js';
import { YarnFileSystemNodeManagerStateStore } from '../src/yarn/server/node-manager-state-store.js';
import { YarnContainerState } from '../src/yarn/protocol/scheduling-protocol.js';

async function waitFor(check) {
  for (let n = 0; n < 500; n++) {
    if (check()) return;
    await sleep(10);
  }
  throw new Error('Cache operation did not finish');
}

it('persists and validates NodeManager recovery records', async () => {
  const root = await mkdtemp(join(tmpdir(), 'nm-state-'));
  const directory = join(root, 'state');
  const first = new YarnFileSystemNodeManagerStateStore({ directory });
  const record = { key: 'container-1', containerId: 'container-1', user: 'user03', resource: 'resource',
    launchContext: 'context', state: YarnContainerState.RUNNING, diagnostics: '', exitStatus: 0,
    workingDirectory: join(root, 'work'), cleanupPath: join(root, 'cleanup'),
    localizedResources: [['input', join(root, 'resource')]], executorRecoveryState: 'state' };
  let restored;
  try {
    expect(await first.loadContainers()).toEqual([]);
    await Promise.all([first.saveContainer(record), first.saveContainer({ ...record, key: 'container-2', containerId: 'container-2' })]);
    const records = await first.loadContainers();
    records[0].localizedResources[0][1] = '/changed';
    expect((await first.loadContainers())[0].localizedResources[0][1]).toBe(join(root, 'resource'));
    await first.removeContainer('missing');
    await first.close();
    restored = new YarnFileSystemNodeManagerStateStore({ directory });
    expect(await restored.loadContainers()).toHaveLength(2);
    await restored.saveContainer({ ...record, state: YarnContainerState.COMPLETE, diagnostics: 'finished', exitStatus: 1 });
    await restored.removeContainers(['container-1', 'container-2', 'missing']);
    expect(JSON.parse(await readFile(join(directory, 'containers.json'), 'utf8')).containers).toEqual([]);
    await expect(restored.saveContainer({ ...record, workingDirectory: 'relative' })).rejects.toThrow(/relative/);
    await expect(restored.saveContainer({ ...record, cleanupPath: undefined })).rejects.toThrow(/incomplete/);
    await restored.close();
    await expect(restored.loadContainers()).rejects.toThrow(/closed/);
    const corrupt = new YarnFileSystemNodeManagerStateStore({ directory });
    await writeFile(join(directory, 'containers.json'), '{');
    await expect(corrupt.loadContainers()).rejects.toThrow(/Unable to read/);
    await corrupt.close();
    const duplicate = new YarnFileSystemNodeManagerStateStore({ directory });
    await writeFile(join(directory, 'containers.json'), JSON.stringify({ version: 1, containers: [record, record] }));
    await expect(duplicate.loadContainers()).rejects.toThrow(/duplicate/);
    await duplicate.close();
    await chmod(directory, 0o755);
    const publicDirectory = new YarnFileSystemNodeManagerStateStore({ directory });
    await expect(publicDirectory.loadContainers()).rejects.toThrow(/private/);
    await publicDirectory.close();
    await chmod(directory, 0o700);
    await symlink(directory, join(root, 'link'));
    const linked = new YarnFileSystemNodeManagerStateStore({ directory: join(root, 'link') });
    await expect(linked.loadContainers()).rejects.toThrow(/real directory/);
    await linked.close();
  } finally {
    await first.close(); await restored?.close();
    await rm(root, { recursive: true, force: true });
  }
});

it('caches verified blocks in memory and restores persistent cache files', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dn-cache-'));
  const store = new HdfsDataNodeBlockStore(join(root, 'blocks'), 1_000_000n);
  const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
  const id = 0x8000000000000010n, generation = 7n;
  const contents = Buffer.from(Array.from({ length: 70_123 }, (_, i) => i * 17 & 255));
  const writer = await store.beginWrite({ blockPoolId: 'BP-cache', blockId: id, generationStamp: generation }, checksum);
  await writer.write(contents, 0n, true);
  await writer.finish();
  const open = async blockId => blockId === id ? store.openBlock('BP-cache', id, generation) : undefined;
  const changed = vi.fn(), released = vi.fn();
  const provider = { pageSize: 4096, lockedMemoryLimit: 1_000_000n,
    allocate: size => ({ buffer: Buffer.alloc(size) }), release: released };
  const memory = new HdfsDataNodeCache(100_000n, 2, provider, open, async () => true, changed);
  const options = { directories: [root], blockPoolId: 'BP-cache', recovery: true };
  const disk = new HdfsDataNodeCache(0n, 1, undefined, open, async () => true, changed, options);
  let recovered;
  try {
    memory.cache(id);
    await waitFor(() => memory.get(id, generation, BigInt(contents.length)) !== undefined);
    expect(memory.get(id, generation, BigInt(contents.length))).toEqual(contents);
    expect(memory.used).toBe(73_728n);
    memory.uncache(id);
    expect(released).toHaveBeenCalledOnce();
    expect(memory.used).toBe(0n);
    await disk.initialize();
    disk.cache(id);
    await waitFor(() => disk.get(id, generation, BigInt(contents.length)) !== undefined);
    const cachePath = disk.get(id, generation, BigInt(contents.length));
    expect(await readFile(cachePath)).toEqual(contents);
    await disk.close();
    recovered = new HdfsDataNodeCache(0n, 1, undefined, open, async () => true, changed, options);
    await recovered.initialize();
    expect(recovered.get(id, generation, BigInt(contents.length))).toBe(cachePath);
    expect(recovered.get(id, generation + 1n, BigInt(contents.length))).toBeUndefined();
    recovered.uncache(id);
    await recovered.close();
    await expect(readFile(cachePath)).rejects.toThrow();
    expect(changed).toHaveBeenCalled();
    expect(() => new HdfsPersistentCacheStore([root], '../bad')).toThrow();
    expect(() => new HdfsDataNodeCache(2_000_000n, 1, provider, open, async () => true, changed)).toThrow();
  } finally {
    await memory.close(); await disk.close(); await recovered?.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);

it('removes stale and incomplete persistent cache files during recovery', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dn-cache-recovery-'));
  const blocks = new HdfsDataNodeBlockStore(join(root, 'blocks'), 1_000_000n);
  const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
  const ids = [10n, 11n, 12n, 13n, 14n], data = Buffer.from('verified block contents');
  const options = { directories: [root], blockPoolId: 'BP-recovery', recovery: true };
  const open = id => blocks.openBlock(options.blockPoolId, id, 7n);
  const initial = new HdfsDataNodeCache(0n, 1, undefined, open, async () => true, () => {}, options);
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
  let recovered, remove;
  try {
    for (const blockId of ids) {
      const writer = await blocks.beginWrite({ blockPoolId: options.blockPoolId, blockId, generationStamp: 7n }, checksum);
      await writer.write(data, 0n, true); await writer.finish();
    }
    await initial.initialize();
    for (const id of ids) initial.cache(id);
    await waitFor(() => initial.blockIds().length === ids.length);
    const paths = ids.map(id => initial.get(id, 7n, BigInt(data.length)));
    await initial.close();
    await writeFile(paths[2], Buffer.alloc(data.length, 1));

    const store = new HdfsPersistentCacheStore([join(root, 'missing'), root, root], options.blockPoolId);
    await store.initialize(true); await store.finishRecovery();
    expect(store.capacity).toBeGreaterThan(0n);
    expect(store.reserve(99n, store.capacity + 1n)).toBeUndefined();
    const empty = store.reserve(50n, 1n), staged = await store.stage(empty);
    await writeFile(staged, ''); await store.publish(staged, empty); store.release(empty);
    const incomplete = store.reserve(51n, 1n), temporary = await store.stage(incomplete);
    await writeFile(temporary, 'x'); store.release(incomplete);

    recovered = new HdfsDataNodeCache(0n, 1, undefined, async id => {
      if (id === 10n) return undefined;
      const block = await open(id);
      return id === 11n ? { ...block, numBytes: block.numBytes + 1n } : block;
    }, async block => block.blockId !== 13n, () => {}, options);
    await recovered.initialize();
    expect(recovered.blockIds()).toEqual([14n]);
    expect(recovered.get(14n, 7n, BigInt(data.length))).toBe(paths[4]);
    for (const path of [...paths.slice(0, 4), empty.path, temporary]) {
      await expect(readFile(path)).rejects.toMatchObject({ code: 'ENOENT' });
    }
    remove = vi.spyOn(HdfsPersistentCacheStore.prototype, 'remove').mockRejectedValueOnce(new Error('disk unavailable'));
    recovered.uncache(14n);
    await recovered.close();
    expect(recovered.used).toBe(0n);
    expect(warn).toHaveBeenCalled();
  } finally {
    await initial.close(); await recovered?.close(); remove?.mockRestore(); warn.mockRestore();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
