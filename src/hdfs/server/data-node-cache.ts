import { constants as bufferConstants } from 'node:buffer';
import { createRequire } from 'node:module';
import { open, type FileHandle } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { ChecksumType, IOException } from '../../common/io/index.js';
import { readBlockChecksums } from './block-metadata.js';
import type { HdfsOpenBlock } from './block-store.js';
import { HdfsPersistentCacheStore, type HdfsPersistentCacheFile } from './persistent-cache-store.js';

export interface HdfsLockedMemoryAllocation {
  readonly buffer: Buffer;
}

export interface HdfsLockedMemoryProvider {
  readonly pageSize: number;
  readonly lockedMemoryLimit?: bigint;
  allocate(length: number): HdfsLockedMemoryAllocation;
  release(allocation: HdfsLockedMemoryAllocation): void;
}

interface NativeCacheLock {
  pageSize(): number;
  lockedMemoryLimit(): bigint | null;
  allocate(length: number): HdfsLockedMemoryAllocation;
  release(allocation: HdfsLockedMemoryAllocation): void;
}

export function loadHdfsLockedMemoryProvider(): HdfsLockedMemoryProvider {
  let binding: NativeCacheLock;
  try {
    binding = createRequire(import.meta.url)(
      fileURLToPath(new URL('../../native/cache-lock.node', import.meta.url)),
    ) as NativeCacheLock;
  } catch (error) {
    throw new IOException('HDFS locked memory requires the cache lock bridge. Build it with npm run build:cache-lock or provide a memory provider', {
      cause: error,
    });
  }
  const limit = binding.lockedMemoryLimit();
  return {
    pageSize: binding.pageSize(), ...(limit === null ? {} : { lockedMemoryLimit: limit }),
    allocate: (length) => binding.allocate(length), release: (allocation) => binding.release(allocation),
  };
}

interface CacheJob {
  readonly id: bigint;
  cancelled: boolean;
  retry: boolean;
}

interface CacheEntryBase {
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
  readonly reserved: bigint;
}

type CacheEntry = CacheEntryBase & (
  | { readonly kind: 'memory'; readonly allocation: HdfsLockedMemoryAllocation }
  | { readonly kind: 'persistent'; readonly file: HdfsPersistentCacheFile }
);

export interface HdfsPersistentCacheOptions {
  readonly directories: readonly string[];
  readonly blockPoolId: string;
  readonly recovery: boolean;
}

export class HdfsDataNodeCache {
  readonly #capacity: bigint;
  readonly #provider: HdfsLockedMemoryProvider | undefined;
  readonly #persistent: HdfsPersistentCacheStore | undefined;
  readonly #persistentRecovery: boolean;
  readonly #threads: number;
  readonly #open: (id: bigint) => Promise<HdfsOpenBlock | undefined>;
  readonly #isCurrent: (block: HdfsOpenBlock) => Promise<boolean>;
  readonly #changed: () => void;
  readonly #entries = new Map<bigint, CacheEntry>();
  readonly #jobs = new Map<bigint, CacheJob>();
  readonly #queue: CacheJob[] = [];
  readonly #workers = new Set<Promise<void>>();
  readonly #removals = new Map<bigint, Promise<void>>();
  #initializing: Promise<void> | undefined;
  #used = 0n;
  #active = 0;
  #closed = false;

  constructor(
    capacity: bigint, threads: number, provider: HdfsLockedMemoryProvider | undefined,
    open: (id: bigint) => Promise<HdfsOpenBlock | undefined>,
    isCurrent: (block: HdfsOpenBlock) => Promise<boolean>, changed: () => void,
    persistent?: HdfsPersistentCacheOptions,
  ) {
    if (capacity < 0n || capacity > 0x7fff_ffff_ffff_ffffn || !Number.isSafeInteger(threads) || threads < 1) {
      throw new RangeError('Invalid HDFS DataNode cache capacity or thread count');
    }
    this.#capacity = capacity;
    this.#threads = threads;
    this.#persistent = persistent === undefined ? undefined : new HdfsPersistentCacheStore(persistent.directories, persistent.blockPoolId);
    this.#persistentRecovery = persistent?.recovery ?? false;
    this.#provider = this.#persistent !== undefined || capacity === 0n ? undefined : provider ?? loadHdfsLockedMemoryProvider();
    if (this.#provider !== undefined && (!Number.isSafeInteger(this.#provider.pageSize) || this.#provider.pageSize < 1)) {
      throw new RangeError('Invalid HDFS locked memory page size');
    }
    if (this.#provider?.lockedMemoryLimit !== undefined && capacity > this.#provider.lockedMemoryLimit) {
      throw new RangeError('HDFS cache capacity exceeds the available locked memory limit');
    }
    this.#open = open;
    this.#isCurrent = isCurrent;
    this.#changed = changed;
  }

  get capacity(): bigint { return this.#persistent?.capacity ?? this.#capacity; }
  get used(): bigint { return this.#used; }

  blockIds(): readonly bigint[] { return [...this.#entries.keys()]; }

  get(id: bigint, generationStamp: bigint, numBytes: bigint): Buffer | string | undefined {
    const entry = this.#entries.get(id);
    if (entry?.generationStamp !== generationStamp || entry.numBytes !== numBytes) return undefined;
    return entry.kind === 'memory' ? entry.allocation.buffer : entry.file.path;
  }

  async initialize(): Promise<void> {
    if (this.#persistent === undefined) return;
    this.#initializing ??= this.recoverPersistent();
    await this.#initializing;
  }

  cache(id: bigint): void {
    if (this.#closed || this.#provider === undefined && this.#persistent === undefined || this.#entries.has(id)) return;
    const existing = this.#jobs.get(id);
    if (existing !== undefined) {
      if (existing.cancelled) existing.retry = true;
      return;
    }
    const job = { id, cancelled: false, retry: false };
    this.#jobs.set(id, job);
    this.#queue.push(job);
    this.drain();
  }

  uncache(id: bigint): void {
    const job = this.#jobs.get(id);
    if (job !== undefined) { job.cancelled = true; job.retry = false; }
    const entry = this.#entries.get(id);
    if (entry === undefined) return;
    this.#entries.delete(id);
    if (entry.kind === 'memory') this.#provider!.release(entry.allocation);
    else {
      const removal = this.#persistent!.remove(entry.file).catch((error: unknown) => {
        this.#persistent!.release(entry.file);
        console.warn('HDFS DataNode could not remove persistent cache block ' + id, error);
      }).finally(() => {
        if (this.#removals.get(id) === removal) this.#removals.delete(id);
      });
      this.#removals.set(id, removal);
    }
    this.#used -= entry.reserved;
    this.#changed();
  }

  async close(): Promise<void> {
    this.#closed = true;
    for (const job of this.#jobs.values()) job.cancelled = true;
    if (this.#persistent === undefined || !this.#persistentRecovery) {
      for (const id of this.#entries.keys()) this.uncache(id);
    }
    this.#queue.length = 0;
    await Promise.allSettled([...this.#workers]);
    await Promise.allSettled([...this.#removals.values()]);
    this.#entries.clear();
    this.#used = 0n;
    this.#jobs.clear();
  }

  private async recoverPersistent(): Promise<void> {
    const store = this.#persistent!;
    const files = await store.initialize(this.#persistentRecovery);
    for (const file of files) {
      let block: HdfsOpenBlock | undefined;
      let cached: FileHandle | undefined;
      let recovered = false;
      try {
        if (this.#entries.has(file.blockId)) continue;
        block = await this.#open(file.blockId);
        if (block === undefined || block.numBytes !== file.length || block.numBytes > BigInt(Number.MAX_SAFE_INTEGER)
          || block.checksum.getChecksumType() === ChecksumType.NULL) continue;
        cached = await open(file.path, 'r');
        if (!await verifyCachedFile(cached, block, () => this.#closed) || !await this.#isCurrent(block)) continue;
        store.recover(file);
        this.#used += file.length;
        this.#entries.set(file.blockId, {
          kind: 'persistent', generationStamp: block.generationStamp, numBytes: file.length, reserved: file.length, file,
        });
        recovered = true;
      } catch (error) {
        console.warn('HDFS DataNode could not recover persistent cache block ' + file.blockId, error);
      } finally {
        await Promise.allSettled([cached?.close(), block?.file.close(), block?.metadata.close()]);
        if (!recovered) await store.removePath(file.path).catch((error: unknown) => {
          console.warn('HDFS DataNode could not remove stale persistent cache block ' + file.blockId, error);
        });
      }
    }
    await store.finishRecovery();
    if (this.#entries.size > 0) this.#changed();
  }

  private async loadPersistent(job: CacheJob): Promise<void> {
    const store = this.#persistent!;
    await this.#removals.get(job.id);
    if (job.cancelled || this.#closed) return;
    const block = await this.#open(job.id);
    if (block === undefined) return;
    let reservation: HdfsPersistentCacheFile | undefined;
    let temporary: string | undefined;
    let destination: FileHandle | undefined;
    let published = false;
    try {
      if (job.cancelled || this.#closed || block.numBytes <= 0n || block.numBytes > BigInt(Number.MAX_SAFE_INTEGER)) return;
      reservation = store.reserve(job.id, block.numBytes);
      if (reservation === undefined) return;
      this.#used += reservation.length;
      const path = await store.stage(reservation);
      destination = await open(path, 'wx+', 0o600);
      temporary = path;
      const buffer = Buffer.allocUnsafe(65_536);
      for (let offset = 0; offset < Number(block.numBytes);) {
        if (job.cancelled || this.#closed) return;
        const length = Math.min(buffer.length, Number(block.numBytes) - offset);
        await readExact(block.file, buffer, length, offset);
        let written = 0;
        while (written < length) {
          const result = await destination.write(buffer, written, length - written, offset + written);
          if (result.bytesWritten === 0) throw new IOException('Could not write persistent HDFS cache block ' + job.id);
          written += result.bytesWritten;
        }
        offset += length;
      }
      if (!await verifyCachedFile(destination, block, () => job.cancelled || this.#closed)) return;
      await destination.sync();
      await destination.close();
      destination = undefined;
      if (job.cancelled || this.#closed || !await this.#isCurrent(block)) return;
      await store.publish(temporary, reservation);
      temporary = undefined;
      published = true;
      if (job.cancelled || this.#closed || !await this.#isCurrent(block) || job.cancelled || this.#closed) return;
      this.#entries.set(job.id, {
        kind: 'persistent', generationStamp: block.generationStamp, numBytes: block.numBytes,
        reserved: reservation.length, file: reservation,
      });
      reservation = undefined;
      this.#changed();
    } finally {
      await destination?.close().catch(() => undefined);
      if (temporary !== undefined) await store.removePath(temporary).catch(() => undefined);
      if (reservation !== undefined) {
        if (published) {
          await store.remove(reservation).catch(() => store.release(reservation!));
        } else {
          store.release(reservation);
        }
        this.#used -= reservation.length;
      }
      await Promise.allSettled([block.file.close(), block.metadata.close()]);
    }
  }

  private drain(): void {
    while (!this.#closed && this.#active < this.#threads && this.#queue.length > 0) {
      const job = this.#queue.shift()!;
      if (job.cancelled) {
        this.#jobs.delete(job.id);
        if (job.retry) this.cache(job.id);
        continue;
      }
      this.#active++;
      const worker = this.load(job).catch((error: unknown) => {
        if (!job.cancelled && !this.#closed) console.warn(`HDFS DataNode could not cache block ${job.id}`, error);
      }).finally(() => {
        this.#active--;
        this.#workers.delete(worker);
        this.#jobs.delete(job.id);
        if (job.retry && !this.#closed) this.cache(job.id);
        this.drain();
      });
      this.#workers.add(worker);
    }
  }

  private async load(job: CacheJob): Promise<void> {
    if (this.#persistent !== undefined) return this.loadPersistent(job);
    const provider = this.#provider!;
    const block = await this.#open(job.id);
    if (block === undefined) return;
    let allocation: HdfsLockedMemoryAllocation | undefined;
    let reserved = 0n;
    try {
      if (job.cancelled || block.numBytes <= 0n || block.numBytes > BigInt(bufferConstants.MAX_LENGTH)
        || block.numBytes > BigInt(Number.MAX_SAFE_INTEGER)) return;
      const page = BigInt(provider.pageSize);
      reserved = ((block.numBytes + page - 1n) / page) * page;
      if (reserved > this.#capacity - this.#used) { reserved = 0n; return; }
      this.#used += reserved;
      allocation = provider.allocate(Number(block.numBytes));
      if (allocation.buffer.length !== Number(block.numBytes)) throw new IOException('Locked memory allocation has the wrong size');
      const chunk = block.checksum.getBytesPerChecksum();
      const batch = Math.max(chunk, Math.floor(65_536 / chunk) * chunk);
      for (let offset = 0; offset < allocation.buffer.length;) {
        if (job.cancelled || this.#closed) return;
        const length = Math.min(batch, allocation.buffer.length - offset);
        let read = 0;
        while (read < length) {
          const result = await block.file.read(allocation.buffer, offset + read, length - read, offset + read);
          if (result.bytesRead === 0) throw new IOException(`Unexpected end of HDFS block ${job.id}`);
          read += result.bytesRead;
        }
        const checksums = await readBlockChecksums(block.metadata, block.checksum, BigInt(offset), length);
        block.checksum.verifyChunkedSums(allocation.buffer.subarray(offset, offset + length), checksums, BigInt(offset));
        offset += length;
      }
      if (job.cancelled || this.#closed || !await this.#isCurrent(block) || job.cancelled || this.#closed) return;
      this.#entries.set(job.id, { kind: 'memory', generationStamp: block.generationStamp, numBytes: block.numBytes, reserved, allocation });
      allocation = undefined;
      reserved = 0n;
      this.#changed();
    } finally {
      if (allocation !== undefined) provider.release(allocation);
      if (reserved > 0n) this.#used -= reserved;
      await Promise.allSettled([block.file.close(), block.metadata.close()]);
    }
  }
}

async function readExact(file: FileHandle, buffer: Buffer, length: number, position: number): Promise<void> {
  let read = 0;
  while (read < length) {
    const result = await file.read(buffer, read, length - read, position + read);
    if (result.bytesRead === 0) throw new IOException('Unexpected end of HDFS cache block');
    read += result.bytesRead;
  }
}

async function verifyCachedFile(file: FileHandle, block: HdfsOpenBlock, cancelled: () => boolean): Promise<boolean> {
  const chunk = block.checksum.getBytesPerChecksum();
  const batch = Math.max(chunk, Math.floor(65_536 / chunk) * chunk);
  const buffer = Buffer.allocUnsafe(batch);
  for (let offset = 0; offset < Number(block.numBytes);) {
    if (cancelled()) return false;
    const length = Math.min(batch, Number(block.numBytes) - offset);
    await readExact(file, buffer, length, offset);
    const checksums = await readBlockChecksums(block.metadata, block.checksum, BigInt(offset), length);
    block.checksum.verifyChunkedSums(buffer.subarray(0, length), checksums, BigInt(offset));
    offset += length;
  }
  return !cancelled();
}
