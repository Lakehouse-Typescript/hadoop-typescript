import { randomUUID } from 'node:crypto';
import { access, lstat, mkdir, readdir, realpath, rename, statfs, unlink } from 'node:fs/promises';
import { constants } from 'node:fs';
import { basename, join } from 'node:path';
import { IOException } from '../../common/io/index.js';

export interface HdfsPersistentCacheFile {
  readonly blockId: bigint;
  readonly length: bigint;
  readonly volume: number;
  readonly path: string;
}

interface CacheVolume {
  readonly directory: string;
  capacity: bigint;
  used: bigint;
}

export class HdfsPersistentCacheStore {
  readonly #directories: readonly string[];
  readonly #poolId: string;
  readonly #volumes: CacheVolume[] = [];
  #nextVolume = 0;
  #capacity = 0n;

  constructor(directories: readonly string[], poolId: string) {
    if (poolId.length === 0 || poolId === '.' || poolId === '..' || basename(poolId) !== poolId || /[/\\]/.test(poolId)) {
      throw new RangeError('Invalid HDFS persistent cache block pool ID');
    }
    this.#directories = directories;
    this.#poolId = poolId;
  }

  get capacity(): bigint { return this.#capacity; }

  async initialize(recover: boolean): Promise<readonly HdfsPersistentCacheFile[]> {
    const roots = new Set<string>();
    for (const directory of this.#directories) {
      try {
        const root = await realpath(directory);
        if (roots.has(root)) continue;
        await requireDirectory(root);
        await access(root, constants.R_OK | constants.W_OK);
        const cacheRoot = join(root, 'hdfs_pmem_cache');
        await ensureDirectory(cacheRoot);
        const poolDirectory = join(cacheRoot, this.#poolId);
        await ensureDirectory(poolDirectory);
        this.#volumes.push({ directory: poolDirectory, capacity: 0n, used: 0n });
        roots.add(root);
      } catch (error) {
        console.warn('HDFS persistent cache volume is unavailable: ' + directory, error);
      }
    }
    if (this.#volumes.length === 0) throw new IOException('HDFS persistent cache requires at least one writable volume');
    const files: HdfsPersistentCacheFile[] = [];
    for (let volume = 0; volume < this.#volumes.length; volume++) {
      const directory = this.#volumes[volume]!.directory;
      for (const first of await readdir(directory, { withFileTypes: true })) {
        if (!first.isDirectory() || !/^subdir(?:[0-9]|[12][0-9]|3[01])$/.test(first.name)) continue;
        const firstDirectory = join(directory, first.name);
        for (const second of await readdir(firstDirectory, { withFileTypes: true })) {
          if (!second.isDirectory() || !/^subdir(?:[0-9]|[12][0-9]|3[01])$/.test(second.name)) continue;
          const secondDirectory = join(firstDirectory, second.name);
          for (const entry of await readdir(secondDirectory, { withFileTypes: true })) {
            if (!entry.isFile()) continue;
            const temporary = /^\.hdfs-cache-(-?[0-9]+)-[0-9a-f-]{36}\.tmp$/.exec(entry.name);
            const name = temporary?.[1] ?? entry.name;
            if (!/^-?(?:0|[1-9][0-9]{0,18})$/.test(name)) continue;
            const signed = BigInt(name);
            if (signed < -0x8000_0000_0000_0000n || signed > 0x7fff_ffff_ffff_ffffn) continue;
            const blockId = BigInt.asUintN(64, signed);
            if (first.name !== cacheSubdir(blockId, 16) || second.name !== cacheSubdir(blockId, 8)) continue;
            const path = join(secondDirectory, entry.name);
            if (temporary !== null || !recover) {
              await unlinkIfPresent(path);
              continue;
            }
            const info = await lstat(path, { bigint: true });
            if (info.isFile() && info.size > 0n) files.push({ blockId, length: info.size, volume, path });
            else if (info.isFile()) await unlinkIfPresent(path);
          }
        }
      }
    }
    return files;
  }

  recover(file: HdfsPersistentCacheFile): void {
    this.#volumes[file.volume]!.used += file.length;
  }

  async finishRecovery(): Promise<void> {
    let capacity = 0n;
    for (const volume of this.#volumes) {
      const info = await statfs(volume.directory, { bigint: true });
      volume.capacity = info.bavail * info.bsize + volume.used;
      capacity += volume.capacity;
    }
    this.#capacity = capacity;
  }

  reserve(blockId: bigint, length: bigint): HdfsPersistentCacheFile | undefined {
    for (let i = 0; i < this.#volumes.length; i++) {
      const index = this.#nextVolume;
      this.#nextVolume = (index + 1) % this.#volumes.length;
      const volume = this.#volumes[index]!;
      if (length > volume.capacity - volume.used) continue;
      volume.used += length;
      const name = BigInt.asIntN(64, blockId).toString();
      return {
        blockId, length, volume: index,
        path: join(volume.directory, cacheSubdir(blockId, 16), cacheSubdir(blockId, 8), name),
      };
    }
    return undefined;
  }

  async stage(file: HdfsPersistentCacheFile): Promise<string> {
    const volume = this.#volumes[file.volume]!;
    const first = join(volume.directory, cacheSubdir(file.blockId, 16));
    await ensureDirectory(first);
    const second = join(first, cacheSubdir(file.blockId, 8));
    await ensureDirectory(second);
    return join(second, '.hdfs-cache-' + BigInt.asIntN(64, file.blockId) + '-' + randomUUID() + '.tmp');
  }

  async publish(temporary: string, file: HdfsPersistentCacheFile): Promise<void> {
    await rename(temporary, file.path);
  }

  async remove(file: HdfsPersistentCacheFile): Promise<void> {
    await unlinkIfPresent(file.path);
    this.release(file);
  }

  release(file: HdfsPersistentCacheFile): void {
    this.#volumes[file.volume]!.used -= file.length;
  }

  async removePath(path: string): Promise<void> {
    await unlinkIfPresent(path);
  }
}

function cacheSubdir(blockId: bigint, shift: number): string {
  return 'subdir' + ((blockId >> BigInt(shift)) & 31n);
}

async function requireDirectory(path: string): Promise<void> {
  const info = await lstat(path);
  if (!info.isDirectory() || info.isSymbolicLink()) throw new IOException('Expected a cache directory at ' + path);
}

async function ensureDirectory(path: string): Promise<void> {
  try { await mkdir(path); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error; }
  await requireDirectory(path);
}

async function unlinkIfPresent(path: string): Promise<void> {
  try { await unlink(path); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error; }
}
