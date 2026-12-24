import { posix } from 'node:path';
import { AccessControlException } from '../../common/fs/errors.js';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import type { Configuration } from '../../common/config/configuration.js';
import {
  decodeHdfsCacheDirectiveInfo, decodeHdfsCachePoolInfo, encodeHdfsCacheDirectiveInfo, encodeHdfsCachePoolInfo,
  HDFS_CACHE_MAX_RELATIVE_EXPIRY_MS, HDFS_CACHE_UNLIMITED,
  type HdfsCacheDirectiveEntry, type HdfsCacheDirectiveInfo, type HdfsCacheDirectiveStats,
  type HdfsCachePage, type HdfsCachePoolEntry, type HdfsCachePoolInfo, type HdfsCachePoolStats,
} from '../protocol/cache-directives.js';
import type { HdfsNamespaceUser } from './namespace.js';
import { requireSuperuser } from './superuser.js';

export class InvalidRequestException extends IOException {}

export interface HdfsCacheFile {
  readonly length: bigint;
  readonly blocks: readonly {
    readonly blockId: bigint;
    readonly generationStamp: bigint;
    readonly numBytes: bigint;
    readonly complete: boolean;
    readonly internalBlocks?: readonly {
      readonly blockId: bigint; readonly generationStamp: bigint; readonly numBytes: bigint; readonly data: boolean;
    }[];
  }[];
}

export interface HdfsCacheBlockRequirement {
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
  readonly replication: number;
}

type StoredDirective = Required<HdfsCacheDirectiveInfo>;
type StoredPool = Required<HdfsCachePoolInfo>;

export type HdfsCacheManagerEdit =
  | { readonly kind: 'addCacheDirective' | 'modifyCacheDirective'; readonly info: HdfsCacheDirectiveInfo }
  | { readonly kind: 'removeCacheDirective'; readonly id: bigint }
  | { readonly kind: 'addCachePool' | 'modifyCachePool'; readonly info: HdfsCachePoolInfo }
  | { readonly kind: 'removeCachePool'; readonly poolName: string };

const emptyPoolStats = (): HdfsCachePoolStats => ({
  bytesNeeded: 0n, bytesCached: 0n, bytesOverlimit: 0n, filesNeeded: 0n, filesCached: 0n,
});

export class HdfsCacheManager {
  readonly #pools = new Map<string, StoredPool>();
  readonly #directives = new Map<bigint, StoredDirective>();
  readonly #reports = new Map<string, ReadonlySet<bigint>>();
  readonly #cachedByBlock = new Map<bigint, Set<string>>();
  readonly #filesAt: (path: string) => readonly HdfsCacheFile[];
  readonly #maxDirectives: number;
  readonly #maxPools: number;
  #nextId = 1n;

  constructor(configuration: Configuration, filesAt: (path: string) => readonly HdfsCacheFile[]) {
    this.#filesAt = filesAt;
    this.#maxDirectives = configuration.getInt('dfs.namenode.list.cache.directives.num.responses', 100);
    this.#maxPools = configuration.getInt('dfs.namenode.list.cache.pools.num.responses', 100);
    if (!Number.isSafeInteger(this.#maxDirectives) || this.#maxDirectives < 1
      || !Number.isSafeInteger(this.#maxPools) || this.#maxPools < 1) {
      throw new RangeError('HDFS cache listing limits must be positive integers');
    }
  }

  addPool(info: HdfsCachePoolInfo, user: HdfsNamespaceUser): StoredPool {
    requireSuperuser(user);
    validatePool(info);
    if (this.#pools.has(info.poolName)) throw new InvalidRequestException(`Cache pool ${info.poolName} already exists.`);
    const pool: StoredPool = {
      poolName: info.poolName, ownerName: info.ownerName ?? user.name, groupName: info.groupName ?? user.groups[0] ?? user.name,
      mode: info.mode ?? 0o755, limit: info.limit ?? HDFS_CACHE_UNLIMITED,
      maxRelativeExpiryMs: info.maxRelativeExpiryMs ?? HDFS_CACHE_MAX_RELATIVE_EXPIRY_MS,
      defaultReplication: info.defaultReplication ?? 1,
    };
    this.#pools.set(pool.poolName, pool);
    return pool;
  }

  modifyPool(info: HdfsCachePoolInfo, user: HdfsNamespaceUser): StoredPool {
    requireSuperuser(user);
    validatePool(info);
    const pool = this.existingPool(info.poolName);
    const updated = { ...pool, ...info };
    this.#pools.set(info.poolName, updated);
    return updated;
  }

  removePool(poolName: string, user: HdfsNamespaceUser): void {
    requireSuperuser(user);
    if (poolName.length === 0) throw new IOException('invalid empty cache pool name');
    if (!this.#pools.has(poolName)) throw new InvalidRequestException(`Cannot remove non-existent cache pool ${poolName}`);
    this.#pools.delete(poolName);
    for (const [id, directive] of this.#directives) {
      if (directive.pool === poolName) this.#directives.delete(id);
    }
  }

  addDirective(info: HdfsCacheDirectiveInfo, user: HdfsNamespaceUser, force = false): StoredDirective {
    if (info.id !== undefined) throw new InvalidRequestException('An ID cannot be specified for a new cache directive');
    const pool = this.pool(info.pool);
    checkPoolPermission(pool, user, 2);
    const path = validatePath(info.path);
    const replication = validateReplication(info.replication ?? pool.defaultReplication);
    const expiration = absoluteExpiration(info.expiration, pool.maxRelativeExpiryMs);
    if (!force) this.checkLimit(pool, path, replication);
    if (this.#nextId > HDFS_CACHE_UNLIMITED) throw new InvalidRequestException('Cache directive IDs are exhausted');
    const directive: StoredDirective = {
      id: this.#nextId++, path, replication, pool: pool.poolName, expiration: { millis: expiration, relative: false },
    };
    this.#directives.set(directive.id, directive);
    return directive;
  }

  modifyDirective(info: HdfsCacheDirectiveInfo, user: HdfsNamespaceUser, force = false): StoredDirective {
    const previous = this.directive(info.id);
    const source = this.pool(previous.pool);
    checkPoolPermission(source, user, 2);
    const path = validatePath(info.path ?? previous.path);
    const replication = validateReplication(info.replication ?? previous.replication);
    const destination = this.pool(info.pool ?? previous.pool);
    if (source !== destination) {
      checkPoolPermission(destination, user, 2);
      if (!force) this.checkLimit(destination, path, replication);
    }
    const expiration = absoluteExpiration(info.expiration ?? previous.expiration, destination.maxRelativeExpiryMs);
    const updated: StoredDirective = {
      id: previous.id, path, replication, pool: destination.poolName, expiration: { millis: expiration, relative: false },
    };
    this.#directives.set(previous.id, updated);
    return updated;
  }

  removeDirective(id: bigint, user: HdfsNamespaceUser): void {
    const directive = this.directive(id);
    checkPoolPermission(this.pool(directive.pool), user, 2);
    this.#directives.delete(id);
  }

  listDirectives(previous: bigint, filter: HdfsCacheDirectiveInfo, user: HdfsNamespaceUser): HdfsCachePage<HdfsCacheDirectiveEntry> {
    if (filter.replication !== undefined) throw new InvalidRequestException('Filtering by replication is unsupported.');
    const path = filter.path === undefined ? undefined : validatePath(filter.path);
    if (filter.id !== undefined) this.directive(filter.id);
    const scan = this.scan();
    const entries: HdfsCacheDirectiveEntry[] = [];
    for (const directive of [...this.#directives.values()].sort((a, b) => a.id < b.id ? -1 : a.id > b.id ? 1 : 0)) {
      if (filter.id === undefined ? directive.id <= previous : directive.id !== filter.id) continue;
      if (filter.pool !== undefined && filter.pool !== directive.pool || path !== undefined && path !== directive.path) continue;
      if (!hasPoolPermission(this.pool(directive.pool), user, 4)) continue;
      if (entries.length === this.#maxDirectives) return { entries, hasMore: true };
      entries.push({ info: { ...directive }, stats: scan.directives.get(directive.id)! });
    }
    return { entries, hasMore: false };
  }

  listPools(previous: string, user: HdfsNamespaceUser): HdfsCachePage<HdfsCachePoolEntry> {
    const scan = this.scan();
    const entries: HdfsCachePoolEntry[] = [];
    for (const pool of [...this.#pools.values()].sort((a, b) => a.poolName < b.poolName ? -1 : a.poolName > b.poolName ? 1 : 0)) {
      if (pool.poolName <= previous) continue;
      if (entries.length === this.#maxPools) return { entries, hasMore: true };
      const readable = hasPoolPermission(pool, user, 4);
      entries.push({
        info: readable ? { ...pool } : { poolName: pool.poolName },
        stats: readable ? scan.pools.get(pool.poolName)! : emptyPoolStats(),
      });
    }
    return { entries, hasMore: false };
  }

  processCacheReport(nodeId: string, blockIds: readonly bigint[]): void {
    const next = new Set(blockIds);
    const previous = this.#reports.get(nodeId);
    if (previous !== undefined) {
      for (const id of previous) {
        if (next.has(id)) continue;
        const nodes = this.#cachedByBlock.get(id)!;
        nodes.delete(nodeId);
        if (nodes.size === 0) this.#cachedByBlock.delete(id);
      }
    }
    for (const id of next) {
      if (previous?.has(id)) continue;
      const nodes = this.#cachedByBlock.get(id) ?? new Set<string>();
      nodes.add(nodeId);
      this.#cachedByBlock.set(id, nodes);
    }
    if (next.size === 0) this.#reports.delete(nodeId);
    else this.#reports.set(nodeId, next);
  }

  forgetDataNode(nodeId: string): void {
    this.processCacheReport(nodeId, []);
  }

  cachedNodes(blockId: bigint): readonly string[] {
    return [...(this.#cachedByBlock.get(blockId) ?? [])];
  }

  desiredBlocks(): ReadonlyMap<bigint, HdfsCacheBlockRequirement> {
    return this.scan().blocks;
  }

  serialize(): Buffer {
    const pools = [...this.#pools.values()].sort((a, b) => a.poolName < b.poolName ? -1 : a.poolName > b.poolName ? 1 : 0);
    const directives = [...this.#directives.values()].sort((a, b) => a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
    const header = new ProtobufWriter().writeUInt64(1, this.#nextId)
      .writeUInt32(2, pools.length).writeUInt32(3, directives.length).toDelimitedBuffer();
    return Buffer.concat([
      header,
      ...pools.map((pool) => new ProtobufWriter().writeRaw(encodeHdfsCachePoolInfo(pool)).toDelimitedBuffer()),
      ...directives.map((directive) => new ProtobufWriter().writeRaw(encodeHdfsCacheDirectiveInfo(directive)).toDelimitedBuffer()),
    ]);
  }

  restore(bytes?: Uint8Array): void {
    const pools = new Map<string, StoredPool>();
    const directives = new Map<bigint, StoredDirective>();
    let nextId = 1n;
    if (bytes !== undefined) {
      const reader = new ProtobufReader(bytes);
      const header = reader.readDelimitedMessage();
      let poolCount: number | undefined, directiveCount: number | undefined, id: bigint | undefined;
      for (let field = header.nextField(); field !== null; field = header.nextField()) {
        if (field.fieldNumber === 1) id = header.readUInt64(field);
        else if (field.fieldNumber === 2) poolCount = header.readUInt32(field);
        else if (field.fieldNumber === 3) directiveCount = header.readUInt32(field);
        else header.skipField(field);
      }
      if (id === undefined || id < 1n || id > HDFS_CACHE_UNLIMITED || poolCount === undefined || directiveCount === undefined) {
        throw new IOException('Invalid HDFS cache manager section');
      }
      nextId = id;
      for (let i = 0; i < poolCount; i++) {
        const pool = decodeHdfsCachePoolInfo(reader.readDelimitedMessage().readRemainingBytes());
        validatePool(pool);
        if (pools.has(pool.poolName) || pool.ownerName === undefined || pool.groupName === undefined
          || pool.mode === undefined || pool.limit === undefined || pool.maxRelativeExpiryMs === undefined) {
          throw new IOException('Invalid HDFS cache pool record');
        }
        pools.set(pool.poolName, { ...pool, defaultReplication: pool.defaultReplication ?? 1 } as StoredPool);
      }
      for (let i = 0; i < directiveCount; i++) {
        const directive = decodeHdfsCacheDirectiveInfo(reader.readDelimitedMessage().readRemainingBytes());
        validateStoredDirective(directive, pools);
        if (directives.has(directive.id!) || directive.id! >= nextId) throw new IOException('Invalid HDFS cache directive ID');
        directives.set(directive.id!, directive as StoredDirective);
      }
      if (!reader.isAtEnd) throw new IOException('Trailing bytes in HDFS cache manager section');
    }
    this.#pools.clear();
    this.#directives.clear();
    for (const [name, pool] of pools) this.#pools.set(name, pool);
    for (const [id, directive] of directives) this.#directives.set(id, directive);
    this.#nextId = nextId;
  }

  apply(edit: HdfsCacheManagerEdit): void {
    switch (edit.kind) {
      case 'addCachePool':
        validatePool(edit.info);
        if (this.#pools.has(edit.info.poolName) || edit.info.ownerName === undefined || edit.info.groupName === undefined
          || edit.info.mode === undefined || edit.info.limit === undefined || edit.info.maxRelativeExpiryMs === undefined) {
          throw new IOException('Invalid cache pool edit');
        }
        this.#pools.set(edit.info.poolName, { ...edit.info, defaultReplication: edit.info.defaultReplication ?? 1 } as StoredPool);
        return;
      case 'modifyCachePool':
        validatePool(edit.info);
        this.#pools.set(edit.info.poolName, { ...this.pool(edit.info.poolName), ...edit.info });
        return;
      case 'removeCachePool':
        this.removePool(edit.poolName, replayUser);
        return;
      case 'addCacheDirective': {
        validateStoredDirective(edit.info, this.#pools);
        const directive = edit.info as StoredDirective;
        if (this.#directives.has(directive.id)) throw new IOException('Duplicate cache directive edit');
        this.#directives.set(directive.id, directive);
        if (this.#nextId <= directive.id) this.#nextId = directive.id + 1n;
        return;
      }
      case 'modifyCacheDirective': {
        const previous = this.directive(edit.info.id);
        const directive = { ...previous, ...edit.info };
        validateStoredDirective(directive, this.#pools);
        this.#directives.set(previous.id, directive);
        return;
      }
      case 'removeCacheDirective':
        this.directive(edit.id);
        this.#directives.delete(edit.id);
        return;
    }
  }

  private pool(name: string | undefined): StoredPool {
    if (name === undefined) throw new InvalidRequestException('No pool specified.');
    if (name.length === 0) throw new InvalidRequestException('Invalid empty pool name.');
    const pool = this.#pools.get(name);
    if (pool === undefined) throw new InvalidRequestException(`Unknown pool ${name}`);
    return pool;
  }

  private existingPool(name: string): StoredPool {
    const pool = this.#pools.get(name);
    if (pool === undefined) throw new InvalidRequestException(`Cache pool ${name} does not exist.`);
    return pool;
  }

  private directive(id: bigint | undefined): StoredDirective {
    if (id === undefined) throw new InvalidRequestException('Must supply an ID.');
    if (id <= 0n) throw new InvalidRequestException('Invalid negative ID.');
    const directive = this.#directives.get(id);
    if (directive === undefined) throw new InvalidRequestException(`No directive with ID ${id} found.`);
    return directive;
  }

  private checkLimit(pool: StoredPool, path: string, replication: number): void {
    if (pool.limit === HDFS_CACHE_UNLIMITED) return;
    const used = this.scan().pools.get(pool.poolName)?.bytesNeeded ?? 0n;
    const needed = this.#filesAt(path).reduce((sum, file) => sum + file.length, 0n) * BigInt(replication);
    if (used + needed > pool.limit) {
      throw new InvalidRequestException(`Caching path ${path} of size ${needed / BigInt(replication)} bytes at replication ${replication} `
        + `would exceed pool ${pool.poolName}'s remaining capacity of ${pool.limit - used} bytes.`);
    }
  }

  private scan(): {
    readonly directives: Map<bigint, HdfsCacheDirectiveStats>;
    readonly pools: Map<string, HdfsCachePoolStats>;
    readonly blocks: Map<bigint, HdfsCacheBlockRequirement>;
  } {
    const directives = new Map<bigint, HdfsCacheDirectiveStats>();
    const pools = new Map<string, HdfsCachePoolStats>();
    const blocks = new Map<bigint, HdfsCacheBlockRequirement>();
    const now = BigInt(Date.now());
    for (const pool of this.#pools.values()) pools.set(pool.poolName, emptyPoolStats());
    const ordered = [...this.#directives.values()].sort((a, b) => a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
    for (const directive of ordered) {
      const hasExpired = directive.expiration.millis > 0n && directive.expiration.millis <= now;
      let bytesNeeded = 0n, bytesCached = 0n, filesNeeded = 0n, filesCached = 0n;
      let pool = pools.get(directive.pool)!;
      if (!hasExpired) {
        for (const file of this.#filesAt(directive.path)) {
          filesNeeded++;
          const complete = file.blocks.filter((block) => block.complete);
          const needed = complete.reduce((sum, block) => sum + block.numBytes, 0n) * BigInt(directive.replication);
          bytesNeeded += needed;
          const totalNeeded = pool.bytesNeeded + bytesNeeded;
          if (totalNeeded > this.pool(directive.pool).limit) continue;
          let cached = 0n;
          for (const block of complete) {
            const physical = block.internalBlocks ?? [{ ...block, data: true }];
            for (const internal of physical) {
              if (internal.data) {
                const replicas = Math.min(this.cachedNodes(internal.blockId).length, directive.replication);
                cached += BigInt(replicas) * internal.numBytes;
              }
              const existing = blocks.get(internal.blockId);
              if (existing === undefined || existing.replication < directive.replication) {
                blocks.set(internal.blockId, {
                  blockId: internal.blockId, generationStamp: internal.generationStamp,
                  numBytes: internal.numBytes, replication: directive.replication,
                });
              }
            }
          }
          bytesCached += cached;
          if (cached === needed) filesCached++;
        }
      }
      const stats = { bytesNeeded, bytesCached, filesNeeded, filesCached, hasExpired };
      directives.set(directive.id, stats);
      pool = {
        bytesNeeded: pool.bytesNeeded + bytesNeeded, bytesCached: pool.bytesCached + bytesCached,
        filesNeeded: pool.filesNeeded + filesNeeded, filesCached: pool.filesCached + filesCached,
        bytesOverlimit: 0n,
      };
      const limit = this.pool(directive.pool).limit;
      pools.set(directive.pool, { ...pool, bytesOverlimit: pool.bytesNeeded > limit ? pool.bytesNeeded - limit : 0n });
    }
    return { directives, pools, blocks };
  }
}

const replayUser: HdfsNamespaceUser = { name: 'root', groups: [], isSuperuser: true, permissionsEnabled: false };

function hasPoolPermission(pool: StoredPool, user: HdfsNamespaceUser, action: number): boolean {
  if (!user.permissionsEnabled || user.isSuperuser) return true;
  const shift = user.name === pool.ownerName ? 6 : user.groups.includes(pool.groupName) ? 3 : 0;
  return ((pool.mode >> shift) & action) === action;
}

function checkPoolPermission(pool: StoredPool, user: HdfsNamespaceUser, action: number): void {
  if (!hasPoolPermission(pool, user, action)) {
    const access = action === 2 ? 'WRITE' : 'READ';
    throw new AccessControlException(
      `Permission denied while accessing pool ${pool.poolName}: user ${user.name} does not have ${access} permissions.`);
  }
}

function validatePool(info: HdfsCachePoolInfo): void {
  if (typeof info.poolName !== 'string' || info.poolName.length === 0) throw new IOException('invalid empty cache pool name');
  if (info.limit !== undefined && info.limit < 0n) throw new InvalidRequestException('Limit is negative.');
  if (info.limit !== undefined && (info.limit < 0n || info.limit > HDFS_CACHE_UNLIMITED)) {
    throw new InvalidRequestException('Invalid cache pool limit');
  }
  if (info.maxRelativeExpiryMs !== undefined && info.maxRelativeExpiryMs < 0n) {
    throw new InvalidRequestException('Max relative expiry is negative.');
  }
  if (info.maxRelativeExpiryMs !== undefined
    && (info.maxRelativeExpiryMs < 0n || info.maxRelativeExpiryMs > HDFS_CACHE_MAX_RELATIVE_EXPIRY_MS)) {
    throw new InvalidRequestException('Invalid cache pool maximum relative expiry');
  }
  if (info.defaultReplication !== undefined
    && (!Number.isInteger(info.defaultReplication) || info.defaultReplication < 0 || info.defaultReplication > 0x7fff)) {
    throw new InvalidRequestException('Invalid default cache replication');
  }
  if (info.mode !== undefined && (!Number.isInteger(info.mode) || info.mode < 0 || info.mode > 0xffff)) {
    throw new InvalidRequestException('Invalid cache pool mode');
  }
}

function validatePath(path: string | undefined): string {
  if (path === undefined || !path.startsWith('/') || path.includes('\0') || path.includes('//') || path.includes(':')
    || path.split('/').some((part) => part === '.' || part === '..') || (path.length > 1 && path.endsWith('/'))) {
    throw new InvalidRequestException(path === undefined ? 'No path specified.' : `Invalid path '${path}'.`);
  }
  return posix.normalize(path);
}

function validateReplication(replication: number): number {
  if (!Number.isInteger(replication) || replication <= 0 || replication > 0x7fff) {
    throw new InvalidRequestException(`Invalid cache replication ${replication}`);
  }
  return replication;
}

function absoluteExpiration(expiration: HdfsCacheDirectiveInfo['expiration'], maximum: bigint): bigint {
  const now = BigInt(Date.now());
  if (expiration === undefined) return now + maximum;
  if (expiration.millis < 0n || expiration.millis > HDFS_CACHE_UNLIMITED) throw new InvalidRequestException('Invalid cache expiration');
  const relative = expiration.relative ? expiration.millis : expiration.millis - now;
  if (relative > maximum || relative > HDFS_CACHE_MAX_RELATIVE_EXPIRY_MS) {
    throw new InvalidRequestException('Cache expiration exceeds the pool maximum');
  }
  return expiration.relative ? now + relative : expiration.millis;
}

function validateStoredDirective(info: HdfsCacheDirectiveInfo, pools: ReadonlyMap<string, StoredPool>): void {
  if (info.id === undefined || info.id <= 0n || info.id > HDFS_CACHE_UNLIMITED || info.pool === undefined
    || !pools.has(info.pool) || info.expiration === undefined || info.expiration.relative
    || info.expiration.millis < 0n || info.expiration.millis > HDFS_CACHE_UNLIMITED) {
    throw new IOException('Invalid HDFS cache directive record');
  }
  validatePath(info.path);
  validateReplication(info.replication ?? 0);
}
