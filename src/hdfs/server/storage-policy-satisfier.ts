import { setTimeout as sleep } from 'node:timers/promises';
import { debuglog } from 'node:util';
import { HdfsConfiguration } from '../../common/config/index.js';
import { FileNotFoundException } from '../../common/fs/errors.js';
import type { FileStatus } from '../../common/fs/file-status.js';
import { XAttrNamespace, type XAttrName } from '../../common/fs/xattr.js';
import { RemoteRpcException } from '../../common/ipc/index.js';
import { HdfsNameNodeClient } from '../client/name-node-client.js';
import {
  HdfsNameNodeServerProtocolClient, type HdfsNameNodeServerProtocolClientOptions,
} from '../client/name-node-server-protocol-client.js';
import { moveHdfsBlock } from '../client/block-mover.js';
import { planHdfsStoragePolicyPlacement, type HdfsStoragePolicyMove } from '../client/storage-policy-placement.js';
import { HdfsBlockAccessMode, HdfsBlockTokenManager } from '../protocol/block-token.js';
import { HdfsDataNodeReportType, type HdfsDataNodeStorageReportInfo } from '../protocol/data-node-report.js';
import { resolveHdfsDataTransferProtection, type HdfsDataTransferProtection } from '../protocol/data-transfer-sasl.js';

const debug = debuglog('hdfs-sps');
const hint: XAttrName = { namespace: XAttrNamespace.USER, name: 'hdfs.sps' };
const maximumTimerMs = 2_147_483_647;

interface PendingPath {
  attempts: number;
  nextAttempt: number;
}

/** Runs the external HDFS storage policy satisfier against a NameNode. */
export class HdfsStoragePolicySatisfier {
  readonly #client: HdfsNameNodeClient;
  readonly #server: HdfsNameNodeServerProtocolClient;
  readonly #tokens: HdfsBlockTokenManager;
  readonly #configuration: HdfsConfiguration;
  readonly #protection: HdfsDataTransferProtection | undefined;
  readonly #controller = new AbortController();
  readonly #pending = new Map<bigint, PendingPath>();
  readonly #recheckMs: number;
  readonly #retryMs: number;
  readonly #reportRefreshMs: number;
  readonly #maximumAttempts: number;
  readonly #moveRetries: number;
  readonly #moveThreads: number;
  #nextKeyRefresh = 0;
  #reportAt = -Infinity;
  #reports: readonly HdfsDataNodeStorageReportInfo[] = [];
  #running: Promise<boolean> | undefined;
  #loop: Promise<void> | undefined;
  #closing: Promise<void> | undefined;

  private constructor(
    client: HdfsNameNodeClient, server: HdfsNameNodeServerProtocolClient, tokens: HdfsBlockTokenManager,
    configuration: HdfsConfiguration, protection: HdfsDataTransferProtection | undefined,
  ) {
    this.#client = client;
    this.#server = server;
    this.#tokens = tokens;
    this.#configuration = configuration;
    this.#protection = protection;
    this.#recheckMs = positiveSetting(configuration, 'dfs.storage.policy.satisfier.recheck.timeout.millis', 60_000);
    this.#retryMs = positiveSetting(configuration, 'dfs.storage.policy.satisfier.self.retry.timeout.millis', 300_000);
    this.#reportRefreshMs = positiveSetting(configuration, 'dfs.storage.policy.satisfier.datanode.cache.refresh.interval.ms', 300_000);
    this.#maximumAttempts = positiveSetting(configuration, 'dfs.storage.policy.satisfier.retry.max.attempts', 3);
    this.#moveRetries = nonNegativeSetting(configuration, 'dfs.storage.policy.satisfier.move.task.retry.max.attempts', 3);
    this.#moveThreads = positiveSetting(configuration, 'dfs.mover.moverThreads', 1000);
  }

  static async connect(options: HdfsNameNodeServerProtocolClientOptions): Promise<HdfsStoragePolicySatisfier> {
    const configuration = options.configuration ?? new HdfsConfiguration();
    const client = await HdfsNameNodeClient.connect({ ...options, configuration });
    let server: HdfsNameNodeServerProtocolClient | undefined;
    try {
      server = await HdfsNameNodeServerProtocolClient.connect({ ...options, configuration });
      const namespace = await server.versionRequest();
      const tokens = new HdfsBlockTokenManager(configuration, namespace.blockPoolId, false);
      const defaults = await client.getServerDefaults();
      const protection = resolveHdfsDataTransferProtection(
        configuration, defaults.encryptDataTransfer || configuration.getBoolean('dfs.encrypt.data.transfer', false),
        (refresh) => refresh ? client.refreshDataTransferEncryptionKey() : client.getDataTransferEncryptionKey(),
      );
      const service = new HdfsStoragePolicySatisfier(client, server, tokens, configuration, protection);
      await service.refreshKeys();
      return service;
    } catch (error) {
      server?.close();
      client.close();
      throw error;
    }
  }

  /** Starts polling for requests until close is called. */
  start(): void {
    if (this.#controller.signal.aborted) throw new Error('HDFS storage policy satisfier is closed');
    this.#loop ??= this.runLoop();
  }

  /** Processes one available request. Returns false when there is no work ready. */
  runOnce(): Promise<boolean> {
    if (this.#controller.signal.aborted) return Promise.resolve(false);
    if (this.#running !== undefined) return this.#running;
    const work = this.processNext().finally(() => {
      if (this.#running === work) this.#running = undefined;
    });
    this.#running = work;
    return work;
  }

  close(): Promise<void> {
    this.#closing ??= this.closeInternal();
    return this.#closing;
  }

  private async closeInternal(): Promise<void> {
    this.#controller.abort();
    this.#server.close();
    this.#client.close();
    await Promise.allSettled([this.#loop, this.#running]);
  }

  private async runLoop(): Promise<void> {
    while (!this.#controller.signal.aborted) {
      try {
        if (await this.runOnce()) continue;
      } catch (error) {
        if (!this.#controller.signal.aborted) console.warn('HDFS storage policy satisfier could not poll the NameNode', error);
      }
      await sleep(1000, undefined, { signal: this.#controller.signal }).catch(() => undefined);
    }
  }

  private async processNext(): Promise<boolean> {
    const now = Date.now();
    let id: bigint | undefined;
    for (const [candidate, item] of this.#pending) {
      if (item.nextAttempt <= now) {
        id = candidate;
        break;
      }
    }
    if (id === undefined) {
      id = await this.#server.getNextSPSPath();
      if (id === undefined) return false;
      if (this.#pending.has(id)) return true;
      this.#pending.set(id, { attempts: 0, nextAttempt: now });
    }
    const item = this.#pending.get(id)!;
    const path = inodePath(id);
    try {
      const status = await ifPresent(() => this.#client.getFileInfo(path));
      if (status === undefined) {
        this.#pending.delete(id);
        return true;
      }
      const attrs = await ifPresent(() => this.#client.listXAttrs(path));
      if (attrs === undefined) {
        this.#pending.delete(id);
        return true;
      }
      if (!attrs.some((attr) => attr.namespace === hint.namespace && attr.name === hint.name)) {
        this.#pending.delete(id);
        return true;
      }
      const allowMoves = item.attempts < this.#maximumAttempts;
      const result = await this.processPath(status, allowMoves);
      if (result.satisfied || !allowMoves) {
        if (!result.satisfied) console.warn(`HDFS storage policy satisfier finished inode ${id} after ${item.attempts} attempts`);
        await ifPresent(() => this.#client.removeXAttr(path, hint));
        this.#pending.delete(id);
      } else {
        item.attempts += 1;
        item.nextAttempt = Date.now() + (result.moved ? this.#recheckMs : this.#retryMs);
      }
    } catch (error) {
      if (!this.#controller.signal.aborted) {
        console.warn(`HDFS storage policy satisfier will retry inode ${id}`, error);
        item.nextAttempt = Date.now() + this.#retryMs;
      }
    }
    return true;
  }

  private async processPath(status: FileStatus, allowMoves: boolean): Promise<{ satisfied: boolean; moved: boolean }> {
    let satisfied = true;
    let moved = false;
    const reserved = new Map<string, bigint>();
    for await (const file of this.filesUnder(status)) {
      this.#controller.signal.throwIfAborted();
      const path = inodePath(file.getFileId());
      const located = await ifPresent(() => this.#client.getLocatedFileInfo(path));
      if (located === undefined) continue;
      const blocks = located.locations;
      if (blocks === undefined || !blocks.isLastBlockComplete) {
        satisfied = false;
        continue;
      }
      if (blocks.blocks.length === 0) continue;
      const policy = await ifPresent(() => this.#client.getStoragePolicy(path));
      if (policy === undefined) continue;
      const reports = await this.getReports();
      const moves: HdfsStoragePolicyMove[] = [];
      for (const block of blocks.blocks) {
        const placement = planHdfsStoragePolicyPlacement(
          block, policy, located.status.getReplication(), reports, reserved, blocks.erasureCodingPolicy,
        );
        if (!placement.satisfied) satisfied = false;
        moves.push(...placement.moves);
      }
      if (allowMoves && moves.length !== 0) {
        moved = true;
        await this.moveBlocks(moves);
        this.#reportAt = -Infinity;
      }
    }
    return { satisfied, moved };
  }

  private async *filesUnder(status: FileStatus): AsyncGenerator<FileStatus> {
    if (status.isFile()) {
      yield status;
      return;
    }
    if (!status.isDirectory()) return;
    const path = inodePath(status.getFileId());
    let after = Buffer.alloc(0);
    for (;;) {
      this.#controller.signal.throwIfAborted();
      const listing = await ifPresent(() => this.#client.getListing(path, after));
      if (listing === undefined) return;
      for (const child of listing.partialListing) yield* this.filesUnder(child);
      if (listing.remainingEntries === 0) return;
      if (listing.lastName.byteLength === 0 || listing.lastName.equals(after)) {
        throw new Error(`HDFS directory listing did not advance for inode ${status.getFileId()}`);
      }
      after = Buffer.from(listing.lastName);
    }
  }

  private async getReports(): Promise<readonly HdfsDataNodeStorageReportInfo[]> {
    if (Date.now() - this.#reportAt >= this.#reportRefreshMs) {
      this.#reports = await this.#client.getDatanodeStorageReport(HdfsDataNodeReportType.LIVE);
      this.#reportAt = Date.now();
    }
    return this.#reports;
  }

  private async refreshKeys(): Promise<void> {
    if (Date.now() < this.#nextKeyRefresh) return;
    const keys = await this.#server.getBlockKeys();
    if (keys === undefined) {
      if (this.#tokens.enabled) throw new Error('NameNode returned no HDFS block keys');
      this.#nextKeyRefresh = Date.now() + this.#reportRefreshMs;
      return;
    }
    this.#tokens.importKeys(keys);
    const interval = Number(keys.updateInterval > BigInt(maximumTimerMs) ? BigInt(maximumTimerMs) : keys.updateInterval);
    this.#nextKeyRefresh = Date.now() + Math.max(1000, Math.floor(interval / 2) || this.#reportRefreshMs);
  }

  private async moveBlocks(moves: readonly HdfsStoragePolicyMove[]): Promise<void> {
    await this.refreshKeys();
    let next = 0;
    const worker = async (): Promise<void> => {
      for (;;) {
        this.#controller.signal.throwIfAborted();
        const move = moves[next++];
        if (move === undefined) return;
        for (let attempt = 0; attempt <= this.#moveRetries; attempt += 1) {
          try {
            const blockToken = this.#tokens.issueToken(
              move.block.blockId, [HdfsBlockAccessMode.REPLACE, HdfsBlockAccessMode.COPY],
              undefined, [move.storageType], [move.storageId],
            );
            debug('Moving block %s from %s to %s on %s', move.block.blockId, move.source.datanodeUuid,
              move.target.datanodeUuid, move.storageId);
            await moveHdfsBlock({ ...move.block, blockToken }, move.source, move.target, move.storageType, move.storageId, {
              signal: this.#controller.signal,
              useDataNodeHostName: this.#configuration.getBoolean('dfs.client.use.datanode.hostname', false),
              ...(this.#protection === undefined ? {} : { dataTransferProtection: this.#protection }),
            });
            break;
          } catch (error) {
            if (this.#controller.signal.aborted) throw error;
            debug('Block %s move attempt %d failed: %s', move.block.blockId, attempt + 1,
              error instanceof Error ? error.message : String(error));
            if (attempt === this.#moveRetries) {
              console.warn(`HDFS storage policy move failed for block ${move.block.blockId}`, error);
            }
          }
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(this.#moveThreads, moves.length) }, worker));
  }
}

function inodePath(id: bigint): string {
  return `/.reserved/.inodes/${id}`;
}

async function ifPresent<T>(operation: () => Promise<T>): Promise<T | undefined> {
  try {
    return await operation();
  } catch (error) {
    if (error instanceof FileNotFoundException
      || (error instanceof RemoteRpcException && error.remoteClassName.endsWith('FileNotFoundException'))) return undefined;
    throw error;
  }
}

function positiveSetting(configuration: HdfsConfiguration, name: string, fallback: number): number {
  const value = nonNegativeSetting(configuration, name, fallback);
  if (value < 1) throw new RangeError(`${name} must be positive`);
  return value;
}

function nonNegativeSetting(configuration: HdfsConfiguration, name: string, fallback: number): number {
  const value = configuration.getInt(name, fallback);
  if (!Number.isSafeInteger(value) || value < 0 || value > maximumTimerMs) {
    throw new RangeError(`Invalid ${name}: ${value}`);
  }
  return value;
}
