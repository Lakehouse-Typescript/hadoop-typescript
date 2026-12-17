import { getHeapStatistics } from 'node:v8';
import type { Configuration } from '../../common/config/configuration.js';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import type { HadoopRpcCallContext } from '../../common/ipc/index.js';
import type { HdfsNamespaceEdit } from './editlog.js';
import type { HdfsNamespaceEntry } from './namespace.js';
import type { HdfsFileEncryptionInfo } from '../protocol/file-encryption-info.js';
import type { HdfsErasureCodingPolicy } from '../protocol/erasure-coding-policy.js';

export interface HdfsRpcId {
  readonly clientId: Buffer;
  readonly callId: number;
}

export type HdfsRecoveredRpc = { readonly id: HdfsRpcId } & (
  | { readonly method: string; readonly response: Buffer }
  | { readonly method: 'create'; readonly status: HdfsNamespaceEntry; readonly encryption?: HdfsFileEncryptionInfo }
  | { readonly method: 'append'; readonly status: HdfsNamespaceEntry; readonly newBlock: boolean; readonly encryption?: HdfsFileEncryptionInfo }
  | { readonly method: 'addErasureCodingPolicies'; readonly policiesBefore: readonly HdfsErasureCodingPolicy[] }
);

const retryEditKinds: Readonly<Record<string, readonly HdfsNamespaceEdit['kind'][]>> = Object.freeze({
  create: ['add'],
  append: ['append'],
  updatePipeline: ['updateBlocks'],
  satisfyStoragePolicy: ['setXAttr'],
  addErasureCodingPolicies: ['addErasureCodingPolicy'],
  createSymlink: ['symlink'],
  delete: ['delete'],
  rename: ['rename'],
  rename2: ['rename2'],
  concat: ['concat'],
  createSnapshot: ['createSnapshot'],
  deleteSnapshot: ['deleteSnapshot'],
  renameSnapshot: ['renameSnapshot'],
  setXAttr: ['setXAttr'],
  removeXAttr: ['removeXAttr'],
  createEncryptionZone: ['setXAttr'],
  reencryptEncryptionZone: ['setXAttr'],
  setErasureCodingPolicy: ['setXAttr'],
  unsetErasureCodingPolicy: ['removeXAttr'],
  enableErasureCodingPolicy: ['enableErasureCodingPolicy'],
  disableErasureCodingPolicy: ['disableErasureCodingPolicy'],
  removeErasureCodingPolicy: ['removeErasureCodingPolicy'],
});

export function isHdfsRetryableMutation(method: string): boolean {
  return Object.hasOwn(retryEditKinds, method);
}

export function matchesHdfsRetryEdit(method: string, edit: HdfsNamespaceEdit): boolean {
  return retryEditKinds[method]?.includes(edit.kind) ?? false;
}

export function recoverHdfsRpc(edit: HdfsNamespaceEdit): HdfsRecoveredRpc | undefined {
  const id = edit.rpc;
  if (id === undefined) return undefined;
  const empty = (method: string): HdfsRecoveredRpc => ({ id, method, response: Buffer.alloc(0) });
  switch (edit.kind) {
    case 'addCacheDirective':
      return edit.info.id === undefined ? undefined : {
        id, method: edit.kind, response: new ProtobufWriter().writeInt64(1, edit.info.id).toBuffer(),
      };
    case 'modifyCacheDirective':
    case 'removeCacheDirective':
    case 'addCachePool':
    case 'modifyCachePool':
    case 'removeCachePool':
    case 'rename2':
    case 'concat':
    case 'deleteSnapshot':
    case 'renameSnapshot':
    case 'enableErasureCodingPolicy':
    case 'disableErasureCodingPolicy':
    case 'removeErasureCodingPolicy':
      return empty(edit.kind);
    case 'updateBlocks':
      return empty('updatePipeline');
    case 'symlink':
      return empty('createSymlink');
    case 'setXAttr':
    case 'removeXAttr':
      return empty('*');
    case 'rename':
    case 'delete':
      return { id, method: edit.kind, response: new ProtobufWriter().writeBool(1, true).toBuffer() };
    case 'createSnapshot': {
      const root = edit.snapshotRoot === '/' ? '' : edit.snapshotRoot;
      return { id, method: edit.kind, response: new ProtobufWriter().writeString(1, root + '/.snapshot/' + edit.snapshotName).toBuffer() };
    }
    default:
      return undefined;
  }
}

interface RetryEntry {
  readonly method: string;
  response: Promise<Buffer> | ((context: HadoopRpcCallContext, request: Buffer) => Promise<Buffer>);
  expiresAt: number;
}

export class HdfsRpcRetryCache {
  readonly #enabled: boolean;
  readonly #expiryMs: number;
  readonly #maximumEntries: number;
  readonly #entries = new Map<string, RetryEntry>();
  #nextCleanup = 0;

  constructor(configuration: Configuration) {
    this.#enabled = configuration.getBoolean('dfs.namenode.enable.retrycache', true);
    if (!this.#enabled) {
      this.#expiryMs = 0;
      this.#maximumEntries = 0;
      return;
    }
    this.#expiryMs = Number(configuration.getLong('dfs.namenode.retrycache.expirytime.millis', 600_000n));
    const fraction = configuration.getFloat('dfs.namenode.retrycache.heap.percent', 0.03);
    if (!Number.isSafeInteger(this.#expiryMs) || this.#expiryMs < 1 || !Number.isFinite(fraction) || fraction <= 0 || fraction > 1) {
      throw new RangeError('Invalid HDFS RPC retry cache configuration');
    }
    this.#maximumEntries = Math.max(16, Math.floor(getHeapStatistics().heap_size_limit * fraction / 256));
  }

  async execute(
    context: HadoopRpcCallContext, method: string, operation: (id: HdfsRpcId | undefined) => Promise<Buffer>,
    request: Buffer = Buffer.alloc(0),
  ): Promise<Buffer> {
    if (!this.#enabled || !validRpcId(context)) return operation(undefined);
    const id = { clientId: Buffer.from(context.clientId), callId: context.callId };
    const key = rpcKey(id);
    const now = performance.now();
    this.cleanup(now);
    const previous = this.#entries.get(key);
    if (previous !== undefined && previous.expiresAt > now) {
      if (previous.method !== method && previous.method !== '*') throw new IOException('HDFS RPC call ID was reused for another method');
      return Buffer.from(await this.resolve(previous, context, request));
    }
    if (previous !== undefined) this.#entries.delete(key);
    const response = Promise.resolve().then(() => operation(id));
    const entry = { method, response, expiresAt: Infinity };
    this.#entries.set(key, entry);
    this.trim();
    try {
      const result = await response;
      if ((method === 'rename' || method === 'delete') && !readSuccessfulBoolean(result)) {
        this.#entries.delete(key);
        return Buffer.from(result);
      }
      entry.expiresAt = performance.now() + this.#expiryMs;
      this.trim();
      return Buffer.from(result);
    } catch (error) {
      if (this.#entries.get(key) === entry) this.#entries.delete(key);
      throw error;
    }
  }

  restore(
    id: HdfsRpcId, method: string,
    response: Buffer | ((context: HadoopRpcCallContext, request: Buffer) => Promise<Buffer>),
  ): void {
    if (!this.#enabled || !validRpcId(id)) return;
    this.#entries.set(rpcKey(id), {
      method, response: typeof response === 'function' ? response : Promise.resolve(Buffer.from(response)),
      expiresAt: performance.now() + this.#expiryMs,
    });
    this.trim();
  }

  private resolve(entry: RetryEntry, context: HadoopRpcCallContext, request: Buffer): Promise<Buffer> {
    if (typeof entry.response !== 'function') return entry.response;
    const factory = entry.response;
    const response = Promise.resolve().then(() => factory(context, request));
    entry.response = response;
    void response.catch(() => { if (entry.response === response) entry.response = factory; });
    return response;
  }

  private cleanup(now: number): void {
    if (now < this.#nextCleanup) return;
    this.#nextCleanup = now + Math.min(this.#expiryMs, 60_000);
    for (const [key, entry] of this.#entries) if (entry.expiresAt <= now) this.#entries.delete(key);
  }

  private trim(): void {
    if (this.#entries.size <= this.#maximumEntries) return;
    for (const [key, entry] of this.#entries) {
      if (entry.expiresAt === Infinity) continue;
      this.#entries.delete(key);
      if (this.#entries.size <= this.#maximumEntries) return;
    }
  }
}

function readSuccessfulBoolean(response: Buffer): boolean {
  const reader = new ProtobufReader(response);
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) return reader.readBool(field);
    reader.skipField(field);
  }
  return false;
}

function validRpcId(id: HdfsRpcId): boolean {
  return id.clientId.length === 16 && Number.isInteger(id.callId) && id.callId >= 0 && id.callId <= 0x7fff_ffff;
}

function rpcKey(id: HdfsRpcId): string {
  return id.clientId.toString('hex') + ':' + id.callId;
}
