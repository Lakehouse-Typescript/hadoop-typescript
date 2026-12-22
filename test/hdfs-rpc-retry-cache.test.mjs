import { afterEach, expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { HdfsRpcRetryCache, isHdfsRetryableMutation, matchesHdfsRetryEdit, recoverHdfsRpc }
  from '../src/hdfs/server/rpc-retry-cache.js';

const context = callId => ({ clientId: Buffer.alloc(16, 1), callId, protocolName: 'example', retryCount: 0 });
const bool = value => new ProtobufWriter().writeBool(1, value).toBuffer();
const settings = values => {
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries(values ?? {})) config.set(key, value);
  return config;
};
afterEach(() => vi.useRealTimers());

it('shares in-flight mutations and retries failed operations', async () => {
  const cache = new HdfsRpcRetryCache(settings());
  let release;
  const waiting = new Promise(resolve => { release = resolve; });
  const operation = vi.fn(async id => { expect(id).toEqual({ clientId: context(1).clientId, callId: 1 }); await waiting; return bool(true); });
  const first = cache.execute(context(1), 'delete', operation);
  const second = cache.execute(context(1), 'delete', operation);
  await expect(cache.execute(context(1), 'rename', operation)).rejects.toThrow(/another method/);
  release();
  const [a, b] = await Promise.all([first, second]);
  expect(operation).toHaveBeenCalledOnce();
  a.fill(0);
  expect(b).toEqual(bool(true));
  expect(await cache.execute(context(1), 'delete', operation)).toEqual(bool(true));
  const failed = vi.fn().mockRejectedValueOnce(new Error('temporary')).mockResolvedValueOnce(Buffer.from('ok'));
  await expect(cache.execute(context(2), 'create', failed)).rejects.toThrow('temporary');
  expect(await cache.execute(context(2), 'create', failed)).toEqual(Buffer.from('ok'));
  expect(failed).toHaveBeenCalledTimes(2);
  const noChange = vi.fn().mockResolvedValueOnce(bool(false)).mockResolvedValueOnce(bool(true));
  expect(await cache.execute(context(3), 'rename', noChange)).toEqual(bool(false));
  expect(await cache.execute(context(3), 'rename', noChange)).toEqual(bool(true));
  expect(noChange).toHaveBeenCalledTimes(2);
});

it('restores responses and lazily retries a failed recovery', async () => {
  const cache = new HdfsRpcRetryCache(settings());
  const id = { clientId: context(4).clientId, callId: 4 };
  const factory = vi.fn().mockRejectedValueOnce(new Error('not ready')).mockResolvedValueOnce(Buffer.from('restored'));
  cache.restore(id, '*', factory);
  const fallback = vi.fn(async () => Buffer.from('unexpected'));
  await expect(cache.execute(context(4), 'setXAttr', fallback)).rejects.toThrow('not ready');
  expect(await cache.execute(context(4), 'setXAttr', fallback)).toEqual(Buffer.from('restored'));
  expect(await cache.execute(context(4), 'removeXAttr', fallback)).toEqual(Buffer.from('restored'));
  expect(factory).toHaveBeenCalledTimes(2);
  expect(fallback).not.toHaveBeenCalled();
  const response = Buffer.from('cached');
  cache.restore({ ...id, callId: 5 }, 'create', response);
  response.fill(0);
  expect(await cache.execute(context(5), 'create', fallback)).toEqual(Buffer.from('cached'));
});

it('expires and evicts completed entries and bypasses invalid IDs', async () => {
  vi.useFakeTimers({ toFake: ['performance'] });
  const cache = new HdfsRpcRetryCache(settings({
    'dfs.namenode.retrycache.expirytime.millis': '100', 'dfs.namenode.retrycache.heap.percent': '0.000000000001',
  }));
  const operation = vi.fn(async id => Buffer.from(id === undefined ? 'uncached' : String(id.callId)));
  for (let i = 0; i < 18; i++) await cache.execute(context(i), 'create', operation);
  expect(operation).toHaveBeenCalledTimes(18);
  await cache.execute(context(0), 'create', operation);
  expect(operation).toHaveBeenCalledTimes(19);
  await cache.execute(context(17), 'create', operation);
  expect(operation).toHaveBeenCalledTimes(19);
  vi.advanceTimersByTime(101);
  await cache.execute(context(17), 'create', operation);
  expect(operation).toHaveBeenCalledTimes(20);
  expect(await cache.execute({ ...context(1), clientId: Buffer.alloc(2) }, 'create', operation)).toEqual(Buffer.from('uncached'));
  expect(await cache.execute(context(-1), 'create', operation)).toEqual(Buffer.from('uncached'));
  const disabled = new HdfsRpcRetryCache(settings({ 'dfs.namenode.enable.retrycache': 'false' }));
  expect(await disabled.execute(context(1), 'create', operation)).toEqual(Buffer.from('uncached'));
  expect(() => new HdfsRpcRetryCache(settings({ 'dfs.namenode.retrycache.expirytime.millis': '0' }))).toThrow(RangeError);
  expect(() => new HdfsRpcRetryCache(settings({ 'dfs.namenode.retrycache.heap.percent': '2' }))).toThrow(RangeError);
});

it('reconstructs mutation results from edit records', () => {
  const rpc = { clientId: Buffer.alloc(16), callId: 5 };
  expect(isHdfsRetryableMutation('create')).toBe(true);
  expect(isHdfsRetryableMutation('getFileInfo')).toBe(false);
  expect(matchesHdfsRetryEdit('create', { kind: 'add' })).toBe(true);
  expect(matchesHdfsRetryEdit('create', { kind: 'delete' })).toBe(false);
  expect(matchesHdfsRetryEdit('unknown', { kind: 'add' })).toBe(false);
  expect(recoverHdfsRpc({ kind: 'delete' })).toBeUndefined();
  expect(recoverHdfsRpc({ kind: 'delete', rpc }).response).toEqual(bool(true));
  expect(recoverHdfsRpc({ kind: 'updateBlocks', rpc }).method).toBe('updatePipeline');
  expect(recoverHdfsRpc({ kind: 'symlink', rpc }).method).toBe('createSymlink');
  expect(recoverHdfsRpc({ kind: 'setXAttr', rpc }).method).toBe('*');
  expect(recoverHdfsRpc({ kind: 'addCacheDirective', rpc, info: {} })).toBeUndefined();
  const directive = recoverHdfsRpc({ kind: 'addCacheDirective', rpc, info: { id: 42n } });
  const reader = new ProtobufReader(directive.response);
  expect(reader.readInt64(reader.nextField())).toBe(42n);
  const snapshot = recoverHdfsRpc({ kind: 'createSnapshot', rpc, snapshotRoot: '/', snapshotName: 's1' });
  const snapshotReader = new ProtobufReader(snapshot.response);
  expect(snapshotReader.readString(snapshotReader.nextField())).toBe('/.snapshot/s1');
  expect(recoverHdfsRpc({ kind: 'other', rpc })).toBeUndefined();
});
