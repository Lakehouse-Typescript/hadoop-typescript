import { afterEach, expect, it, vi } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeBlockWriter } from '../src/hdfs/client/data-node-writer.js';
import { HdfsOutputStream } from '../src/hdfs/client/hdfs-output-stream.js';
import { HdfsSyncFlag } from '../src/hdfs/protocol/sync-flag.js';

const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
const block = (offset, id = 1n) => ({ blockPoolId: 'BP-stream', blockId: id, generationStamp: 10n,
  fileOffset: offset, numBytes: 0n, locations: [], blockToken: { identifier: Buffer.alloc(0), password: Buffer.alloc(0),
    kind: '', service: '' }, storageTypes: [], storageIds: [], corrupt: false });

function fixture(overrides = {}) {
  let id = 0n;
  const writers = [];
  const connect = vi.spyOn(HdfsDataNodeBlockWriter, 'connect').mockImplementation(async current => {
    let size = current.numBytes;
    const writer = {
      write: vi.fn(async bytes => { size += BigInt(bytes.length); }),
      flush: vi.fn(async () => {}), sync: vi.fn(async () => {}), close: vi.fn(),
      finish: vi.fn(async () => ({ ...current, numBytes: size })),
    };
    writers.push(writer);
    return writer;
  });
  const options = {
    fileId: 1n, blockSize: 8n, blockWriter: { clientName: 'writer', checksum, packetSize: 1024 },
    addBlock: vi.fn(async previous => block(previous === undefined ? 0n : previous.fileOffset + previous.numBytes, ++id)),
    fsync: vi.fn(async () => {}), abandonBlock: vi.fn(async () => {}), complete: vi.fn(async () => true),
    releaseLease: vi.fn(), completeRetries: 2, completeRetryDelayMs: 0, completeRetryMaxDelayMs: 0, ...overrides,
  };
  return { stream: new HdfsOutputStream(options), options, writers, connect };
}

afterEach(() => vi.restoreAllMocks());

it('flushes, ends blocks, and updates the visible length', async () => {
  const { stream, options, writers } = fixture();
  expect(stream.hasCapability('HFLUSH')).toBe(true);
  expect(stream.hasCapability('unknown')).toBe(false);
  await stream.write('abc');
  await stream.flush();
  await stream.hflush();
  await stream.hsync([HdfsSyncFlag.UPDATE_LENGTH]);
  expect(writers[0].flush).toHaveBeenCalledTimes(2);
  expect(writers[0].sync).toHaveBeenCalledOnce();
  expect(options.fsync).toHaveBeenLastCalledWith(3n);
  await stream.hsync([HdfsSyncFlag.END_BLOCK]);
  expect(writers[0].finish).toHaveBeenCalledWith(true);
  await stream.write('defghijkl');
  expect(stream.getPos()).toBe(12n);
  await stream.close();
  await stream.close();
  expect(options.complete).toHaveBeenCalledWith(expect.objectContaining({ fileOffset: 11n, numBytes: 1n }));
  await expect(stream.write('x')).rejects.toThrow(/closed/);
});

it('retries completion and exposes exhausted retries', async () => {
  const complete = vi.fn().mockResolvedValueOnce(false).mockResolvedValueOnce(false).mockResolvedValueOnce(true);
  const { stream } = fixture({ complete });
  await stream.close();
  expect(complete).toHaveBeenCalledTimes(3);
  const failed = fixture({ complete: vi.fn(async () => false), completeRetries: 0 }).stream;
  await expect(failed.close()).rejects.toThrow(/did not complete/);
});

it('abandons a failed block and reports cleanup failures', async () => {
  const abandoned = fixture();
  abandoned.connect.mockRejectedValueOnce(new Error('connection lost'));
  await expect(abandoned.stream.write('abc')).rejects.toThrow('connection lost');
  expect(abandoned.options.abandonBlock).toHaveBeenCalledOnce();
  expect(abandoned.options.complete).toHaveBeenCalledOnce();
  expect(abandoned.options.releaseLease).toHaveBeenCalledOnce();
  await expect(abandoned.stream.close()).rejects.toThrow('connection lost');

  const failed = fixture({ abandonBlock: vi.fn(async () => { throw new Error('abandon failed'); }),
    complete: vi.fn(async () => { throw new Error('completion failed'); }) });
  failed.connect.mockRejectedValueOnce('network failed');
  await expect(failed.stream.write('abc')).rejects.toMatchObject({ message: expect.stringContaining('valid file prefix'),
    cause: expect.any(AggregateError) });
  expect(failed.options.releaseLease).toHaveBeenCalledOnce();
});

it('aborts a live block and releases its lease even when abandonment fails', async () => {
  const { stream, options, writers } = fixture({ abandonBlock: vi.fn(async () => { throw new Error('abandon failed'); }) });
  await stream.write('abc');
  await expect(stream.abort()).rejects.toThrow('abandon failed');
  expect(writers[0].close).toHaveBeenCalledOnce();
  expect(options.releaseLease).toHaveBeenCalledOnce();
  await stream.abort();
});

it('requires recovery when an existing append pipeline fails', async () => {
  const existing = { ...block(0n), numBytes: 3n };
  const { stream, options, connect } = fixture({ initialPosition: 3n, appendBlock: existing,
    updateBlockForPipeline: vi.fn(async () => ({ ...existing, generationStamp: 11n })),
    updatePipeline: vi.fn(async () => {}),
  });
  connect.mockRejectedValueOnce(new Error('append unavailable'));
  await expect(stream.write('x')).rejects.toThrow(/requires lease recovery/);
  expect(options.abandonBlock).not.toHaveBeenCalled();
  expect(options.releaseLease).toHaveBeenCalledOnce();
});

it('validates stream options, buffer ranges, and sync flags', async () => {
  const { options, stream } = fixture({ fsync: undefined });
  for (const changes of [{ fileId: -1n }, { blockSize: 0n }, { initialPosition: -1n }, { completeRetries: -1 },
    { completeRetryDelayMs: -1 }, { completeRetryMaxDelayMs: -1 }, { appendBlock: block(0n) }]) {
    expect(() => new HdfsOutputStream({ ...options, ...changes })).toThrow();
  }
  expect(() => stream.write(Buffer.alloc(2), 1, 2)).toThrow(RangeError);
  expect(() => stream.hsync(['INVALID'])).toThrow(RangeError);
  await stream.write('abc');
  await stream.hflush();
  await expect(stream.hsync([HdfsSyncFlag.UPDATE_LENGTH])).rejects.toThrow(/fsync callback/);
  await stream.abort();
});

it('abandons blocks allocated at an incorrect offset', async () => {
  const { stream, options } = fixture({ addBlock: vi.fn(async () => block(5n)) });
  await expect(stream.write('a')).rejects.toThrow(/offset/);
  expect(options.abandonBlock).toHaveBeenCalledOnce();
});

it('abandons the block when final acknowledgements fail', async () => {
  for (const finish of ['close', 'full block', 'sync']) {
    const { stream, options, writers } = fixture();
    await stream.write('abc');
    writers[0].finish.mockRejectedValueOnce(new Error('acknowledgement lost'));
    const operation = finish === 'close' ? stream.close()
      : finish === 'full block' ? stream.write('defgh') : stream.hsync([HdfsSyncFlag.END_BLOCK]);
    await expect(operation).rejects.toThrow('acknowledgement lost');
    expect(writers[0].close).toHaveBeenCalledOnce();
    expect(options.abandonBlock).toHaveBeenCalledOnce();
    expect(options.complete).toHaveBeenCalledOnce();
    expect(options.releaseLease).toHaveBeenCalledOnce();
    await expect(stream.close()).rejects.toThrow('acknowledgement lost');
  }
});

it('cleans up when a live writer cannot flush or sync', async () => {
  for (const operation of ['flush', 'hflush', 'hsync']) {
    const { stream, options, writers } = fixture();
    await stream.write('abc');
    writers[0][operation === 'hsync' ? 'sync' : 'flush'].mockRejectedValueOnce(new Error('pipeline stopped'));
    await expect(stream[operation]()).rejects.toThrow('pipeline stopped');
    expect(writers[0].close).toHaveBeenCalledOnce();
    expect(options.abandonBlock).toHaveBeenCalledOnce();
    expect(options.releaseLease).toHaveBeenCalledOnce();
  }
});
