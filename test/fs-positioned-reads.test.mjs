import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import {
  FileSystemStatistics, FSDataInputStream, HadoopIOException, IllegalArgumentException, Path, RawLocalFileSystem,
} from '../src/common/fs/index.js';
import { EOFException, isIOException } from '../src/common/io/index.js';
import { isIOException as fromCatalog } from '../src/error-catalog.js';

function memoryStream(bytes, { chunkSize = bytes.length, start = 0n, length = start + BigInt(bytes.length) } = {}) {
  const readAt = vi.fn(async (buffer, position, offset, requested) => {
    const index = Number(position - start);
    if (index < 0) throw new Error('Read before data');
    const data = bytes.subarray(index, index + Math.min(chunkSize, requested));
    buffer.set(data, offset);
    return data.length;
  });
  const stats = new FileSystemStatistics('test');
  const input = new FSDataInputStream({ readAt, async close() {} }, length, stats);
  return { input, stats, readAt };
}

it('fills exact positioned reads across short reads with bigint offsets and a destination slice', async () => {
  const start = 2n ** 54n + 3n;
  const { input, readAt, stats } = memoryStream(Buffer.from('abcdefgh'), { start, chunkSize: 2 });
  input.seek(start + 1n);
  const target = Buffer.alloc(9, '.');
  await input.readFullyAt(target, start + 2n, 1, 5);
  expect(target.toString()).toBe('.cdefg...');
  expect(readAt.mock.calls.map(([, position]) => position)).toEqual([start + 2n, start + 4n, start + 6n]);
  expect(input.getPosBigInt()).toBe(start + 1n);
  expect(input.getLength()).toBe(start + 8n);
  expect(await input.available()).toBe(7);
  await expect(input.readFullyAt(target, start + 7n, 1, 3)).rejects.toThrow(/after 1 of 3/);
  expect(input.getPosBigInt()).toBe(start + 1n);
  expect(stats.snapshot().bytesRead).toBe(6n);
  await expect(input.readFullyAt(target, start, 8, 2)).rejects.toThrow(RangeError);
  await expect(input.readFullyAt(target, -1n)).rejects.toThrow(EOFException);
  await expect(input.readAt(target, -1n, 0, 0)).rejects.toThrow(EOFException);
  await input.close();
  await expect(input.readFullyAt(target, start)).rejects.toThrow(HadoopIOException);
  await expect(input.readVectored([])).rejects.toThrow(HadoopIOException);
});

it('merges close requests in file order, returns only requested bytes in caller order and counts the gap', async () => {
  const start = 2n ** 54n;
  const { input, readAt, stats } = memoryStream(Buffer.from('abcdefghijklmnop'), { start });
  const ranges = Object.freeze([
    { offset: start + 12n, length: 4 }, { offset: start + 3n, length: 2 }, { offset: start, length: 2 },
  ].map(Object.freeze));
  const data = await input.readVectored(ranges);
  expect(data.map(b => b.toString())).toEqual(['mnop', 'de', 'ab']);
  expect(readAt).toHaveBeenCalledTimes(1);
  expect(readAt.mock.calls[0].slice(1)).toEqual([start, 0, 16]);
  expect(stats.snapshot().bytesRead).toBe(16n);
  expect(input.getPosBigInt()).toBe(0n);
  expect(input.hasCapability('IN:READVECTORED')).toBe(true);
  expect(input.hasCapability('unknown')).toBe(false);
  expect(await input.readVectored([], { maxReadSize: 0 })).toEqual([]);
  expect(await input.readVectored([{ offset: start, length: 0 }, { offset: start + 16n, length: 0 }]))
    .toEqual([Buffer.alloc(0), Buffer.alloc(0)]);
  expect(readAt).toHaveBeenCalledTimes(1);
});

it('respects the gap threshold and merged size limit while retaining larger individual ranges', async () => {
  const { input, readAt } = memoryStream(Buffer.from('abcdefghijklmnopqrstuvwxyz'));
  const ranges = [{ offset: 0, length: 2 }, { offset: 3, length: 2 }, { offset: 5, length: 1 },
    { offset: 8, length: 1 }, { offset: 9, length: 8 }];
  const result = await input.readVectored(ranges, { minSeekSize: 2, maxReadSize: 5, concurrency: 1 });
  expect(result.map(b => b.toString())).toEqual(['ab', 'de', 'f', 'i', 'jklmnopq']);
  expect(readAt.mock.calls.map(([, pos, , size]) => [pos, size])).toEqual([[0n, 5], [5n, 1], [8n, 1], [9n, 8]]);
  readAt.mockClear();
  await input.readVectored(ranges, { maxReadSize: 0 });
  expect(readAt).toHaveBeenCalledTimes(ranges.length);
});

it('validates every range and the execution options before starting I/O', async () => {
  const { input, readAt } = memoryStream(Buffer.alloc(32));
  for (const [range, error] of [
    [null, IllegalArgumentException], [{ offset: -1n, length: 1 }, EOFException],
    [{ offset: Number.MAX_SAFE_INTEGER + 1, length: 2 }, EOFException],
    [{ offset: 31, length: 2 }, EOFException], [{ offset: 2, length: -1 }, IllegalArgumentException],
    [{ offset: 2, length: 1.5 }, IllegalArgumentException], [{ offset: 2, length: 2 ** 31 }, IllegalArgumentException],
    [{ offset: 9n, length: 4 }, IllegalArgumentException], [{ offset: 6, length: 4 }, IllegalArgumentException],
  ]) {
    await expect(input.readVectored([{ offset: 8, length: 2 }, range])).rejects.toThrow(error);
  }
  for (const options of [{ concurrency: 0 }, { concurrency: 1.2 }, { maxReadSize: -1 }, { minSeekSize: Infinity }]) {
    await expect(input.readVectored([{ offset: 1, length: 1 }], options)).rejects.toThrow(IllegalArgumentException);
  }
  expect(readAt).not.toHaveBeenCalled();
});

it('finishes merged ranges across short reads and omits the gap from the results', async () => {
  const { input, readAt } = memoryStream(Buffer.from('abcdefghij'), { chunkSize: 2 });
  const ranges = [{ offset: 5, length: 3 }, { offset: 1, length: 2 }];
  const data = await input.readVectored(ranges);
  expect(data.map(String)).toEqual(['fgh', 'bc']);
  expect(readAt.mock.calls.map(([, position]) => position)).toEqual([1n, 3n, 5n, 7n]);
  expect(input.getPos()).toBe(0);
  await input.close();
});

it.each([[1, true], [18, true], [18, false]])('stops retries on failure (length %i, delayed %s)', async (length, delayed) => {
  const failure = new Error('replica unavailable');
  const started = [], finished = [];
  const input = new FSDataInputStream({
    async readAt(_buffer, position) {
      started.push(position);
      if (position === 0n) {
        throw failure;
      }
      if (delayed) {
        await new Promise(resolve => setImmediate(resolve));
      }
      finished.push(position);
      return 1;
    },
    async close() {},
  }, BigInt(length + 2));
  const ranges = [{ offset: 0, length: 1 }, { offset: 1, length }, { offset: length + 1, length: 1 }];
  await expect(input.readVectored(ranges, { maxReadSize: 0, concurrency: 2 })).rejects.toBe(failure);
  expect(started).toEqual([0n, 1n]);
  expect(finished).toEqual([1n]);
  await input.close();
});

it('preserves caller cancellation while draining a failed vectored batch', async () => {
  const controller = new AbortController();
  const reason = new Error('cancel scan');
  const { input, readAt } = memoryStream(Buffer.from('abcdef'));
  readAt.mockRejectedValueOnce(new Error('replica unavailable')).mockImplementationOnce(async () => {
    await new Promise(resolve => setImmediate(resolve));
    controller.abort(reason);
    return 1;
  });
  const ranges = [0, 2, 4].map(offset => ({ offset, length: 2 }));
  const options = { signal: controller.signal, maxReadSize: 0, concurrency: 2 };
  await expect(input.readVectored(ranges, options)).rejects.toBe(reason);
  expect(readAt).toHaveBeenCalledTimes(2);
  await input.close();
});

it('cancels partial and queued ranges, then drains the other active reads', async () => {
  const controller = new AbortController();
  const reason = new Error('preview finished');
  const started = [], finished = [];
  const input = new FSDataInputStream({
    async readAt(_buffer, position) {
      started.push(position);
      await new Promise(resolve => setImmediate(resolve));
      finished.push(position);
      if (position === 0n) controller.abort(reason);
      return 1;
    },
    async close() {},
  }, 6n);
  const ranges = [0, 2, 4].map(offset => ({ offset, length: 2 }));
  const options = { signal: controller.signal, maxReadSize: 0, concurrency: 2 };
  await expect(input.readVectored(ranges, options)).rejects.toBe(reason);
  expect(finished).toEqual([0n, 2n]);
  await expect(input.readVectored(ranges, options)).rejects.toBe(reason);
  expect(started).toEqual([0n, 2n]);
  expect(input.getPos()).toBe(0);
  await input.close();
});

it('reports early EOF and invalid read counts from custom filesystems', async () => {
  const { input, readAt } = memoryStream(Buffer.from('ab'), { length: 4n });
  await expect(input.readVectored([{ offset: 0, length: 4 }])).rejects.toThrow(EOFException);
  for (const count of [NaN, 1.5, -2, 5]) {
    readAt.mockResolvedValueOnce(count);
    await expect(input.readFullyAt(Buffer.alloc(4), 0)).rejects.toThrow(/Invalid read result/);
  }
});

it('keeps simultaneous local batches and sequential reads independent', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hadoop-positioned-'));
  const fs = new RawLocalFileSystem();
  let input;
  try {
    const path = join(root, 'data');
    await writeFile(path, '0123456789abcdef');
    input = await fs.open(new Path(path));
    input.seek(6);
    const sequential = Buffer.alloc(3);
    const [first, second] = await Promise.all([
      input.readVectored([{ offset: 11, length: 5 }, { offset: 1, length: 3 }]),
      input.readVectored([{ offset: 3, length: 5 }]), input.readFully(sequential),
    ]);
    expect(first.map(b => b.toString())).toEqual(['bcdef', '123']);
    expect(second[0].toString()).toBe('34567');
    expect(sequential.toString()).toBe('678');
    expect(input.getPos()).toBe(9);
  } finally {
    await input?.close();
    await fs.close();
    await rm(root, { recursive: true, force: true });
  }
});

it('borrows a cursor-independent range source and fills short reads', async () => {
  const { input, readAt } = memoryStream(Buffer.from('abcdef'), { chunkSize: 1 });
  input.seek(4);
  const source = input.asRangeSource();
  expect(source.size).toBe(6);
  expect((await source.readRange(1, 3)).toString()).toBe('bcd');
  expect(input.getPosBigInt()).toBe(4n);
  expect(await source.readRange(6, 0)).toHaveLength(0);
  await expect(source.readRange(5, 2)).rejects.toBeInstanceOf(IllegalArgumentException);
  await expect(source.readRange(0.5, 1)).rejects.toBeInstanceOf(IllegalArgumentException);
  expect(readAt).toHaveBeenCalledTimes(3);
  await input.close();
  await expect(source.readRange(0, 0)).rejects.toBeInstanceOf(HadoopIOException);
});

it('shares immutable file metadata across readers while isolating their buffers and cursor', async () => {
  const { input, readAt, stats } = memoryStream(Buffer.from('PAR1abcdefooter!'));
  input.seek(5);
  const source = input.asRangeFile({ cacheBytes: 12 });
  expect(source.size).toBe(16);
  const header = await source.read(0, 4);
  const footer = await source.readRange(8, 8);
  header.fill(0);
  footer.fill(0);
  expect((await source.readRange(0, 4)).toString()).toBe('PAR1');
  const tail = await source.read(10, 6);
  expect(tail.toString()).toBe('ooter!');
  tail.fill(0);
  expect((await source.readRange(8, 8)).toString()).toBe('efooter!');
  expect(input.getPos()).toBe(5);
  expect(readAt).toHaveBeenCalledTimes(2);
  expect(stats.snapshot().bytesRead).toBe(12n);
  const reason = new Error('cancel cached read');
  await expect(source.read(0, 4, AbortSignal.abort(reason))).rejects.toBe(reason);
  await expect(source.readRange(13, 4)).rejects.toBeInstanceOf(IllegalArgumentException);
  await input.close();
  await expect(source.readRange(0, 4)).rejects.toBeInstanceOf(HadoopIOException);
});

it('keeps the header when a larger footer covers previously cached ranges', async () => {
  const { input, readAt } = memoryStream(Buffer.from('PAR1metadataPAR1'));
  const source = input.asRangeFile({ cacheBytes: 16 });
  await source.read(0, 4);
  await source.read(8, 4);
  await source.read(12, 4);
  await source.read(4, 12);
  expect((await source.readRange(0, 4)).toString()).toBe('PAR1');
  expect((await source.readRange(8, 8)).toString()).toBe('dataPAR1');
  expect(readAt).toHaveBeenCalledTimes(4);
  await input.close();
});

it('does not evict other ranges when a smaller pending read finishes inside a cached range', async () => {
  const { input, readAt } = memoryStream(Buffer.from('PAR1dataPAR1'));
  const source = input.asRangeFile({ cacheBytes: 12 });
  await source.read(0, 4);
  readAt.mockImplementationOnce(async buffer => {
    await new Promise(resolve => setImmediate(resolve));
    return buffer.write('PAR1');
  });
  const trailer = source.read(8, 4);
  expect((await source.readRange(4, 8)).toString()).toBe('dataPAR1');
  expect((await trailer).toString()).toBe('PAR1');
  expect((await source.read(0, 4)).toString()).toBe('PAR1');
  expect((await source.read(4, 8)).toString()).toBe('dataPAR1');
  expect(readAt).toHaveBeenCalledTimes(3);
  await input.close();
});

it('bounds per-source data and metadata and keeps the default live', async () => {
  const bytes = Buffer.from('abcdefgh');
  const { input, readAt } = memoryStream(bytes);
  for (const cacheBytes of [-1, 0.5, 2 ** 53]) {
    expect(() => input.asRangeSource({ cacheBytes })).toThrow(IllegalArgumentException);
  }
  const source = input.asRangeSource({ cacheBytes: 4 });
  await source.readRange(0, 2);
  await source.readRange(2, 2);
  await source.readRange(0, 1); // Keep the first entry hot.
  await source.readRange(4, 2);
  await source.readRange(0, 8); // Larger than the budget, so it bypasses the cache.
  await source.readRange(0, 2);
  await source.readRange(2, 2);
  expect(readAt.mock.calls.map(([, position]) => position)).toEqual([0n, 2n, 4n, 0n, 2n]);
  const live = input.asRangeSource();
  expect((await live.readRange(0, 2)).toString()).toBe('ab');
  bytes[0] = 122;
  expect((await live.readRange(0, 2)).toString()).toBe('zb');
  await input.close();

  const tiny = memoryStream(Buffer.alloc(65));
  const many = tiny.input.asRangeSource({ cacheBytes: 128 });
  for (let i = 0; i < 65; i++) await many.readRange(i, 1);
  await many.readRange(64, 1);
  await many.readRange(0, 1);
  expect(tiny.readAt).toHaveBeenCalledTimes(66);
  await tiny.input.close();
});

it('publishes cached ranges only after a complete, successful read', async () => {
  const { input, readAt } = memoryStream(Buffer.from('abc'), { chunkSize: 1 });
  const source = input.asRangeSource({ cacheBytes: 8 });
  readAt.mockResolvedValueOnce(1).mockResolvedValueOnce(0);
  await expect(source.readRange(0, 3)).rejects.toThrow(EOFException);
  expect((await source.readRange(0, 3)).toString()).toBe('abc');
  expect((await source.readRange(1, 2)).toString()).toBe('bc');
  expect(readAt).toHaveBeenCalledTimes(5);
  await input.close();
});

it('stops between partial reads and preserves exact bigint access on large streams', async () => {
  const large = memoryStream(Buffer.of(1), { length: 2n ** 53n }).input;
  expect(() => large.asRangeSource()).toThrow(IllegalArgumentException);
  await large.close();
  const controller = new AbortController();
  const { input, readAt } = memoryStream(Buffer.of(1, 2));
  const source = input.asRangeSource();
  const reason = new Error('stop');
  readAt.mockImplementationOnce(async () => { controller.abort(reason); return 1; });
  await expect(source.readRange(0, 2, controller.signal)).rejects.toBe(reason);
  await expect(source.readRange(0, 1, controller.signal)).rejects.toBe(reason);
  expect(readAt).toHaveBeenCalledTimes(1);
  await input.close();
});

it('matches both file and stream exceptions through the public I/O guard', () => {
  expect(isIOException).toBe(fromCatalog);
  expect(isIOException(new EOFException('short read'))).toBe(true);
  expect(isIOException(new HadoopIOException('closed'))).toBe(true);
  expect(isIOException(new IllegalArgumentException('invalid offset'))).toBe(false);
});

it('preserves cancellation when the positioned read itself fails', async () => {
  const controller = new AbortController();
  const reason = new Error('stop');
  const { input, readAt } = memoryStream(Buffer.of(1));
  readAt.mockImplementationOnce(async () => {
    controller.abort(reason);
    throw new Error('transport stopped');
  });
  await expect(input.asRangeSource().readRange(0, 1, controller.signal)).rejects.toBe(reason);
  await input.close();
});
