import { afterEach, expect, it, vi } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeBlockWriter, HdfsPipelineException } from '../src/hdfs/client/data-node-writer.js';
import { HdfsStripedOutputStream } from '../src/hdfs/client/hdfs-striped-output-stream.js';
import { HDFS_SYSTEM_ERASURE_CODING_POLICIES } from '../src/hdfs/protocol/erasure-coding-policy.js';

const policy = { ...HDFS_SYSTEM_ERASURE_CODING_POLICIES.find(p => p.schema.codecName === 'xor'), cellSize: 1024 };
const token = { identifier: Buffer.alloc(0), password: Buffer.alloc(0), kind: '', service: '' };
const group = offset => ({ blockPoolId: 'BP-striped', blockId: 0x8000000000000040n, generationStamp: 10n,
  fileOffset: offset, numBytes: 0n, blockIndices: Buffer.from([0, 1, 2]), blockToken: token,
  locations: [0, 1, 2].map(i => ({ ipAddress: '127.0.0.1', hostName: 'localhost', datanodeUuid: String(i),
    xferPort: i + 1, infoPort: 1, ipcPort: 1 })), storageTypes: [], storageIds: [], corrupt: false });
function fixture({ connectFailure, writeFailure, finishFailure, ...overrides } = {}) {
  const writers = [];
  vi.spyOn(HdfsDataNodeBlockWriter, 'connect').mockImplementation(async block => {
    const index = Number(block.blockId & 0xfn);
    if (index === connectFailure) throw new Error('connect failed');
    const writer = { write: vi.fn(async () => { if (index === writeFailure) throw new Error('write failed'); }),
      finish: vi.fn(async () => { if (index === finishFailure) throw new Error('finish failed'); return block; }),
      flush: vi.fn(async () => {}), close: vi.fn() };
    writers.push({ index, writer });
    return writer;
  });
  const options = { fileId: 1n, blockSize: 2048n, policy,
    blockWriter: { clientName: 'writer', checksum: new DataChecksum(ChecksumType.CRC32C, 512), packetSize: 1024 },
    addBlock: vi.fn(async () => group(0n)), abandonBlock: vi.fn(async () => {}), complete: vi.fn(async () => true),
    releaseLease: vi.fn(), completeRetries: 1, completeRetryDelayMs: 0, completeRetryMaxDelayMs: 0, ...overrides };
  return { stream: new HdfsStripedOutputStream(options), options, writers };
}
afterEach(() => vi.restoreAllMocks());

it.each([{ connectFailure: 2 }, { writeFailure: 2 }, { finishFailure: 2 }])(
  'finishes data when a parity writer fails %o', async failure => {
    const { stream, options, writers } = fixture(failure);
    await stream.write(Buffer.alloc(1600, 7));
    await stream.flush();
    await stream.hflush();
    await stream.hsync();
    expect(stream.hasCapability('hflush')).toBe(false);
    await stream.close();
    await stream.close();
    expect(stream.getPos()).toBe(1600n);
    expect(options.complete).toHaveBeenCalledWith(expect.objectContaining({ numBytes: 1600n }));
    expect(writers.filter(({ index }) => index < 2).every(({ writer }) => writer.finish.mock.calls.length === 1)).toBe(true);
  });

it.each([{ connectFailure: 0 }, { writeFailure: 0 }, { finishFailure: 0 }])(
  'abandons a group when a data writer fails %o', async failure => {
    const { stream, options } = fixture(failure);
    if ('finishFailure' in failure) {
      await stream.write(Buffer.alloc(100));
      await expect(stream.close()).rejects.toThrow(/finalize every data block/);
    } else {
      await expect(stream.write(Buffer.alloc(100))).rejects.toThrow(/failed|data-cell writer/);
    }
    expect(options.abandonBlock).toHaveBeenCalledOnce();
    expect(options.complete).toHaveBeenCalledOnce();
  });

it('reports group allocation and cleanup failures', async () => {
  const invalid = group(3n);
  const { stream, options } = fixture({ addBlock: async () => invalid,
    abandonBlock: async () => { throw new Error('abandon failed'); }, complete: async () => false });
  await expect(stream.write('x')).rejects.toMatchObject({
    message: expect.stringContaining('valid file prefix'), cause: expect.any(AggregateError),
  });
});

it('rejects missing data cells and releases a lease when abort fails', async () => {
  const missing = { ...group(0n), blockIndices: Buffer.from([0, 2]), locations: group(0n).locations.slice(0, 2) };
  const first = fixture({ addBlock: async () => missing });
  await expect(first.stream.write('x')).rejects.toThrow(/every data block/);
  const second = fixture({ abandonBlock: vi.fn(async () => { throw new Error('abandon failed'); }) });
  await second.stream.write('x');
  await expect(second.stream.abort()).rejects.toThrow('abandon failed');
  expect(second.options.releaseLease).toHaveBeenCalledOnce();
  await second.stream.abort();
});

it('validates options and retries completion', async () => {
  const { stream, options } = fixture({ complete: vi.fn().mockResolvedValueOnce(false).mockResolvedValueOnce(true) });
  for (const change of [{ fileId: -1n }, { blockSize: 0n }, { initialPosition: -1n }, { blockSize: 1000n },
    { completeRetries: -1 }, { completeRetryDelayMs: -1 }, { completeRetryMaxDelayMs: -1 }]) {
    expect(() => new HdfsStripedOutputStream({ ...options, ...change })).toThrow();
  }
  expect(() => stream.write(Buffer.alloc(1), 1, 1)).toThrow(RangeError);
  await stream.close();
  expect(options.complete).toHaveBeenCalledTimes(2);
  await expect(stream.hflush()).rejects.toThrow(/closed/);
});

it('asks for another block group without the DataNode that could not be reached', async () => {
  const { stream, options, writers } = fixture();
  const connect = HdfsDataNodeBlockWriter.connect.getMockImplementation();
  HdfsDataNodeBlockWriter.connect.mockImplementationOnce(async () => { throw new HdfsPipelineException('refused', 0); })
    .mockImplementation(connect);
  await stream.write(Buffer.alloc(100, 1));
  await stream.close();
  expect(options.addBlock.mock.calls.map(([, excluded]) => excluded.map(node => node.datanodeUuid))).toEqual([[], ['0']]);
  expect(options.abandonBlock).toHaveBeenCalledOnce();
  expect(writers.slice(0, 2).every(({ writer }) => writer.close.mock.calls.length === 1)).toBe(true);
  expect(options.complete).toHaveBeenCalledWith(expect.objectContaining({ numBytes: 100n }));
});

it('gives up a block group and its lease when too few DataNodes are left', async () => {
  const { stream, options, writers } = fixture();
  await stream.write(Buffer.alloc(2048, 1));
  const fail = async () => { throw new HdfsPipelineException('connection lost', 0); };
  writers.find(({ index }) => index === 0).writer.finish.mockImplementation(fail);
  writers.find(({ index }) => index === 2).writer.finish.mockImplementation(fail);
  await expect(stream.close()).rejects.toThrow(/Too many DataNodes failed|finalize every data block/);
  expect(options.releaseLease).toHaveBeenCalledOnce();
});
