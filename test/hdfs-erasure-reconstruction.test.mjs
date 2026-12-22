import { afterEach, expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { ChecksumException } from '../src/common/io/index.js';
import { HdfsDataNodeBlockWriter } from '../src/hdfs/client/data-node-writer.js';
import { reconstructHdfsErasureCodingBlocks } from '../src/hdfs/client/erasure-coding-recovery.js';
import { HDFS_SYSTEM_ERASURE_CODING_POLICIES } from '../src/hdfs/protocol/erasure-coding-policy.js';
import { encodeHdfsErasureCodingStripe } from '../src/hdfs/protocol/erasure-coding-codec.js';

const sourceReads = vi.hoisted(() => ({ shards: [], calls: [], closed: [], controller: undefined }));
vi.mock('../src/hdfs/client/data-node-reader.js', async original => ({
  ...await original(),
  async *readDataNodeBlockChunks(block, offset, length, _host, _port, options) {
    const source = options.clientName && block.locations[0].datanodeUuid;
    const index = Number(block.blockId & 15n);
    sourceReads.calls.push(source);
    try {
      if (sourceReads.controller) { sourceReads.controller.abort(new Error('cancelled')); throw new Error('read stopped'); }
      if (source === 'damaged') throw new ChecksumException('checksum failed', offset);
      yield sourceReads.shards[index].subarray(Number(offset), Number(offset + length));
    } finally { sourceReads.closed.push(source); }
  },
}));

const policy = { ...HDFS_SYSTEM_ERASURE_CODING_POLICIES.find(p => p.name === 'RS-3-2-1024k'), cellSize: 1024 };
const node = id => ({ ipAddress: '127.0.0.1', hostName: 'localhost', datanodeUuid: id, xferPort: 1, infoPort: 2, ipcPort: 3 });
function fixture() {
  const configuration = new HdfsConfiguration();
  configuration.setInt('dfs.bytes-per-checksum', 512);
  configuration.setInt('dfs.datanode.ec.reconstruction.stripedread.buffer.size', 512);
  const data = [Buffer.alloc(1024, 7), Buffer.alloc(512, 11), Buffer.alloc(0)];
  const encoded = encodeHdfsErasureCodingStripe(policy, data);
  sourceReads.shards = [...encoded.dataShards, ...encoded.parityShards];
  sourceReads.calls.length = 0; sourceReads.closed.length = 0; sourceReads.controller = undefined;
  const request = { blockPoolId: 'BP-reconstruction', blockId: 0x8000000000000040n, generationStamp: 10n, numBytes: 1536n,
    policy, sources: [{ index: 1, info: node('data') }, { index: 3, info: node('damaged') }, { index: 3, info: node('replica') }],
    targets: [{ index: 0, info: node('target'), storageUuid: 'disk', storageType: 1 }] };
  const chunks = [];
  const writer = { write: vi.fn(async chunk => { chunks.push(Buffer.from(chunk)); }),
    getBytesWritten: () => BigInt(Buffer.concat(chunks).length), finish: vi.fn(async () => {}), close: vi.fn() };
  vi.spyOn(HdfsDataNodeBlockWriter, 'connect').mockResolvedValue(writer);
  return { configuration, request, writer, chunks, data };
}

afterEach(() => vi.restoreAllMocks());

it('reconstructs from an alternate replica when a checksum report fails', async () => {
  const { configuration, request, writer, chunks, data } = fixture();
  const report = vi.fn(async () => { throw new Error('report unavailable'); });
  const warning = vi.spyOn(console, 'warn').mockImplementation(() => {});
  await reconstructHdfsErasureCodingBlocks(request, configuration, node('source'), undefined, undefined, report);
  expect(Buffer.concat(chunks)).toEqual(data[0]);
  expect(sourceReads.calls.filter(id => id === 'damaged')).toHaveLength(1);
  expect(report).toHaveBeenCalledOnce();
  expect(warning).toHaveBeenCalledOnce();
  expect(writer.finish).toHaveBeenCalledOnce();
  expect(writer.close).toHaveBeenCalledOnce();
});

it('closes readers and writers when reconstruction is cancelled or incomplete', async () => {
  const { configuration, request, writer } = fixture();
  const controller = new AbortController();
  sourceReads.controller = controller;
  await expect(reconstructHdfsErasureCodingBlocks(request, configuration, node('source'), undefined, controller.signal))
    .rejects.toThrow('cancelled');
  expect(sourceReads.closed.length).toBeGreaterThan(0);
  sourceReads.controller = undefined;
  writer.getBytesWritten = () => 0n;
  await expect(reconstructHdfsErasureCodingBlocks(request, configuration, node('source'))).rejects.toThrow(/did not complete/);
  expect(writer.close).toHaveBeenCalledOnce();
  expect(writer.finish).not.toHaveBeenCalled();
});

it('validates reconstruction settings and target lengths', async () => {
  const { configuration, request } = fixture();
  await expect(reconstructHdfsErasureCodingBlocks({ ...request, targets: [{ ...request.targets[0], index: 2 }] },
    configuration, node('source'))).rejects.toThrow(/Invalid HDFS reconstruction target/);
  configuration.setInt('dfs.datanode.ec.reconstruction.stripedread.buffer.size', 0);
  await expect(reconstructHdfsErasureCodingBlocks(request, configuration, node('source'))).rejects.toThrow(/buffer size/);
  configuration.set('dfs.checksum.type', 'unsupported');
  await expect(reconstructHdfsErasureCodingBlocks(request, configuration, node('source'))).rejects.toThrow(/checksum type/);
});
