import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { readDataNodeBlock, readDataNodeBlockChunks } from '../src/hdfs/client/data-node-reader.js';
import { HdfsDataNodeBlockWriter, validateHdfsDataNodeBlockWriterOptions } from '../src/hdfs/client/data-node-writer.js';
import { HdfsDataNodeServer } from '../src/hdfs/server/data-node-server.js';

const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
const token = { identifier: Buffer.alloc(0), password: Buffer.alloc(0), kind: '', service: '' };
const options = { clientName: 'writer', blockSize: 4096n, checksum, packetSize: 1024 };
const block = { blockPoolId: 'BP-client', blockId: 42n, generationStamp: 100n, numBytes: 0n,
  fileOffset: 0n, corrupt: false, blockToken: token, locations: [], storageTypes: [], storageIds: [] };

it('syncs buffered and empty writes and reads selected ranges from a DataNode', async () => {
  const root = await mkdtemp(join(tmpdir(), 'block-client-'));
  const node = new HdfsDataNodeServer({ dataDirectory: root, blockPoolId: block.blockPoolId, host: '127.0.0.1' });
  let writer;
  try {
    await node.listen();
    const located = { ...block, locations: [node.getInfo()] };
    writer = await HdfsDataNodeBlockWriter.connect(located, options);
    const bytes = Buffer.from(Array.from({ length: 1400 }, (_, index) => index % 251));
    await expect(writer.write(Buffer.alloc(4097))).rejects.toThrow(/block size/);
    await writer.write(bytes.subarray(0, 512));
    await writer.sync();
    await writer.write(bytes.subarray(512, 700));
    await writer.sync();
    await writer.write(bytes.subarray(700));
    const finalized = await writer.finish(true);
    expect(finalized.numBytes).toBe(1400n);
    await expect(writer.sync()).rejects.toThrow(/closed/);
    expect(await readDataNodeBlock(finalized, 117n, 900n, '127.0.0.1', node.getInfo().xferPort,
      { clientName: 'reader' })).toEqual(bytes.subarray(117, 1017));
    expect(await readDataNodeBlock(finalized, 512n, 512n, '127.0.0.1', node.getInfo().xferPort,
      { clientName: 'reader', verifyChecksum: false })).toEqual(bytes.subarray(512, 1024));
    for await (const chunk of readDataNodeBlockChunks(finalized, 0n, 1400n, '127.0.0.1', node.getInfo().xferPort,
      { clientName: 'reader' })) {
      expect(chunk.length).toBeGreaterThan(0);
      break;
    }
  } finally { writer?.close(); await node.close(); await rm(root, { recursive: true, force: true }); }
});

it('validates block client options before opening a connection', async () => {
  expect(() => validateHdfsDataNodeBlockWriterOptions({ ...options, clientName: '' })).toThrow(/source DataNode/);
  expect(() => validateHdfsDataNodeBlockWriterOptions({ ...options, blockSize: 0n })).toThrow(/block size/);
  expect(() => validateHdfsDataNodeBlockWriterOptions({ ...options, packetSize: 20 })).toThrow(/packet size/);
  expect(() => validateHdfsDataNodeBlockWriterOptions({ ...options, packetSize: 100 })).toThrow(/checksum chunk/);
  await expect(HdfsDataNodeBlockWriter.connect(block, options)).rejects.toThrow(/no DataNode/);
  await expect(HdfsDataNodeBlockWriter.connect({ ...block, corrupt: true, locations: [{}] }, options))
    .rejects.toThrow(/corrupt/);
  expect(await readDataNodeBlock(block, 0, 0, '', 0, { clientName: 'reader' })).toEqual(Buffer.alloc(0));
  await expect(readDataNodeBlock(block, 0, 1, 'localhost', 1, { clientName: 'reader' })).rejects.toThrow(/past block length/);
  const readable = { ...block, numBytes: 1n };
  await expect(readDataNodeBlock(readable, 0, 1, '', 1, { clientName: 'reader' })).rejects.toThrow(/host/);
  await expect(readDataNodeBlock(readable, 0, 1, 'localhost', 0, { clientName: 'reader' })).rejects.toThrow(/port/);
  await expect(readDataNodeBlock(readable, 0, 1, 'localhost', 1, { clientName: 'reader', maximumPacketSize: 0 }))
    .rejects.toThrow(/packet size limit/);
});
