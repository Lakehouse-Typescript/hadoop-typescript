import { mkdir, mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { readDataNodeBlock } from '../src/hdfs/client/data-node-reader.js';
import { HdfsDataNodeBlockWriter } from '../src/hdfs/client/data-node-writer.js';
import { HdfsDataNodeServer } from '../src/hdfs/server/data-node-server.js';

it('recovers a persistent cache and reads the block after its cache file disappears', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-persistent-cache-'));
  const cache = join(root, 'cache'), dataDirectory = join(root, 'data');
  await mkdir(cache);
  const config = new HdfsConfiguration();
  config.set('dfs.datanode.pmem.cache.dirs', cache);
  const options = { dataDirectory, blockPoolId: 'BP-persistent', host: '127.0.0.1', configuration: config };
  const token = { identifier: Buffer.alloc(0), password: Buffer.alloc(0), kind: '', service: '' };
  const block = { blockPoolId: options.blockPoolId, blockId: 42n, generationStamp: 100n, numBytes: 0n,
    fileOffset: 0n, corrupt: false, blockToken: token, locations: [], storageTypes: [], storageIds: [] };
  const bytes = Buffer.from('persistent cache data '.repeat(60));
  let node = new HdfsDataNodeServer(options), writer;
  try {
    await node.listen();
    writer = await HdfsDataNodeBlockWriter.connect({ ...block, locations: [node.getInfo()] }, {
      clientName: 'writer', blockSize: 4096n, checksum: new DataChecksum(ChecksumType.CRC32C, 512), packetSize: 1024,
    });
    await writer.write(bytes);
    const finalized = await writer.finish(true);
    node.applyCacheCommand({ action: 'CACHE', blockPoolId: options.blockPoolId, blockIds: [block.blockId] });
    for (let i = 0; i < 250 && node.getCacheState().blockIds.length === 0; i++) await sleep(20);
    expect(node.getCacheState().blockIds).toEqual([block.blockId]);
    await node.close();
    node = new HdfsDataNodeServer(options);
    await node.listen();
    expect(node.getCacheState().blockIds).toEqual([block.blockId]);
    const files = (await readdir(cache, { recursive: true, withFileTypes: true })).filter(entry => entry.isFile());
    expect(files).toHaveLength(1);
    await rm(join(files[0].parentPath, files[0].name));
    const actual = await readDataNodeBlock(finalized, 0n, BigInt(bytes.length), '127.0.0.1', node.getInfo().xferPort,
      { clientName: 'reader' });
    expect(actual).toEqual(bytes);
    expect(node.getCacheState().blockIds).toEqual([]);
  } finally {
    writer?.close();
    await node.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
