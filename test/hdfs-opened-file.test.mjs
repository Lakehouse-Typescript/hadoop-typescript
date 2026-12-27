import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsDataNodeBlockWriter } from '../src/hdfs/client/data-node-writer.js';
import * as blockReader from '../src/hdfs/client/data-node-reader.js';
import { HdfsFileSystem } from '../src/hdfs/index.js';
import { waitFor, withHdfsCluster } from './helpers/hdfs-test-cluster.mjs';
import { checksum } from './helpers/data-transfer-client.mjs';

const blockSize = 4096;
const bytes = (length, seed) => Buffer.from(Array.from({ length }, (_, index) => (index * 7 + seed) % 251));
// One block per lookup, so that a stream has to ask the NameNode again while it reads.
const settings = { 'dfs.blocksize': String(blockSize), 'dfs.client.read.prefetch.size': '1' };

function openFileSystem(cluster) {
  const { port } = cluster.nameNode.getAddress();
  return new HdfsFileSystem(cluster.configuration, new HadoopUri('hdfs', `127.0.0.1:${port}`, '/'));
}

async function readBytes(input, length) {
  const data = Buffer.alloc(length);
  await input.readFully(data);
  return data;
}

it('never mixes a file with the one that replaced it', () => withHdfsCluster(async (cluster, client) => {
  const old = bytes(3 * blockSize, 1), fs = openFileSystem(cluster);
  try {
    await cluster.write(client, '/file', old);
    const input = await fs.open(new Path('/file'));
    expect(await readBytes(input, blockSize)).toEqual(old.subarray(0, blockSize));
    await cluster.write(client, '/file', bytes(3 * blockSize, 2));
    await expect(readBytes(input, blockSize)).rejects.toThrow(/file .*\/file was replaced or deleted while it was being read/);
    await input.close();
  } finally { await fs.close(); }
}, { settings }));

it('keeps reading a file after it is renamed', () => withHdfsCluster(async (cluster, client) => {
  const data = bytes(3 * blockSize, 3), fs = openFileSystem(cluster);
  try {
    await cluster.write(client, '/before', data);
    const input = await fs.open(new Path('/before'));
    expect(await readBytes(input, 100)).toEqual(data.subarray(0, 100));
    await client.rename('/before', '/after');
    await cluster.write(client, '/before', bytes(3 * blockSize, 4));
    expect(await readBytes(input, data.length - 100)).toEqual(data.subarray(100));
    await input.close();
  } finally { await fs.close(); }
}, { settings }));

it('pins the file identified during path resolution through the first location lookup', () => withHdfsCluster(async (cluster, client) => {
  const original = bytes(blockSize * 3, 13);
  await cluster.write(client, '/table', original);
  const status = await client.getFileInfo('/table');
  await client.rename('/table', '/previous');
  await cluster.write(client, '/table', bytes(original.length, 14));
  const session = client.createReadSession('/table', { status });
  try {
    expect(await session.readAt(0, 8)).toEqual(original.subarray(0, 8));
    expect(await session.readAt(blockSize, 8)).toEqual(original.subarray(blockSize, blockSize + 8));
  } finally { await session.close(); }
}, { settings }));

it('keeps the original EOF when fetching a middle block after an append', () => withHdfsCluster(async (cluster, client) => {
  const original = bytes(3 * blockSize + 70, 15);
  await cluster.write(client, '/log', original);
  const session = client.createReadSession('/log');
  try {
    expect(await session.getLength()).toBe(BigInt(original.length));
    await cluster.append(client, '/log', bytes(100, 16));
    expect(await session.readAt(blockSize + 1, 8)).toEqual(original.subarray(blockSize + 1, blockSize + 9));
    expect(await session.readAt(original.length - 8, 50)).toEqual(original.subarray(-8));
    expect(await session.readAt(original.length, 1)).toHaveLength(0);
    expect(await session.getLength()).toBe(BigInt(original.length));
    expect(await client.readRange('/log', original.length)).toEqual(bytes(100, 16));
  } finally { await session.close(); }
}, { settings }));

it('uses configured DataNode addresses and timeouts with per-read overrides', () => withHdfsCluster(async (cluster, client) => {
  await cluster.write(client, '/file', Buffer.from('read me'));
  const located = await client.getBlockLocations('/file', 0, 1);
  const block = located.blocks[0];
  const location = { ...block.locations[0], hostName: 'reader.example', ipAddress: '192.0.2.1' };
  const replica = { ...block, locations: [location] };
  const lookup = vi.spyOn(client, 'getBlockLocations').mockResolvedValue({ ...located, blocks: [replica], lastBlock: replica });
  const read = vi.spyOn(blockReader, 'readDataNodeBlock').mockResolvedValue(Buffer.from('read me'));
  const session = client.createReadSession('/file');
  try {
    await session.readAt(0, 7);
    await client.readRange('/file', 0, 7, { useDataNodeHostname: false, dataNodeSocketTimeoutMs: 1250 });
    expect(read.mock.calls.map(args => [args[3], args[5].socketTimeoutMs]))
      .toEqual([['reader.example', 8750], ['192.0.2.1', 1250]]);
  } finally { await session.close(); read.mockRestore(); lookup.mockRestore(); }
}, { settings: { ...settings, 'dfs.client.use.datanode.hostname': 'true', 'dfs.client.socket-timeout': '8750' } }));

it('looks a block up again when its DataNode comes back on another port', () => withHdfsCluster(async (cluster, client) => {
  const data = bytes(3000, 5);
  await cluster.write(client, '/file', data);
  const session = client.createReadSession('/file');
  expect(await session.readAt(0, 1000)).toEqual(data.subarray(0, 1000));
  const { xferPort } = cluster.nodes[0].getInfo();
  await cluster.nodes[0].close();
  await cluster.startDataNode(0);
  expect(cluster.nodes[0].getInfo().xferPort).not.toBe(xferPort);
  await waitFor(async () => (await client.getBlockLocations('/file', 0n, 1n)).blocks[0].locations
    .some(node => node.xferPort !== xferPort));
  expect(await session.readAt(1000, 2000)).toEqual(data.subarray(1000));
  await session.close();
}, { settings }));

it('shows a growing file to the readers that open it again', () => withHdfsCluster(async (cluster, client) => {
  const data = bytes(2 * blockSize + 700, 6), fs = openFileSystem(cluster);
  try {
    const output = await client.createOutputStream('/log');
    await output.write(data.subarray(0, 700));
    await output.hflush();
    const input = await fs.open(new Path('/log'));
    await output.write(data.subarray(700));
    await output.hflush();
    expect(await readBytes(input, 700)).toEqual(data.subarray(0, 700));
    expect(await input.read(Buffer.alloc(1))).toBe(-1);
    const reopened = await fs.open(new Path('/log'));
    expect(await readBytes(reopened, data.length)).toEqual(data);
    await output.close();
    for (const stream of [input, reopened]) await stream.close();
  } finally { await fs.close(); }
}, { settings }));

it('reads flushed data after its writer disappears', () => withHdfsCluster(async (cluster, client) => {
  const data = bytes(1700, 7);
  await client.create('/crashed');
  const block = await client.addBlock('/crashed');
  const writer = await HdfsDataNodeBlockWriter.connect(block, {
    clientName: 'crashed-writer', blockSize: BigInt(blockSize), checksum, packetSize: 1200 });
  await writer.write(data);
  await writer.flush();
  writer.close();
  // The DataNodes notice the closed connection a moment later.
  for (let attempt = 0; attempt < 5; attempt += 1) {
    expect(await client.readRange('/crashed')).toEqual(data);
    await sleep(20);
  }
}, { dataNodes: 2, settings: { ...settings, 'dfs.replication': '2' } }));

it('reads consistent data while a writer extends the same checksum chunk', () => withHdfsCluster(async (cluster, client) => {
  const data = bytes(3000, 8);
  const output = await client.createOutputStream('/busy');
  await output.write(data.subarray(0, 1));
  await output.hflush();
  let written = 1, writing = true;
  const write = (async () => {
    while (written < data.length) {
      const next = Math.min(written + 97, data.length);
      await output.write(data.subarray(written, next));
      await output.hflush();
      written = next;
    }
    await output.close();
  })().finally(() => { writing = false; });
  const read = async () => {
    while (writing) {
      const flushed = written;
      const current = await client.readRange('/busy');
      expect(current.length).toBeGreaterThanOrEqual(flushed);
      expect(current).toEqual(data.subarray(0, current.length));
    }
  };
  await Promise.all([write, read(), read()]);
  expect(await client.readRange('/busy')).toEqual(data);
}, { dataNodes: 2, settings: { ...settings, 'dfs.replication': '2' } }));
