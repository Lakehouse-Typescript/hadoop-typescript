import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsDataNodeBlockWriter } from '../src/hdfs/client/data-node-writer.js';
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
