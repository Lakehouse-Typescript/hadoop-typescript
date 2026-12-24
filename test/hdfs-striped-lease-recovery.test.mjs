import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { FsPermission } from '../src/common/fs/index.js';
import { withHdfsCluster, waitFor } from './helpers/hdfs-test-cluster.mjs';

const cell = 1024 * 1024;
const data = Buffer.from(Array.from({ length: 4 * cell }, (_, index) => (index * 31 + (index >> 12)) & 255));
const settings = { 'dfs.namenode.lease-recheck-interval-ms': '200' };

/** Writes a file whose client disappears after its last block group and before it closes the file. */
async function writeUnclosed(cluster, path, bytes) {
  const writer = await cluster.connect();
  const output = await writer.createOutputStream(path, { blockSize: BigInt(2 * cell) });
  await output.write(bytes);
  writer.complete = async () => { throw new Error('writer stopped'); };
  await expect(output.close()).rejects.toThrow();
}

const withStripedDirectory = run => withHdfsCluster(async (cluster, client) => {
  await client.mkdirs('/ec', new FsPermission(0o755));
  await client.enableErasureCodingPolicy('XOR-2-1-1024k');
  await client.setErasureCodingPolicy('/ec', 'XOR-2-1-1024k');
  await run(cluster, client);
}, { dataNodes: 3, settings });

it('recovers the whole block group of an erasure-coded file', () => withStripedDirectory(async (cluster, client) => {
  for (const length of [100, cell, cell + 100, 2 * cell, 3 * cell + 7, 4 * cell]) {
    const path = `/ec/file-${length}`;
    await writeUnclosed(cluster, path, data.subarray(0, length));
    await waitFor(() => client.recoverLease(path));
    expect((await client.getFileInfo(path)).getLen()).toBe(BigInt(length));
    expect((await client.readRange(path)).equals(data.subarray(0, length))).toBe(true);
  }
}), 60_000);

it('keeps an erasure-coded file open while its length is uncertain', () => withStripedDirectory(async (cluster, client) => {
  await writeUnclosed(cluster, '/ec/file', data.subarray(0, cell + 100));
  const located = await client.getBlockLocations('/ec/file', 0n, BigInt(4 * cell));
  const group = (located.lastBlock ?? located.blocks.at(-1)).blockId;
  const stored = await Promise.all(cluster.nodes.map(node => node.getStoredBlock(group + 1n)));
  const missing = stored.findIndex(block => block !== undefined);
  expect(missing).toBeGreaterThanOrEqual(0);
  await cluster.nodes[missing].close();
  await cluster.stopNameNode();
  await cluster.startNameNode();
  for (let index = 0; index < 3; index += 1) {
    if (index === missing) continue;
    await cluster.nodes[index].close();
    await cluster.startDataNode(index);
  }
  const restarted = await cluster.connect();
  await waitFor(async () => (await restarted.getDatanodeStorageReport()).length === 2);
  expect(await restarted.recoverLease('/ec/file')).toBe(false);
  await sleep(1000);
  expect(await restarted.isFileClosed('/ec/file')).toBe(false);
  await cluster.startDataNode(missing);
  await waitFor(() => restarted.isFileClosed('/ec/file'));
  expect((await restarted.readRange('/ec/file')).equals(data.subarray(0, cell + 100))).toBe(true);
}), 60_000);

it('does not cut off an erasure-coded file whose block group is still being written', () => withStripedDirectory(async (cluster, client) => {
  const writer = await cluster.connect();
  const output = await writer.createOutputStream('/ec/open', { blockSize: BigInt(2 * cell) });
  output.on?.('error', () => {});
  await output.write(data.subarray(0, 2 * cell));
  await output.hflush();
  expect(await client.recoverLease('/ec/open')).toBe(false);
  await sleep(1500);
  expect(await client.isFileClosed('/ec/open')).toBe(false);
}), 40_000);
