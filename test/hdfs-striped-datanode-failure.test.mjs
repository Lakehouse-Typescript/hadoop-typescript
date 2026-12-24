import { expect, it } from 'vitest';
import { withHdfsCluster } from './helpers/hdfs-test-cluster.mjs';

const cellSize = 1024;
const bytes = length => Buffer.from(Array.from({ length }, (_, index) => (index * 7 + (index >> 8)) % 251));

async function useStripedDirectory(client) {
  const [{ policy }] = await client.addErasureCodingPolicies([
    { schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2 }, cellSize },
  ]);
  await client.enableErasureCodingPolicy(policy.name);
  await client.setErasureCodingPolicy('/', policy.name);
}

it('writes striped files while a DataNode that is still listed cannot be reached', () => withHdfsCluster(async (cluster, client) => {
  await useStripedDirectory(client);
  await cluster.nodes[0].close();
  const data = bytes(20_000);
  for (let index = 0; index < 4; index += 1) {
    await cluster.write(client, `/file${index}`, data, { blockSize: 4096 });
    expect(await client.readRange(`/file${index}`)).toEqual(data);
  }
}, { dataNodes: 6 }));

it.each([0, 4])('finishes a block group after the DataNode of cell %i dies', cell => withHdfsCluster(async (cluster, client) => {
  await useStripedDirectory(client);
  const data = bytes(40_000), half = 15_000;
  const output = await client.createOutputStream('/file', { blockSize: 8192 });
  await output.write(data.subarray(0, half));
  await output.flush();
  const { lastBlock } = await client.getBlockLocations('/file', 0n, 1n);
  const internalBlocks = await Promise.all(cluster.nodes.map(node => node.getStoredBlock(lastBlock.blockId + BigInt(cell))));
  await cluster.nodes[internalBlocks.findIndex(block => block !== undefined)].close();
  await output.write(data.subarray(half));
  await output.close();
  expect(await client.readRange('/file')).toEqual(data);
}, { dataNodes: 6 }));

it('lists every internal block of a file that is still being written', () => withHdfsCluster(async (cluster, client) => {
  await useStripedDirectory(client);
  const output = await client.createOutputStream('/file', { blockSize: 8192 });
  try {
    await output.write(bytes(6000));
    await output.flush();
    const { lastBlock, underConstruction } = await client.getBlockLocations('/file', 0n, 1n);
    expect(underConstruction).toBe(true);
    expect([...lastBlock.blockIndices]).toEqual([0, 1, 2, 3, 4]);
    for (const [index, { datanodeUuid }] of lastBlock.locations.entries()) {
      const node = cluster.nodes.find(candidate => candidate.getInfo().datanodeUuid === datanodeUuid);
      expect(await node.getStoredBlock(lastBlock.blockId + BigInt(index))).toBeDefined();
    }
  } finally { await output.close(); }
  expect(await client.readRange('/file')).toEqual(bytes(6000));
}, { dataNodes: 6 }));

it('reads any range while as many DataNodes are gone as there are parity cells', () => withHdfsCluster(async (cluster, client) => {
  await useStripedDirectory(client);
  // The last block group ends with a short stripe.
  const data = bytes(8192 * 3 + cellSize * 4 + 300);
  await cluster.write(client, '/file', data, { blockSize: 8192 });
  await cluster.nodes[0].close();
  await cluster.nodes[3].close();
  const boundaries = [0, 1, cellSize - 1, cellSize, 3 * cellSize - 1, 3 * cellSize, 8192 * 3 - 1, 8192 * 3,
    8192 * 3 + 3 * cellSize, data.length - 301, data.length - 300, data.length - 1];
  for (const start of boundaries) {
    for (const length of [1, 300, cellSize, 2 * cellSize + 1, data.length]) {
      const expected = data.subarray(start, start + length);
      expect((await client.readRange('/file', start, length)).equals(expected), `${length} bytes at ${start}`).toBe(true);
    }
  }
}, { dataNodes: 5 }));
