import { expect, it } from 'vitest';
import { decodeBlockReceivedAndDeletedRequest, HdfsDataNodeReplicaState } from '../src/hdfs/protocol/data-node-protocol.js';
import { waitFor, withHdfsCluster } from './helpers/hdfs-test-cluster.mjs';

const describeBlocks = blocks => blocks
  .map(({ blockId, generationStamp, numBytes, state = HdfsDataNodeReplicaState.FINALIZED }) => (
    `${blockId}:${generationStamp}:${numBytes}:${state}`)).sort();

/** Records the reports that reach the NameNode, and loses incremental ones while `lose` is set. */
function recordReports(nameNode) {
  const reports = { full: 0, incremental: [], lose: false };
  const { blockReport, blockReceivedAndDeleted } = nameNode;
  nameNode.blockReport = function report(request) { reports.full += 1; return blockReport.call(this, request); };
  nameNode.blockReceivedAndDeleted = async function report(request) {
    if (reports.lose) throw new Error('lost report');
    reports.incremental.push(decodeBlockReceivedAndDeletedRequest(request).reports.flatMap(({ blocks }) => blocks));
    return blockReceivedAndDeleted.call(this, request);
  };
  return reports;
}

const sameBlocks = async cluster => {
  const [known] = cluster.nameNode.getDataNodeStatuses();
  const stored = await cluster.nodes[0].listStoredBlocks();
  return JSON.stringify(describeBlocks(known.blocks)) === JSON.stringify(describeBlocks(stored));
};

it('reports only the replicas that changed', () => withHdfsCluster(async (cluster, client) => {
  const reports = recordReports(cluster.nameNode);
  for (let index = 0; index < 8; index += 1) await cluster.write(client, `/file${index}`, Buffer.alloc(2000 + index, index));
  await cluster.append(client, '/file0', Buffer.alloc(500, 9));
  await cluster.write(client, '/file1', Buffer.from('replaced'), { overwrite: true });
  await client.delete('/file2', false);
  await client.truncate('/file3', 700n);
  await waitFor(async () => await client.isFileClosed('/file3') && await sameBlocks(cluster));
  await waitFor(async () => (await cluster.nodes[0].listStoredBlocks()).length === 7);
  await waitFor(() => sameBlocks(cluster));
  expect(reports.full).toBe(0);
  expect(reports.incremental.length).toBeGreaterThan(8);
  expect(Math.max(...reports.incremental.map(blocks => blocks.length))).toBeLessThan(4);
  expect(await client.readRange('/file0')).toEqual(Buffer.concat([Buffer.alloc(2000, 0), Buffer.alloc(500, 9)]));
  expect((await client.readRange('/file1')).toString()).toBe('replaced');
  expect(await client.readRange('/file3')).toEqual(Buffer.alloc(700, 3));
}), 30_000);

it('sends everything again after a lost report and after a NameNode restart', () => withHdfsCluster(async (cluster, client) => {
  await cluster.write(client, '/kept', Buffer.from('kept'));
  await cluster.write(client, '/gone', Buffer.from('gone'));
  const reports = recordReports(cluster.nameNode);
  reports.lose = true;
  const written = cluster.write(client, '/late', Buffer.from('late'));
  await waitFor(() => reports.full > 0);
  reports.lose = false;
  await written;
  await waitFor(() => sameBlocks(cluster));
  expect((await client.readRange('/late')).toString()).toBe('late');

  await cluster.stopNameNode();
  await cluster.startNameNode();
  const again = await cluster.connect();
  await waitFor(async () => cluster.nameNode.getDataNodeStatuses().length === 1 && await sameBlocks(cluster));
  await again.delete('/gone', false);
  await waitFor(async () => (await cluster.nodes[0].listStoredBlocks()).length === 2 && await sameBlocks(cluster));
  for (const name of ['kept', 'late']) expect((await again.readRange(`/${name}`)).toString()).toBe(name);
}), 40_000);
