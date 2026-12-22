import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsDataNodeReplicaState as State } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsNameNodeServer } from '../src/hdfs/server/name-node-server.js';

it('reconciles the last block only when live finalized replicas agree', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-finalized-'));
  const server = new HdfsNameNodeServer({ namespaceDirectory: root, blockPoolId: 'BP-finalized' });
  const block = { blockId: 12n, generationStamp: 100n, numBytes: 0n, fileOffset: 0n, complete: false };
  const entry = { blockSize: 1024n, blocks: [block] };
  const replica = (numBytes = 512n, generationStamp = 100n, state = State.FINALIZED) =>
    ({ blockId: 12n, generationStamp, numBytes, state });
  const node = (datanodeUuid, blocks, live = true) => ({ datanodeUuid, blocks, live });
  let nodes = [];
  server.getDataNodeStatuses = () => nodes;
  const reconcile = (file = entry, minimum = 2) => server.findFinalizedLastBlock(file, minimum);
  try {
    expect(await reconcile({ ...entry, blocks: [] })).toBeUndefined();
    expect(await reconcile({ ...entry, blocks: [{ ...block, complete: true }] })).toBeUndefined();
    expect(await reconcile({ ...entry, blocks: [block, { ...block, blockId: 13n }] })).toBeUndefined();
    nodes = [node('a', [replica()]), node('b', [replica()], false), node('c', [replica(512n, 99n)]),
      node('d', [replica(512n, 100n, State.RBW)])];
    expect(await reconcile()).toBeUndefined();
    nodes.push(node('e', [replica(500n)]));
    expect(await reconcile()).toBeUndefined();
    nodes = [node('a', [replica(2048n)]), node('b', [replica(2048n)])];
    expect(await reconcile()).toBeUndefined();
    nodes = [node('a', [replica()]), node('b', [replica()])];
    expect(await reconcile()).toEqual({ blockId: 12n, generationStamp: 100n, numBytes: 512n, replicaCount: 2 });
  } finally { await server.close(); await rm(root, { recursive: true, force: true }); }
});
