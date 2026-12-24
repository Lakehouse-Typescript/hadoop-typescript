import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import { createDataNodeProtocolMethodHeader, DATA_NODE_PROTOCOL_NAME, decodeVersionResponse, encodeBlockReportRequest,
  encodeRegisterDatanodeRequest, encodeVersionRequest, HdfsDataNodeReplicaState as State } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsNameNodeServer } from '../src/hdfs/server/name-node-server.js';

it('reconciles the last block only when live finalized replicas agree', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-finalized-'));
  const configuration = new HdfsConfiguration(), blockPoolId = 'BP-finalized', expiry = 60_000;
  for (const key of ['dfs.namenode.safemode.threshold-pct', 'dfs.namenode.safemode.extension']) configuration.set(key, '0');
  const server = new HdfsNameNodeServer({ namespaceDirectory: root, blockPoolId, configuration,
    host: '127.0.0.1', port: 0, dataNodeHeartbeatExpirationMs: expiry });
  const block = { blockId: 12n, generationStamp: 100n, numBytes: 0n, fileOffset: 0n, complete: false };
  const entry = { blockSize: 1024n, blocks: [block] };
  const replica = (numBytes = 512n, generationStamp = 100n, state = State.FINALIZED) =>
    ({ blockId: 12n, generationStamp, numBytes, state });
  const reconcile = (file = entry, minimum = 2) => server.findFinalizedLastBlock(file, minimum);
  const realNow = performance.now.bind(performance);
  let rpc, clockOffset = 0;
  const clock = vi.spyOn(performance, 'now').mockImplementation(() => realNow() + clockOffset);
  try {
    await server.listen();
    rpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port: server.getAddress().port, protocolName: DATA_NODE_PROTOCOL_NAME });
    const call = async (method, request) => (await rpc.callProtobuf(createDataNodeProtocolMethodHeader(method), request)).payload;
    const namespace = decodeVersionResponse(await call('versionRequest', encodeVersionRequest()));
    const reportNode = async (datanodeUuid, blocks) => {
      const info = { datanodeUuid, hostName: 'localhost', ipAddress: '127.0.0.1', xferPort: 1, infoPort: 0, ipcPort: 0 };
      await call('registerDatanode', encodeRegisterDatanodeRequest(info, namespace));
      await call('blockReport', encodeBlockReportRequest(info, blockPoolId, `DS-${datanodeUuid}`, blocks, namespace, HdfsStorageType.DISK));
    };
    expect(await reconcile({ ...entry, blocks: [] })).toBeUndefined();
    expect(await reconcile({ ...entry, blocks: [{ ...block, complete: true }] })).toBeUndefined();
    expect(await reconcile({ ...entry, blocks: [block, { ...block, blockId: 13n }] })).toBeUndefined();
    await reportNode('b', [replica()]);
    expect(await reconcile(entry, 1)).toMatchObject({ replicaCount: 1 });
    clockOffset += expiry + 1;
    await reportNode('a', [replica()]);
    await reportNode('c', [replica(512n, 99n)]);
    await reportNode('d', [replica(512n, 100n, State.RBW)]);
    expect(await reconcile()).toBeUndefined();
    await reportNode('e', [replica(500n)]);
    expect(await reconcile(entry, 1)).toBeUndefined();
    for (const uuid of ['c', 'd', 'e']) await reportNode(uuid, []);
    await reportNode('a', [replica(2048n)]);
    await reportNode('b', [replica(2048n)]);
    expect(await reconcile()).toBeUndefined();
    await reportNode('a', [replica()]);
    await reportNode('b', [replica()]);
    expect(await reconcile()).toEqual({ blockId: 12n, generationStamp: 100n, numBytes: 512n, replicaCount: 2 });
  } finally {
    clock.mockRestore(); rpc?.close(); await server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
