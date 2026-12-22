import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { createDataNodeProtocolMethodHeader, DATA_NODE_PROTOCOL_NAME, decodeVersionResponse,
  encodeBlockReceivedAndDeletedRequest, encodeVersionRequest, HdfsDataNodeReplicaState,
  HdfsReceivedDeletedBlockStatus as Status } from '../src/hdfs/protocol/data-node-protocol.js';

it('keeps finalized replicas when incremental reports arrive out of order', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-report-order-'));
  const configuration = new HdfsConfiguration(), blockPoolId = 'BP-report-order';
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0' })) configuration.set(key, value);
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId,
    host: '127.0.0.1', port: 0, configuration });
  let dn, client, rpc;
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    dn = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId, configuration,
      nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 60_000 } });
    await dn.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    const output = await client.createOutputStream('/file', { replication: 1 });
    try { await output.write('reported data'); } finally { await output.close(); }
    const block = (await client.getBlockLocations('/file', 0n, 100n)).blocks[0];
    rpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port, protocolName: DATA_NODE_PROTOCOL_NAME });
    const version = await rpc.callProtobuf(createDataNodeProtocolMethodHeader('versionRequest'), encodeVersionRequest());
    const namespace = decodeVersionResponse(version.payload), volume = dn.getStorageVolumes()[0];
    const report = async (status, candidate = block) => rpc.callProtobuf(
      createDataNodeProtocolMethodHeader('blockReceivedAndDeleted'),
      encodeBlockReceivedAndDeletedRequest(dn.getInfo(), namespace, blockPoolId, [{
        storageUuid: volume.storageUuid, storageType: volume.storageType, blocks: [{ block: candidate, status }],
      }]),
    );
    const replicas = () => nn.getDataNodeStatuses().find(node => node.datanodeUuid === dn.getInfo().datanodeUuid).blocks;
    await report(Status.DELETED, { ...block, generationStamp: block.generationStamp - 1n });
    await report(Status.RECEIVING);
    await report(Status.RECEIVED, { ...block, generationStamp: block.generationStamp - 1n });
    expect(replicas()).toEqual([expect.objectContaining({ blockId: block.blockId,
      generationStamp: block.generationStamp, numBytes: block.numBytes })]);
    expect(replicas()[0].state ?? HdfsDataNodeReplicaState.FINALIZED).toBe(HdfsDataNodeReplicaState.FINALIZED);
    await report(Status.DELETED);
    expect(replicas()).toEqual([]);
    await report(Status.RECEIVING);
    expect(replicas()[0].state).toBe(HdfsDataNodeReplicaState.RBW);
    await report(Status.RECEIVED);
    expect(replicas()[0].state).toBe(HdfsDataNodeReplicaState.FINALIZED);
    expect((await client.readRange('/file')).toString()).toBe('reported data');
  } finally {
    rpc?.close(); client?.close(); await dn?.close(); await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
