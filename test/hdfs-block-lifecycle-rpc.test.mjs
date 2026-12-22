import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { ProtobufWriter } from '../src/common/io/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { CLIENT_NAMENODE_PROTOCOL_NAME, CLIENT_NAMENODE_PROTOCOL_VERSION } from '../src/hdfs/client/name-node-client.js';
import { createDataNodeProtocolMethodHeader, DATA_NODE_PROTOCOL_NAME,
  encodeCommitBlockSynchronizationRequest } from '../src/hdfs/protocol/data-node-protocol.js';

it('checks block lifecycle requests and commits recovery over RPC', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-block-lifecycle-'));
  const configuration = new HdfsConfiguration();
  configuration.set('user.name', userInfo().username).set('dfs.replication', '1')
    .set('dfs.namenode.safemode.threshold-pct', '0').set('dfs.namenode.safemode.extension', '0');
  const pool = 'BP-lifecycle';
  const node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId: pool, configuration });
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: pool,
    host: '127.0.0.1', port: 0, dataNode: node, configuration });
  let client, clientRpc, dataRpc;
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    clientRpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port, protocolName: CLIENT_NAMENODE_PROTOCOL_NAME });
    dataRpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port, protocolName: DATA_NODE_PROTOCOL_NAME });
    const callClient = (methodName, request) => clientRpc.callProtobuf({ methodName,
      declaringClassProtocolName: CLIENT_NAMENODE_PROTOCOL_NAME, clientProtocolVersion: CLIENT_NAMENODE_PROTOCOL_VERSION }, request);
    const commit = request => dataRpc.callProtobuf(createDataNodeProtocolMethodHeader('commitBlockSynchronization'), request);

    for (const [method, message] of [['addBlock', /src or clientName/], ['complete', /src or clientName/],
      ['abandonBlock', /missing a required field/]]) {
      await expect(callClient(method, new ProtobufWriter().writeUInt32(99, 1).toBuffer())).rejects.toThrow(message);
    }
    await expect(commit(Buffer.alloc(0))).rejects.toThrow(/missing a required field/);

    const status = await client.create('/file', { blockSize: 4096n, replication: 1 }) ?? await client.getFileInfo('/file');
    const fileId = status.getFileId();
    const block = await client.addBlock('/file', { fileId });
    await expect(client.addBlock('/file', { fileId, previousBlock: { ...block, blockPoolId: 'BP-other' } }))
      .rejects.toThrow(/another HDFS block pool/);
    await expect(client.addBlock('/file', { fileId, previousBlock: block })).rejects.toThrow(/not finalized/);
    await expect(client.complete('/file', { fileId, lastBlock: block })).rejects.toThrow(/not finalized/);
    await expect(client.abandonBlock('/file', { ...block, blockPoolId: 'BP-other' }, { fileId }))
      .rejects.toThrow(/another HDFS block pool/);

    const recovery = { ...block, newGenerationStamp: block.generationStamp + 1n, newLength: 0n,
      closeFile: true, deleteBlock: false, targets: [] };
    await expect(commit(encodeCommitBlockSynchronizationRequest({ ...recovery, blockPoolId: 'BP-other' })))
      .rejects.toThrow(/another block pool/);
    await expect(commit(encodeCommitBlockSynchronizationRequest({ ...recovery, blockId: block.blockId + 1000000n })))
      .rejects.toThrow(/unavailable for synchronization/);
    const encoded = encodeCommitBlockSynchronizationRequest(recovery);
    await expect(commit(Buffer.concat([encoded, new ProtobufWriter().writeString(7, 'storage').toBuffer()])))
      .rejects.toThrow(/different number/);
    await commit(encoded);
    await commit(encoded);
    expect(await client.isFileClosed('/file')).toBe(true);
    expect((await client.getFileInfo('/file')).getLen()).toBe(0n);

    const cold = await client.create('/cold', { blockSize: 4096n, replication: 1, storagePolicy: 'COLD' })
      ?? await client.getFileInfo('/cold');
    await expect(client.addBlock('/cold', { fileId: cold.getFileId() })).rejects.toThrow(/No DataNode storage volumes/);
    expect(await client.complete('/cold', { fileId: cold.getFileId() })).toBe(true);
  } finally {
    clientRpc?.close(); dataRpc?.close(); client?.close();
    await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
