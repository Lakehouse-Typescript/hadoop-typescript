import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { HdfsDataNodeServer, HdfsNameNodeServer } from '../src/hdfs/index.js';
import {
  DATA_NODE_LIFELINE_PROTOCOL_NAME, DATA_NODE_LIFELINE_PROTOCOL_VERSION, DATA_NODE_PROTOCOL_NAME,
  createDataNodeProtocolMethodHeader, decodeVersionResponse, encodeSendHeartbeatRequest, encodeVersionRequest,
} from '../src/hdfs/protocol/data-node-protocol.js';

it.each(['invalid', 'localhost', '127.0.0.1:1234/path', '127.0.0.1:1234?query=1'])(
  'validates lifeline RPC address %s', address => {
    const configuration = new HdfsConfiguration();
    configuration.set('dfs.namenode.lifeline.rpc-address', address);
    expect(() => new HdfsNameNodeServer({ namespaceDirectory: '/tmp/hdfs-lifeline-config',
      blockPoolId: 'BP-lifeline', configuration })).toThrow(/lifeline RPC address/);
  },
);

it('accepts a live DataNode heartbeat on the dedicated lifeline listener', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-lifeline-'));
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.namenode.lifeline.rpc-address', '127.0.0.1:0');
  configuration.set('dfs.namenode.lifeline.rpc-bind-host', '127.0.0.1');
  configuration.set('dfs.namenode.safemode.threshold-pct', '0');
  configuration.set('dfs.namenode.safemode.extension', '0');
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-lifeline',
    host: '127.0.0.1', port: 0, configuration });
  let node, main, lifeline;
  try {
    await nn.listen();
    const port = nn.getAddress().port, address = nn.getLifelineAddress();
    expect(address.port).not.toBe(port);
    node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId: 'BP-lifeline', configuration,
      nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 60_000 } });
    await node.listen();
    main = await HadoopRpcClient.connect({ host: '127.0.0.1', port, protocolName: DATA_NODE_PROTOCOL_NAME });
    const version = await main.callProtobuf(createDataNodeProtocolMethodHeader('versionRequest'), encodeVersionRequest());
    const namespace = decodeVersionResponse(version.payload);
    lifeline = await HadoopRpcClient.connect({ host: '127.0.0.1', port: address.port,
      protocolName: DATA_NODE_LIFELINE_PROTOCOL_NAME });
    const heartbeat = encodeSendHeartbeatRequest(node.getInfo(), await node.getStorageReports(), namespace,
      { xceiverCount: 2, xmitsInProgress: 1, cacheCapacity: 0n, cacheUsed: 0n });
    const response = await lifeline.callProtobuf({ methodName: 'sendLifeline',
      declaringClassProtocolName: DATA_NODE_LIFELINE_PROTOCOL_NAME,
      clientProtocolVersion: DATA_NODE_LIFELINE_PROTOCOL_VERSION }, heartbeat);
    expect(response.payload.length).toBe(0);
    expect(nn.getDataNodeStatuses()[0]).toMatchObject({ xceiverCount: 2, xmitsInProgress: 1, live: true });
  } finally {
    lifeline?.close(); main?.close(); await node?.close(); await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
