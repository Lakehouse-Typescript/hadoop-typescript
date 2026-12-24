import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { HdfsConfiguration } from '../../src/common/config/index.js';
import { HadoopRpcClient } from '../../src/common/ipc/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer } from '../../src/hdfs/index.js';
import { CLIENT_NAMENODE_PROTOCOL_NAME, CLIENT_NAMENODE_PROTOCOL_VERSION } from '../../src/hdfs/client/name-node-client.js';
import { createDataNodeProtocolMethodHeader, DATA_NODE_PROTOCOL_NAME, decodeVersionResponse,
  encodeBlockReceivedAndDeletedRequest, encodeVersionRequest } from '../../src/hdfs/protocol/data-node-protocol.js';

const blockPoolId = 'BP-test';

/** Runs a NameNode and DataNodes that can be stopped and started again on the same directories. */
export async function withHdfsCluster(run, { dataNodes = 1, settings = {} } = {}) {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-cluster-'));
  const configuration = new HdfsConfiguration();
  for (const [name, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.blocksize': '1048576', 'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'hadoop.user.group.static.mapping.overrides': 'alice=users;mallory=other', ...settings })) configuration.set(name, value);
  const nodes = [], clients = [];
  let nameNode, port = 0;
  const cluster = {
    configuration, nodes, root,
    get nameNode() { return nameNode; },
    async startNameNode() {
      nameNode = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId, host: '127.0.0.1', port, configuration });
      await nameNode.listen();
      port = nameNode.getAddress().port;
    },
    async stopNameNode() {
      for (const client of clients.splice(0)) client.close();
      await nameNode.close();
    },
    async startDataNode(index) {
      nodes[index] = new HdfsDataNodeServer({ dataDirectory: join(root, `dn${index}`), blockPoolId, configuration,
        nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
      await nodes[index].listen();
    },
    async connect(effectiveUser = userInfo().username) {
      const client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration, userInfo: { effectiveUser } });
      clients.push(client);
      return client;
    },
    /** Sends a ClientProtocol request as another client would write it, and returns the response bytes. */
    async call(methodName, request) {
      const rpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port, protocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
        userInfo: { effectiveUser: userInfo().username } });
      try {
        return (await rpc.callProtobuf({ methodName, declaringClassProtocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
          clientProtocolVersion: CLIENT_NAMENODE_PROTOCOL_VERSION }, request)).payload;
      } finally { rpc.close(); }
    },
    /** Reports a replica in the name of a DataNode, whether or not it stores one. */
    async report(index, block, status) {
      const rpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port, protocolName: DATA_NODE_PROTOCOL_NAME });
      try {
        const version = await rpc.callProtobuf(createDataNodeProtocolMethodHeader('versionRequest'), encodeVersionRequest());
        const { storageUuid, storageType } = nodes[index].getStorageVolumes()[0];
        await rpc.callProtobuf(createDataNodeProtocolMethodHeader('blockReceivedAndDeleted'), encodeBlockReceivedAndDeletedRequest(
          nodes[index].getInfo(), decodeVersionResponse(version.payload), blockPoolId,
          [{ storageUuid, storageType, blocks: [{ block, status }] }],
        ));
      } finally { rpc.close(); }
    },
    async write(client, path, data, options) {
      const output = await client.createOutputStream(path, options);
      await output.write(data);
      await output.close();
    },
    async append(client, path, data) {
      const output = await client.appendOutputStream(path);
      await output.write(data);
      await output.close();
    },
  };
  try {
    await cluster.startNameNode();
    for (let index = 0; index < dataNodes; index += 1) await cluster.startDataNode(index);
    const client = await cluster.connect();
    await waitFor(async () => (await client.getDatanodeStorageReport()).length === dataNodes);
    await run(cluster, client);
  } finally {
    for (const client of clients) client.close();
    for (const node of nodes) await node.close().catch(() => undefined);
    await nameNode?.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
}

export async function waitFor(condition, timeoutMs = 12_000) {
  const deadline = Date.now() + timeoutMs;
  while (!await condition()) {
    if (Date.now() > deadline) throw new Error('Timed out while waiting for the HDFS test cluster');
    await sleep(25);
  }
}
