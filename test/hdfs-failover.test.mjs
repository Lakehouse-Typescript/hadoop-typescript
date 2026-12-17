import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsPermission } from '../src/common/fs/index.js';
import { ProtobufWriter } from '../src/common/io/index.js';
import { HdfsNameNodeClient, HdfsNameNodeFailoverClient, HdfsNameNodeServer, CLIENT_NAMENODE_PROTOCOL_NAME } from '../src/hdfs/index.js';

it('fails over after a NameNode disconnects and when the first endpoint is unavailable', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-failover-'));
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username,
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.client.failover.random.order': 'false', 'dfs.client.failover.sleep.base.millis': '0',
    'dfs.client.failover.max.attempts': '2',
  })) config.set(key, value);
  const servers = [0, 1].map(i => new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn' + i),
    blockPoolId: 'BP-failover', host: '127.0.0.1', port: 0, configuration: config }));
  let client, second, transport;
  try {
    await Promise.all(servers.map(server => server.listen()));
    const endpoints = servers.map(server => ({ host: '127.0.0.1', port: server.getAddress().port }));
    const options = { ...endpoints[0], failoverEndpoints: endpoints, nameserviceId: 'cluster', configuration: config };
    client = await HdfsNameNodeClient.connect(options);
    await client.mkdirs('/first', FsPermission.getDirDefault());
    const other = await HdfsNameNodeClient.connect({ ...endpoints[1], configuration: config });
    try { await other.mkdirs('/second', FsPermission.getDirDefault()); } finally { other.close(); }
    await servers[0].close();
    expect(await client.getFileInfo('/second')).toBeDefined();
    expect(await client.getFileInfo('/first')).toBeUndefined();
    second = await HdfsNameNodeClient.connect(options);
    expect(await second.getFileInfo('/second')).toBeDefined();
    transport = await HdfsNameNodeFailoverClient.connect({ endpoints, nameserviceId: 'cluster',
      protocolName: CLIENT_NAMENODE_PROTOCOL_NAME, configuration: config, rpcOptions: endpoints[0] });
    await expect(transport.callProtobuf({ methodName: 'getFileInfo', declaringClassProtocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
      clientProtocolVersion: 1n }, new ProtobufWriter().writeString(1, '/').toBuffer(), { callId: -1 })).rejects.toThrow();
    await expect(HdfsNameNodeFailoverClient.connect({ endpoints: [], nameserviceId: 'cluster',
      protocolName: CLIENT_NAMENODE_PROTOCOL_NAME, configuration: config, rpcOptions: endpoints[0] })).rejects.toThrow();
  } finally {
    client?.close(); second?.close(); transport?.close();
    await Promise.allSettled(servers.map(server => server.close())); await rm(root, { recursive: true, force: true });
  }
}, 30_000);
