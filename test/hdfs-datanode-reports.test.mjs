import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { CLIENT_NAMENODE_PROTOCOL_NAME, CLIENT_NAMENODE_PROTOCOL_VERSION } from '../src/hdfs/client/name-node-client.js';
import { DATA_NODE_PROTOCOL_NAME, HdfsDataNodeErrorCode, createDataNodeProtocolMethodHeader,
  decodeVersionResponse, encodeRegisterDatanodeRequest, encodeVersionRequest } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsDataNodeReportType } from '../src/hdfs/protocol/data-node-report.js';

it('tracks reported disk failures and missing block statistics', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-reports-'));
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.namenode.safemode.threshold-pct', '0');
  configuration.set('dfs.namenode.safemode.extension', '0');
  const blockPoolId = 'BP-reports';
  const server = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId,
    host: '127.0.0.1', port: 0, configuration });
  const nodes = [];
  const infoLog = vi.spyOn(console, 'info').mockImplementation(() => {});
  const warnLog = vi.spyOn(console, 'warn').mockImplementation(() => {});
  let client, dataRpc, clientRpc;
  try {
    await server.listen();
    const port = server.getAddress().port;
    for (let i = 0; i < 2; i++) {
      const node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn' + i), blockPoolId, configuration,
        nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 60_000 } });
      nodes.push(node);
      await node.listen();
    }
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    for (let i = 0; i < 100 && (await client.getDatanodeStorageReport(HdfsDataNodeReportType.LIVE)).length < 2; i++) {
      await sleep(50);
    }
    expect(await client.getDatanodeStorageReport(HdfsDataNodeReportType.LIVE)).toHaveLength(2);
    for (const [path, replication] of [['/replicated', 2], ['/single', 1]]) {
      const output = await client.createOutputStream(path, { replication, blockSize: 1024 });
      try { await output.write('reported blocks'); } finally { await output.close(); }
    }
    dataRpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port, protocolName: DATA_NODE_PROTOCOL_NAME });
    clientRpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port, protocolName: CLIENT_NAMENODE_PROTOCOL_NAME });
    const version = await dataRpc.callProtobuf(createDataNodeProtocolMethodHeader('versionRequest'), encodeVersionRequest());
    const namespace = decodeVersionResponse(version.payload);
    const report = async (node, code) => {
      const registration = encodeRegisterDatanodeRequest(node.getInfo(), namespace);
      const fields = new ProtobufWriter().writeUInt32(2, code).writeString(3, 'disk status').toBuffer();
      await dataRpc.callProtobuf(createDataNodeProtocolMethodHeader('errorReport'), Buffer.concat([registration, fields]));
    };
    const stats = async () => {
      const response = await clientRpc.callProtobuf({ methodName: 'getFsStats',
        declaringClassProtocolName: CLIENT_NAMENODE_PROTOCOL_NAME, clientProtocolVersion: CLIENT_NAMENODE_PROTOCOL_VERSION },
      Buffer.alloc(0));
      const reader = new ProtobufReader(response.payload);
      const values = new Map();
      for (let field = reader.nextField(); field !== null; field = reader.nextField()) values.set(field.fieldNumber, reader.readUInt64(field));
      return values;
    };
    await report(nodes[0], HdfsDataNodeErrorCode.NOTIFY);
    await report(nodes[0], HdfsDataNodeErrorCode.DISK_ERROR);
    expect(infoLog).toHaveBeenCalled();
    expect(warnLog).toHaveBeenCalled();
    expect((await stats()).get(4)).toBe(0n);
    await report(nodes[0], HdfsDataNodeErrorCode.FATAL_DISK_ERROR);
    expect(await client.getDatanodeStorageReport(HdfsDataNodeReportType.LIVE)).toHaveLength(1);
    expect((await stats()).get(4)).toBe(1n);
    await report(nodes[1], HdfsDataNodeErrorCode.FATAL_DISK_ERROR);
    expect(await client.getDatanodeStorageReport(HdfsDataNodeReportType.DEAD)).toHaveLength(2);
    const missing = await stats();
    expect(missing.get(6)).toBe(2n);
    expect(missing.get(7)).toBe(1n);
  } finally {
    dataRpc?.close(); clientRpc?.close(); client?.close();
    await Promise.allSettled(nodes.map(node => node.close()));
    await server.close(); await rm(root, { recursive: true, force: true });
    infoLog.mockRestore(); warnLog.mockRestore();
  }
}, 60_000);
