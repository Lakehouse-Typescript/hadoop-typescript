import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { CLIENT_NAMENODE_PROTOCOL_NAME, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

it('returns the original mutation results after replaying the NameNode edit log', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-retry-replay-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username,
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0' })) configuration.set(key, value);
  const user = { name: userInfo().username, groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
  const clientId = Buffer.alloc(16, 7);
  const id = callId => ({ clientId, callId });
  const definitions = [{ schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2 }, cellSize: 2048 }];
  let server, client, rpc;
  try {
    const ns = new HdfsNamespace(root, { configuration });
    await ns.initialize();
    await ns.mkdirs('/data', { createParent: true, permission: 0o755, owner: user.name, group: 'supergroup' }, user);
    const created = await ns.withRpcRetry(id(1), 'create', () => ns.createFile('/data/file', {
      createParent: true, overwrite: false, permission: 0o644, owner: user.name, group: 'supergroup',
      replication: 1, blockSize: 1024n, clientName: 'writer', clientMachine: 'localhost',
    }, user));
    const { block } = await ns.addBlock('/data/file', 'writer', undefined, user);
    expect((await ns.complete('/data/file', 'writer', { ...block, numBytes: 100n }, user)).result).toBe(true);
    await ns.withRpcRetry(id(2), 'append', () => ns.append('/data/file', 'writer', user, 'localhost', true));
    expect((await ns.complete('/data/file', 'writer', undefined, user)).result).toBe(true);
    const policies = await ns.withRpcRetry(id(3), 'addErasureCodingPolicies', () => ns.addErasureCodingPolicies(definitions));
    await ns.sync();

    server = new HdfsNameNodeServer({ namespaceDirectory: root, blockPoolId: 'BP-retry-replay',
      host: '127.0.0.1', port: 0, configuration });
    await server.listen();
    rpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port: server.getAddress().port,
      protocolName: CLIENT_NAMENODE_PROTOCOL_NAME, configuration, clientId });
    const callIds = { create: 1, append: 2, addErasureCodingPolicies: 3 };
    client = HdfsNameNodeClient.fromTransport({ configuration, effectiveUser: user.name,
      tokenEndpoint: { host: '127.0.0.1', port: server.getAddress().port }, transport: {
        callProtobuf: (header, request, options) => rpc.callProtobuf(header, request,
          { ...options, callId: callIds[header.methodName], retryCount: 0 }),
        close() { rpc.close(); },
      } });
    expect((await client.create('/data/file', { overwrite: false, replication: 1, blockSize: 1024 })).getFileId())
      .toBe(created.entry.fileId);
    const appended = await client.append('/data/file', { newBlock: true });
    expect(appended.fileStatus.getFileId()).toBe(created.entry.fileId);
    expect(appended.lastBlock.blockId).toBe(block.blockId);
    expect(await client.addErasureCodingPolicies(definitions)).toEqual(policies);
  } finally {
    client?.close(); rpc?.close(); await server?.close(); await rm(root, { recursive: true, force: true });
  }
}, 40_000);
