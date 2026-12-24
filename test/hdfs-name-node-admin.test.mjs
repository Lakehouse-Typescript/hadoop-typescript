import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { SafeModeAction } from '../src/hdfs/protocol/safe-mode.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { HdfsNameNodeClient } from '../src/hdfs/client/name-node-client.js';
import { HdfsDataNodeServer } from '../src/hdfs/server/data-node-server.js';
import { HdfsNameNodeServer } from '../src/hdfs/server/name-node-server.js';

const protocolName = 'org.apache.hadoop.hdfs.protocol.ClientProtocol';
const accessDenied = { remoteClassName: 'org.apache.hadoop.security.AccessControlException',
  message: expect.stringContaining('Access denied for user alice. Superuser privilege is required') };

/** Reads the fields of a message, with all values of a field in one list. */
function fieldsOf(data) {
  const fields = {};
  const reader = new ProtobufReader(data);
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    (fields[field.fieldNumber] ??= []).push(field.wireType === 0 ? reader.readUInt64(field) : reader.readBytes(field));
  }
  return fields;
}

const text = (values = []) => values.map(String);

/** Runs a NameNode, and gives the test clients of a superuser and of the user `alice`. */
async function withNameNode(settings, dataNodes, test) {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-admin-'));
  const configuration = new HdfsConfiguration();
  for (const [name, value] of Object.entries({ 'dfs.replication': '1', 'dfs.blocksize': '1048576',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0', ...settings })) configuration.set(name, value);
  const blockPoolId = 'BP-admin';
  const server = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId, configuration, host: '127.0.0.1', port: 0 });
  const closing = [];
  try {
    await server.listen();
    const address = { host: '127.0.0.1', port: server.getAddress().port };
    for (let index = 0; index < dataNodes; index += 1) {
      const node = new HdfsDataNodeServer({ dataDirectory: join(root, `dn${index}`), blockPoolId, configuration, host: '127.0.0.1', port: 0,
        nameNode: { ...address, heartbeatIntervalMs: 50 } });
      closing.push(() => node.close());
      await node.listen();
    }
    const connect = async (effectiveUser) => {
      const client = await HdfsNameNodeClient.connect({ ...address, configuration, userInfo: { effectiveUser } });
      const rpc = await HadoopRpcClient.connect({ ...address, protocolName, configuration, userInfo: { effectiveUser } });
      closing.unshift(() => client.close(), () => rpc.close());
      const call = async (methodName, request = new ProtobufWriter()) => fieldsOf((await rpc.callProtobuf(
        { methodName, declaringClassProtocolName: protocolName, clientProtocolVersion: 1n }, request.toBuffer())).payload);
      return { client, call };
    };
    const superuser = await connect(userInfo().username);
    await vi.waitFor(async () => expect(await superuser.client.getDatanodeStorageReport()).toHaveLength(dataNodes), { timeout: 10_000 });
    await test(superuser, await connect('alice'));
  } finally {
    for (const close of closing) await close();
    await server.close();
    await rm(root, { recursive: true, force: true });
  }
}

async function writeFile(client, path, data) {
  const output = await client.createOutputStream(path);
  await output.write(data);
  await output.close();
}

it('reports missing blocks and lists their files', () => withNameNode({ 'dfs.namenode.max-corrupt-file-blocks-returned': '1' }, 1, async ({ client, call }, alice) => {
  for (const path of ['/data/one', '/data/two', '/good']) await writeFile(client, path, Buffer.alloc(100, 1));
  const stats = async () => ({ total: await call('getFsStats'), replicated: await call('getFsReplicatedBlockStats') });
  await vi.waitFor(async () => expect((await stats()).replicated).toMatchObject({ 1: [0n], 2: [0n], 3: [0n], 4: [0n] }));
  expect(await call('getFsECBlockGroupStats')).toEqual({ 1: [0n], 2: [0n], 3: [0n], 4: [0n], 5: [0n], 6: [0n] });

  for (const path of ['/data/one', '/data/two']) await client.reportBadBlocks((await client.getBlockLocations(path, 0n, 1n)).blocks);
  const { total, replicated } = await stats();
  expect(total).toMatchObject({ 4: [0n], 5: [2n], 6: [2n], 7: [2n] });
  expect(replicated).toEqual({ 1: [0n], 2: [2n], 3: [2n], 4: [2n], 5: [0n], 6: [0n], 7: [0n] });

  const list = async (path, cookie) => {
    const request = new ProtobufWriter().writeString(1, path);
    if (cookie !== undefined) request.writeString(2, cookie);
    const page = fieldsOf((await call('listCorruptFileBlocks', request))[1][0]);
    return { files: text(page[1]), cookie: text(page[2])[0] };
  };
  const first = await list('/');
  const second = await list('/', first.cookie);
  expect([...first.files, ...second.files].toSorted()).toEqual(['/data/one', '/data/two']);
  expect((await list('/', second.cookie)).files).toEqual([]);
  expect((await list('/good')).files).toEqual([]);
  await expect(alice.call('listCorruptFileBlocks', new ProtobufWriter().writeString(1, '/'))).rejects.toMatchObject(accessDenied);
}), 30_000);

it('lists open files in pages', () => withNameNode({ 'dfs.namenode.list.openfiles.num.responses': '2' }, 0, async ({ client, call }, alice) => {
  for (const path of ['/b/open', '/a/open', '/ab/open', '/closed']) await client.create(path);
  await client.complete('/closed');
  const list = async (previousId, path) => {
    const request = new ProtobufWriter().writeInt64(1, previousId).writeEnum(2, 1);
    if (path !== undefined) request.writeString(3, path);
    const response = await call('listOpenFiles', request);
    const entries = (response[1] ?? []).map((entry) => fieldsOf(entry));
    return { ids: entries.map((entry) => entry[1][0]), paths: entries.map((entry) => text(entry[2])[0]), hasMore: response[2][0] === 1n };
  };
  const first = await list(0n);
  expect(first).toMatchObject({ paths: ['/b/open', '/a/open'], hasMore: true });
  expect(await list(first.ids[1])).toMatchObject({ paths: ['/ab/open'], hasMore: false });
  expect((await list(0n, '/a')).paths).toEqual(['/a/open']);
  expect((await list(0n, '/closed')).paths).toEqual([]);
  await expect(alice.call('listOpenFiles', new ProtobufWriter().writeInt64(1, 0n))).rejects.toMatchObject(accessDenied);
  expect(await call('upgradeStatus')).toEqual({ 1: [1n] });
  expect(await call('finalizeUpgrade')).toEqual({});
  expect(await call('getSlowDatanodeReport')).toEqual({});
}), 30_000);

it('answers calls it does not know like Hadoop', () => withNameNode({}, 0, async ({ client, call }) => {
  await expect(call('rollEdits')).rejects.toMatchObject({ remoteClassName: 'org.apache.hadoop.ipc.RpcNoSuchMethodException',
    message: expect.stringContaining(`Unknown method rollEdits called on ${protocolName} protocol.`) });
  expect((await client.getFileInfo('/.reserved')).getFileId()).toBe(-1n);
}), 30_000);

it('keeps operations for superusers only while permissions are enabled', async () => {
  const operations = [
    (client) => client.allowSnapshot('/'), (client) => client.addCachePool({ poolName: 'pool' }), (client) => client.setSafeMode(SafeModeAction.SAFEMODE_LEAVE),
    (client) => client.enableErasureCodingPolicy('RS-3-2-1024k'), (client) => client.getDatanodeStorageReport(),
    (client) => client.getEncryptionZones(),
  ];
  await withNameNode({}, 0, async (_superuser, { client }) => {
    for (const operation of operations) await expect(operation(client)).rejects.toMatchObject(accessDenied);
  });
  await withNameNode({ 'dfs.permissions.enabled': 'false' }, 0, async (_superuser, { client }) => {
    for (const operation of operations) await operation(client);
  });
}, 30_000);

it('adds the valid erasure coding policies of a request and explains the others', () => withNameNode({}, 0, async ({ client, call }) => {
  const policy = (codec, dataUnits, parityUnits, cellSize) => new ProtobufWriter().writeString(1, 'any')
    .writeMessage(2, new ProtobufWriter().writeString(1, codec).writeUInt32(2, dataUnits).writeUInt32(3, parityUnits))
    .writeUInt32(3, cellSize).writeUInt32(4, 0);
  const request = new ProtobufWriter();
  for (const definition of [['none', 4, 2, 1024], ['rs', 14, 4, 1024], ['rs', 4, 2, 1000], ['rs', 4, 2, 1 << 30], ['rs', 4, 2, 1024]]) {
    request.writeMessage(1, policy(...definition));
  }
  const results = (await call('addErasureCodingPolicies', request))[1].map((result) => fieldsOf(result));
  expect(results.map((result) => result[2][0])).toEqual([0n, 0n, 0n, 0n, 1n]);
  expect(results.map((result) => text(result[3])[0])).toEqual([
    'Codec name none is not supported', expect.stringContaining('RS-14-4-1k'), expect.stringContaining('1000'),
    'Cell size 1073741824 should not exceed maximum 4194304 bytes', undefined,
  ]);
  expect((await client.getErasureCodingPolicies()).filter(({ id }) => id >= 64).map(({ name }) => name)).toEqual(['RS-4-2-1k']);
  await expect(client.enableErasureCodingPolicy('none')).rejects.toMatchObject({
    remoteClassName: 'org.apache.hadoop.HadoopIllegalArgumentException', message: expect.stringContaining('The policy name none does not exist'),
  });
}), 30_000);
