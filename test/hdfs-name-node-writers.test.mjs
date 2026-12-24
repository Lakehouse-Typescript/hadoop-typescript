import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsPermission } from '../src/common/fs/index.js';
import { RemoteRpcException } from '../src/common/ipc/index.js';
import { ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { decodeLocatedBlock, encodeDatanodeId, encodeDatanodeInfo, encodeExtendedBlock } from '../src/hdfs/protocol/block-locations.js';
import { HdfsReceivedDeletedBlockStatus } from '../src/hdfs/protocol/data-node-protocol.js';
import { decodeHdfsErasureCodingPolicyProto } from '../src/hdfs/protocol/erasure-coding-policy.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';
import { withHdfsCluster } from './helpers/hdfs-test-cluster.mjs';

const { RECEIVED, RECEIVING } = HdfsReceivedDeletedBlockStatus;
const root = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const alice = { name: 'alice', groups: ['users'], isSuperuser: false, permissionsEnabled: true };
const file = { createParent: true, permission: 0o644, owner: 'alice', group: 'users', overwrite: false,
  replication: 1, blockSize: 1024n, clientName: 'writer', clientMachine: 'localhost' };

async function withNamespace(run) {
  const path = await mkdtemp(join(tmpdir(), 'namespace-writers-'));
  const open = async () => {
    const ns = new HdfsNamespace(path, { configuration: new HdfsConfiguration() });
    await ns.initialize();
    return ns;
  };
  try { await run(await open(), open); } finally { await rm(path, { recursive: true, force: true }); }
}

function readField(payload, number) {
  const reader = new ProtobufReader(payload);
  let value;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === number) value = reader.readBytes(field);
    else reader.skipField(field);
  }
  return value;
}

const create = async (client, path, options) => (await client.create(path, options) ?? await client.getFileInfo(path)).getFileId();
const nodeIds = block => block.locations.map(node => node.datanodeUuid);
const nodeWith = (cluster, uuid) => cluster.nodes.findIndex(node => node.getInfo().datanodeUuid === uuid);

/** Sends write requests with the fields that the Java client sets. */
function javaWriter(cluster) {
  const send = (method, build) => cluster.call(method, build(new ProtobufWriter()).toBuffer());
  return {
    async create(path, replication = 1) {
      await send('create', request => request.writeString(1, path)
        .writeMessage(2, new ProtobufWriter().writeUInt32(1, 0o644)).writeString(3, 'java').writeUInt32(4, 1)
        .writeBool(5, true).writeUInt32(6, replication).writeUInt64(7, 1048576n));
    },
    async addBlock(path, { previous, excluded = [] } = {}) {
      return decodeLocatedBlock(readField(await send('addBlock', request => {
        request.writeString(1, path).writeString(2, 'java');
        if (previous !== undefined) request.writeMessage(3, encodeExtendedBlock(previous));
        for (const node of excluded) request.writeMessage(4, encodeDatanodeInfo(node));
        return request;
      }), 1));
    },
    async updateBlockForPipeline(block) {
      return decodeLocatedBlock(readField(await send('updateBlockForPipeline',
        request => request.writeMessage(1, encodeExtendedBlock(block)).writeString(2, 'java')), 1));
    },
    async updatePipeline(previous, block, nodes, storageIds) {
      await send('updatePipeline', request => {
        request.writeString(1, 'java').writeMessage(2, encodeExtendedBlock(previous)).writeMessage(3, encodeExtendedBlock(block));
        for (const node of nodes) request.writeMessage(4, encodeDatanodeId(node));
        for (const id of storageIds) request.writeString(5, id);
        return request;
      });
    },
    async complete(path, block) {
      const response = new ProtobufReader(await send('complete',
        request => request.writeString(1, path).writeString(2, 'java').writeMessage(3, encodeExtendedBlock(block))));
      return response.readBool(response.nextField());
    },
  };
}

async function enableStriping(client) {
  await client.enableErasureCodingPolicy('XOR-2-1-1024k');
  await client.mkdirs('/ec', new FsPermission(0o755));
  await client.setErasureCodingPolicy('/ec', 'XOR-2-1-1024k');
}

it('allocates blocks away from the DataNodes that a client excludes', () => withHdfsCluster(async (cluster, client) => {
  const java = javaWriter(cluster);
  const nodes = cluster.nodes.map(node => node.getInfo());
  for (const excluded of nodes) {
    const path = `/file-${excluded.datanodeUuid}`;
    await java.create(path, 3);
    const block = await java.addBlock(path, { excluded: [excluded] });
    expect(nodeIds(block)).toHaveLength(2);
    expect(nodeIds(block)).not.toContain(excluded.datanodeUuid);
  }
  await java.create('/none');
  await expect(java.addBlock('/none', { excluded: nodes })).rejects.toThrow(/No DataNode storage volumes.*excluded 3/);
  await enableStriping(client);
  await java.create('/ec/file');
  await expect(java.addBlock('/ec/file', { excluded: nodes.slice(0, 2) })).rejects.toThrow(/No DataNode storage volumes/);
  const group = await java.addBlock('/ec/file', { excluded: nodes.slice(0, 1) });
  expect(nodeIds(group)).not.toContain(nodes[0].datanodeUuid);
  expect([...group.blockIndices]).toEqual([0, 1]);
}, { dataNodes: 3 }), 30_000);

it('supports the way Java clients write erasure-coded files', () => withHdfsCluster(async (cluster, client) => {
  const java = javaWriter(cluster);
  await enableStriping(client);
  await java.create('/ec/file');
  const status = readField(await cluster.call('getFileInfo', new ProtobufWriter().writeString(1, '/ec/file').toBuffer()), 1);
  expect(decodeHdfsErasureCodingPolicyProto(readField(status, 17))).toMatchObject({ name: 'XOR-2-1-1024k', cellSize: 1048576 });

  const group = await java.addBlock('/ec/file');
  const reserved = await java.updateBlockForPipeline(group);
  expect([...reserved.blockIndices]).toEqual([0, 1, 2]);
  expect(reserved.blockTokens).toHaveLength(3);
  expect(nodeIds(reserved)).toEqual(nodeIds(group));

  // Java names every internal block and uses DatanodeID.EMPTY_DATANODE_ID for the ones it gave up.
  const empty = { ...group.locations[1], ipAddress: 'null', hostName: 'null', datanodeUuid: 'null', xferPort: 0, infoPort: 0, ipcPort: 0 };
  const updated = { ...reserved, numBytes: 100n };
  await java.updatePipeline(group, updated, [group.locations[0], empty, group.locations[2]], [group.storageIds[0], '', group.storageIds[2]]);

  const report = (block, index, numBytes) => cluster.report(nodeWith(cluster, block.locations[index].datanodeUuid),
    { blockPoolId: block.blockPoolId, blockId: block.blockId + BigInt(index), generationStamp: block.generationStamp, numBytes }, RECEIVED);
  expect(await java.complete('/ec/file', updated)).toBe(false);
  // The second data block would be empty, so no client creates it.
  await report(updated, 0, 100n);
  expect(await java.complete('/ec/file', updated)).toBe(true);

  // A group is good enough when its data can be rebuilt without the block of a failed DataNode.
  await java.create('/ec/second');
  const first = { ...await java.addBlock('/ec/second'), numBytes: 2097152n };
  await report(first, 1, 1048576n);
  await expect(java.addBlock('/ec/second', { previous: first })).rejects.toThrow(/not finalized/);
  await report(first, 2, 1048576n);
  const second = await java.addBlock('/ec/second', { previous: first });
  expect(second.blockId).not.toBe(first.blockId);
}, { dataNodes: 3 }), 30_000);

it('locates an open block whose DataNode is ahead of the writer', () => withHdfsCluster(async (cluster) => {
  const java = javaWriter(cluster);
  await java.create('/file');
  const block = await java.addBlock('/file');
  const { generationStamp } = await java.updateBlockForPipeline(block);
  await cluster.report(0, { ...block, generationStamp }, RECEIVING);
  const reader = await cluster.connect();
  expect(nodeIds((await reader.getBlockLocations('/file', 0n, 10n)).lastBlock)).toEqual(nodeIds(block));
}), 30_000);

it('starts an append without a previous block when the last block is full', () => withNamespace(async ns => {
  await ns.createFile('/file', file, root);
  const { block } = await ns.addBlock('/file', 'writer', undefined, alice);
  await ns.complete('/file', 'writer', { ...block, numBytes: 1024n }, alice);
  await ns.append('/file', 'writer', alice);
  const next = await ns.addBlock('/file', 'writer', undefined, alice);
  expect(next).toMatchObject({ repeated: false, block: { fileOffset: 1024n } });
  expect(next.entry.blocks).toHaveLength(2);
  await ns.complete('/file', 'writer', { ...next.block, numBytes: 10n }, alice);
  await ns.append('/file', 'writer', alice, 'localhost', true);
  await expect(ns.addBlock('/file', 'writer', undefined, alice)).rejects.toThrow(/does not match/);
}));

it('answers repeated block allocation and completion requests', () => withHdfsCluster(async (cluster, client) => {
  const fileId = await create(client, '/file', { replication: 1 });
  const first = await client.addBlock('/file', { fileId });
  for (let attempt = 0; attempt < 8; attempt += 1) {
    const again = await client.addBlock('/file', { fileId });
    expect([again.blockId, again.generationStamp, nodeIds(again)]).toEqual([first.blockId, first.generationStamp, nodeIds(first)]);
  }
  const written = { ...first, numBytes: 10n };
  await cluster.report(nodeWith(cluster, nodeIds(first)[0]), written, RECEIVED);
  const second = await client.addBlock('/file', { fileId, previousBlock: written });
  expect((await client.addBlock('/file', { fileId, previousBlock: written })).blockId).toBe(second.blockId);
  await client.abandonBlock('/file', second, { fileId });
  expect(await client.complete('/file', { fileId, lastBlock: written })).toBe(true);
  expect(await client.complete('/file', { fileId, lastBlock: written })).toBe(true);
  await expect(client.complete('/file', { fileId, lastBlock: { ...written, blockId: written.blockId + 1n } }))
    .rejects.toThrow(/LeaseExpiredException.*not open for writing/);
  expect((await client.getBlockLocations('/file', 0n, 100n)).blocks).toHaveLength(1);
}, { dataNodes: 3 }), 30_000);

it('lets a lease holder finish a file that it may not open again', () => withNamespace(async (ns, open) => {
  await ns.mkdirs('/data', { createParent: true, permission: 0o755, owner: 'alice', group: 'users' }, root);
  await ns.createFile('/data/file', { ...file, permission: 0o444 }, alice);
  const { block } = await ns.addBlock('/data/file', 'writer', undefined, alice);
  expect((await ns.getStoragePolicyForBlockAllocation('/data/file', alice)).name).toBe('HOT');
  await ns.getPipelineForAdditionalDatanodes('/data/file', block, 'writer', 0n, alice);
  await ns.fsync('/data/file', 'writer', 5n, alice);
  const { generationStamp } = await ns.reservePipelineGeneration(block, 'writer');
  const updated = { ...block, generationStamp, numBytes: 5n };
  await ns.updatePipeline(block, updated, 'writer');
  const second = await ns.addBlock('/data/file', 'writer', updated, alice);
  await ns.abandonBlock('/data/file', 'writer', second.block.blockId, second.block.generationStamp, alice);

  await expect(ns.fsync('/data/file', 'other', 5n, alice)).rejects.toMatchObject({
    name: 'org.apache.hadoop.hdfs.server.namenode.LeaseExpiredException',
    message: expect.stringMatching(/not leased by client other/),
  });
  await ns.setPermission('/data', 0o600, root);
  await expect(ns.complete('/data/file', 'writer', updated, alice)).rejects.toThrow(/Permission denied/);
  await ns.setPermission('/data', 0o755, root);
  expect((await ns.complete('/data/file', 'writer', updated, alice)).result).toBe(true);
  await expect(ns.append('/data/file', 'writer', alice)).rejects.toThrow(/Permission denied/);
  const restarted = await open();
  expect((await restarted.getEntryWithSymlinkResolution('/data/file', root)).entry).toMatchObject({ length: 5n, underConstruction: false });
}));

it('lets the token for a replacement DataNode copy the block, as DataNodes require', () => withHdfsCluster(async (cluster, client) => {
  const fileId = await create(client, '/file', { replication: 2 });
  const block = await client.addBlock('/file', { fileId });
  const replacement = await client.getAdditionalDatanode('/file', block, {
    fileId, existingNodes: [block.locations[0]], excludedNodes: [block.locations[1]], numAdditionalNodes: 1,
  });
  // The identifier names its access modes in plain text.
  const accessModes = located => located.blockToken.identifier.toString('latin1').match(/READ|WRITE|COPY|REPLACE/g);
  expect(accessModes(block)).toEqual(['WRITE']);
  expect(accessModes(replacement)).toEqual(['COPY']);
}, { dataNodes: 3, settings: { 'dfs.block.access.token.enable': 'true' } }), 30_000);

it('tries to add a block again while the previous one is not reported yet', () => withHdfsCluster(async (cluster, client) => {
  const namespaceError = (name) => new RemoteRpcException({
    exceptionClassName: `org.apache.hadoop.hdfs.server.namenode.${name}`, errorMsg: 'not now',
  });
  const addBlock = vi.spyOn(client, 'addBlock');
  const data = Buffer.alloc(3000, 'x');
  for (let count = 0; count < 2; count += 1) addBlock.mockRejectedValueOnce(namespaceError('NotReplicatedYetException'));
  await cluster.write(client, '/late', data, { blockSize: 2048n });
  expect(addBlock).toHaveBeenCalledTimes(4);
  expect(await client.readRange('/late', 0)).toEqual(data);

  addBlock.mockClear();
  for (let count = 0; count < 4; count += 1) addBlock.mockRejectedValueOnce(namespaceError('NotReplicatedYetException'));
  await expect(cluster.write(client, '/too-late', data)).rejects.toThrow('NotReplicatedYetException');
  expect(addBlock).toHaveBeenCalledTimes(4);

  addBlock.mockReset();
  addBlock.mockRejectedValueOnce(namespaceError('SafeModeException'));
  await expect(cluster.write(client, '/refused', data)).rejects.toThrow('SafeModeException');
  expect(addBlock).toHaveBeenCalledTimes(1);
}, { settings: {
  'dfs.namenode.fs-limits.min-block-size': '1024',
  'dfs.client.block.write.locateFollowingBlock.retries': '3',
  'dfs.client.block.write.locateFollowingBlock.initial.delay.ms': '1',
} }));
