import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { HdfsNameNodeClient } from '../src/hdfs/client/name-node-client.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import { createDataNodeProtocolMethodHeader, DATA_NODE_PROTOCOL_NAME, decodeSendHeartbeatResponse, decodeVersionResponse,
  encodeBlockReceivedAndDeletedRequest, encodeBlockReportRequest, encodeRegisterDatanodeRequest, encodeSendHeartbeatRequest,
  encodeVersionRequest, HdfsDataNodeReplicaState as State, HdfsReceivedDeletedBlockStatus as Status } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsNameNodeServer } from '../src/hdfs/server/name-node-server.js';

const blockPoolId = 'BP-java-reports';

/** Runs a NameNode with DataNodes that exist only as RPC requests, so a test decides when they report something. */
async function withDataNodes(uuids, settings, test) {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-java-reports-'));
  const configuration = new HdfsConfiguration();
  for (const [name, value] of Object.entries({ 'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.replication': '3', 'dfs.namenode.redundancy.interval.seconds': '1', ...settings })) configuration.set(name, value);
  const server = new HdfsNameNodeServer({ namespaceDirectory: root, blockPoolId, configuration,
    host: '127.0.0.1', port: 0, dataNodeHeartbeatExpirationMs: 60_000 });
  let rpc, client;
  try {
    await server.listen();
    const address = { host: '127.0.0.1', port: server.getAddress().port };
    rpc = await HadoopRpcClient.connect({ ...address, protocolName: DATA_NODE_PROTOCOL_NAME });
    client = await HdfsNameNodeClient.connect({ ...address, configuration });
    const call = async (method, ...requests) => (await rpc.callProtobuf(createDataNodeProtocolMethodHeader(method), Buffer.concat(requests))).payload;
    const namespace = decodeVersionResponse(await call('versionRequest', encodeVersionRequest()));
    const infoOf = (uuid) => ({ datanodeUuid: uuid, hostName: 'localhost', ipAddress: '127.0.0.1', xferPort: 1 + uuids.indexOf(uuid), infoPort: 0, ipcPort: 0 });
    const node = {
      async heartbeat(uuid, requestsLease = false) {
        const storage = { storageUuid: `DS-${uuid}`, storageType: HdfsStorageType.DISK, capacity: 1n << 40n, dfsUsed: 0n,
          remaining: 1n << 40n, blockPoolUsed: 0n, failed: false };
        const response = await call('sendHeartbeat', encodeSendHeartbeatRequest(infoOf(uuid), [storage], namespace),
          new ProtobufWriter().writeBool(9, requestsLease).toBuffer());
        const reader = new ProtobufReader(response);
        let leaseId;
        for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
          if (field.fieldNumber === 5) leaseId = reader.readUInt64(field);
          else reader.skipField(field);
        }
        const deleted = decodeSendHeartbeatResponse(response).invalidations.flatMap(({ blocks }) => blocks);
        return { leaseId, deleted: deleted.map(({ blockId, generationStamp }) => ({ blockId, generationStamp })) };
      },
      async report(uuid, blocks, leaseId = 0n) {
        const context = new ProtobufWriter().writeInt32(1, 1).writeInt32(2, 0).writeInt64(3, 255n).writeUInt64(4, leaseId);
        await call('blockReport', encodeBlockReportRequest(infoOf(uuid), blockPoolId, `DS-${uuid}`, blocks, namespace, HdfsStorageType.DISK),
          new ProtobufWriter().writeMessage(4, context).toBuffer());
      },
      async change(uuid, status, block) {
        await call('blockReceivedAndDeleted', encodeBlockReceivedAndDeletedRequest(infoOf(uuid), namespace, blockPoolId,
          [{ storageUuid: `DS-${uuid}`, storageType: HdfsStorageType.DISK, blocks: [{ status, block }] }]));
      },
      uuidAt: (location) => uuids[location.xferPort - 1],
    };
    for (const uuid of uuids) await call('registerDatanode', encodeRegisterDatanodeRequest(infoOf(uuid), namespace));
    await test({ client, node });
  } finally {
    client?.close(); rpc?.close(); await server.close();
    await rm(root, { recursive: true, force: true });
  }
}

const replicaOf = ({ blockId, generationStamp }, numBytes = 512n, state = State.FINALIZED) => ({ blockId, generationStamp, numBytes, state });

it('grants DataNodes leases for full block reports', () => withDataNodes(['a', 'b'], { 'dfs.namenode.max.full.block.report.leases': '1' }, async ({ node }) => {
  expect((await node.heartbeat('a')).leaseId).toBeUndefined();
  const { leaseId } = await node.heartbeat('a', true);
  expect(leaseId).toBeGreaterThan(0n);
  // Java DataNodes send no full report until they get a lease.
  expect((await node.heartbeat('b', true)).leaseId).toBeUndefined();
  await expect(node.report('a', [], leaseId + 1n)).rejects.toMatchObject({
    remoteClassName: 'org.apache.hadoop.hdfs.server.protocol.InvalidBlockReportLeaseException',
    message: expect.stringContaining(`Block report 0xff was rejected as lease 0x${(leaseId + 1n).toString(16)} is invalid`),
  });
  await node.report('a', [], leaseId);
  await expect(node.report('a', [], leaseId)).rejects.toThrow('is invalid');
  await node.report('a', [], 0n);
  expect((await node.heartbeat('b', true)).leaseId).toBeGreaterThan(leaseId);
}), 30_000);

it('knows the pipeline of an open block before the DataNodes report it', () => withDataNodes(['a', 'b', 'c'], {}, async ({ client, node }) => {
  for (const uuid of ['a', 'b', 'c']) { await node.heartbeat(uuid); await node.report(uuid, []); }
  await client.create('/open');
  const block = await client.addBlock('/open');
  const locations = async () => (await client.getBlockLocations('/open', 0n, 1n)).lastBlock.locations.map(node.uuidAt);
  const pipeline = block.locations.map(node.uuidAt);
  expect(pipeline.toSorted()).toEqual(['a', 'b', 'c']);
  expect(await locations()).toEqual(pipeline);

  // The writer goes on without the first DataNode.
  const next = await client.updateBlockForPipeline(block);
  await client.updatePipeline(block, { ...block, generationStamp: next.generationStamp,
    locations: block.locations.slice(1), storageIds: block.storageIds.slice(1) });
  expect(await locations()).toEqual(pipeline.slice(1));

  // The DataNodes report their unfinished replicas only after the file is gone.
  await client.delete('/open', false);
  expect((await node.heartbeat(pipeline[1])).deleted).toEqual([]);
  await node.change(pipeline[1], Status.RECEIVING, replicaOf(next, 1024n));
  await node.change(pipeline[0], Status.RECEIVING, replicaOf(block, 1024n));
  expect((await node.heartbeat(pipeline[1])).deleted).toEqual([{ blockId: block.blockId, generationStamp: next.generationStamp }]);
  expect((await node.heartbeat(pipeline[0])).deleted).toEqual([{ blockId: block.blockId, generationStamp: block.generationStamp }]);
}), 30_000);

it('deletes outdated replicas only while a good one is left', () => withDataNodes(['a', 'b'], { 'dfs.replication': '2' }, async ({ client, node }) => {
  for (const uuid of ['a', 'b']) { await node.heartbeat(uuid); await node.report(uuid, []); }
  await client.create('/file');
  const block = await client.addBlock('/file');
  for (const uuid of ['a', 'b']) await node.change(uuid, Status.RECEIVED, replicaOf(block));
  expect(await client.complete('/file', { lastBlock: { ...block, numBytes: 512n } })).toBe(true);
  const outdated = { blockId: block.blockId, generationStamp: block.generationStamp - 1n };
  for (const uuid of ['a', 'b']) await node.report(uuid, [replicaOf(outdated)]);
  await new Promise((resolve) => { setTimeout(resolve, 1500); });
  for (const uuid of ['a', 'b']) expect((await node.heartbeat(uuid)).deleted).toEqual([]);

  await node.report('b', [replicaOf(block)]);
  await vi.waitFor(async () => expect((await node.heartbeat('a')).deleted).toEqual([outdated]), { timeout: 10_000, interval: 100 });
  expect((await node.heartbeat('b')).deleted).toEqual([]);
}), 30_000);

it('deletes every internal block of a deleted erasure-coded file', () => {
  const uuids = ['a', 'b', 'c', 'd', 'e'];
  return withDataNodes(uuids, {}, async ({ client, node }) => {
    for (const uuid of uuids) { await node.heartbeat(uuid); await node.report(uuid, []); }
    await client.enableErasureCodingPolicy('RS-3-2-1024k');
    await client.setErasureCodingPolicy('/', 'RS-3-2-1024k');
    await client.create('/striped');
    const group = await client.addBlock('/striped');
    const holders = group.locations.map(node.uuidAt);
    expect(holders.toSorted()).toEqual(uuids);
    const numBytes = 3n << 20n;
    for (const [index, uuid] of holders.entries()) {
      await node.change(uuid, Status.RECEIVED, replicaOf({ ...group, blockId: group.blockId + BigInt(index) }, 1n << 20n));
    }
    expect(await client.complete('/striped', { lastBlock: { ...group, numBytes } })).toBe(true);
    await client.delete('/striped', false);
    for (const [index, uuid] of holders.entries()) {
      expect((await node.heartbeat(uuid)).deleted).toEqual([{ blockId: group.blockId + BigInt(index), generationStamp: group.generationStamp }]);
    }
  });
}, 30_000);
