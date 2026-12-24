import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { readDataNodeBlock } from '../src/hdfs/client/data-node-reader.js';
import { HdfsOutputStream } from '../src/hdfs/client/hdfs-output-stream.js';
import { HdfsDataNodeServer } from '../src/hdfs/index.js';
import { HdfsDataNodeReplicaState as State } from '../src/hdfs/protocol/data-node-protocol.js';
import { checksum, emptyToken, openRawConnection, Stage, startProxy } from './helpers/data-transfer-client.mjs';

const pool = 'BP-pipeline';
const content = Buffer.from(Array.from({ length: 5000 }, (_, index) => index % 251));
const block = { blockPoolId: pool, blockId: 7n, generationStamp: 100n, numBytes: 0n, fileOffset: 0n, corrupt: false,
  blockToken: emptyToken, locations: [], storageTypes: [], storageIds: [] };

async function withDataNodes(count, run, { timeoutMs = 10_000 } = {}) {
  const root = await mkdtemp(join(tmpdir(), 'pipeline-'));
  const nodes = [], cleanups = [];
  try {
    for (let index = 0; index < count; index += 1) {
      const configuration = new HdfsConfiguration();
      nodes.push(new HdfsDataNodeServer({ dataDirectory: join(root, String(index)), blockPoolId: pool, host: '127.0.0.1',
        socketTimeoutMs: timeoutMs, configuration }));
      await nodes[index].listen();
    }
    await run(nodes, nodes.map(node => node.getInfo()), cleanups);
  } finally {
    for (const cleanup of cleanups) cleanup();
    for (const node of nodes) await node.close();
    await rm(root, { recursive: true, force: true });
  }
}

const read = (node, length, generationStamp, offset = 0n) => readDataNodeBlock(
  { ...block, numBytes: BigInt(length), generationStamp }, offset, BigInt(length) - offset,
  '127.0.0.1', node.getInfo().xferPort, { clientName: 'reader' });

/** Writes a file straight to DataNodes, with a NameNode reduced to its answers. */
function createStream(allocations, { timeoutMs = 10_000, ...overrides } = {}) {
  let stamp = 100n, allocated = 0;
  const calls = { excluded: [], pipelines: [], abandoned: [] };
  const options = {
    fileId: 1n, blockSize: 1_048_576n,
    blockWriter: { clientName: 'writer', checksum, packetSize: 1200, socketTimeoutMs: timeoutMs },
    addBlock: vi.fn(async (previous, excluded = []) => {
      calls.excluded.push(excluded.map(node => node.datanodeUuid));
      const locations = allocations[allocated++];
      if (locations === undefined) throw new Error('no DataNodes are left');
      return { ...block, blockId: BigInt(6 + allocated), generationStamp: stamp, locations };
    }),
    updateBlockForPipeline: vi.fn(async previous => ({ ...previous, generationStamp: ++stamp })),
    updatePipeline: vi.fn(async (previous, updated) => { calls.pipelines.push([previous, updated]); }),
    abandonBlock: vi.fn(async abandoned => { calls.abandoned.push(abandoned.blockId); }),
    complete: vi.fn(async () => true), fsync: async () => {}, releaseLease: vi.fn(),
    completeRetries: 0, completeRetryDelayMs: 0, ...overrides,
  };
  return { stream: new HdfsOutputStream(options), options, calls };
}

it('takes the first packet number of a block from the client', () => withDataNodes(1, async ([node], [info]) => {
  const client = await openRawConnection(info);
  expect((await client.writeBlock(block)).status).toBe(0);
  client.sendPacket(-1, 0, Buffer.alloc(0));
  expect(await client.readAck()).toEqual({ sequenceNumber: -1, replies: [0] });
  client.sendPacket(41, 0, content.subarray(0, 1024));
  client.sendPacket(42, 1024, content.subarray(1024, 1500));
  client.sendPacket(43, 1500, Buffer.alloc(0), true);
  for (const sequenceNumber of [41, 42, 43]) expect(await client.readAck()).toEqual({ sequenceNumber, replies: [0] });
  expect(await read(node, 1500, 100n)).toEqual(content.subarray(0, 1500));

  const skipping = await openRawConnection(info);
  await skipping.writeBlock({ ...block, blockId: 8n });
  skipping.sendPacket(3, 0, content.subarray(0, 512));
  expect((await skipping.readAck()).replies).toEqual([0]);
  skipping.sendPacket(5, 512, content.subarray(512, 1024));
  expect((await skipping.readAck()).replies).toEqual([1]);
}));

it('blames the DataNode after it when the pipeline breaks', () => withDataNodes(3, async (nodes, infos) => {
  const client = await openRawConnection(infos[0]);
  expect((await client.writeBlock(block, { targets: infos.slice(1) })).status).toBe(0);
  client.sendPacket(0, 0, content.subarray(0, 1024));
  expect(await client.readAck()).toEqual({ sequenceNumber: 0, replies: [0, 0, 0] });
  await nodes[2].close();
  client.sendPacket(1, 1024, content.subarray(1024, 2048));
  expect(await client.readAck()).toEqual({ sequenceNumber: 1, replies: [0, 0, 1] });
}));

it('rebuilds a pipeline from the acknowledged data and takes over from the old writer', () => withDataNodes(2, async (nodes, infos, cleanups) => {
  const proxy = await startProxy(infos[1]);
  cleanups.push(() => proxy.close());
  const old = await openRawConnection(infos[0]);
  await old.writeBlock(block, { targets: [proxy.node] });
  old.sendPacket(0, 0, content.subarray(0, 1000));
  expect((await old.readAck()).replies).toEqual([0, 0]);
  proxy.stall();
  old.sendPacket(1, 1000, Buffer.alloc(1000, 0xee));
  await vi.waitFor(async () => expect((await nodes[0].getStoredBlock(7n)).numBytes).toBe(2000n));
  // Readers must not see bytes that the rest of the pipeline may still lose.
  expect((await nodes[0].getStoredBlock(7n)).state).toBe(State.RBW);
  expect(await read(nodes[0], 1000, 100n)).toEqual(content.subarray(0, 1000));

  const attempt = async options => {
    const client = await openRawConnection(infos[0]);
    return { client, response: await client.writeBlock(block, { stage: Stage.streamingRecovery, ...options }) };
  };
  expect((await attempt({ minimum: 1001n, maximum: 2000n, generationStamp: 101n })).response.status).toBe(1);
  expect((await attempt({ minimum: 1000n, maximum: 1999n, generationStamp: 101n })).response.status).toBe(1);
  expect((await attempt({ minimum: 1000n, maximum: 2000n, generationStamp: 99n })).response.status).toBe(1);
  const { client, response } = await attempt({ minimum: 1000n, maximum: 2000n, generationStamp: 102n });
  expect(response).toMatchObject({ status: 0 });
  await vi.waitFor(() => expect(old.socket.destroyed || old.socket.readableEnded).toBe(true));
  expect(await nodes[0].getStoredBlock(7n)).toMatchObject({ generationStamp: 102n, numBytes: 1000n, state: State.RBW });
  client.sendPacket(1, 1000, content.subarray(1000, 2000));
  client.sendPacket(2, 2000, Buffer.alloc(0), true);
  expect((await client.readAck()).replies).toEqual([0]);
  expect((await client.readAck()).replies).toEqual([0]);
  expect(await nodes[0].getStoredBlock(7n)).toMatchObject({ generationStamp: 102n, state: State.FINALIZED });
  expect(await read(nodes[0], 2000, 102n)).toEqual(content.subarray(0, 2000));
}, { timeoutMs: 60_000 }));

it('finalizes open and finalized replicas in a close recovery', () => withDataNodes(1, async ([node], [info]) => {
  const writer = await openRawConnection(info);
  await writer.writeBlock(block);
  writer.sendPacket(0, 0, content.subarray(0, 700));
  await writer.readAck();
  const recover = async (minimum, generationStamp) => (await (await openRawConnection(info)).writeBlock(block, {
    stage: Stage.closeRecovery, minimum, maximum: minimum, generationStamp })).status;
  expect(await recover(701n, 101n)).toBe(1);
  expect(await recover(700n, 101n)).toBe(0);
  expect(await node.getStoredBlock(7n)).toMatchObject({ generationStamp: 101n, numBytes: 700n, state: State.FINALIZED });
  expect(await recover(700n, 102n)).toBe(0);
  expect(await read(node, 700, 102n)).toEqual(content.subarray(0, 700));
}));

it('retries an append after its pipeline could not be set up', () => withDataNodes(1, async ([node], [info]) => {
  const writer = await openRawConnection(info);
  await writer.writeBlock(block);
  writer.sendPacket(0, 0, content.subarray(0, 700));
  writer.sendPacket(1, 700, Buffer.alloc(0), true);
  await writer.readAck();
  await writer.readAck();
  const unreachable = { ...info, datanodeUuid: 'gone', xferPort: 1 };
  const failed = await (await openRawConnection(info)).writeBlock(block, {
    stage: Stage.append, targets: [unreachable], minimum: 700n, maximum: 700n, generationStamp: 101n });
  expect(failed).toMatchObject({ status: 1, firstBadLink: '127.0.0.1:1' });
  // Nothing was appended, so the block stays readable as the NameNode knows it.
  expect(await node.getStoredBlock(7n)).toMatchObject({ generationStamp: 100n, state: State.FINALIZED });
  const client = await openRawConnection(info);
  expect((await client.writeBlock(block, {
    stage: Stage.appendRecovery, minimum: 700n, maximum: 700n, generationStamp: 102n })).status).toBe(0);
  client.socket.destroy();
  await vi.waitFor(async () => expect(await read(node, 700, 100n)).toEqual(content.subarray(0, 700)));
  const again = await openRawConnection(info);
  expect((await again.writeBlock(block, {
    stage: Stage.appendRecovery, minimum: 700n, maximum: 700n, generationStamp: 103n })).status).toBe(0);
  again.sendPacket(9, 700, content.subarray(700, 1300));
  again.sendPacket(10, 1300, Buffer.alloc(0), true);
  await again.readAck();
  await again.readAck();
  expect(await read(node, 1300, 103n)).toEqual(content.subarray(0, 1300));
}));

it('copies an open replica to a DataNode that joins the pipeline', () => withDataNodes(2, async (nodes, infos) => {
  const writer = await openRawConnection(infos[0]);
  await writer.writeBlock(block);
  writer.sendPacket(0, 0, content.subarray(0, 1300));
  await writer.readAck();
  const storageId = (await nodes[1].getStorageReports())[0].storageUuid;
  expect(await (await openRawConnection(infos[0])).transferBlock(block, infos[1], storageId)).toMatchObject({ status: 0 });
  expect(await nodes[1].getStoredBlock(7n)).toMatchObject({ generationStamp: 100n, numBytes: 1300n, state: State.RBW });
  const client = await openRawConnection(infos[0]);
  expect((await client.writeBlock(block, { stage: Stage.streamingRecovery, targets: [infos[1]],
    minimum: 1300n, maximum: 1300n, generationStamp: 101n })).status).toBe(0);
  client.sendPacket(1, 1300, content.subarray(1300, 2000));
  client.sendPacket(2, 2000, Buffer.alloc(0), true);
  expect((await client.readAck()).replies).toEqual([0, 0]);
  expect((await client.readAck()).replies).toEqual([0, 0]);
  for (const node of nodes) expect(await read(node, 2000, 101n)).toEqual(content.subarray(0, 2000));
}));

it.each([0, 1])('keeps writing when DataNode %i dies in the middle of a block', failing => withDataNodes(2, async (nodes, infos) => {
  const { stream, options, calls } = createStream([infos]);
  await stream.write(content.subarray(0, 1500));
  await stream.hflush();
  await stream.write(content.subarray(1500, 1700));
  await nodes[failing].close();
  await stream.write(content.subarray(1700));
  await stream.close();
  const survivor = nodes[1 - failing];
  expect(await read(survivor, 5000, 101n)).toEqual(content);
  expect(calls.pipelines).toHaveLength(1);
  const [previous, updated] = calls.pipelines[0];
  expect(previous.generationStamp).toBe(100n);
  expect(updated).toMatchObject({ generationStamp: 101n, locations: [infos[1 - failing]] });
  expect(updated.numBytes).toBeGreaterThanOrEqual(1500n);
  expect(options.complete).toHaveBeenCalledWith(expect.objectContaining({ generationStamp: 101n, numBytes: 5000n }));
  expect(options.abandonBlock).not.toHaveBeenCalled();
}));

it('finishes a block whose pipeline breaks on the last packet', () => withDataNodes(2, async (nodes, infos, cleanups) => {
  const proxy = await startProxy(infos[1]);
  cleanups.push(() => proxy.close());
  const { stream, options } = createStream([[infos[0], proxy.node]]);
  await stream.write(content);
  await stream.hflush();
  proxy.cut();
  await stream.close();
  expect(await nodes[0].getStoredBlock(7n)).toMatchObject({ generationStamp: 101n, numBytes: 5000n, state: State.FINALIZED });
  expect(options.complete).toHaveBeenCalledWith(expect.objectContaining({ generationStamp: 101n, numBytes: 5000n }));
}));

it('drops the DataNode that stalls, not the one that reports it', () => withDataNodes(2, async (nodes, infos, cleanups) => {
  const proxy = await startProxy(infos[1]);
  cleanups.push(() => proxy.close());
  const { stream, calls } = createStream([[infos[0], proxy.node]], { timeoutMs: 300 });
  await stream.write(content.subarray(0, 2000));
  await stream.hflush();
  proxy.stall();
  await stream.write(content.subarray(2000));
  await stream.close();
  expect(calls.pipelines.map(([, updated]) => updated.locations)).toEqual([[infos[0]]]);
  expect(await read(nodes[0], 5000, 101n)).toEqual(content);
}, { timeoutMs: 300 }));

it('sends heartbeats while the writer is idle', () => withDataNodes(2, async (nodes, infos) => {
  const { stream, calls } = createStream([infos], { timeoutMs: 200 });
  await stream.write(content.subarray(0, 700));
  await stream.hflush();
  await sleep(1000);
  await stream.write(content.subarray(700));
  await stream.close();
  expect(calls.pipelines).toEqual([]);
  expect(await read(nodes[1], 5000, 100n)).toEqual(content);
}, { timeoutMs: 200 }));

it('leaves acknowledged data for lease recovery when every DataNode is gone', () => withDataNodes(1, async (nodes, infos) => {
  const { stream, options } = createStream([infos]);
  await stream.write(content.subarray(0, 700));
  await stream.hflush();
  await nodes[0].close();
  await expect(stream.write(content.subarray(700, 800)).then(() => stream.hflush()))
    .rejects.toThrow(/700 acknowledged bytes .* lease recovery/);
  await expect(stream.close()).rejects.toThrow(/lease recovery/);
  expect(options.abandonBlock).not.toHaveBeenCalled();
  expect(options.complete).not.toHaveBeenCalled();
  expect(options.releaseLease).toHaveBeenCalledOnce();
}));

it('asks for another block without the DataNode that could not be reached', () => withDataNodes(3, async (nodes, infos) => {
  await nodes[1].close();
  const { stream, options, calls } = createStream([[infos[0], infos[1]], [infos[1]], [infos[2]]]);
  await stream.write(content);
  await stream.close();
  expect(calls.excluded).toEqual([[], [infos[1].datanodeUuid], [infos[1].datanodeUuid]]);
  expect(calls.abandoned).toEqual([7n, 8n]);
  expect(options.complete).toHaveBeenCalledWith(expect.objectContaining({ blockId: 9n, numBytes: 5000n }));

  const limited = createStream([[infos[1]], [infos[1]], [infos[1]]], { blockWriteRetries: 1 });
  await expect(limited.stream.write(content)).rejects.toThrow(/connect/);
  expect(limited.calls.abandoned).toEqual([7n, 8n]);
  const exhausted = createStream([[infos[1]]]);
  await expect(exhausted.stream.write(content)).rejects.toThrow(/Could not create a new HDFS block/);
}));
