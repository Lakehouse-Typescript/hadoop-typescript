import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeReplicaState as State } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';
import { verifyBlockRange } from '../src/hdfs/server/block-metadata.js';

const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
const block = { blockPoolId: 'BP-lifecycle', blockId: 42n, generationStamp: 10n };
const content = Buffer.from(Array.from({ length: 1200 }, (_, index) => index % 251));

async function withStore(run) {
  const root = await mkdtemp(join(tmpdir(), 'block-lifecycle-'));
  try { await run(new HdfsDataNodeBlockStore(root, 2048n), root); }
  finally { await rm(root, { recursive: true, force: true }); }
}

async function readReplica(store, id, generation, length) {
  const replica = await store.openBlock(block.blockPoolId, id, generation, length);
  try {
    const bytes = Buffer.alloc(Number(replica.numBytes));
    await replica.file.read(bytes, 0, bytes.length, 0);
    if (replica.visibleLastChecksum !== undefined) {
      const aligned = replica.numBytes - replica.numBytes % 512n;
      await verifyBlockRange(replica.file, replica.metadata, checksum, 0n, aligned, aligned);
      expect(replica.visibleLastChecksum).toEqual(checksum.computeChunkedSums(bytes.subarray(Number(aligned))));
    } else {
      await verifyBlockRange(replica.file, replica.metadata, checksum, 0n, replica.numBytes, replica.numBytes);
    }
    return { bytes, lastChecksum: replica.visibleLastChecksum };
  } finally { await replica.file.close(); await replica.metadata.close(); }
}

it('shows readers only the data that the whole pipeline has acknowledged', () => withStore(async store => {
  const writer = await store.beginWrite(block, checksum);
  const visibleLength = () => store.getReplicaVisibleLength(block.blockPoolId, 42n, 10n);
  expect(await visibleLength()).toBe(0n);
  await writer.write(content.subarray(0, 700), 0n, false, false);
  expect(await visibleLength()).toBe(0n);
  writer.acknowledge(700n);
  await writer.write(content.subarray(700), 700n, false, false);
  expect(await visibleLength()).toBe(700n);
  // The checksum on disk covers more of the last chunk than a reader may see.
  expect((await readReplica(store, 42n, 10n, 700n)).bytes).toEqual(content.subarray(0, 700));
  await writer.suspend();
  expect(await visibleLength()).toBe(700n);
  expect((await readReplica(store, 42n, 10n, 700n)).bytes).toEqual(content.subarray(0, 700));
}));

it('reads visible packets, handles retransmission, and finalizes an append', () => withStore(async store => {
  const writer = await store.beginWrite(block, checksum);
  await writer.write(content.subarray(0, 650), 0n, true);
  expect(await store.getReplicaVisibleLength(block.blockPoolId, 42n, 10n)).toBe(650n);
  const visible = await readReplica(store, 42n, 10n, 600n);
  expect(visible.bytes).toEqual(content.subarray(0, 600));
  expect(visible.lastChecksum).toBeDefined();
  await writer.write(content.subarray(600, 900), 600n, false);
  await writer.write(content.subarray(0, 512), 0n, false);
  await expect(writer.write(Buffer.from('wrong'), 0n, false)).rejects.toThrow(/different data/);
  await expect(writer.write(Buffer.alloc(1), 901n, false)).rejects.toThrow(/packet starts/);
  await expect(writer.write(Buffer.alloc(1200), 900n, false)).rejects.toThrow(/maximum/);
  await expect(store.deleteBlock(block.blockPoolId, 42n)).rejects.toThrow(/modified/);
  expect((await writer.finish()).state).toBe(State.FINALIZED);
  expect(writer.isFinalized()).toBe(true);
  await expect(writer.write(content, 0n, false)).rejects.toThrow(/closed/);
  await expect(writer.finish()).rejects.toThrow(/closed/);
  await expect(store.beginWrite(block, checksum)).rejects.toThrow(/already exists/);
  await expect(store.beginAppend(block, 11n, 899n, checksum)).rejects.toThrow(/append/);
  const append = await store.beginAppend(block, 11n, 900n, checksum);
  await append.write(content.subarray(900), 900n, true);
  expect((await append.finish()).numBytes).toBe(1200n);
  expect((await readReplica(store, 42n, 11n)).bytes).toEqual(content);
  const usage = await store.getStorageUsage(block.blockPoolId);
  expect(usage.dfsUsed).toBe(1200n);
  expect(usage.capacity).toBeGreaterThan(0n);
  expect(await store.deleteBlock(block.blockPoolId, 42n, 10n)).toBe(false);
  expect(await store.deleteBlock(block.blockPoolId, 42n, 11n, State.FINALIZED)).toBe(true);
  expect(await store.listBlocks(block.blockPoolId)).toEqual([]);
}));

it('suspends an append for recovery and safely repeats a truncated result', () => withStore(async store => {
  const writer = await store.beginWrite(block, checksum);
  await writer.write(content.subarray(0, 750), 0n, true);
  await writer.finish();
  const append = await store.beginAppend(block, 11n, 750n, checksum);
  await append.write(content.subarray(750), 750n, false);
  await append.abort();
  expect(await store.getReplicaVisibleLength(block.blockPoolId, 42n, 11n)).toBe(1200n);
  await expect(store.openBlock(block.blockPoolId, 42n, 11n)).rejects.toThrow(/not finalized/);
  const recovery = await store.initReplicaRecovery(block.blockPoolId, 42n, 11n, 12n);
  expect(recovery).toMatchObject({ state: State.RUR, originalState: State.RBW, recoveryId: 12n });
  expect(await store.initReplicaRecovery(block.blockPoolId, 42n, 11n, 12n)).toMatchObject({ recoveryId: 12n });
  await expect(store.updateReplicaUnderRecovery(block.blockPoolId, 42n, 11n, 12n, 1199n, 700n)).rejects.toThrow(/recovery request/);
  await expect(store.updateReplicaUnderRecovery(block.blockPoolId, 42n, 11n, 12n, 1200n, 1201n)).rejects.toThrow(/Invalid recovered length/);
  const recovered = await store.updateReplicaUnderRecovery(block.blockPoolId, 42n, 11n, 12n, 1200n, 700n);
  expect(recovered).toMatchObject({ generationStamp: 12n, numBytes: 700n, state: State.FINALIZED });
  expect((await readReplica(store, 42n, 12n)).bytes).toEqual(content.subarray(0, 700));
  expect(await store.updateReplicaUnderRecovery(block.blockPoolId, 42n, 12n, 12n, 700n, 700n)).toMatchObject({ numBytes: 700n });
  await expect(store.updateReplicaUnderRecovery(block.blockPoolId, 42n, 11n, 12n, 1200n, 700n)).rejects.toThrow(/already recovered/);
  await expect(store.initReplicaRecovery(block.blockPoolId, 42n, 13n, 14n)).rejects.toThrow(/older generation/);
}));

it('removes aborted writes and recovers an active writer', () => withStore(async (store, root) => {
  const discarded = await store.beginWrite(block, checksum);
  await discarded.write(content, 0n, false);
  await discarded.abort();
  await discarded.abort();
  expect(await readdir(root)).toEqual([]);
  expect(await store.getReplicaVisibleLength(block.blockPoolId, 42n, 10n)).toBeUndefined();
  expect(await store.initReplicaRecovery(block.blockPoolId, 42n, 10n, 11n)).toBeUndefined();
  await expect(store.updateReplicaUnderRecovery(block.blockPoolId, 42n, 10n, 11n, 0n, 0n)).rejects.toThrow(/not stored/);
  const active = await store.beginWrite(block, checksum);
  await active.write(content, 0n, false);
  const recovery = await store.initReplicaRecovery(block.blockPoolId, 42n, 10n, 11n);
  expect(recovery).toMatchObject({ state: State.RUR, originalState: State.RBW });
  await expect(active.write(Buffer.alloc(1), 1200n, false)).rejects.toThrow(/closed/);
  await store.updateReplicaUnderRecovery(block.blockPoolId, 42n, 10n, 11n, 1200n, 1200n);
  expect((await readReplica(store, 42n, 11n)).bytes).toEqual(content);
}));
