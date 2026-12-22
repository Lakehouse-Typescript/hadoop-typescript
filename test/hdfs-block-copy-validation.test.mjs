import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeReplicaState as State } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';
import { verifyBlockRange } from '../src/hdfs/server/block-metadata.js';

const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
const source = { blockPoolId: 'BP-copy', blockId: 20n, generationStamp: 100n };
const bytes = Buffer.from(Array.from({ length: 1400 }, (_, i) => (i * 13) % 251));

async function withStore(run) {
  const root = await mkdtemp(join(tmpdir(), 'block-copy-'));
  try {
    const store = new HdfsDataNodeBlockStore(root, 4096n);
    const writer = await store.beginWrite(source, checksum);
    await writer.write(bytes, 0n, true); await writer.finish();
    await run(store, root);
  } finally { await rm(root, { recursive: true, force: true }); }
}

it('preserves the source and restores its state when a copy is retried', () => withStore(async store => {
  const { blockPoolId, blockId, generationStamp } = source;
  await store.initReplicaRecovery(blockPoolId, blockId, generationStamp, 101n);
  const args = [blockPoolId, blockId, generationStamp, 101n, BigInt(bytes.length), 725n, 21n];
  const target = await store.updateReplicaUnderRecovery(...args);
  expect(target).toMatchObject({ blockId: 21n, generationStamp: 101n, numBytes: 725n, state: State.FINALIZED });
  expect((await store.getBlock(blockPoolId, blockId)).state).toBe(State.FINALIZED);
  await store.initReplicaRecovery(blockPoolId, blockId, generationStamp, 101n);
  expect((await store.getBlock(blockPoolId, blockId)).state).toBe(State.RUR);
  expect(await store.updateReplicaUnderRecovery(...args)).toMatchObject({ blockId: 21n, numBytes: 725n });
  expect((await store.getBlock(blockPoolId, blockId)).state).toBe(State.FINALIZED);
  for (const [id, stamp, expected] of [[20n, 100n, bytes], [21n, 101n, bytes.subarray(0, 725)]]) {
    const replica = await store.openBlock(blockPoolId, id, stamp);
    try {
      expect(await replica.file.readFile()).toEqual(expected);
      await verifyBlockRange(replica.file, replica.metadata, checksum, 0n, BigInt(expected.length), BigInt(expected.length));
    } finally { await replica.file.close(); await replica.metadata.close(); }
  }
}));

it('rejects conflicting copy targets and invalid recovery lengths', () => withStore(async store => {
  const { blockPoolId, blockId, generationStamp } = source;
  const other = await store.beginWrite({ blockPoolId, blockId: 22n, generationStamp: 90n }, checksum);
  await other.write(bytes, 0n, true); await other.finish();
  await store.initReplicaRecovery(blockPoolId, blockId, generationStamp, 101n);
  const recover = (stamp, length, target) =>
    store.updateReplicaUnderRecovery(blockPoolId, blockId, stamp, 101n, 1400n, length, target);
  await expect(recover(100n, -1n, 21n)).rejects.toThrow(/Invalid copy-on-truncate/);
  await expect(recover(100n, 1401n, 21n)).rejects.toThrow(/Invalid copy-on-truncate/);
  await expect(recover(100n, 700n, -1n)).rejects.toThrow(/Invalid copy-on-truncate/);
  await expect(recover(100n, 700n, 22n)).rejects.toThrow(/already exists with different metadata/);
  await expect(recover(99n, 700n, 21n)).rejects.toThrow(/not under recovery/);
  expect(await recover(100n, 700n, 21n)).toMatchObject({ numBytes: 700n, state: State.FINALIZED });
}));

it('verifies the source before copying a replica', () => withStore(async (store, root) => {
  const { blockPoolId, blockId, generationStamp } = source;
  await store.initReplicaRecovery(blockPoolId, blockId, generationStamp, 101n);
  const data = (await readdir(root)).find(name => name.endsWith('.data'));
  await writeFile(join(root, data), Buffer.alloc(bytes.length, 0xff));
  await expect(store.updateReplicaUnderRecovery(blockPoolId, blockId, 100n, 101n, 1400n, 725n, 21n))
    .rejects.toThrow(/checksum/i);
  expect(await store.getBlock(blockPoolId, 21n)).toBeUndefined();
}));
