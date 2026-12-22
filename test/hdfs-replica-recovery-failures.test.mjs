import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, expect, it, vi } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeReplicaState as State } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';

const faults = vi.hoisted(() => ({}));
vi.mock('node:fs/promises', async importOriginal => {
  const original = await importOriginal();
  return {
    ...original,
    copyFile: async (...args) => {
      if (faults.copy) { faults.copy = false; throw new Error('disk full'); }
      return original.copyFile(...args);
    },
    rename: async (...args) => {
      if (faults.rename?.(args[1])) { faults.rename = undefined; throw new Error('disk unavailable'); }
      return original.rename(...args);
    },
  };
});

const block = { blockPoolId: 'BP-recovery-failures', blockId: 10n, generationStamp: 100n };
const data = Buffer.from(Array.from({ length: 1500 }, (_, i) => i & 255));
const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
const roots = [];
afterEach(async () => {
  delete faults.copy; delete faults.rename;
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })));
});
async function fixture() {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-replica-failures-'));
  roots.push(root);
  const store = new HdfsDataNodeBlockStore(root, 4096n);
  const writer = await store.beginWrite(block, checksum);
  await writer.write(data, 0n, true);
  await writer.finish();
  await store.initReplicaRecovery(block.blockPoolId, block.blockId, 100n, 101n);
  return { root, store };
}
async function expectBytes(store, id, generation, expected) {
  const replica = await store.openBlock(block.blockPoolId, id, generation);
  try { expect(await replica.file.readFile()).toEqual(expected); }
  finally { await replica.file.close(); await replica.metadata.close(); }
}

it('restores the previous recovery state when a newer recovery cannot be persisted', async () => {
  const { store } = await fixture();
  faults.rename = destination => destination.endsWith('.json');
  await expect(store.initReplicaRecovery(block.blockPoolId, block.blockId, 100n, 102n)).rejects.toThrow();
  expect(await store.getBlock(block.blockPoolId, block.blockId)).toMatchObject({
    generationStamp: 100n, state: State.RUR, recoveryId: 101n, originalState: State.FINALIZED,
  });
  await store.updateReplicaUnderRecovery(block.blockPoolId, block.blockId, 100n, 101n, 1500n, 725n);
  await expectBytes(store, block.blockId, 101n, data.subarray(0, 725));
});

it('resumes a pending truncation after staging fails', async () => {
  const { root, store } = await fixture();
  faults.copy = true;
  const recover = () => store.updateReplicaUnderRecovery(block.blockPoolId, block.blockId, 100n, 101n, 1500n, 725n);
  await expect(recover()).rejects.toThrow(/Could not stage recovered/);
  expect((await readdir(root)).some(name => name.startsWith('.recovery-'))).toBe(false);
  expect(await recover()).toMatchObject({ generationStamp: 101n, numBytes: 725n, state: State.FINALIZED });
  await expectBytes(store, block.blockId, 101n, data.subarray(0, 725));
});

it('cleans failed copy-on-truncate staging and retries a failed target manifest', async () => {
  const { root, store } = await fixture();
  const originalFiles = (await readdir(root)).sort();
  const recover = () => store.updateReplicaUnderRecovery(block.blockPoolId, block.blockId, 100n, 101n, 1500n, 725n, 11n);
  faults.copy = true;
  await expect(recover()).rejects.toThrow(/Could not stage copy-on-truncate/);
  expect((await readdir(root)).sort()).toEqual(originalFiles);
  let targetData;
  faults.rename = destination => {
    if (destination.endsWith('.data')) targetData = destination;
    return targetData !== undefined && destination === targetData.replace(/\.data$/, '.json');
  };
  await expect(recover()).rejects.toThrow(/disk unavailable/);
  expect((await readdir(root)).sort()).toEqual(originalFiles);
  expect(await store.getBlock(block.blockPoolId, 11n)).toBeUndefined();
  expect(await recover()).toMatchObject({ blockId: 11n, generationStamp: 101n, numBytes: 725n });
  await expectBytes(store, block.blockId, 100n, data);
  await expectBytes(store, 11n, 101n, data.subarray(0, 725));
});
