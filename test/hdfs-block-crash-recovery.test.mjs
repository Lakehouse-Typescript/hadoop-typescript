import { appendFile, mkdtemp, open, readFile, readdir, rename, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeReplicaState } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';
import { getBlockMetadataPath, trimBlockMetadata, verifyBlockRange } from '../src/hdfs/server/block-metadata.js';

const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
const block = { blockPoolId: 'BP-crash', blockId: 11n, generationStamp: 100n };
const data = Buffer.from(Array.from({ length: 1601 }, (_, i) => (i * 31 + 7) & 255));

async function fixture(root, finalized = true) {
  const store = new HdfsDataNodeBlockStore(root, 10000n);
  const writer = await store.beginWrite(block, checksum);
  await writer.write(data, 0n, true);
  if (finalized) await writer.finish();
  else await writer.suspend();
  const names = await readdir(root);
  const manifest = join(root, names.find(name => name.endsWith('.json')));
  const dataPath = join(root, names.find(name => name.endsWith('.data')));
  return { store, manifest, dataPath };
}

async function verifyReplica(store, generation, expected) {
  const replica = await store.openBlock(block.blockPoolId, block.blockId, generation);
  try {
    expect(replica.numBytes).toBe(BigInt(expected.length));
    expect(await replica.file.readFile()).toEqual(expected);
    await verifyBlockRange(replica.file, replica.metadata, checksum, 0n, replica.numBytes, replica.numBytes);
  } finally {
    await replica.file.close();
    await replica.metadata.close();
  }
}

it.each(['before truncation', 'after truncation', 'after checksum trim'])('finishes a pending recovery %s', async phase => {
  const root = await mkdtemp(join(tmpdir(), 'block-crash-'));
  try {
    const { store, manifest, dataPath } = await fixture(root);
    const recovery = await store.initReplicaRecovery(block.blockPoolId, block.blockId, 100n, 101n);
    expect(recovery.state).toBe(HdfsDataNodeReplicaState.RUR);
    const pending = JSON.parse(await readFile(manifest, 'utf8'));
    const length = 725;
    pending.pendingRecoveryLength = String(length);
    if (phase !== 'before truncation') {
      if (phase === 'after truncation') {
        pending.pendingRecoveryChecksum = checksum.computeChunkedSums(data.subarray(512, length)).readUInt32BE(0);
      }
      const file = await open(dataPath, 'r+');
      try {
        await file.truncate(length);
        if (phase === 'after checksum trim') await trimBlockMetadata(file, getBlockMetadataPath(dataPath), checksum, BigInt(length));
      } finally { await file.close(); }
    }
    await writeFile(manifest, JSON.stringify(pending));
    const restored = new HdfsDataNodeBlockStore(root, 10000n);
    await restored.initialize();
    await verifyReplica(restored, 101n, data.subarray(0, length));
    const finalManifest = JSON.parse(await readFile(manifest, 'utf8'));
    expect(finalManifest).toMatchObject({ generationStamp: '101', numBytes: '725', state: HdfsDataNodeReplicaState.FINALIZED });
    expect(finalManifest.pendingRecoveryLength).toBeUndefined();
    expect(finalManifest.pendingRecoveryChecksum).toBeUndefined();
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('rejects corrupted data in a partially completed recovery', async () => {
  const root = await mkdtemp(join(tmpdir(), 'block-crash-corrupt-'));
  try {
    const { store, manifest, dataPath } = await fixture(root);
    await store.initReplicaRecovery(block.blockPoolId, block.blockId, 100n, 101n);
    const pending = JSON.parse(await readFile(manifest, 'utf8'));
    pending.pendingRecoveryLength = '725';
    pending.pendingRecoveryChecksum = checksum.computeChunkedSums(data.subarray(512, 725)).readUInt32BE(0);
    await writeFile(manifest, JSON.stringify(pending));
    const corrupted = Buffer.from(data.subarray(0, 725));
    corrupted[600] ^= 0xff;
    await writeFile(dataPath, corrupted);
    await expect(new HdfsDataNodeBlockStore(root, 10000n).initialize()).rejects.toThrow(/checksum/i);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('closes block handles after missing or damaged checksum metadata', async () => {
  const root = await mkdtemp(join(tmpdir(), 'block-metadata-recovery-'));
  try {
    const { store, dataPath } = await fixture(root);
    const metadata = getBlockMetadataPath(dataPath), saved = metadata + '.saved';
    const original = await readFile(metadata);
    await rename(metadata, saved);
    try { await expect(store.openBlock(block.blockPoolId, block.blockId, 100n)).rejects.toThrow(); }
    finally { await rename(saved, metadata); }
    const damaged = Buffer.from(original);
    damaged[0] ^= 0xff;
    await writeFile(metadata, damaged);
    try {
      await expect(store.openBlock(block.blockPoolId, block.blockId, 100n)).rejects.toThrow(/checksum metadata.*header/);
    } finally { await writeFile(metadata, original); }
    await verifyReplica(store, 100n, data);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('rolls back an interrupted append and removes orphan staging files', async () => {
  const root = await mkdtemp(join(tmpdir(), 'block-crash-append-'));
  try {
    const { manifest, dataPath } = await fixture(root, false);
    await appendFile(dataPath, Buffer.from('uncommitted'));
    await expect(new HdfsDataNodeBlockStore(root, BigInt(data.length)).initialize())
      .rejects.toThrow(/maximum block length/);
    for (const name of ['.incoming-stale', '.manifest-stale', '.metadata-stale', '.recovery-stale', 'orphan.data', 'orphan.meta']) {
      await writeFile(join(root, name), 'stale');
    }
    const restored = new HdfsDataNodeBlockStore(root, 10000n);
    await restored.initialize();
    expect((await stat(dataPath)).size).toBe(data.length);
    expect(JSON.parse(await readFile(manifest, 'utf8')).numBytes).toBe(String(data.length));
    expect((await readdir(root)).sort()).toEqual((await readdir(root)).filter(name => /\.(data|meta|json)$/.test(name)).sort());
    expect(await readdir(root)).not.toContain('orphan.data');
    await restored.initReplicaRecovery(block.blockPoolId, block.blockId, 100n, 101n);
    await restored.updateReplicaUnderRecovery(block.blockPoolId, block.blockId, 100n, 101n, BigInt(data.length), 800n);
    await verifyReplica(restored, 101n, data.subarray(0, 800));
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('copies a truncated replica and safely repeats the recovery', async () => {
  const root = await mkdtemp(join(tmpdir(), 'block-crash-copy-'));
  try {
    const { store } = await fixture(root);
    await store.initReplicaRecovery(block.blockPoolId, block.blockId, 100n, 101n);
    const args = [block.blockPoolId, block.blockId, 100n, 101n, BigInt(data.length), 725n, 12n];
    const target = await store.updateReplicaUnderRecovery(...args);
    expect(target).toMatchObject({ blockId: 12n, generationStamp: 101n, numBytes: 725n });
    expect(await store.updateReplicaUnderRecovery(...args)).toMatchObject({ blockId: 12n, numBytes: 725n });
    await verifyReplica(store, 100n, data);
    const copy = await store.openBlock(block.blockPoolId, 12n, 101n);
    try {
      expect(await copy.file.readFile()).toEqual(data.subarray(0, 725));
      await verifyBlockRange(copy.file, copy.metadata, checksum, 0n, 725n, 725n);
    } finally { await copy.file.close(); await copy.metadata.close(); }
  } finally { await rm(root, { recursive: true, force: true }); }
});
