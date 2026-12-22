import { createHash } from 'node:crypto';
import { mkdir, mkdtemp, readdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeReplicaState as Replica } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';
import { verifyBlockRange } from '../src/hdfs/server/block-metadata.js';

const block = { blockPoolId: 'BP-startup', blockId: 42n, generationStamp: 100n };
const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
const data = Buffer.from(Array.from({ length: 1200 }, (_, index) => index % 251));

it('cleans a failed replica creation and permits a retry', async () => {
  const root = await mkdtemp(join(tmpdir(), 'block-create-failure-'));
  try {
    const store = new HdfsDataNodeBlockStore(root, 4096n);
    await store.initialize();
    const name = createHash('sha256').update(block.blockPoolId).update('\0').update(String(block.blockId)).digest('hex');
    const manifest = join(root, name + '.json');
    await mkdir(manifest);
    await expect(store.beginWrite(block, checksum)).rejects.toThrow();
    expect(await readdir(root)).toEqual([name + '.json']);
    expect(await store.getBlock(block.blockPoolId, block.blockId)).toBeUndefined();
    await rm(manifest, { recursive: true });
    const writer = await store.beginWrite(block, checksum);
    await writer.write(data, 0n, true);
    expect(await writer.finish()).toMatchObject({ numBytes: 1200n });
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('rebuilds legacy checksum metadata and validates persisted replicas on startup', async () => {
  const root = await mkdtemp(join(tmpdir(), 'block-startup-'));
  try {
    const store = new HdfsDataNodeBlockStore(root, 4096n);
    const writer = await store.beginWrite(block, checksum);
    await writer.write(data, 0n, true); await writer.finish();
    const names = await readdir(root);
    const path = extension => join(root, names.find(name => name.endsWith(extension)));
    const manifestPath = path('.json'), dataPath = path('.data'), metadataPath = path('.meta');
    const manifest = JSON.parse(await readFile(manifestPath, 'utf8'));
    const initialize = (max = 4096n) => new HdfsDataNodeBlockStore(root, max).initialize();
    await expect(initialize(1000n)).rejects.toThrow(/maximum block length/);
    await rename(dataPath, dataPath + '.saved');
    await expect(initialize()).rejects.toThrow(/missing its data file/);
    await rename(dataPath + '.saved', dataPath);
    await rm(metadataPath);
    await expect(initialize()).rejects.toThrow(/missing checksum metadata/);
    const legacy = { ...manifest };
    delete legacy.checksumMetadataVersion;
    await writeFile(manifestPath, JSON.stringify(legacy));
    const restored = new HdfsDataNodeBlockStore(root, 4096n);
    await restored.initialize();
    expect(JSON.parse(await readFile(manifestPath, 'utf8')).checksumMetadataVersion).toBe(1);
    const replica = await restored.openBlock(block.blockPoolId, block.blockId, block.generationStamp);
    try {
      expect(await replica.file.readFile()).toEqual(data);
      await verifyBlockRange(replica.file, replica.metadata, checksum, 0n, 1200n, 1200n);
    } finally { await replica.file.close(); await replica.metadata.close(); }
    await writeFile(dataPath, data.subarray(0, 1000));
    await expect(initialize()).rejects.toThrow(/metadata records/);
    await writeFile(dataPath, data);
    await writeFile(manifestPath, JSON.stringify({ ...manifest, checksumType: 99 }));
    await expect(initialize()).rejects.toThrow(/unsupported checksum type/);
    await writeFile(manifestPath, JSON.stringify({ ...manifest, bytesPerChecksum: 0 }));
    await expect(initialize()).rejects.toThrow(/invalid checksum parameters/);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('rejects inconsistent persisted recovery state before opening a replica', async () => {
  const root = await mkdtemp(join(tmpdir(), 'block-manifest-recovery-'));
  try {
    const store = new HdfsDataNodeBlockStore(root, 4096n);
    const writer = await store.beginWrite(block, checksum);
    await writer.write(data, 0n, true);
    await writer.finish();
    const manifestPath = join(root, (await readdir(root)).find(name => name.endsWith('.json')));
    const manifest = JSON.parse(await readFile(manifestPath, 'utf8'));
    const recovering = { ...manifest, state: Replica.RUR, recoveryId: '101', originalState: Replica.FINALIZED };
    const cases = [
      [null, /Invalid HDFS block manifest/],
      [{ ...manifest, state: Replica.RUR }, /inconsistent recovery metadata/],
      [{ ...recovering, recoveryId: '100' }, /inconsistent recovery metadata/],
      [{ ...recovering, pendingRecoveryLength: '1201' }, /inconsistent recovery metadata/],
      [{ ...recovering, pendingRecoveryLength: '512', pendingRecoveryChecksum: 1 }, /inconsistent recovery checksum metadata/],
      [{ ...manifest, pendingRecoveryChecksum: 1 }, /inconsistent recovery checksum metadata/],
    ];
    for (const [value, message] of cases) {
      await writeFile(manifestPath, JSON.stringify(value));
      await expect(new HdfsDataNodeBlockStore(root, 4096n).initialize()).rejects.toThrow(message);
    }
    await writeFile(manifestPath, '{');
    await expect(new HdfsDataNodeBlockStore(root, 4096n).initialize()).rejects.toThrow(/read HDFS block manifest/);
    await writeFile(manifestPath, JSON.stringify(manifest));
    await new HdfsDataNodeBlockStore(root, 4096n).initialize();
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('validates replica generations and serializes concurrent writes', async () => {
  const root = await mkdtemp(join(tmpdir(), 'block-generations-'));
  try {
    expect(() => new HdfsDataNodeBlockStore(root, Number.MAX_SAFE_INTEGER + 1)).toThrow(/Invalid/);
    expect(() => new HdfsDataNodeBlockStore(root, 0x20_0000_0000_0000n)).toThrow(/safe local file offset/);
    const store = new HdfsDataNodeBlockStore(root, 4096n);
    await store.initialize();
    await expect(store.beginWrite({ ...block, blockId: -1n }, checksum)).rejects.toThrow(/Invalid HDFS block ID/);
    await expect(store.beginWrite({ ...block, generationStamp: -1n }, checksum)).rejects.toThrow(/generation stamp/);
    const first = store.beginWrite(block, checksum);
    const second = store.beginWrite(block, checksum);
    const [writer, duplicate] = await Promise.all([first, second.catch(error => error)]);
    expect(duplicate.message).toMatch(/already being modified|already exists/);
    await writer.write(data, 0n, true);
    await writer.finish();
    await expect(store.openBlock(block.blockPoolId, block.blockId, 101n)).rejects.toThrow(/generation stamp/);
    await expect(store.getReplicaVisibleLength(block.blockPoolId, block.blockId, 101n)).rejects.toThrow(/older generation/);
    await expect(store.updateReplicaUnderRecovery(block.blockPoolId, block.blockId, 100n, 101n, 1200n, 800n))
      .rejects.toThrow(/not under recovery/);
    await store.initReplicaRecovery(block.blockPoolId, block.blockId, 100n, 101n);
    expect(await store.initReplicaRecovery(block.blockPoolId, block.blockId, 100n, 101n)).toMatchObject({ state: Replica.RUR });
    await expect(store.initReplicaRecovery(block.blockPoolId, block.blockId, 100n, 100n)).rejects.toThrow(/already has recovery generation/);
    await store.updateReplicaUnderRecovery(block.blockPoolId, block.blockId, 100n, 101n, 1200n, 800n);
    expect(await store.initReplicaRecovery(block.blockPoolId, block.blockId, 100n, 101n)).toMatchObject({ state: Replica.FINALIZED });
  } finally { await rm(root, { recursive: true, force: true }); }
});
