import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HadoopRpcClient, RemoteRpcException } from '../src/common/ipc/index.js';
import { ChecksumType, DataChecksum, ProtobufWriter } from '../src/common/io/index.js';
import { readDataNodeBlock, readDataNodeChecksumType } from '../src/hdfs/client/data-node-reader.js';
import { encodeExtendedBlock } from '../src/hdfs/protocol/block-locations.js';
import { CLIENT_DATANODE_PROTOCOL_NAME, createClientDatanodeMethodHeader } from '../src/hdfs/protocol/client-datanode-protocol.js';
import { HdfsDataNodeReplicaState } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';
import { HdfsDataNodeServer } from '../src/hdfs/server/data-node-server.js';

it('transfers finalized blocks and rejects unavailable or damaged replicas', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-local-transfer-'));
  const sourceDirectory = join(root, 'source'), targetDirectory = join(root, 'target');
  const pool = 'BP-transfer-local';
  const block = { blockPoolId: pool, blockId: 42n, generationStamp: 100n };
  const bytes = Buffer.from(Array.from({ length: 1800 }, (_, i) => (i * 17) & 255));
  const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
  const store = new HdfsDataNodeBlockStore(sourceDirectory, 4096n);
  const writer = await store.beginWrite(block, checksum);
  await writer.write(bytes, 0n, true); await writer.finish();
  const firstFiles = await readdir(sourceDirectory);
  const damagedBlock = { ...block, blockId: 43n };
  const damagedWriter = await store.beginWrite(damagedBlock, checksum);
  await damagedWriter.write(bytes, 0n, true); await damagedWriter.finish();
  const damagedPath = join(sourceDirectory, (await readdir(sourceDirectory))
    .find(name => name.endsWith('.data') && !firstFiles.includes(name)));
  const source = new HdfsDataNodeServer({ dataDirectory: sourceDirectory, blockPoolId: pool, host: '127.0.0.1' });
  const target = new HdfsDataNodeServer({ dataDirectory: targetDirectory, blockPoolId: pool, host: '127.0.0.1' });
  let rpc;
  try {
    await source.listen(); await target.listen();
    const volume = target.getStorageVolumes()[0];
    const destinations = [{ info: target.getInfo(), storageUuid: volume.storageUuid, storageType: volume.storageType }];
    const report = { ...block, numBytes: BigInt(bytes.length) };
    await expect(source.transferBlock(report, [])).rejects.toThrow(/requires a target/);
    await expect(source.transferBlock({ ...report, blockId: 44n }, destinations)).rejects.toThrow(/not stored/);
    await expect(source.transferBlock({ ...report, numBytes: 1n }, destinations)).rejects.toThrow(/length differs/);
    const located = { ...report, fileOffset: 0n, locations: [], storageTypes: [], storageIds: [], corrupt: false,
      blockToken: { identifier: Buffer.alloc(0), password: Buffer.alloc(0), kind: '', service: '' } };
    expect(await readDataNodeChecksumType(located, '127.0.0.1', source.getInfo().xferPort, { clientName: 'reader' }))
      .toBe(ChecksumType.CRC32C);
    const read = (candidate, clientName = 'reader') => readDataNodeBlock(candidate, 0n, 1n, '127.0.0.1',
      source.getInfo().xferPort, { clientName });
    await expect(read({ ...located, blockId: 44n })).rejects.toThrow(/not stored/);
    await expect(read({ ...located, numBytes: report.numBytes + 1n })).rejects.toThrow(/requested/);
    await expect(read(located, '')).rejects.toThrow(/client name/);
    expect((await read(located)).equals(bytes.subarray(0, 1))).toBe(true);
    rpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port: source.getInfo().ipcPort,
      protocolName: CLIENT_DATANODE_PROTOCOL_NAME });
    const visibleLength = candidate => rpc.callProtobuf(createClientDatanodeMethodHeader('getReplicaVisibleLength'),
      new ProtobufWriter().writeMessage(1, encodeExtendedBlock(candidate)).toBuffer());
    expect((await visibleLength(located)).payload.length).toBeGreaterThan(0);
    const missing = await visibleLength({ ...located, blockId: 44n }).catch(error => error);
    expect(missing).toBeInstanceOf(RemoteRpcException);
    expect(missing.remoteClassName).toMatch(/ReplicaNotFoundException$/);
    await source.transferBlock(report, destinations);
    let replica;
    for (let i = 0; i < 200 && replica?.state !== HdfsDataNodeReplicaState.FINALIZED; i++) {
      replica = await target.getStoredBlock(block.blockId);
      if (replica?.state !== HdfsDataNodeReplicaState.FINALIZED) await sleep(50);
    }
    expect(replica).toMatchObject({ numBytes: report.numBytes,
      generationStamp: block.generationStamp, state: HdfsDataNodeReplicaState.FINALIZED });
    const copy = await new HdfsDataNodeBlockStore(targetDirectory, 4096n).openBlock(pool, block.blockId, block.generationStamp);
    try { expect(await copy.file.readFile()).toEqual(bytes); }
    finally { await copy.file.close(); await copy.metadata.close(); }
    await writeFile(damagedPath, Buffer.alloc(bytes.length, 0xff));
    await expect(source.transferBlock({ ...damagedBlock, numBytes: report.numBytes }, destinations)).rejects.toThrow(/checksum/i);
    await source.close();
    await expect(source.transferBlock(report, destinations)).rejects.toThrow(/closed/);
  } finally {
    rpc?.close();
    await Promise.allSettled([source.close(), target.close()]);
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
