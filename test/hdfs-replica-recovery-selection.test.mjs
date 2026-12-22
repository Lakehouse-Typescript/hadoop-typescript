import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { ChecksumType, DataChecksum } from '../src/common/io/index.js';
import { HdfsDataNodeReplicaState as State } from '../src/hdfs/protocol/data-node-protocol.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';
import { HdfsDataNodeServer } from '../src/hdfs/server/data-node-server.js';

const pool = 'BP-recovery-selection';
const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
const bytes = Buffer.from(Array.from({ length: 1200 }, (_, i) => (i * 13) & 255));

it('selects and updates real local and remote replicas during recovery', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-recovery-selection-'));
  const nodes = [];
  try {
    const fixtures = [
      [[1n, 900, true], [2n, 1000, false], [3n, 900, true], [4n, 1000, true], [6n, 800, true]],
      [[1n, 900, true], [2n, 700, false], [3n, 800, true], [4n, 1000, false]],
    ];
    for (const [index, blocks] of fixtures.entries()) {
      const directory = join(root, String(index));
      const store = new HdfsDataNodeBlockStore(directory, 4096n);
      for (const [blockId, length, finalized] of blocks) {
        const writer = await store.beginWrite({ blockPoolId: pool, blockId, generationStamp: 100n }, checksum);
        await writer.write(bytes.subarray(0, length), 0n, true);
        if (finalized) await writer.finish();
        else await writer.suspend();
      }
      const node = new HdfsDataNodeServer({ dataDirectory: directory, blockPoolId: pool,
        datanodeUuid: 'node-' + index, socketTimeoutMs: 2000 });
      nodes.push(node);
      await node.listen();
    }
    const [leader, remote] = nodes;
    const locations = nodes.map(node => node.getInfo());
    const commits = [];
    leader.commitRecoveredBlock = async request => { commits.push(request); };
    const recover = (blockId, extra = {}) => leader.recoverBlock({ blockPoolId: pool, blockId,
      generationStamp: 100n, newGenerationStamp: 101n, numBytes: 1000n, locations, ...extra });

    await recover(1n);
    expect(commits.at(-1)).toMatchObject({ newLength: 900n, deleteBlock: false,
      targets: locations.map(info => ({ info, storageUuid: expect.any(String) })) });
    for (const node of nodes) expect(await node.getStoredBlock(1n))
      .toMatchObject({ generationStamp: 101n, numBytes: 900n, state: State.FINALIZED });

    await recover(2n);
    expect(commits.at(-1)).toMatchObject({ newLength: 700n, targets: expect.arrayContaining([
      { info: locations[0], storageUuid: expect.any(String) }, { info: locations[1], storageUuid: expect.any(String) },
    ]) });
    for (const node of nodes) expect(await node.getStoredBlock(2n))
      .toMatchObject({ generationStamp: 101n, numBytes: 700n, state: State.FINALIZED });

    await expect(recover(3n)).rejects.toThrow(/inconsistent lengths/);
    await recover(4n, { truncateBlock: { blockId: 40n, generationStamp: 101n, numBytes: 600n } });
    expect(commits.at(-1)).toMatchObject({ newLength: 600n, deleteBlock: false });
    for (const node of nodes) {
      expect(await node.getStoredBlock(40n)).toMatchObject({ generationStamp: 101n, numBytes: 600n });
      expect(await node.getStoredBlock(4n)).toMatchObject({ generationStamp: 100n, numBytes: 1000n });
    }
    await recover(5n);
    expect(commits.at(-1)).toMatchObject({ newLength: 0n, deleteBlock: true, targets: [] });
    await recover(6n);
    expect(commits.at(-1).targets).toEqual([{ info: locations[0], storageUuid: expect.any(String) }]);
    expect(await remote.getStoredBlock(6n)).toBeUndefined();
    await expect(recover(1n, { generationStamp: 102n, newGenerationStamp: 103n }))
      .rejects.toThrow(/All DataNodes failed/);
  } finally {
    await Promise.allSettled(nodes.map(node => node.close()));
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
