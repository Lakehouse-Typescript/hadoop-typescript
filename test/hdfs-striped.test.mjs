import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { CRC32C } from '../src/common/io/index.js';
import { HdfsDataNodeServer, HdfsFileSystem, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';

it('writes multiple striped groups and reconstructs an unavailable data cell', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-striped-'));
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username, 'dfs.blocksize': '2048', 'dfs.bytes-per-checksum': '512',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.client.socket-timeout': '1000', 'dfs.namenode.redundancy.interval.seconds': '1',
    'dfs.datanode.ec.reconstruction.stripedread.buffer.size': '512', 'dfs.block.access.token.enable': 'true',
  })) config.set(key, value);
  const server = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-striped',
    host: '127.0.0.1', port: 0, configuration: config, dataNodeHeartbeatExpirationMs: 500 });
  const nodes = [];
  let client, fs;
  try {
    await server.listen();
    const port = server.getAddress().port;
    for (let i = 0; i < 5; i++) {
      const node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn' + i), blockPoolId: 'BP-striped',
        configuration: config, nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
      nodes.push(node);
      await node.listen();
    }
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration: config,
      userInfo: { effectiveUser: userInfo().username } });
    let reports = [];
    for (let i = 0; i < 100 && reports.length < 5; i++) {
      reports = await client.getDatanodeStorageReport();
      if (reports.length < 5) await sleep(50);
    }
    expect(reports).toHaveLength(5);
    fs = new HdfsFileSystem(config, new HadoopUri('hdfs', '127.0.0.1:' + port, '/'));
    const dir = new Path('/ec');
    await fs.mkdirs(dir);
    const definition = { schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2 }, cellSize: 1024 };
    const [added] = await fs.addErasureCodingPolicies([definition]);
    expect(added.succeed).toBe(true);
    await fs.enableErasureCodingPolicy(added.policy.name);
    await fs.setErasureCodingPolicy(dir, added.policy.name);
    const file = new Path('/ec/striped');
    const bytes = Buffer.from(Array.from({ length: 15_321 }, (_, i) => (i * 17 + Math.floor(i / 97)) & 255));
    const output = await fs.create(file, { blockSize: 2048n });
    await output.write(bytes.subarray(0, 4000));
    await output.hflush();
    await output.write(bytes.subarray(4000));
    await output.hsync();
    await output.close();
    expect((await fs.getFileStatus(file)).isErasureCoded()).toBe(true);
    const info = await client.getLocatedFileInfo('/ec/striped');
    expect(info.locations.blocks.length).toBeGreaterThan(1);
    const read = async (offset, length) => {
      const stream = await fs.open(file);
      try { stream.seek(offset); const result = Buffer.alloc(length); await stream.readFully(result); return result; }
      finally { await stream.close(); }
    };
    expect(await read(0, bytes.length)).toEqual(bytes);
    const md5 = await fs.getFileChecksum(file);
    expect(md5.getAlgorithmName()).toContain('MD5');
    config.set('dfs.checksum.combine.mode', 'COMPOSITE_CRC');
    for (const length of [1, 1024, 2049, bytes.length]) {
      const checksum = await fs.getFileChecksum(file, length);
      expect(checksum.getAlgorithmName()).toBe('COMPOSITE-CRC32C');
      expect(checksum.getBytes().readUInt32BE()).toBe(new CRC32C().update(bytes.subarray(0, length)).digest());
    }
    const first = info.locations.blocks[0];
    const dataNode = nodes.find(node => node.getInfo().datanodeUuid === first.locations[0].datanodeUuid);
    expect(dataNode).toBeDefined();
    await dataNode.close();
    expect(await read(0, 3073)).toEqual(bytes.subarray(0, 3073));
    expect((await fs.getFileChecksum(file)).getBytes().readUInt32BE()).toBe(new CRC32C().update(bytes).digest());
    config.set('dfs.checksum.combine.mode', 'MD5MD5CRC');
    expect((await fs.getFileChecksum(file)).equals(md5)).toBe(true);
    const spare = new HdfsDataNodeServer({ dataDirectory: join(root, 'spare'), blockPoolId: 'BP-striped',
      configuration: config, nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
    nodes.push(spare);
    await spare.listen();
    const missingId = first.blockId + BigInt(first.blockIndices[0]);
    let recovered;
    for (let i = 0; i < 200 && !recovered; i++) {
      recovered = await spare.getStoredBlock(missingId);
      if (!recovered) await sleep(100);
    }
    expect(recovered?.generationStamp).toBe(first.generationStamp);
    expect(await read(0, bytes.length)).toEqual(bytes);
    await fs.delete(dir, true);
    await fs.disableErasureCodingPolicy(added.policy.name);
    await fs.removeErasureCodingPolicy(added.policy.name);
  } finally {
    await fs?.close(); client?.close();
    await Promise.allSettled(nodes.map(node => node.close()));
    await server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 90_000);
