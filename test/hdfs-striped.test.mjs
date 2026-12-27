import { mkdtemp, rm } from 'node:fs/promises';
import { once } from 'node:events';
import { createConnection } from 'node:net';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsDataNodeReplicaState } from '../src/hdfs/protocol/data-node-protocol.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { CRC32C, ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { HdfsDataNodeServer, HdfsFileSystem, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { encodeBlockToken, encodeDatanodeInfo, encodeExtendedBlock } from '../src/hdfs/protocol/block-locations.js';
import { decodeHdfsBlockChecksum, encodeHdfsBlockChecksumOptions } from '../src/hdfs/protocol/block-checksum.js';
import { DataNodeSocketReader } from '../src/hdfs/protocol/data-node-transport.js';
import { encodeHdfsErasureCodingPolicyProto } from '../src/hdfs/protocol/erasure-coding-policy.js';
import { CLIENT_NAMENODE_PROTOCOL_NAME, CLIENT_NAMENODE_PROTOCOL_VERSION } from '../src/hdfs/client/name-node-client.js';

async function groupChecksum(node, group, policy, length, mode, packed = false) {
  const base = new ProtobufWriter().writeMessage(1, encodeExtendedBlock(group))
    .writeMessage(2, encodeBlockToken(group.blockToken));
  const locations = new ProtobufWriter();
  for (const location of group.locations) locations.writeMessage(1, encodeDatanodeInfo(location));
  const request = new ProtobufWriter().writeMessage(1, base).writeMessage(2, locations);
  for (const token of group.blockTokens ?? []) request.writeMessage(3, encodeBlockToken(token));
  request.writeMessage(4, encodeHdfsErasureCodingPolicyProto(policy));
  if (packed) request.writeBytes(5, group.blockIndices);
  else for (const index of group.blockIndices) request.writeUInt32(5, index);
  request.writeUInt64(6, length).writeMessage(7, encodeHdfsBlockChecksumOptions(mode));
  const socket = createConnection({ host: '127.0.0.1', port: node.getAddress().port });
  try {
    await once(socket, 'connect');
    socket.write(Buffer.concat([Buffer.from([0, 28, 90]), request.toDelimitedBuffer()]));
    const response = new ProtobufReader(await new DataNodeSocketReader(socket).readDelimitedMessage(2 * 1024 * 1024));
    const status = response.nextField();
    const code = response.readEnum(status);
    if (code !== 0) {
      let message;
      for (let field = response.nextField(); field !== null; field = response.nextField()) {
        if (field.fieldNumber === 5) message = response.readString(field);
        else response.skipField(field);
      }
      throw new Error('Group checksum failed with status ' + code + ': ' + message);
    }
    const checksum = response.nextField();
    expect(checksum.fieldNumber).toBe(3);
    return decodeHdfsBlockChecksum(response.readBytes(checksum));
  } finally { socket.destroy(); }
}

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
    host: '127.0.0.1', port: 0, configuration: config, dataNodeHeartbeatExpirationMs: 5000 });
  const nodes = [];
  let client, fs, statsRpc;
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
    statsRpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port, protocolName: CLIENT_NAMENODE_PROTOCOL_NAME });
    const stats = async () => {
      const response = await statsRpc.callProtobuf({ methodName: 'getFsStats',
        declaringClassProtocolName: CLIENT_NAMENODE_PROTOCOL_NAME, clientProtocolVersion: CLIENT_NAMENODE_PROTOCOL_VERSION }, Buffer.alloc(0));
      const reader = new ProtobufReader(response.payload), values = new Map();
      for (let field = reader.nextField(); field !== null; field = reader.nextField()) values.set(field.fieldNumber, reader.readUInt64(field));
      return values;
    };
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
    const initial = Buffer.from('first striped block group'.repeat(60));
    const extra = Buffer.from('second striped block group'.repeat(40));
    const initialOutput = await client.createOutputStream('/ec/appended', { blockSize: 2048 });
    try { await initialOutput.write(initial); } finally { await initialOutput.close(); }
    await expect(client.appendOutputStream('/ec/appended', { newBlock: false })).rejects.toThrow(/new block group/);
    const append = await client.appendOutputStream('/ec/appended');
    try { await append.write(extra); } finally { await append.close(); }
    expect(await client.readRange('/ec/appended')).toEqual(Buffer.concat([initial, extra]));
    const getLocations = client.getBlockLocations.bind(client);
    const withoutPolicy = vi.spyOn(client, 'getBlockLocations').mockImplementation(async (...args) => {
      const locations = await getLocations(...args);
      if (locations === undefined) return undefined;
      const { erasureCodingPolicy: _policy, ...remaining } = locations;
      return remaining;
    });
    const getPolicy = vi.spyOn(client, 'getErasureCodingPolicy');
    const session = client.createReadSession('/ec/appended');
    try {
      expect(await session.readAt(0, initial.length)).toEqual(initial);
      expect(await session.seekToNewSource(0)).toBe(true);
      expect(getPolicy).toHaveBeenCalled();
      getPolicy.mockResolvedValue(undefined);
      await expect(client.readRange('/ec/appended')).rejects.toThrow(/no erasure coding policy/);
      expect(await session.seekToNewSource(0)).toBe(false);
      await expect(client.createReadSession('/ec/appended').seekToNewSource(0)).rejects.toThrow(/no erasure coding policy/);
    } finally { await session.close(); getPolicy.mockRestore(); withoutPolicy.mockRestore(); }
    const tiny = await client.createOutputStream('/ec/tiny', { blockSize: 2048 });
    try { await tiny.write(Buffer.alloc(100, 19)); } finally { await tiny.close(); }
    const tinyChecksum = await client.getFileChecksum('/ec/tiny');
    const locations = client.getBlockLocations.bind(client);
    const missingData = vi.spyOn(client, 'getBlockLocations').mockImplementation(async (...args) => {
      const page = await locations(...args);
      if (page === undefined || !String(args[0]).endsWith('/tiny')) return page;
      const withoutFirstShard = block => {
        const indexes = [...block.blockIndices].map((index, position) => ({ index, position })).filter(({ index }) => index !== 0);
        const select = values => values === undefined ? undefined : values.length === 0 ? [] : indexes.map(({ position }) => values[position]);
        return { ...block, blockIndices: Buffer.from(indexes.map(({ index }) => index)), locations: select(block.locations),
          blockTokens: select(block.blockTokens), storageIds: select(block.storageIds), storageTypes: select(block.storageTypes),
          cachedLocations: select(block.cachedLocations) };
      };
      return { ...page, blocks: page.blocks.map(withoutFirstShard),
        ...(page.lastBlock === undefined ? {} : { lastBlock: withoutFirstShard(page.lastBlock) }) };
    });
    try { expect((await client.getFileChecksum('/ec/tiny')).equals(tinyChecksum)).toBe(true); }
    finally { missingData.mockRestore(); }
    const file = new Path('/ec/striped');
    const bytes = Buffer.from(Array.from({ length: 15_321 }, (_, i) => (i * 17 + Math.floor(i / 97)) & 255));
    const output = await fs.create(file, { blockSize: 2048n });
    await output.write(bytes.subarray(0, 4000));
    await output.hflush();
    const openLocations = await client.getBlockLocations('/ec/striped', 0n, 1n);
    expect(openLocations.underConstruction).toBe(true);
    expect(openLocations.isLastBlockComplete).toBe(false);
    expect(openLocations.lastBlock?.blockIndices).toBeDefined();
    await output.write(bytes.subarray(4000));
    await output.hsync();
    await output.close();
    expect((await fs.getFileStatus(file)).isErasureCoded()).toBe(true);
    const info = await client.getLocatedFileInfo('/ec/striped', true);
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
    for (const length of [1024n, first.numBytes]) {
      const checksum = await groupChecksum(dataNode, first, info.locations.erasureCodingPolicy, length, 'COMPOSITE_CRC', true);
      expect(checksum.checksum.readUInt32BE()).toBe(new CRC32C().update(bytes.subarray(0, Number(length))).digest());
    }
    expect((await groupChecksum(dataNode, first, info.locations.erasureCodingPolicy, first.numBytes, 'MD5CRC')).checksum).toHaveLength(16);
    expect((await stats()).get(4)).toBe(0n);
    await dataNode.close();
    for (let i = 0; i < 400 && server.getDataNodeStatuses().filter(node => node.live).length === 5; i++) await sleep(50);
    const degraded = await stats();
    expect(degraded.get(4)).toBeGreaterThan(0n);
    expect(degraded.get(6)).toBe(0n);
    expect(await read(0, 3073)).toEqual(bytes.subarray(0, 3073));
    const input = await fs.open(file);
    try {
      const ranges = [{ offset: 6100, length: 180 }, { offset: 9, length: 1500 }, { offset: 15000, length: 321 }];
      expect(await input.readVectored(ranges, { maxReadSize: 0 }))
        .toEqual(ranges.map(({ offset, length }) => bytes.subarray(offset, offset + length)));
      expect(input.getPos()).toBe(0);
    } finally { await input.close(); }
    expect((await fs.getFileChecksum(file)).getBytes().readUInt32BE()).toBe(new CRC32C().update(bytes).digest());
    config.set('dfs.checksum.combine.mode', 'MD5MD5CRC');
    expect((await fs.getFileChecksum(file)).equals(md5)).toBe(true);
    const spare = new HdfsDataNodeServer({ dataDirectory: join(root, 'spare'), blockPoolId: 'BP-striped',
      configuration: config, nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
    nodes.push(spare);
    await spare.listen();
    const missingId = first.blockId + BigInt(first.blockIndices[0]);
    let recovered;
    for (let i = 0; i < 400 && recovered?.state !== HdfsDataNodeReplicaState.FINALIZED; i++) {
      recovered = await spare.getStoredBlock(missingId);
      if (recovered?.state !== HdfsDataNodeReplicaState.FINALIZED) await sleep(100);
    }
    expect(recovered?.state).toBe(HdfsDataNodeReplicaState.FINALIZED);
    expect(recovered?.generationStamp).toBe(first.generationStamp);
    expect(await read(0, bytes.length)).toEqual(bytes);
    const duplicate = new HdfsDataNodeServer({ dataDirectory: join(root, 'duplicate'), blockPoolId: 'BP-striped',
      configuration: config, nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
    nodes.push(duplicate);
    await duplicate.listen();
    const volume = duplicate.getStorageVolumes()[0];
    await spare.transferBlock(recovered, [{ info: duplicate.getInfo(), storageUuid: volume.storageUuid, storageType: volume.storageType }]);
    expect(await duplicate.getStoredBlock(missingId)).toBeDefined();
    for (let i = 0; i < 200; i++) {
      const copies = await Promise.all([spare, duplicate].map(node => node.getStoredBlock(missingId)));
      if (copies.filter(Boolean).length === 1) break;
      await sleep(100);
    }
    expect((await Promise.all([spare, duplicate].map(node => node.getStoredBlock(missingId)))).filter(Boolean)).toHaveLength(1);
    expect(await read(0, bytes.length)).toEqual(bytes);
    await Promise.allSettled(nodes.map(node => node.close()));
    for (let i = 0; i < 400 && server.getDataNodeStatuses().some(node => node.live); i++) await sleep(50);
    expect((await stats()).get(6)).toBeGreaterThan(0n);
    await fs.delete(dir, true);
    await fs.disableErasureCodingPolicy(added.policy.name);
    await fs.removeErasureCodingPolicy(added.policy.name);
  } finally {
    await fs?.close(); client?.close(); statsRpc?.close();
    await Promise.allSettled(nodes.map(node => node.close()));
    await server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 150_000);
