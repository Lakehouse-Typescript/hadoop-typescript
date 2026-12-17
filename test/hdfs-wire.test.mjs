import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createConnection } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'vitest';
import { ChecksumType, DataChecksum, ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { HdfsDataNodeServer } from '../src/hdfs/index.js';
import { encodeExtendedBlock } from '../src/hdfs/protocol/block-locations.js';
import { DataNodeSocketReader } from '../src/hdfs/protocol/data-node-transport.js';
import { HdfsDataNodeBlockStore } from '../src/hdfs/server/block-store.js';

test('HDFS accepts Hadoop write requests with trailing pinning hints', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-wire-'));
  const node = new HdfsDataNodeServer({ dataDirectory: root, blockPoolId: 'BP-wire' });
  let socket;
  try {
    await node.listen();
    const block = encodeExtendedBlock({ blockPoolId: 'BP-wire', blockId: 1001n, generationStamp: 1001n, numBytes: 0n });
    const baseHeader = new ProtobufWriter().writeMessage(1, block).toBuffer();
    const clientHeader = new ProtobufWriter().writeMessage(1, baseHeader).writeString(2, 'client').toBuffer();
    const checksum = new ProtobufWriter().writeEnum(1, ChecksumType.CRC32C).writeUInt32(2, 512).toBuffer();
    const request = new ProtobufWriter()
      .writeMessage(1, clientHeader)
      .writeEnum(4, 6)
      .writeUInt32(5, 1)
      .writeUInt64(6, 0n)
      .writeUInt64(7, 0n)
      .writeUInt64(8, 1001n)
      .writeMessage(9, checksum)
      .writeBool(15, false)
      .toDelimitedBuffer();
    socket = createConnection({ host: '127.0.0.1', port: node.getAddress().port });
    await once(socket, 'connect');
    socket.write(Buffer.concat([Buffer.from([0, 28, 80]), request]));
    const response = new ProtobufReader(await new DataNodeSocketReader(socket).readDelimitedMessage(1024));
    const status = response.nextField();
    assert.equal(status?.fieldNumber, 1);
    assert.equal(response.readEnum(status), 0);
  } finally {
    socket?.destroy();
    await node.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('HDFS reads send checksums when the request omits the optional flag', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-read-wire-'));
  const options = { dataDirectory: root, blockPoolId: 'BP-wire' };
  let node = new HdfsDataNodeServer(options);
  let socket;
  try {
    await node.listen();
    await node.close();
    const store = new HdfsDataNodeBlockStore(root, 1024 * 1024);
    const data = Buffer.from('hello');
    const block = { blockPoolId: 'BP-wire', blockId: 1001n, generationStamp: 1001n, numBytes: 5n };
    const session = await store.beginWrite(block, new DataChecksum(ChecksumType.CRC32C, 512));
    await session.write(data, 0n, true);
    await session.finish();
    node = new HdfsDataNodeServer(options);
    await node.listen();

    const baseHeader = new ProtobufWriter().writeMessage(1, encodeExtendedBlock(block)).toBuffer();
    const clientHeader = new ProtobufWriter().writeMessage(1, baseHeader).writeString(2, 'client').toBuffer();
    const request = new ProtobufWriter()
      .writeMessage(1, clientHeader)
      .writeUInt64(2, 0n)
      .writeUInt64(3, block.numBytes)
      .toDelimitedBuffer();
    socket = createConnection({ host: '127.0.0.1', port: node.getAddress().port });
    await once(socket, 'connect');
    socket.write(Buffer.concat([Buffer.from([0, 28, 81]), request]));
    const response = new ProtobufReader(await new DataNodeSocketReader(socket).readDelimitedMessage(1024));
    const status = response.nextField();
    assert.equal(status?.fieldNumber, 1);
    assert.equal(response.readEnum(status), 0);
    const info = response.nextField();
    assert.equal(info?.fieldNumber, 4);
    const checksumInfo = response.readMessage(info);
    const checksumField = checksumInfo.nextField();
    assert.equal(checksumField?.fieldNumber, 1);
    const checksum = checksumInfo.readMessage(checksumField);
    const type = checksum.nextField();
    assert.equal(type?.fieldNumber, 1);
    assert.equal(checksum.readEnum(type), ChecksumType.CRC32C);
  } finally {
    socket?.destroy();
    await node.close();
    await rm(root, { recursive: true, force: true });
  }
});
