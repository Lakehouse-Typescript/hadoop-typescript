import { once } from 'node:events';
import { connect, createServer } from 'node:net';
import { ChecksumType, DataChecksum, ProtobufReader, ProtobufWriter } from '../../src/common/io/index.js';
import { encodeDatanodeInfo, encodeExtendedBlock } from '../../src/hdfs/protocol/block-locations.js';
import { DataNodeSocketReader } from '../../src/hdfs/protocol/data-node-transport.js';

export const checksum = new DataChecksum(ChecksumType.CRC32C, 512);
export const emptyToken = { identifier: Buffer.alloc(0), password: Buffer.alloc(0), kind: '', service: '' };
export const Stage = { append: 0, appendRecovery: 1, streaming: 2, streamingRecovery: 3, closeRecovery: 5, create: 6 };

const encodeToken = () => new ProtobufWriter().writeBytes(1, emptyToken.identifier).writeBytes(2, emptyToken.password)
  .writeString(3, '').writeString(4, '');

/** Speaks the DataTransfer protocol packet by packet, so that tests can misbehave like a failing client. */
export async function openRawConnection(node) {
  const socket = connect(node.xferPort, node.ipAddress);
  socket.on('error', () => undefined);
  await once(socket, 'connect');
  const input = new DataNodeSocketReader(socket);
  const send = (opcode, request) => {
    const header = Buffer.from([0, 28, opcode]);
    socket.write(Buffer.concat([header, request.toDelimitedBuffer()]));
  };
  const readResponse = async () => {
    const reader = new ProtobufReader(await input.readDelimitedMessage(65_536));
    const response = { status: undefined, firstBadLink: '', message: '' };
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) response.status = reader.readEnum(field);
      else if (field.fieldNumber === 2) response.firstBadLink = reader.readString(field);
      else if (field.fieldNumber === 5) response.message = reader.readString(field);
      else reader.skipField(field);
    }
    return response;
  };
  return {
    socket, send, readResponse,
    async writeBlock(block, { stage = Stage.create, targets = [], minimum = 0n, maximum = 0n, generationStamp = 0n } = {}) {
      const base = new ProtobufWriter().writeMessage(1, encodeExtendedBlock(block)).writeMessage(2, encodeToken());
      const request = new ProtobufWriter()
        .writeMessage(1, new ProtobufWriter().writeMessage(1, base).writeString(2, 'raw-client'));
      for (const target of targets) request.writeMessage(2, encodeDatanodeInfo(target));
      request.writeEnum(4, stage).writeUInt32(5, targets.length + 1).writeUInt64(6, minimum).writeUInt64(7, maximum)
        .writeUInt64(8, generationStamp).writeMessage(9, new ProtobufWriter().writeEnum(1, 2).writeUInt32(2, 512))
        .writeMessage(10, new ProtobufWriter()).writeEnum(11, 1);
      for (const _ of targets) request.writeEnum(12, 1);
      send(80, request);
      return readResponse();
    },
    async transferBlock(block, target, storageId) {
      const base = new ProtobufWriter().writeMessage(1, encodeExtendedBlock(block)).writeMessage(2, encodeToken());
      send(86, new ProtobufWriter().writeMessage(1, new ProtobufWriter().writeMessage(1, base).writeString(2, 'raw-client'))
        .writeMessage(2, encodeDatanodeInfo(target)).writeEnum(3, 1).writeString(4, storageId));
      return readResponse();
    },
    sendPacket(sequenceNumber, offset, data, lastPacket = false) {
      const sums = lastPacket ? Buffer.alloc(0) : checksum.computeChunkedSums(data);
      const header = new ProtobufWriter().writeSFixed64(1, BigInt(offset)).writeSFixed64(2, BigInt(sequenceNumber))
        .writeBool(3, lastPacket).writeSFixed32(4, data.length).toBuffer();
      const lengths = Buffer.alloc(6);
      lengths.writeInt32BE(4 + data.length + sums.length, 0);
      lengths.writeInt16BE(header.length, 4);
      socket.write(Buffer.concat([lengths, header, sums, data]));
    },
    async readAck() {
      const reader = new ProtobufReader(await input.readDelimitedMessage(65_536));
      const ack = { sequenceNumber: undefined, replies: [] };
      for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
        if (field.fieldNumber === 1) ack.sequenceNumber = Number(reader.readSInt64(field));
        else if (field.fieldNumber === 2) ack.replies.push(reader.readEnum(field));
        else reader.skipField(field);
      }
      return ack;
    },
  };
}

/** Stands between a client and a DataNode to cut or stall the connection at a chosen moment. */
export async function startProxy(target) {
  const sockets = new Set();
  let refusing = false, stalled = false;
  const server = createServer(client => {
    if (refusing) { client.destroy(); return; }
    const upstream = connect(target.xferPort, target.ipAddress);
    for (const [from, to] of [[client, upstream], [upstream, client]]) {
      sockets.add(from);
      from.on('error', () => undefined);
      from.on('data', data => { if (!stalled) to.write(data); });
      from.on('close', () => { sockets.delete(from); to.destroy(); });
    }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return {
    node: { ...target, xferPort: server.address().port },
    cut() { refusing = true; for (const socket of sockets) socket.destroy(); },
    stall() { stalled = true; },
    close() { for (const socket of sockets) socket.destroy(); server.close(); },
  };
}
