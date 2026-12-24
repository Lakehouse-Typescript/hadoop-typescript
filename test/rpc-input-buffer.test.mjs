import { once } from 'node:events';
import { connect, createServer } from 'node:net';
import { afterEach, expect, it, vi } from 'vitest';
import { HadoopRpcClient, HadoopRpcServer, encodeRpcConnectionPreamble } from '../src/common/ipc/index.js';
import { HadoopRpcUnwrappedFrames } from '../src/common/ipc/kerberos-sasl.js';
import { RpcInputBuffer } from '../src/common/ipc/rpc-input-buffer.js';

const megabyte = 1024 * 1024;
const cleanups = [];
afterEach(async () => {
  vi.restoreAllMocks();
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

function countCopiedBytes() {
  let copied = 0;
  const concat = Buffer.concat;
  vi.spyOn(Buffer, 'concat').mockImplementation((chunks, length) => {
    const result = concat.call(Buffer, chunks, length);
    copied += result.length;
    return result;
  });
  return () => copied;
}
function frameHeader(length) {
  const data = Buffer.alloc(4);
  data.writeInt32BE(length);
  return data;
}

it('returns bytes in order across chunk boundaries', () => {
  const data = Buffer.from(Array.from({ length: 1000 }, (_value, index) => (index * 7) & 0xff));
  for (const size of [1, 2, 3, 5, 64, 999]) {
    const buffer = new RpcInputBuffer();
    const output = [];
    for (let offset = 0; offset < data.length; offset += size) {
      buffer.push(data.subarray(offset, offset + size));
      if (buffer.length >= 7) {
        expect(buffer.peekInt32()).toBe(data.readInt32BE(output.reduce((total, chunk) => total + chunk.length, 0)));
        output.push(buffer.read(7));
      }
    }
    output.push(buffer.read(buffer.length));
    expect(Buffer.concat(output)).toEqual(data);
    expect(buffer.length).toBe(0);
    expect(buffer.peekInt32()).toBeUndefined();
  }
  const buffer = new RpcInputBuffer();
  buffer.push(Buffer.from([0xff, 0xff]));
  buffer.push(Buffer.alloc(0));
  expect(buffer.peekInt32()).toBeUndefined();
  buffer.push(Buffer.from([0xff, 0xfe]));
  expect(buffer.peekInt32()).toBe(-2);
  expect(() => buffer.read(5)).toThrow(RangeError);
});

it('copies single bytes a bounded number of times', () => {
  const copied = countCopiedBytes();
  const buffer = new RpcInputBuffer();
  for (let index = 0; index < 65536; index++) buffer.push(Buffer.from([index & 0xff]));
  expect(copied()).toBeLessThanOrEqual(16 * 65536);
  expect(buffer.read(65536).subarray(254, 258)).toEqual(Buffer.from([254, 255, 0, 1]));
});

it('receives a large request without copying it again for every chunk', async () => {
  const server = new HadoopRpcServer({ host: '127.0.0.1', port: 0 });
  await server.listen();
  cleanups.push(() => server.close());
  const socket = connect(server.getAddress().port, '127.0.0.1');
  cleanups.push(() => socket.destroy());
  await once(socket, 'connect');
  const closed = new Promise(resolve => { socket.on('close', resolve); });
  socket.on('error', () => {});
  const copied = countCopiedBytes();
  socket.write(encodeRpcConnectionPreamble());
  socket.write(frameHeader(16 * megabyte));
  // The frame's content is invalid, so the server closes the connection once it has read all of it.
  socket.write(Buffer.alloc(16 * megabyte));
  await closed;
  expect(copied()).toBeLessThan(32 * megabyte);
});

it('receives a large response without copying it again for every chunk', async () => {
  const peer = createServer(socket => {
    socket.on('error', () => {});
    socket.once('data', async () => {
      socket.write(frameHeader(16 * megabyte));
      socket.write(Buffer.alloc(16 * megabyte));
    });
  });
  peer.listen(0, '127.0.0.1');
  await once(peer, 'listening');
  cleanups.push(() => new Promise(resolve => { peer.close(resolve); }));
  const client = await HadoopRpcClient.connect({ host: '127.0.0.1', port: peer.address().port, protocolName: 'example.Large',
    connectRetries: 0 });
  cleanups.push(() => client.close());
  const copied = countCopiedBytes();
  await expect(client.callProtobuf({ methodName: 'run', declaringClassProtocolName: 'example.Large',
    clientProtocolVersion: 1n }, Buffer.alloc(0))).rejects.toThrow();
  expect(copied()).toBeLessThan(32 * megabyte);
});

it('collects unwrapped frames without copying them again for every message', () => {
  const frames = new HadoopRpcUnwrappedFrames(8 * megabyte);
  const copied = countCopiedBytes();
  const body = Buffer.alloc(4 * megabyte, 0x61);
  const wrapped = [frameHeader(body.length), body, frameHeader(3), Buffer.from('end')];
  const data = Buffer.from(wrapped.map(part => part.toString('latin1')).join(''), 'latin1');
  const received = [];
  for (let offset = 0; offset < data.length; offset += 65000) received.push(...frames.push(data.subarray(offset, offset + 65000)));
  expect(received.map(frame => frame.length)).toEqual([body.length, 3]);
  expect(received[0].equals(body)).toBe(true);
  expect(received[1].toString()).toBe('end');
  expect(copied()).toBeLessThan(8 * megabyte);
});

it('rejects an oversized or invalid length as soon as it arrives', async () => {
  const server = new HadoopRpcServer({ host: '127.0.0.1', port: 0, maximumRequestLength: 1024 });
  await server.listen();
  cleanups.push(() => server.close());
  for (const length of [1025, 0, -1]) {
    const socket = connect(server.getAddress().port, '127.0.0.1');
    cleanups.push(() => socket.destroy());
    socket.on('error', () => {});
    const closed = new Promise(resolve => { socket.on('close', resolve); });
    socket.write(Buffer.concat([encodeRpcConnectionPreamble(), frameHeader(length)]));
    await closed;
  }
  expect(() => new HadoopRpcUnwrappedFrames(1024).push(frameHeader(1025))).toThrow(/length/);
});
