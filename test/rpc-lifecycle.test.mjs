import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HadoopRpcClient, HadoopRpcServer } from '../src/common/ipc/index.js';
import { HadoopConfiguration } from '../src/common/config/index.js';

const protocol = { protocolName: 'example.Protocol', protocolVersion: 1n };
const header = methodName => ({ methodName, declaringClassProtocolName: protocol.protocolName,
  clientProtocolVersion: protocol.protocolVersion });
const serverOptions = { host: '127.0.0.1', port: 0 };
const clientOptions = port => ({ host: '127.0.0.1', port, protocolName: protocol.protocolName,
  connectRetries: 0, connectTimeoutRetries: 0 });

it.each([
  [{ host: '' }, /host/], [{ port: 0 }, /port/], [{ protocolName: '' }, /protocol name/],
  [{ clientId: Buffer.alloc(15) }, /client ID/], [{ serviceClass: 256 }, /service class/],
  [{ maximumResponseLength: -1 }, /response length/], [{ requestTimeoutMs: -1 }, /request timeout/],
  [{ connectRetries: -1 }, /connection retries/], [{ connectTimeoutRetries: -1 }, /timeout retries/],
  [{ connectRetryIntervalMs: -1 }, /retry interval/], [{ connectTimeoutMs: -1 }, /connect timeout/],
])('validates client options %o', async (overrides, message) => {
  await expect(HadoopRpcClient.connect({ ...clientOptions(12345), ...overrides })).rejects.toThrow(message);
});

it('registers protocols, multiplexes calls and reports application errors', async () => {
  const config = new HadoopConfiguration();
  config.set('ipc.ping.interval', '20');
  const server = new HadoopRpcServer(serverOptions);
  let client, release, entered;
  const started = new Promise(resolve => { entered = resolve; });
  const waiting = new Promise(resolve => { release = resolve; });
  const definition = { ...protocol, methods: {
    echo: request => request,
    async wait(request) { entered(); await waiting; return request; },
    fail() { throw new Error('request failed'); },
  } };
  try {
    expect(() => server.getAddress()).toThrow(/not listening/);
    expect(() => server.registerProtocol({ ...definition, protocolName: '' })).toThrow(/name/);
    expect(() => server.registerProtocol({ ...definition, protocolVersion: -1 })).toThrow(/version/);
    server.registerProtocol(definition);
    expect(() => server.registerProtocol(definition)).toThrow(/already registered/);
    await Promise.all([server.listen(), server.listen()]);
    expect(() => server.registerProtocol({ ...definition, protocolName: 'other' })).toThrow(/before/);
    client = await HadoopRpcClient.connect({ ...clientOptions(server.getAddress().port), configuration: config });
    const id = client.clientId;
    id.fill(0);
    expect(client.clientId).not.toEqual(id);
    const pending = client.callProtobuf(header('wait'), Buffer.from('first'), { callId: 10 });
    await started;
    await expect(client.callProtobuf(header('echo'), Buffer.alloc(0), { callId: 10 })).rejects.toThrow(/already in use/);
    await expect(client.callProtobuf(header('echo'), Buffer.alloc(0), { callId: -1 })).rejects.toThrow(/call ID/);
    expect((await client.callProtobuf(header('echo'), Buffer.from('second'))).payload.toString()).toBe('second');
    await sleep(50);
    release();
    expect((await pending).payload.toString()).toBe('first');
    await expect(client.callProtobuf(header('fail'), Buffer.alloc(0))).rejects.toThrow(/request failed/);
    await expect(client.callProtobuf(header('unknown'), Buffer.alloc(0))).rejects.toThrow(/Unknown method/);
    await expect(client.callProtobuf({ ...header('echo'), clientProtocolVersion: 2n }, Buffer.alloc(0)))
      .rejects.toThrow(/version/);
    expect((await client.callProtobuf(header('echo'), Buffer.from('still open'))).payload.toString()).toBe('still open');
  } finally {
    release?.(); client?.close(); await server.close(); await server.close();
  }
  await expect(server.listen()).rejects.toThrow(/closed/);
});

it('closes pending requests on timeout and retries a service that starts later', async () => {
  const first = new HadoopRpcServer(serverOptions);
  await first.listen();
  const port = first.getAddress().port;
  await first.close();
  const server = new HadoopRpcServer({ ...serverOptions, port });
  server.registerProtocol({ ...protocol, methods: { wait: async () => { await sleep(200); return Buffer.alloc(0); },
    echo: request => request } });
  let client;
  try {
    const connecting = HadoopRpcClient.connect({ ...clientOptions(port), connectRetries: 40, connectRetryIntervalMs: 20 });
    await sleep(60);
    await server.listen();
    client = await connecting;
    expect((await client.callProtobuf(header('echo'), Buffer.from('ready'))).payload.toString()).toBe('ready');
    await expect(client.callProtobuf(header('wait'), Buffer.alloc(0), { timeoutMs: 30 })).rejects.toThrow(/timed out/);
    expect(client.isClosed).toBe(true);
    await expect(client.callProtobuf(header('echo'), Buffer.alloc(0))).rejects.toThrow(/closed/);
  } finally { client?.close(); await server.close(); }
}, 10_000);

it('reports a busy listener and can start after the address is released', async () => {
  const first = new HadoopRpcServer(serverOptions);
  await first.listen();
  const second = new HadoopRpcServer({ ...serverOptions, port: first.getAddress().port });
  try {
    await expect(second.listen()).rejects.toThrow(/Could not start/);
    await first.close();
    await second.listen();
    expect(second.getAddress().port).toBeGreaterThan(0);
  } finally { await first.close(); await second.close(); }
});
