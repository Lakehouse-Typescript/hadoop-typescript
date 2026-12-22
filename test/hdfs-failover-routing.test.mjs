import { afterEach, expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopRpcClient, RemoteRpcException } from '../src/common/ipc/index.js';
import { IOException } from '../src/common/io/index.js';
import { HdfsNameNodeFailoverClient } from '../src/hdfs/client/name-node-failover-client.js';

const header = { methodName: 'getFileInfo', declaringClassProtocolName: 'client', clientProtocolVersion: 1n };
const endpoints = [1, 2, 3].map(port => ({ host: 'localhost', port }));
const remote = name => new RemoteRpcException({ callId: 0, status: 1, exceptionClassName: `org.example.${name}` });

function options() {
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.client.failover.random.order', 'false');
  configuration.set('dfs.client.failover.sleep.base.millis', '0');
  configuration.set('dfs.client.failover.max.attempts', '2');
  return { endpoints, nameserviceId: 'cluster', protocolName: 'client', configuration, rpcOptions: endpoints[0] };
}

afterEach(() => vi.restoreAllMocks());

it('preserves call IDs and retry counts across standby and observer failovers', async () => {
  const response = { header: {}, payload: Buffer.from('ok') };
  const clients = [
    { callProtobuf: vi.fn().mockRejectedValue(remote('StandbyException')) },
    { callProtobuf: vi.fn().mockRejectedValue(remote('ObserverRetryOnActiveException')) },
    { callProtobuf: vi.fn().mockResolvedValue(response) },
  ].map(client => ({ ...client, isClosed: false, effectiveUser: 'user03', close: vi.fn() }));
  const connect = vi.spyOn(HadoopRpcClient, 'connect').mockImplementation(async ({ port }) => clients[port - 1]);
  const client = await HdfsNameNodeFailoverClient.connect(options());
  try {
    expect(client.effectiveUser).toBe('user03');
    expect(await client.callProtobuf(header, Buffer.alloc(0), { callId: 42 })).toBe(response);
    expect(connect.mock.calls.map(([options]) => options.port)).toEqual([1, 2, 3]);
    clients.forEach((rpc, retryCount) => expect(rpc.callProtobuf).toHaveBeenCalledWith(
      header, expect.any(Buffer), expect.objectContaining({ callId: 42, retryCount })));
  } finally { client.close(); }
  await expect(client.callProtobuf(header, Buffer.alloc(0))).rejects.toThrow(/closed/);
});

it('retries a retriable response on the same endpoint and reconnects a closed client', async () => {
  const first = { isClosed: false, close: vi.fn(), callProtobuf: vi.fn(async () => {
    first.isClosed = true;
    throw remote('RetriableException');
  }) };
  const second = { isClosed: false, close: vi.fn(), callProtobuf: vi.fn().mockResolvedValue({ payload: Buffer.alloc(0) }) };
  const connect = vi.spyOn(HadoopRpcClient, 'connect').mockResolvedValueOnce(first).mockResolvedValueOnce(second);
  const client = await HdfsNameNodeFailoverClient.connect(options());
  try {
    await client.callProtobuf(header, Buffer.alloc(0));
    expect(connect.mock.calls.map(([options]) => options.port)).toEqual([1, 1]);
    expect(second.callProtobuf).toHaveBeenCalledWith(header, expect.any(Buffer),
      expect.objectContaining({ callId: 0, retryCount: 1 }));
  } finally { client.close(); }
});

it('does not retry an unclassified call and reserves IDs while calls are pending', async () => {
  let finish;
  const pending = new Promise(resolve => { finish = resolve; });
  const failure = new IOException('connection closed');
  const rpc = { isClosed: false, close: vi.fn(), callProtobuf: vi.fn()
    .mockReturnValueOnce(pending).mockRejectedValueOnce(failure) };
  const connect = vi.spyOn(HadoopRpcClient, 'connect').mockResolvedValue(rpc);
  const client = await HdfsNameNodeFailoverClient.connect(options());
  try {
    const call = client.callProtobuf(header, Buffer.alloc(0), { callId: 7 });
    await expect(client.callProtobuf(header, Buffer.alloc(0), { callId: 7 })).rejects.toThrow(/already in use/);
    await expect(client.callProtobuf({ ...header, methodName: 'unknown' }, Buffer.alloc(0))).rejects.toBe(failure);
    expect(connect).toHaveBeenCalledTimes(1);
    finish({ payload: Buffer.alloc(0) });
    await call;
  } finally { finish({ payload: Buffer.alloc(0) }); client.close(); }
});
