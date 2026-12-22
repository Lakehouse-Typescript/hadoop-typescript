import { afterEach, expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { HadoopRpcAuthenticationException, HadoopRpcClient, RemoteRpcException } from '../src/common/ipc/index.js';
import { IOException } from '../src/common/io/index.js';
import { YarnResourceManagerRpcClient } from '../src/yarn/client/resource-manager-rpc-client.js';

const header = methodName => ({ methodName, declaringClassProtocolName: 'test', clientProtocolVersion: 1 });
const standby = () => new RemoteRpcException({ callId: 0, status: 1, exceptionClassName: 'org.example.StandbyException' });
const result = { header: {}, payload: Buffer.from('active') };
const options = (overrides = {}) => {
  const configuration = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'yarn.resourcemanager.ha.enabled': 'true',
    'yarn.resourcemanager.ha.rm-ids': 'one,two',
    'yarn.test.address.one': 'localhost:10001',
    'yarn.test.address.two': 'localhost:10002',
    'yarn.client.failover-max-attempts': '2',
    'yarn.client.failover-sleep-base-ms': '1',
    'yarn.client.failover-sleep-max-ms': '1',
    'yarn.resourcemanager.connect.max-wait.ms': '10000',
    ...overrides,
  })) configuration.set(key, value);
  return { configuration, addressKey: 'yarn.test.address', defaultAddress: 'localhost:8032', protocolName: 'test' };
};
const connection = call => ({ callProtobuf: vi.fn(call), close: vi.fn() });
afterEach(() => vi.restoreAllMocks());

it('shares the active endpoint and preserves call IDs across concurrent standby responses', async () => {
  const first = connection(async () => { throw standby(); });
  const second = connection(async () => result);
  const connect = vi.spyOn(HadoopRpcClient, 'connect').mockImplementation(async ({ port }) => port === 10001 ? first : second);
  const client = await YarnResourceManagerRpcClient.connect(options());
  try {
    const replies = await Promise.all([
      client.callProtobuf(header('getClusterMetrics'), Buffer.alloc(0)),
      client.callProtobuf(header('getApplications'), Buffer.alloc(0)),
    ]);
    expect(replies).toEqual([result, result]);
    expect(connect.mock.calls.map(([o]) => o.port)).toEqual([10001, 10002]);
    expect(connect.mock.calls[0][0].clientId).toEqual(connect.mock.calls[1][0].clientId);
    for (const [index, [, , retry]] of second.callProtobuf.mock.calls.entries()) {
      const initial = first.callProtobuf.mock.calls[index][2];
      expect(retry.callId).toBe(initial.callId);
      expect(retry.retryCount).toBe(1);
      expect(retry.timeoutMs).toBeGreaterThan(0);
    }
  } finally { client.close(); }
  await Promise.resolve();
  expect(first.close).toHaveBeenCalledOnce();
  expect(second.close).toHaveBeenCalledOnce();
});

it('retries network failures for replayable calls and preserves nonreplayable failures', async () => {
  const first = connection(async () => { throw new IOException('connection lost'); });
  const second = connection(async () => result);
  vi.spyOn(HadoopRpcClient, 'connect').mockImplementation(async ({ port }) => port === 10001 ? first : second);
  const client = await YarnResourceManagerRpcClient.connect(options());
  try {
    await expect(client.callProtobuf(header('unknownMutation'), Buffer.alloc(0))).rejects.toThrow('connection lost');
    expect(second.callProtobuf).not.toHaveBeenCalled();
    expect(await client.callProtobuf(header('getClusterMetrics'), Buffer.alloc(0), { callId: 99 })).toEqual(result);
    expect(first.close).toHaveBeenCalledOnce();
    expect(second.callProtobuf.mock.calls[0][2]).toMatchObject({ callId: 99, retryCount: 1 });
  } finally { client.close(); }
  await expect(client.callProtobuf(header('getApplications'), Buffer.alloc(0))).rejects.toThrow(/closed/);
});

it('fails over after endpoint authentication errors and propagates application errors', async () => {
  const denied = new RemoteRpcException({ callId: 0, status: 1, exceptionClassName: 'AccessControlException' });
  const active = connection(async () => { throw denied; });
  const connect = vi.spyOn(HadoopRpcClient, 'connect').mockImplementation(async ({ port }) => {
    if (port === 10001) throw new HadoopRpcAuthenticationException('endpoint authentication failed');
    return active;
  });
  const client = await YarnResourceManagerRpcClient.connect(options());
  try {
    expect(connect).toHaveBeenCalledTimes(2);
    await expect(client.callProtobuf(header('getApplications'), Buffer.alloc(0))).rejects.toBe(denied);
    expect(connect).toHaveBeenCalledTimes(2);
  } finally { client.close(); }
});

it('validates HA configuration and supports a directly addressed manager', async () => {
  await expect(YarnResourceManagerRpcClient.connect(options({ 'yarn.resourcemanager.ha.rm-ids': 'one,one' })))
    .rejects.toThrow(/distinct IDs/);
  await expect(YarnResourceManagerRpcClient.connect(options({ 'yarn.client.failover-sleep-base-ms': '0' })))
    .rejects.toThrow(/sleep base/);
  const missing = options();
  missing.configuration.unset('yarn.test.address.two');
  await expect(YarnResourceManagerRpcClient.connect(missing)).rejects.toThrow(/Missing ResourceManager address/);
  missing.configuration.set('yarn.resourcemanager.hostname.two', 'localhost');
  const direct = connection(async () => result);
  const connect = vi.spyOn(HadoopRpcClient, 'connect').mockResolvedValue(direct);
  const ha = await YarnResourceManagerRpcClient.connect(missing);
  expect(connect.mock.calls[0][0]).toMatchObject({ host: 'localhost', port: 10001 });
  ha.close();
  const client = await YarnResourceManagerRpcClient.connect({ ...missing, host: '127.0.0.1', port: 9000 });
  try {
    expect(connect.mock.calls[1][0]).toMatchObject({ host: '127.0.0.1', port: 9000 });
    expect(await client.callProtobuf(header('getApplications'), Buffer.alloc(0))).toEqual(result);
  } finally { client.close(); }
});
