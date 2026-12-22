import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { HdfsNameNodeServer } from '../src/hdfs/index.js';
import { decodeHaServiceStatus, HA_SERVICE_PROTOCOL_NAME, HA_SERVICE_PROTOCOL_VERSION } from '../src/hdfs/protocol/ha-service-protocol.js';
import { HdfsFederationNamenodeMonitor, resolveFederationNameServices } from '../src/hdfs/server/federation-namenode-monitor.js';
import { InMemoryFederationStateStore } from '../src/hdfs/server/federation-state-store.js';

const endpoint = port => ({ host: '127.0.0.1', port });
const service = { id: 'east', endpoints: [endpoint(1001), endpoint(1002), endpoint(1003)] };
const observation = (port, state, observedAt = 1000, extra = {}) => ({
  routerId: 'router', nameserviceId: 'east', endpoint: endpoint(port), state, observedAt, ...extra,
});

it('publishes real NameNode identity and capacity', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-monitor-'));
  const config = new HdfsConfiguration();
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-monitor',
    host: '127.0.0.1', port: 0, configuration: config });
  const store = new InMemoryFederationStateStore();
  let monitor, rpc;
  try {
    await nn.listen();
    rpc = await HadoopRpcClient.connect({ ...endpoint(nn.getAddress().port), protocolName: HA_SERVICE_PROTOCOL_NAME,
      configuration: config });
    const call = methodName => rpc.callProtobuf({ methodName, declaringClassProtocolName: HA_SERVICE_PROTOCOL_NAME,
      clientProtocolVersion: HA_SERVICE_PROTOCOL_VERSION }, Buffer.alloc(0));
    expect(decodeHaServiceStatus((await call('getServiceStatus')).payload)).toBe('active');
    expect((await call('monitorHealth')).payload).toEqual(Buffer.alloc(0));
    const services = [{ id: 'east', endpoints: [endpoint(nn.getAddress().port)] }];
    monitor = new HdfsFederationNamenodeMonitor({ routerId: 'router', intervalMs: 1000, timeoutMs: 2000 }, services, store, config);
    await monitor.start();
    const [record] = await store.getMemberships();
    expect(record).toMatchObject({ routerId: 'router', nameserviceId: 'east', state: 'active',
      blockPoolId: 'BP-monitor', capacity: 0n, used: 0n, remaining: 0n });
    expect(monitor.getLastError()).toBeUndefined();
  } finally { rpc?.close(); await monitor?.close(); await nn.close(); await rm(root, { recursive: true, force: true }); }
}, 15_000);

it('times out probes, reports store failures and recovers on refresh', async () => {
  const store = new InMemoryFederationStateStore();
  const put = vi.spyOn(store, 'putMembership');
  let aborted = false;
  const monitor = new HdfsFederationNamenodeMonitor({ routerId: 'router', concurrency: 2, timeoutMs: 30,
    probe: async (_service, target, signal) => {
      if (target.port === 1002) {
        signal.addEventListener('abort', () => { aborted = true; }, { once: true });
        return new Promise(() => {});
      }
      return { state: target.port === 1001 ? 'active' : 'standby', blockPoolId: 'BP-east' };
    },
  }, [service], store);
  try {
    put.mockRejectedValueOnce(new Error('store unavailable'));
    await expect(monitor.refresh()).rejects.toThrow(/Could not publish/);
    expect(monitor.getLastError()).toBeInstanceOf(AggregateError);
    await Promise.all([monitor.refresh(), monitor.refresh()]);
    expect(aborted).toBe(true);
    expect(monitor.getLastError()).toBeUndefined();
    const records = await store.getMemberships();
    expect(records.map(r => r.state).sort()).toEqual(['active', 'standby', 'unavailable']);
  } finally { await monitor.close(); }
  await expect(monitor.refresh()).rejects.toThrow(/closed/);
  await expect(monitor.start()).rejects.toThrow(/closed/);
});

it('orders fresh endpoints and rejects conflicting block pools', () => {
  const records = [observation(1001, 'standby', 1000, { blockPoolId: 'BP-east' }),
    observation(1002, 'active', 1100, { blockPoolId: 'BP-east' }),
    observation(1003, 'unavailable', 500), observation(1003, 'active', 50000)];
  const resolved = resolveFederationNameServices([service], records, 1200, 500);
  expect(resolved.get('east')).toEqual({ id: 'east', blockPoolId: 'BP-east',
    endpoints: [endpoint(1002), endpoint(1001), endpoint(1003)] });
  expect(() => resolveFederationNameServices([service], [...records,
    observation(1003, 'active', 1150, { blockPoolId: 'BP-other' })], 1200, 500)).toThrow(/Conflicting block pool/);
  expect(() => resolveFederationNameServices([{ ...service, blockPoolId: 'same' },
    { id: 'west', blockPoolId: 'same', endpoints: [endpoint(2001)] }], [], 1200, 500)).toThrow(/Duplicate federation/);
});

it.each([{ routerId: '' }, { routerId: 'x', intervalMs: 0 }, { routerId: 'x', timeoutMs: -1 },
  { routerId: 'x', concurrency: 1025 }])('validates monitor options %o', options => {
  expect(() => new HdfsFederationNamenodeMonitor(options, [service], new InMemoryFederationStateStore())).toThrow(RangeError);
});
