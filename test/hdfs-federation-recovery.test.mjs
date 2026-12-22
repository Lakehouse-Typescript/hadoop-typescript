import { expect, it } from 'vitest';
import { HdfsFederationRouter, InMemoryFederationStateStore } from '../src/hdfs/index.js';

const nameservices = [{ id: 'east', endpoints: [{ host: 'localhost', port: 8020 }], blockPoolId: 'BP-east' }];
const mounts = [{ source: '/data', nameserviceId: 'east', destination: '/warehouse' }];
const options = { host: '127.0.0.1', port: 0, allowSimpleAuthentication: true, nameservices, mounts };

it('recovers its routing snapshot after a shared store interruption', async () => {
  const store = new InMemoryFederationStateStore();
  const getTable = store.getMountTable.bind(store);
  let calls = 0, interrupted = true;
  store.getMountTable = async () => {
    calls++;
    if (interrupted) throw 'store unavailable';
    return getTable();
  };
  const router = new HdfsFederationRouter({ ...options, stateStore: store });
  try {
    const failed = await Promise.allSettled([router.refreshState(), router.refreshState()]);
    expect(failed.map(result => result.status)).toEqual(['rejected', 'rejected']);
    expect(calls).toBe(1);
    expect(router.getStateStoreError()?.message).toBe('store unavailable');
    expect(router.getMountTable().revision).toBe(-1);
    interrupted = false;
    await router.refreshState();
    expect(router.getStateStoreError()).toBeUndefined();
    expect(router.getMountTable()).toEqual({ revision: 0, mounts });
    const changed = [{ ...mounts[0], destination: '/new' }];
    expect(await router.updateMountTable(0, changed)).toBe(true);
    expect(await router.updateMountTable(0, mounts)).toBe(false);
    await store.compareAndSetDisabledNameservices(-1, ['east']);
    await router.refreshState();
    expect(router.getMountTable()).toEqual({ revision: 1, mounts: changed });
    expect(router.getMembershipMonitorError()).toBeUndefined();
    await expect(router.refreshMembership()).rejects.toThrow(/monitor is not configured/);
  } finally { await router.close(); }
  await expect(router.refreshState()).rejects.toThrow(/closed/);
  await expect(router.updateMountTable(1, mounts)).rejects.toThrow(/closed/);
  await expect(router.listen()).rejects.toThrow(/closed/);
  await router.close();
});

it('keeps the last published state when a refresh finishes after shutdown', async () => {
  const store = new InMemoryFederationStateStore();
  let release;
  const gate = new Promise(resolve => { release = resolve; });
  store.getMountTable = async () => { await gate; return { revision: 3, mounts }; };
  const router = new HdfsFederationRouter({ ...options, stateStore: store });
  const refresh = router.refreshState();
  await router.close();
  release();
  await refresh;
  expect(router.getMountTable().revision).toBe(-1);
});

it('closes a router whose initial store publication fails', async () => {
  const store = new InMemoryFederationStateStore();
  const router = new HdfsFederationRouter({ ...options, mounts: [], stateStore: store });
  await expect(router.listen()).rejects.toThrow(/not initialized/);
  await expect(router.refreshState()).rejects.toThrow(/closed/);
  const local = new HdfsFederationRouter(options);
  try {
    await local.refreshState();
    await expect(local.updateMountTable(-1, mounts)).rejects.toThrow(/shared state store/);
  } finally { await local.close(); }
});

it('reports and clears membership publication failures', async () => {
  const store = new InMemoryFederationStateStore();
  const publish = store.putMembership.bind(store);
  let interrupted = true;
  store.putMembership = async record => {
    if (interrupted) throw new Error('store unavailable');
    return publish(record);
  };
  const router = new HdfsFederationRouter({ ...options, stateStore: store,
    membershipMonitor: { routerId: 'router', probe: async () => ({ state: 'active', blockPoolId: 'BP-east' }) } });
  try {
    await expect(router.refreshMembership()).rejects.toThrow(/publish NameNode observations/);
    expect(router.getMembershipMonitorError()).toBeInstanceOf(AggregateError);
    interrupted = false;
    await router.refreshMembership();
    expect(router.getMembershipMonitorError()).toBeUndefined();
    expect(await store.getMemberships()).toMatchObject([{ routerId: 'router', state: 'active' }]);
    expect(router.getMountTable().revision).toBe(0);
  } finally { await router.close(); }
});
