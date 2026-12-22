import { mkdtemp, rm, writeFile, readdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import {
  FileSystemFederationStateStore, InMemoryFederationStateStore, HdfsFederationNamenodeMonitor,
} from '../src/hdfs/index.js';
import { validateFederationMounts, validateFederationDisabledNameservices } from '../src/hdfs/server/federation-state-store.js';

const mounts = [{ source: '/warehouse', nameserviceId: 'east', destination: '/data', owner: 'user03', mode: 0o755 }];
const member = { routerId: 'router-1', nameserviceId: 'east', endpoint: { host: 'localhost', port: 8020 },
  state: 'active', observedAt: 123, blockPoolId: 'BP-east', capacity: 100n, remaining: 60n, used: 40n };

describe('federation state stores', () => {
  it.each(['memory', 'filesystem'])('publishes revisions and membership through %s', async type => {
    const root = await mkdtemp(join(tmpdir(), 'federation-store-'));
    try {
      const store = type === 'memory' ? new InMemoryFederationStateStore() :
        new FileSystemFederationStateStore(join(root, 'state'), new HdfsConfiguration());
      expect(await store.getMountTable()).toBeUndefined();
      expect(await store.getDisabledNameservices()).toBeUndefined();
      expect(await store.getMemberships()).toEqual([]);
      const first = await store.compareAndSetMountTable(-1, mounts);
      expect(first).toEqual({ revision: 0, mounts });
      first.mounts[0].source = '/changed';
      expect((await store.getMountTable()).mounts).toEqual(mounts);
      const race = await Promise.all([
        store.compareAndSetMountTable(0, mounts),
        store.compareAndSetMountTable(0, [{ source: '/other', nameserviceId: 'west', destination: '/' }]),
      ]);
      expect(race.filter(Boolean)).toHaveLength(1);
      expect((await store.getMountTable()).revision).toBe(1);
      expect(await store.compareAndSetMountTable(0, mounts)).toBeUndefined();
      expect(await store.compareAndSetDisabledNameservices(-1, ['west', 'east'])).toEqual({ revision: 0, nameservices: ['east', 'west'] });
      expect(await store.compareAndSetDisabledNameservices(-1, [])).toBeUndefined();
      await store.putMembership(member);
      await store.putMembership({ ...member, state: 'standby', observedAt: 124 });
      await store.putMembership({ ...member, routerId: 'router-2', state: 'observer' });
      const members = await store.getMemberships();
      expect(members).toHaveLength(2);
      expect(members.find(m => m.routerId === 'router-1')).toEqual({ ...member, state: 'standby', observedAt: 124 });
      await expect(store.putMembership({ ...member, endpoint: { host: '', port: 0 } })).rejects.toThrow();
      await expect(store.compareAndSetMountTable(-2, mounts)).rejects.toThrow();
      await expect(store.compareAndSetDisabledNameservices(0, ['east', 'east'])).rejects.toThrow();
      if (type === 'filesystem') {
        const files = await readdir(join(root, 'state', 'mounts'));
        expect(files.sort()).toEqual(['0000000000000000.json', '0000000000000001.json']);
      }
    } finally { await rm(root, { recursive: true, force: true }); }
  });

  it('validates published records and detects malformed data', async () => {
    expect(() => validateFederationMounts([{ ...mounts[0], mode: -1 }])).toThrow();
    expect(() => validateFederationDisabledNameservices({ revision: -1, nameservices: [] })).toThrow();
    const root = await mkdtemp(join(tmpdir(), 'federation-corrupt-'));
    try {
      const store = new FileSystemFederationStateStore(root, new HdfsConfiguration());
      await store.compareAndSetMountTable(-1, mounts);
      const directory = join(root, 'mounts');
      const [name] = await readdir(directory);
      await writeFile(join(directory, name), 'not JSON');
      await expect(store.getMountTable()).rejects.toThrow();
    } finally { await rm(root, { recursive: true, force: true }); }
  });

  it('publishes observed NameNode states and closes its monitor', async () => {
    const store = new InMemoryFederationStateStore();
    const services = [{ id: 'east', endpoints: [{ host: 'active', port: 8020 }, { host: 'standby', port: 8020 }] }];
    const monitor = new HdfsFederationNamenodeMonitor({
      routerId: 'router-1', intervalMs: 60000, concurrency: 1,
      probe: async (_service, endpoint) => ({ state: endpoint.host === 'active' ? 'active' : 'standby', blockPoolId: 'BP-east' }),
    }, services, store);
    try {
      await monitor.start();
      await Promise.all([monitor.refresh(), monitor.refresh()]);
      expect((await store.getMemberships()).map(m => m.state).sort()).toEqual(['active', 'standby']);
      expect(monitor.getLastError()).toBeUndefined();
    } finally { await monitor.close(); }
    await expect(monitor.refresh()).rejects.toThrow();
  });
});
