import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsFederationRouter, HdfsFileSystem, HdfsNameNodeClient, HdfsNameNodeServer,
  InMemoryFederationStateStore } from '../src/hdfs/index.js';
import { CLIENT_NAMENODE_PROTOCOL_NAME } from '../src/hdfs/client/name-node-client.js';

const nameservices = [{ id: 'east', blockPoolId: 'BP-east', endpoints: [{ host: 'localhost', port: 8020 }] }];
const mounts = [{ source: '/mount', nameserviceId: 'east', destination: '/data' }];
const options = { port: 0, allowSimpleAuthentication: true, nameservices, mounts };

it('validates router configuration before opening listeners', () => {
  const store = new InMemoryFederationStateStore();
  const cases = [
    [{ ...options, allowSimpleAuthentication: false }, /token resolver/],
    [{ ...options, admin: { port: 0, authorize: () => true } }, /state store/],
    [{ ...options, stateStore: store, admin: { port: 0, authorize: () => true, defaultOwner: '' } }, /owner or group/],
    [{ ...options, membershipMonitor: { routerId: 'router' } }, /monitor requires a federation state store/],
    [{ ...options, nameservices: [{ id: 'east', endpoints: [] }] }, /unique IDs/],
    [{ ...options, nameservices: [{ id: 'east', endpoints: [{ host: '', port: 0 }] }] }, /Invalid NameNode endpoint/],
    [{ ...options, nameservices: [...nameservices, { ...nameservices[0], id: 'west' }] }, /Duplicate block pool/],
    [{ ...options, defaultNameserviceId: 'missing' }, /default nameservice/],
    [{ ...options, mounts: [] }, /at least one router mount/i],
    [{ ...options, mounts: [{ ...mounts[0], nameserviceId: 'missing' }] }, /unknown nameservice/],
    [{ ...options, allowSimpleAuthentication: false, tokenResolver: () => undefined, connect: async () => ({}),
      stateStore: store, membershipMonitor: { routerId: 'router' } }, /authenticated RPC options/],
  ];
  for (const [settings, message] of cases) expect(() => new HdfsFederationRouter(settings)).toThrow(message);
});

it('reuses, retires and replaces router connections around interrupted calls', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-router-connections-'));
  const configuration = new HdfsConfiguration();
  configuration.set('user.name', userInfo().username);
  configuration.set('dfs.namenode.safemode.threshold-pct', '0');
  configuration.set('dfs.namenode.safemode.extension', '0');
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-east',
    host: '127.0.0.1', port: 0, configuration });
  let router, fs, first, second, release, entered;
  const gate = new Promise(resolve => { release = resolve; });
  const started = new Promise(resolve => { entered = resolve; });
  let connections = 0, closes = 0, failNext = false;
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    fs = new HdfsFileSystem(configuration, new HadoopUri('hdfs', '127.0.0.1:' + port, '/'));
    await fs.mkdirs(new Path('/data/sub'));
    await fs.createSymlink(new Path('sub'), new Path('/data/link'));
    router = new HdfsFederationRouter({ ...options, host: '127.0.0.1', configuration, maximumConnections: 1,
      nameservices: [{ ...nameservices[0], endpoints: [{ host: '127.0.0.1', port }] }],
      connect: async (service, identity) => {
        const number = ++connections;
        const rpc = await HadoopRpcClient.connect({ ...service.endpoints[0], protocolName: CLIENT_NAMENODE_PROTOCOL_NAME,
          configuration, clientId: identity.clientId, userInfo: { effectiveUser: identity.effectiveUser } });
        return { async callProtobuf(...args) {
          if (number === 1) { entered(); await gate; }
          if (failNext) { failNext = false; throw new Error('connection interrupted'); }
          return rpc.callProtobuf(...args);
        }, close() { closes++; rpc.close(); } };
      },
    });
    await router.listen();
    const address = { host: '127.0.0.1', port: router.getAddress().port, configuration };
    first = await HdfsNameNodeClient.connect({ ...address, clientId: Buffer.alloc(16, 1) });
    second = await HdfsNameNodeClient.connect({ ...address, clientId: Buffer.alloc(16, 2) });
    const pending = first.getFileInfo('/mount');
    await started;
    await expect(second.getFileInfo('/mount')).rejects.toThrow(/connection limit/);
    release();
    expect((await pending).isDirectory()).toBe(true);
    expect((await second.getFileInfo('/mount')).isDirectory()).toBe(true);
    expect(connections).toBe(2);
    failNext = true;
    await expect(second.getFileInfo('/mount')).rejects.toThrow(/connection interrupted/);
    expect((await second.getFileInfo('/mount')).isDirectory()).toBe(true);
    expect(connections).toBe(3);
    expect(closes).toBeGreaterThanOrEqual(2);
    await expect(second.getFileInfo('/mount/link/child')).rejects.toThrow(/explicit router path/);
  } finally {
    release(); first?.close(); second?.close(); await fs?.close(); await router?.close(); await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 45_000);

it('renews leases while one nameservice is unavailable', async () => {
  const failing = new Set(['east']), renewed = [];
  const router = new HdfsFederationRouter({ ...options, host: '127.0.0.1',
    nameservices: [...nameservices, { id: 'west', blockPoolId: 'BP-west', endpoints: [{ host: 'localhost', port: 8021 }] }],
    connect: async (service) => ({ close() {}, callProtobuf: async () => {
      if (failing.has(service.id)) throw new Error(service.id + ' is down');
      renewed.push(service.id);
      return { payload: Buffer.alloc(0) };
    } }) });
  let client;
  try {
    await router.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: router.getAddress().port,
      configuration: new HdfsConfiguration().set('user.name', userInfo().username) });
    await client.renewLease();
    expect(renewed).toEqual(['west']);
    failing.add('west');
    await expect(client.renewLease()).rejects.toThrow(/is down/);
  } finally { client?.close(); await router.close(); }
});
