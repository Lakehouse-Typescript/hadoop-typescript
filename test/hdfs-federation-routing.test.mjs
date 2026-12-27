import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { ProtobufWriter } from '../src/common/io/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsFederationRouter, HdfsFileSystem, HdfsNameNodeClient,
  HdfsNameNodeServer, InMemoryFederationStateStore } from '../src/hdfs/index.js';
import { ROUTER_ADMIN_PROTOCOL_NAME, ROUTER_ADMIN_PROTOCOL_VERSION, encodeRouterAdminMount,
  decodeRouterAdminMount } from '../src/hdfs/server/router-admin-protocol.js';
import { readRouterFields, routerField, routerText, routerUInt } from '../src/hdfs/server/router-protocol.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

it('routes independent namespaces, nested mounts, leases and shared administration', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-router-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0', 'dfs.ls.limit': '1' })) {
    configuration.set(key, value);
  }
  const clusters = [], store = new InMemoryFederationStateStore();
  let router, fs, client, admin;
  const write = async (path, value) => { const out = await fs.create(new Path(path), { replication: 1, blockSize: 1024n });
    try { await out.write(value); } finally { await out.close(); } };
  const read = async path => { const input = await fs.open(new Path(path));
    try { const data = Buffer.alloc(await input.available()); await input.readFully(data); return data.toString(); }
    finally { await input.close(); } };
  try {
    for (const id of ['east', 'west']) {
      const blockPoolId = 'BP-' + id;
      const node = new HdfsDataNodeServer({ dataDirectory: join(root, id, 'dn'), blockPoolId, configuration });
      const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, id, 'nn'), blockPoolId, dataNode: node,
        host: '127.0.0.1', port: 0, configuration });
      const cluster = { nn }; clusters.push(cluster); await nn.listen();
      const port = nn.getAddress().port;
      cluster.client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
      cluster.fs = new HdfsFileSystem(configuration, new HadoopUri('hdfs', '127.0.0.1:' + port, '/'));
      cluster.service = { id, blockPoolId, endpoints: [{ host: '127.0.0.1', port }] };
      await cluster.fs.mkdirs(new Path(id === 'east' ? '/physical' : '/other'));
      if (id === 'west') await cluster.fs.mkdirs(new Path('/nested'));
    }
    const mounts = [
      { source: '/alpha', nameserviceId: 'east', destination: '/physical' },
      { source: '/beta', nameserviceId: 'west', destination: '/other' },
      { source: '/alpha/nested', nameserviceId: 'west', destination: '/nested' },
    ];
    router = new HdfsFederationRouter({ host: '127.0.0.1', port: 0, configuration, maximumListingEntries: 2,
      allowSimpleAuthentication: true, nameservices: clusters.map(c => c.service), mounts, stateStore: store,
      admin: { host: '127.0.0.1', port: 0, authorize: (_identity, request) => request.path !== '/denied' } });
    await router.listen();
    const port = router.getAddress().port;
    fs = new HdfsFileSystem(configuration, new HadoopUri('hdfs', '127.0.0.1:' + port, '/'));
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    await write('/alpha/file', 'east'); await write('/beta/file', 'west'); await write('/alpha/nested/file', 'nested');
    expect(await read('/alpha/file')).toBe('east');
    expect(await read('/beta/file')).toBe('west');
    expect(await read('/alpha/nested/file')).toBe('nested');
    expect(await clusters[0].fs.exists(new Path('/physical/file'))).toBe(true);
    expect(await clusters[1].fs.exists(new Path('/nested/file'))).toBe(true);
    expect((await fs.listStatus(new Path('/alpha'))).map(s => s.getPath().getName()).sort()).toEqual(['file', 'nested']);
    expect((await fs.getContentSummary(new Path('/'))).getFileCount()).toBe(3n);
    expect((await fs.getQuotaUsage(new Path('/'))).getFileAndDirectoryCount()).toBeGreaterThan(3n);
    await expect(fs.rename(new Path('/alpha/file'), new Path('/beta/moved'))).rejects.toThrow(/Cross-namespace/);
    await fs.createSymlink(new Path('/alpha/file'), new Path('/alpha/link'));
    expect((await fs.getLinkTarget(new Path('/alpha/link'))).toString()).toContain('/alpha/file');
    expect(await read('/alpha/link')).toBe('east');
    await expect(fs.createSymlink(new Path('/beta/file'), new Path('/alpha/cross'))).rejects.toThrow(/Cross-namespace/);
    const pages = [];
    for await (const page of client.listBatchedStatus(['/alpha', '/beta', '/alpha/nested', '/missing'], true)) pages.push(page);
    expect(pages.length).toBeGreaterThanOrEqual(4);
    await client.renewLease();
    expect((await client.getServerDefaults()).replication).toBe(1);
    await expect(client.getDataTransferEncryptionKey()).rejects.toThrow(/one nameservice/);
    await expect(fs.setQuota(new Path('/alpha'), 100, 100000n)).rejects.toThrow();

    admin = await HadoopRpcClient.connect({ host: '127.0.0.1', port: router.getAdminAddress().port,
      protocolName: ROUTER_ADMIN_PROTOCOL_NAME, configuration });
    const call = async (methodName, request = Buffer.alloc(0)) => readRouterFields((await admin.callProtobuf({ methodName,
      declaringClassProtocolName: ROUTER_ADMIN_PROTOCOL_NAME, clientProtocolVersion: ROUTER_ADMIN_PROTOCOL_VERSION }, request)).payload);
    const text = value => new ProtobufWriter().writeString(1, value).toBuffer();
    const boolean = fields => routerUInt(routerField(fields, 1)) === 1n;
    const mount = value => encodeRouterAdminMount(value, 'owner', 'group');
    expect(routerText(routerField(await call('getDestination', text('/alpha/nested/file')), 1))).toBe('west');
    const listed = await call('getMountTableEntries', text('/alpha'));
    expect(listed.filter(f => f.number === 1).map(f => decodeRouterAdminMount(f.bytes).source).sort())
      .toEqual(['/alpha', '/alpha/nested']);
    const extra = { source: '/alias', nameserviceId: 'east', destination: '/physical' };
    const batch = new ProtobufWriter().writeBytes(1, mount(extra)).writeBytes(1, mount(mounts[0])).toBuffer();
    const result = await call('addMountTableEntries', batch);
    expect(boolean(result)).toBe(false);
    expect(routerText(routerField(result, 2))).toBe('/alpha');
    expect(await read('/alias/file')).toBe('east');
    const update = { ...extra, readOnly: true };
    expect(boolean(await call('updateMountTableEntry', new ProtobufWriter().writeBytes(1, mount(update)).toBuffer()))).toBe(true);
    await expect(fs.mkdirs(new Path('/alias/new'))).rejects.toThrow(/read only/);
    await expect(call('removeMountTableEntry', text('/denied'))).rejects.toThrow(/denied/);
    expect(boolean(await call('disableNameservice', text('west')))).toBe(true);
    expect((await call('getDisabledNameservices')).map(routerText)).toEqual(['west']);
    await expect(read('/beta/file')).rejects.toThrow(/disabled/);
    expect(boolean(await call('enableNameservice', text('west')))).toBe(true);
    expect(boolean(await call('enableNameservice', text('west')))).toBe(false);
    expect(boolean(await call('removeMountTableEntry', text('/alias')))).toBe(true);
    const table = await store.getMountTable();
    await store.compareAndSetMountTable(table.revision, [...table.mounts,
      { source: '/external', nameserviceId: 'west', destination: '/other' }]);
    expect(boolean(await call('refreshMountTableEntries'))).toBe(true);
    expect(await read('/external/file')).toBe('west');

    const openPipeline = async path => {
      const status = await client.create(path, { blockSize: 1024n, replication: 1 }) ?? await client.getFileInfo(path);
      const fileId = status.getFileId();
      return { path, fileId, block: await client.addBlock(path, { fileId }) };
    };
    const firstPipeline = await openPipeline('/alpha/pipeline');
    const secondPipeline = await openPipeline('/beta/pipeline');
    const updated = await client.updateBlockForPipeline(firstPipeline.block);
    await expect(client.updatePipeline(firstPipeline.block, { ...updated, blockPoolId: secondPipeline.block.blockPoolId }))
      .rejects.toThrow(/Cross-namespace block pipeline/);
    await client.updatePipeline(firstPipeline.block, { ...updated, locations: firstPipeline.block.locations,
      storageIds: firstPipeline.block.storageIds });
    await client.abandonBlock(firstPipeline.path, updated, { fileId: firstPipeline.fileId });
    await client.abandonBlock(secondPipeline.path, secondPipeline.block, { fileId: secondPipeline.fileId });
    for (const pipeline of [firstPipeline, secondPipeline]) {
      expect(await client.complete(pipeline.path, { fileId: pipeline.fileId })).toBe(true);
    }

    const east = (await client.getBlockLocations('/alpha/file', 0n, 4n)).blocks[0];
    const west = (await client.getBlockLocations('/beta/file', 0n, 4n)).blocks[0];
    await client.reportBadBlocks([east, west]);
    expect((await clusters[0].client.getBlockLocations('/physical/file', 0n, 4n)).blocks[0].corrupt).toBe(true);
    expect((await clusters[1].client.getBlockLocations('/other/file', 0n, 4n)).blocks[0].corrupt).toBe(true);
  } finally {
    admin?.close(); client?.close(); await fs?.close(); await router?.close();
    for (const cluster of clusters) { cluster.client?.close(); await cluster.fs?.close(); await cluster.nn.close(); }
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);

it('translates encryption zones and enclosing roots through router mounts', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-router-zones-'));
  const configuration = new HdfsConfiguration();
  configuration.set('user.name', userInfo().username);
  configuration.set('dfs.namenode.safemode.threshold-pct', '0');
  configuration.set('dfs.namenode.safemode.extension', '0');
  configuration.set('dfs.block.access.token.enable', 'true');
  configuration.set('dfs.encrypt.data.transfer', 'true');
  const owner = { name: userInfo().username, groups: [], isSuperuser: true, permissionsEnabled: true };
  const directory = { createParent: true, permission: 0o755, owner: owner.name, group: 'supergroup' };
  const namespaceDirectory = join(root, 'nn');
  let nn, router, client;
  try {
    const namespace = new HdfsNamespace(namespaceDirectory, { configuration, filesystemOwner: owner.name });
    await namespace.initialize();
    await namespace.mkdirs('/physical/zone', directory, owner);
    await namespace.createEncryptionZone('/physical/zone', 'zone-key', 2, owner);
    await namespace.mkdirs('/physical/zone/sub', directory, owner);
    nn = new HdfsNameNodeServer({ namespaceDirectory, blockPoolId: 'BP-zones', host: '127.0.0.1', port: 0, configuration });
    await nn.listen();
    router = new HdfsFederationRouter({ host: '127.0.0.1', port: 0, configuration, allowSimpleAuthentication: true,
      nameservices: [{ id: 'one', blockPoolId: 'BP-zones', endpoints: [{ host: '127.0.0.1', port: nn.getAddress().port }] }],
      mounts: [{ source: '/plain', nameserviceId: 'one', destination: '/physical' },
        { source: '/alias', nameserviceId: 'one', destination: '/physical/zone/sub' }] });
    await router.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: router.getAddress().port, configuration });
    expect((await client.getEncryptionZoneForPath('/plain/zone/sub')).path).toBe('/plain/zone');
    expect((await client.getEnclosingRoot('/plain/zone/sub')).toString()).toBe('/plain/zone');
    expect((await client.getEncryptionZoneForPath('/alias')).path).toBe('/alias');
    expect((await client.getEnclosingRoot('/alias')).toString()).toBe('/alias');
    expect(await client.getEncryptionZoneForPath('/plain')).toBeUndefined();
    expect(await client.getDataTransferEncryptionKey()).toBeDefined();
  } finally { client?.close(); await router?.close(); await nn?.close(); await rm(root, { recursive: true, force: true }); }
}, 60_000);

it('keeps leading U+FEFF in length-delimited router fields', () => {
  const bytes = new ProtobufWriter().writeString(1, '\ufeffname').writeString(2, 'name').toBuffer();
  const fields = readRouterFields(bytes);
  expect(routerText(routerField(fields, 1))).toBe('\ufeffname');
  expect(routerText(routerField(fields, 2))).toBe('name');
});
