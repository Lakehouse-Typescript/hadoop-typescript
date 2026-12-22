import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsAction, FsPermission } from '../src/common/fs/index.js';
import { HdfsFederationRouter, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';

it('lists virtual directories and translates relative links and quotas', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-router-virtual-'));
  const config = new HdfsConfiguration();
  config.set('user.name', userInfo().username).set('dfs.namenode.safemode.threshold-pct', '0')
    .set('dfs.namenode.safemode.extension', '0');
  const server = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-virtual',
    host: '127.0.0.1', port: 0, configuration: config });
  let router, direct, client;
  const permission = new FsPermission(0o755);
  try {
    await server.listen();
    const port = server.getAddress().port;
    direct = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration: config });
    for (const path of ['/physical/sub', '/other']) await direct.mkdirs(path, permission);
    const file = await direct.create('/physical/file') ?? await direct.getFileInfo('/physical/file');
    await direct.complete('/physical/file', { fileId: file.getFileId() });
    router = new HdfsFederationRouter({ host: '127.0.0.1', port: 0, configuration: config,
      allowSimpleAuthentication: true, maximumListingEntries: 1,
      nameservices: [{ id: 'one', blockPoolId: 'BP-virtual', endpoints: [{ host: '127.0.0.1', port }] }],
      mounts: [
        { source: '/virtual/first', nameserviceId: 'one', destination: '/physical' },
        { source: '/virtual/second', nameserviceId: 'one', destination: '/other' },
        { source: '/virtual/missing', nameserviceId: 'one', destination: '/missing' },
      ] });
    await router.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: router.getAddress().port, configuration: config });
    await client.access('/virtual', FsAction.READ);
    await expect(client.access('/virtual', FsAction.WRITE)).rejects.toThrow(/read only/);
    expect((await client.listStatus('/virtual')).map(entry => entry.getPath().getName()))
      .toEqual(['first', 'missing', 'second']);
    expect((await client.getListing('/virtual/first/file')).partialListing[0].getLen()).toBe(0n);
    await client.createSymlink('file', '/virtual/first/link', permission);
    expect((await client.getLinkTarget('/virtual/first/link')).toString()).toBe('file');
    await expect(client.createSymlink('../second/file', '/virtual/first/cross', permission))
      .rejects.toThrow(/crosses a router mount/);
    expect((await client.getContentSummary('/virtual')).getFileCount()).toBe(2n);
    await expect(client.getContentSummary('/unmounted')).rejects.toThrow();
    await expect(client.setQuota('/virtual', 100n, 100_000n)).rejects.toThrow(/does not exist/);
    await direct.mkdirs('/missing', permission);
    await client.setQuota('/virtual', 100n, 100_000n);
    expect((await direct.getQuotaUsage('/physical')).getQuota()).toBe(100n);
    expect((await direct.getQuotaUsage('/other')).getQuota()).toBe(100n);
    expect((await direct.getQuotaUsage('/missing')).getQuota()).toBe(100n);
    await expect(client.setQuota('/virtual/first', 100n, 100_000n)).rejects.toThrow(/mount/);
  } finally {
    client?.close(); direct?.close(); await router?.close(); await server.close();
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
