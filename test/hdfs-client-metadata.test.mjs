import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsFileSystem, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';

it('manages snapshot trash and file metadata through the HDFS client', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-client-metadata-'));
  const user = userInfo().username;
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({
    'user.name': user, 'dfs.replication': '1', 'dfs.namenode.safemode.threshold-pct': '0',
    'dfs.namenode.safemode.extension': '0', 'dfs.namenode.snapshot.trashroot.enabled': 'true',
  })) config.set(key, value);
  const dn = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId: 'BP-metadata', configuration: config });
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-metadata',
    dataNode: dn, configuration: config, host: '127.0.0.1', port: 0 });
  const path = value => new Path(value);
  let fs, client;
  try {
    await nn.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: nn.getAddress().port, configuration: config });
    expect(await client.getHAServiceState()).toBe('active');
    fs = new HdfsFileSystem(config, new HadoopUri('hdfs', '127.0.0.1:' + nn.getAddress().port, '/'));
    await fs.initialize();
    await fs.msync();
    await fs.mkdirs(path('/snap/.Trash/' + user));
    await fs.mkdirs(path('/snap/.Trash/other'));
    await fs.mkdirs(path('/user/' + user + '/.Trash'));
    await fs.allowSnapshot(path('/snap'));
    const homeTrash = await fs.getTrashRoot();
    const snapTrash = await fs.getTrashRoot(path('/snap/file'));
    expect(homeTrash.toUri().path).toBe('/user/' + user + '/.Trash');
    expect(snapTrash.toUri().path).toBe('/snap/.Trash/' + user);
    expect((await fs.getTrashRoot(path('/outside'))).toUri().path).toBe(homeTrash.toUri().path);
    const ownRoots = (await fs.getTrashRoots(false)).map(status => status.getPath().toUri().path);
    const allRoots = (await fs.getTrashRoots(true)).map(status => status.getPath().toUri().path);
    expect(ownRoots).toEqual(expect.arrayContaining([homeTrash.toUri().path, snapTrash.toUri().path]));
    expect(allRoots).toContain('/snap/.Trash/other');
    expect(ownRoots).not.toContain('/snap/.Trash/other');

    const write = async (name, bytes) => {
      const out = await fs.create(path(name), { blockSize: 1024n, replication: 1 });
      try { await out.write(bytes); } finally { await out.close(); }
    };
    await write('/snap/file', Buffer.alloc(1024, 1));
    await write('/snap/other', Buffer.alloc(10, 2));
    const file = path('/snap/file');
    expect(await fs.isFileClosed(file)).toBe(true);
    expect(await fs.recoverLease(file)).toBe(true);
    expect(await fs.getFileEncryptionInfo(file)).toBeUndefined();
    await expect(fs.isFileClosed(path('/missing'))).rejects.toThrow();
    await expect(fs.recoverLease(path('/missing'))).rejects.toThrow();
    await expect(fs.getFileEncryptionInfo(path('/missing'))).rejects.toThrow();
    expect(await fs.getFileBlockLocations(file, 1024, 1)).toEqual([]);
    expect(await fs.getFileBlockLocations(path('/snap'), 0, 1)).toEqual([]);
    expect(await fs.getFileBlockLocations(file, 0, 0)).toEqual([]);
    expect((await fs.getFileBlockLocations(file, 1, 1))[0]).toMatchObject({ offset: 0n, length: 1024n });
    expect(await fs.renameFile(file, path('/snap/other'))).toBe(false);
    expect(await fs.renameFile(file, path('/snap/other'), true)).toBe(true);
    const statuses = [];
    for await (const entry of fs.listLocatedStatus(path('/snap'))) statuses.push(entry.status.getPath().getName());
    expect(statuses).toContain('other');
    expect(statuses).not.toContain('file');
    const topology = await fs.getECTopologyResultForPolicies();
    expect(typeof topology.isSupported).toBe('boolean');
  } finally {
    client?.close();
    await fs?.close();
    await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
