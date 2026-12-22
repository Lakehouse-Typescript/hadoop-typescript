import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsFileSystem, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';

it('resolves relative, chained, raw and cross-filesystem symbolic links', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-links-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username,
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0' })) configuration.set(key, value);
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-links',
    host: '127.0.0.1', port: 0, configuration });
  let fs, client;
  const path = value => new Path(value);
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    fs = new HdfsFileSystem(configuration, new HadoopUri('hdfs', '127.0.0.1:' + port, '/'));
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    await fs.mkdirs(path('/tree/sub/child'));
    await fs.createSymlink(path('sub'), path('/tree/relative'));
    await fs.createSymlink(path('relative'), path('/tree/chained'));
    expect((await fs.getFileStatus(path('/tree/chained/child'))).isDirectory()).toBe(true);
    expect((await fs.getFileLinkStatus(path('/tree/chained'))).isSymlink()).toBe(true);
    expect((await fs.getLinkTarget(path('/tree/chained'))).toString()).toBe('relative');
    expect((await client.getLinkTarget('/tree/relative/child')).toString()).toBe('/tree/sub/child');
    await expect(client.getLinkTarget('/tree/sub')).rejects.toThrow(/not a symbolic link/);
    for (const operation of ['getFileInfo', 'getPreferredBlockSize', 'isFileClosed', 'recoverLease']) {
      await expect(client[operation]('/tree/relative/child')).rejects.toMatchObject({
        remoteClassName: 'org.apache.hadoop.hdfs.protocol.UnresolvedPathException',
        remoteMessage: '/tree/sub/child',
      });
    }
    expect((await fs.getFileStatus(path('/.reserved/raw/tree/relative/child'))).isDirectory()).toBe(true);
    await fs.createSymlink(path('loop-b'), path('/tree/loop-a'));
    await fs.createSymlink(path('loop-a'), path('/tree/loop-b'));
    await expect(fs.getFileStatus(path('/tree/loop-a'))).rejects.toThrow(/Too many symbolic links/);
    await fs.createSymlink(path('missing'), path('/tree/dangling'));
    await expect(fs.getFileStatus(path('/tree/dangling/child'))).rejects.toThrow(/does not exist/);
    await expect(fs.getLinkTarget(path('/tree/sub'))).rejects.toThrow(/not a symbolic link/);

    const local = join(root, 'local');
    await mkdir(local);
    await writeFile(join(local, 'file'), 'local');
    await fs.createSymlink(path(pathToFileURL(local).href), path('/tree/local'));
    expect((await fs.getFileStatus(path('/tree/local/file'))).getLen()).toBe(5n);
    await expect(fs.getFileStatus(path('/tree/local/file/child'))).rejects.toThrow(/not a directory/);
  } finally {
    client?.close();
    await fs?.close();
    await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
