import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FileSystem, HadoopUri, Path, XAttrNamespace } from '../src/common/fs/index.js';
import { HdfsFileSystem, HdfsNameNodeServer } from '../src/hdfs/index.js';

it('routes operations through links to HDFS and local filesystems', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-cross-filesystem-'));
  const configuration = new HdfsConfiguration();
  configuration.set('user.name', userInfo().username);
  configuration.set('dfs.namenode.safemode.threshold-pct', '0');
  configuration.set('dfs.namenode.safemode.extension', '0');
  const servers = [0, 1].map(index => new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn' + index),
    blockPoolId: 'BP-links-' + index, host: '127.0.0.1', port: 0, configuration }));
  const filesystems = [];
  try {
    for (const server of servers) {
      await server.listen();
      const authority = '127.0.0.1:' + server.getAddress().port;
      filesystems.push(new HdfsFileSystem(configuration, new HadoopUri('hdfs', authority, '/')));
    }
    const [primary, other] = filesystems;
    const local = join(root, 'local');
    await mkdir(local); await writeFile(join(local, 'one'), 'one'); await writeFile(join(local, 'two'), 'two');
    await other.mkdirs(new Path('/data'));
    const output = await other.create(new Path('/data/file'));
    await output.close();
    await other.allowSnapshot(new Path('/data'));
    await other.createSnapshot(new Path('/data'), 'first');
    await other.createSnapshot(new Path('/data'), 'second');
    await primary.mkdirs(new Path('/links'));
    await primary.createSymlink(new Path(pathToFileURL(local).href), new Path('/links/local'));
    await primary.createSymlink(new Path(other.getUri().toString() + 'data'), new Path('/links/other'));

    await FileSystem.withFileSystemScope(async () => {
      const linked = new Path('/links/other');
      const file = new Path(linked, 'file');
      expect(await primary.isFileClosed(file)).toBe(true);
      expect(await primary.recoverLease(file)).toBe(true);
      expect(await primary.getFileEncryptionInfo(file)).toBeUndefined();
      expect((await primary.getDirectoryListing(linked)).partialListing).toHaveLength(1);
      const entries = [];
      for await (const entry of primary.listLocatedStatus(linked)) entries.push(entry);
      expect(entries).toHaveLength(1);
      expect(await primary.getSnapshotDiffReport(linked, 'first', 'second')).toBeDefined();
      expect(await primary.getSnapshotDiffReportListing(linked, 'first', 'second')).toBeDefined();
      expect(await primary.getFileBlockLocations(file, 0, 1)).toEqual([]);
      const attribute = { namespace: XAttrNamespace.USER, name: 'label', value: Buffer.from('value') };
      await primary.setXAttr(file, attribute);
      expect((await primary.getXAttrs(file, [attribute]))[0].value.toString()).toBe('value');
      await primary.removeXAttr(file, attribute);
      expect(await primary.listXAttrs(file)).toEqual([]);
      await primary.setTimes(file, 1700000000000n, 1700000000000n);
      expect((await other.getFileStatus(new Path('/data/file'))).getModificationTime()).toBe(1700000000000n);
      await expect(primary.setOwner(file)).rejects.toThrow(/username == null/);
      await other.mkdirs(new Path('/data/policy'));
      await other.enableErasureCodingPolicy('RS-3-2-1024k');
      const policy = new Path(linked, 'policy');
      await primary.setErasureCodingPolicy(policy, 'RS-3-2-1024k');
      expect((await primary.getErasureCodingPolicy(policy)).name).toBe('RS-3-2-1024k');
      await primary.unsetErasureCodingPolicy(policy);
      expect(await primary.getErasureCodingPolicy(policy)).toBeUndefined();

      const localPath = new Path('/links/local');
      const localFile = new Path(localPath, 'one');
      await expect(primary.isFileClosed(localFile)).rejects.toThrow(/non-HDFS/);
      await expect(primary.recoverLease(localFile)).rejects.toThrow(/non-HDFS/);
      await expect(primary.getFileEncryptionInfo(localFile)).rejects.toThrow(/HDFS target/);
      await expect(primary.getDirectoryListing(localPath)).rejects.toThrow(/HDFS target/);
      await expect(primary.getSnapshotDiffReport(localPath, '', '')).rejects.toThrow(/HDFS filesystem/);
      await expect(primary.getSnapshotDiffReportListing(localPath, '', '')).rejects.toThrow(/HDFS filesystem/);
      await expect(async () => { for await (const _entry of primary.listLocatedStatus(localPath)) {} }).rejects.toThrow(/HDFS target/);
      await expect(primary.rename(localFile, file)).rejects.toThrow(/filesystem boundaries/);
      await expect(primary.rename(localFile, new Path(localPath, 'renamed'), [])).rejects.toThrow(/require an HDFS source/);
      await expect(primary.concat(localFile, [file])).rejects.toThrow(/target filesystem/);
      expect(await primary.rename(localFile, new Path(localPath, 'renamed'))).toBe(true);
      await primary.concat(new Path(localPath, 'renamed'), [new Path(localPath, 'two')]);
      expect(await readFile(join(local, 'renamed'), 'utf8')).toBe('onetwo');
    });

    const restricted = new HdfsFileSystem(configuration, primary.getUri(), { allowCrossFileSystemLinks: false });
    filesystems.push(restricted);
    await expect(restricted.getFileStatus(new Path('/links/local'))).rejects.toThrow(/cannot cross filesystems/);
    await expect(primary.getFileStatus(new Path('/.reserved/raw/links/local'))).rejects.toThrow(/raw HDFS symbolic link/);
    await primary.createSymlink(new Path('/links'), new Path('/absolute'));
    expect((await primary.getFileStatus(new Path('/.reserved/raw/absolute'))).isDirectory()).toBe(true);
    expect(primary.supportsSymlinks()).toBe(true);
  } finally {
    await Promise.allSettled(filesystems.map(fs => fs.close()));
    await Promise.allSettled(servers.map(server => server.close()));
    await rm(root, { recursive: true, force: true });
  }
}, 45_000);
