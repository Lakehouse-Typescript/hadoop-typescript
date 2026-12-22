import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path, XAttrNamespace, parseAclSpec } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsNameNodeServer, WebHdfsFileSystem } from '../src/hdfs/index.js';

it('updates WebHDFS metadata and writes data with the configured request header', async () => {
  const root = await mkdtemp(join(tmpdir(), 'webhdfs-metadata-'));
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.namenode.acls.enabled': 'true', 'dfs.storage.policy.satisfier.mode': 'external', 'dfs.ls.limit': '2',
    'dfs.webhdfs.rest-csrf.enabled': 'true', 'dfs.webhdfs.rest-csrf.browser-useragents-regex': '.*',
    'dfs.webhdfs.rest-csrf.custom-header': 'X-Hadoop-Request',
  })) config.set(key, value);
  const node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId: 'BP-metadata', configuration: config });
  const namenode = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-metadata',
    dataNode: node, configuration: config, host: '127.0.0.1', port: 0,
    web: { httpAddress: { host: '127.0.0.1', port: 0 }, advertisedHost: '127.0.0.1' } });
  let fs;
  try {
    await namenode.listen();
    fs = new WebHdfsFileSystem(config, new HadoopUri('webhdfs', '127.0.0.1:' + namenode.getWebAddresses().http.port, '/'));
    const directory = new Path('/data'), file = new Path('/data/file');
    await fs.mkdirs(directory);
    await fs.setAcl(directory, parseAclSpec('user::rwx,user:user03:r-x,group::r-x,mask::r-x,other::---'));
    expect((await fs.getAclStatus(directory)).entries.some(entry => entry.name === 'user03')).toBe(true);
    const output = await fs.create(file, { replication: 1, blockSize: 4096n });
    try { await output.write('web metadata'); } finally { await output.close(); }
    expect(await fs.setReplication(file, 2)).toBe(true);
    expect((await fs.getFileStatus(file)).getReplication()).toBe(2);
    await fs.satisfyStoragePolicy(directory);
    await fs.removeAcl(directory);
    expect((await fs.getAclStatus(directory)).entries.some(entry => entry.name === 'user03')).toBe(false);
    await fs.mkdirs(new Path('/data/a'));
    await fs.mkdirs(new Path('/data/b'));
    await fs.setXAttr(directory, { namespace: XAttrNamespace.USER, name: 'label', value: Buffer.from('hello') });

    const request = async (path, operation, params = {}) => {
      const url = new URL('http://127.0.0.1:' + namenode.getWebAddresses().http.port + '/webhdfs/v1' + path);
      for (const [key, value] of Object.entries({ op: operation, 'user.name': userInfo().username, ...params })) {
        url.searchParams.set(key, value);
      }
      const response = await fetch(url);
      expect(response.status).toBe(200);
      return response.json();
    };
    const listing = await request('/data', 'LISTSTATUS_BATCH');
    const firstPage = listing.DirectoryListing.partialListing.FileStatuses.FileStatus;
    expect(firstPage.map(entry => entry.pathSuffix)).toEqual(['a', 'b']);
    expect(listing.DirectoryListing.remainingEntries).toBe(1);
    const next = await request('/data', 'LISTSTATUS_BATCH', { startafter: 'b' });
    expect(next.DirectoryListing.partialListing.FileStatuses.FileStatus.map(entry => entry.pathSuffix)).toEqual(['file']);
    expect((await request('/data/file', 'LISTSTATUS_BATCH')).DirectoryListing.remainingEntries).toBe(0);
    expect((await request('/', 'GETHOMEDIRECTORY')).Path).toBe('/user/' + userInfo().username);
    for (const [encoding, value] of [['hex', '0x68656c6c6f'], ['base64', '0saGVsbG8='], ['text', '\"hello\"']]) {
      expect((await request('/data', 'GETXATTRS', { encoding, 'xattr.name': 'user.label' })).XAttrs)
        .toEqual([{ name: 'user.label', value }]);
    }
  } finally {
    await fs?.close(); await namenode.close(); await rm(root, { recursive: true, force: true });
  }
}, 60_000);
