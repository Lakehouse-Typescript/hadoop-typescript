import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { Writable } from 'node:stream';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import {
  FsAction, FsPermission, HadoopUri, Path, XAttrNamespace, XAttrSetFlag, parseAclSpec,
} from '../src/common/fs/index.js';
import {
  HdfsDataNodeServer, HdfsFileSystem, HdfsNameNodeClient, HdfsNameNodeServer, HdfsStorageType, HdfsSyncFlag, RenameOption,
  HdfsFederationRouter, InMemoryFederationStateStore, ROUTER_ADMIN_PROTOCOL_NAME, ROUTER_ADMIN_PROTOCOL_VERSION,
  SafeModeAction, WebHdfsFileSystem,
} from '../src/hdfs/index.js';
import { encodeRouterAdminMount, decodeRouterAdminMount } from '../src/hdfs/server/router-admin-protocol.js';
import { CacheAdmin, EcAdmin, FsShell } from '../src/shell/index.js';

const path = name => new Path(name);
let root, config, node, rpc, web, server;
async function write(fs, name, bytes, options = {}) {
  const stream = await fs.create(path(name), { replication: 1, blockSize: 1024n * 1024n, ...options });
  try { await stream.write(bytes); await stream.hflush(); } finally { await stream.close(); }
}
async function read(fs, name) {
  const stream = await fs.open(path(name));
  try {
    const data = Buffer.alloc(await stream.available());
    await stream.readFully(data);
    return data;
  } finally { await stream.close(); }
}

beforeAll(async () => {
  root = await mkdtemp(join(tmpdir(), 'hdfs-cluster-'));
  config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username,
    'dfs.replication': '1',
    'dfs.blocksize': '1048576',
    'dfs.namenode.safemode.threshold-pct': '0',
    'dfs.namenode.safemode.extension': '0',
    'dfs.namenode.acls.enabled': 'true',
    'dfs.namenode.xattrs.enabled': 'true',
    'dfs.permissions.enabled': 'true',
    'dfs.ls.limit': '2',
  })) config.set(key, value);
  node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId: 'BP-cluster', configuration: config });
  server = new HdfsNameNodeServer({
    namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-cluster', dataNode: node, configuration: config,
    host: '127.0.0.1', port: 0,
    web: { httpAddress: { host: '127.0.0.1', port: 0 }, advertisedHost: '127.0.0.1' },
  });
  await server.listen();
  const address = '127.0.0.1:' + server.getAddress().port;
  const http = '127.0.0.1:' + server.getWebAddresses().http.port;
  rpc = new HdfsFileSystem(config, new HadoopUri('hdfs', address, '/'));
  web = new WebHdfsFileSystem(config, new HadoopUri('webhdfs', http, '/'));
  await rpc.initialize();
  await web.initialize();
}, 60_000);

afterAll(async () => {
  await Promise.allSettled([rpc?.close(), web?.close()]);
  await server?.close();
  if (root) await rm(root, { recursive: true, force: true });
});

describe('HDFS filesystem over RPC and WebHDFS', () => {
  it('reports each embedded DataNode once', () => {
    expect(server.getDataNodeInfos().map(info => info.datanodeUuid)).toEqual([node.getInfo().datanodeUuid]);
    expect(server.getDataNodeInfo().datanodeUuid).toBe(node.getInfo().datanodeUuid);
  });

  it('accepts WebHDFS XAttr value encodings and reports invalid values', async () => {
    const file = path('/web-xattr-encoding');
    await write(rpc, file.toString(), 'data');
    const request = async (operation, method, params = {}) => {
      const url = new URL('http://127.0.0.1:' + server.getWebAddresses().http.port + '/webhdfs/v1' + file);
      for (const [key, value] of Object.entries({ op: operation, 'user.name': userInfo().username, ...params })) {
        url.searchParams.set(key, value);
      }
      return fetch(url, { method });
    };
    try {
      for (const [encoded, bytes] of [
        ['0x00ff', Buffer.from([0, 255])], ['0sYWJjZA==', Buffer.from('abcd')],
        ['0sYWJjZA', Buffer.from('abcd')], ['"quoted text"', Buffer.from('quoted text')],
        ['plain text', Buffer.from('plain text')],
      ]) {
        const response = await request('SETXATTR', 'PUT', { 'xattr.name': 'user.tag', 'xattr.value': encoded });
        expect(response.status).toBe(200);
        await response.arrayBuffer();
        expect((await rpc.getXAttrs(file, [{ namespace: XAttrNamespace.USER, name: 'tag' }]))[0].value).toEqual(bytes);
      }
      for (const encoded of ['0xabc', '0s%%%']) {
        const response = await request('SETXATTR', 'PUT', { 'xattr.name': 'user.tag', 'xattr.value': encoded });
        expect(response.status).toBe(400);
        await response.arrayBuffer();
      }
      expect((await rpc.getXAttrs(file, [{ namespace: XAttrNamespace.USER, name: 'tag' }]))[0].value.toString()).toBe('plain text');
    } finally { await rpc.delete(file, false); }
  }, 30_000);

  it('reads and changes WebHDFS metadata and snapshots', async () => {
    const dir = path('/web-metadata'), file = path('/web-metadata/file');
    await web.mkdirs(dir);
    try {
      await write(web, '/web-metadata/file', 'web data');
      expect((await web.listStatus(dir)).map(status => status.getPath().getName())).toEqual(['file']);
      await web.setPermission(file, new FsPermission('640'));
      await web.setTimes(file, 1_700_000_000_000n, -1n);
      await web.access(file, FsAction.READ);
      await web.modifyAclEntries(dir, parseAclSpec('user:user03:r-x,default:user:user06:r-x'));
      expect((await web.getAclStatus(dir)).entries.some(e => e.name === 'user03')).toBe(true);
      await web.removeDefaultAcl(dir);
      await web.removeAclEntries(dir, parseAclSpec('user:user03', false));
      await web.removeAcl(dir);
      const attr = { namespace: XAttrNamespace.USER, name: 'label', value: Buffer.from('green') };
      await web.setXAttr(file, attr, [XAttrSetFlag.CREATE]);
      expect((await web.getXAttrs(file, [attr]))[0].value.toString()).toBe('green');
      expect((await web.listXAttrs(file))[0].name).toBe('label');
      await web.removeXAttr(file, attr);
      await web.setQuota(dir, 100, 10_000_000n);
      await web.setQuota(dir, -1n, 5000n, HdfsStorageType.SSD);
      expect((await web.getQuotaUsage(dir)).getQuota()).toBe(100n);
      expect((await web.getQuotaUsage(dir)).getStorageTypeQuotaInfos().some(info => info.type === HdfsStorageType.SSD)).toBe(true);
      await web.setStoragePolicy(dir, 'HOT');
      expect((await web.getStoragePolicy(dir)).name).toBe('HOT');
      expect((await web.getAllStoragePolicies()).length).toBeGreaterThan(0);
      await web.unsetStoragePolicy(dir);
      const policies = await web.getAllErasureCodingPolicies();
      expect(policies.some(p => p.name === 'RS-3-2-1024k')).toBe(true);
      expect(Object.keys(await web.getAllErasureCodingCodecs())).toContain('rs');
      await web.enableErasureCodingPolicy('RS-3-2-1024k');
      await web.setErasureCodingPolicy(dir, 'RS-3-2-1024k');
      expect((await web.getErasureCodingPolicy(dir)).name).toBe('RS-3-2-1024k');
      await web.unsetErasureCodingPolicy(dir);
      await web.disableErasureCodingPolicy('RS-3-2-1024k');
      expect((await web.getServerDefaults()).replication).toBe(1);
      expect((await web.getTrashRoot(file)).toString()).toContain('.Trash');
      const trash = await web.getTrashRoot();
      const createdTrash = !await web.exists(trash);
      if (createdTrash) await web.mkdirs(trash);
      try {
        expect((await web.getTrashRoots(false)).some(status => status.getPath().equals(trash))).toBe(true);
        expect((await web.getTrashRoots(true)).some(status => status.getPath().equals(trash))).toBe(true);
      } finally { if (createdTrash) await web.delete(trash, true); }
      await web.allowSnapshot(dir);
      await web.createSnapshot(dir, 'first');
      expect((await web.getSnapshotListing(dir)).length).toBe(1);
      expect((await web.getSnapshottableDirectoryListing()).some(e => e.status.getPath().toString().includes('/web-metadata'))).toBe(true);
      await write(web, '/web-metadata/new', 'new');
      const listing = await web.getSnapshotDiffReportListing(dir, 'first', '');
      expect(listing.created.some(e => e.sourcePath.toString() === 'new')).toBe(true);
      expect((await web.getSnapshotDiffReport(dir, 'first', '')).entries.some(e => e.type === 'CREATE')).toBe(true);
      await web.renameSnapshot(dir, 'first', 'second');
      await web.deleteSnapshot(dir, 'second');
      await web.disallowSnapshot(dir);
    } finally {
      for (const name of ['first', 'second']) await rpc.deleteSnapshot(dir, name).catch(() => {});
      await rpc.disallowSnapshot(dir).catch(() => {});
      await rpc.delete(dir, true);
    }
  }, 60_000);

  it('administers HDFS through the filesystem, cache, and erasure-coding shells', async () => {
    const shellConfig = config.clone();
    shellConfig.set('fs.defaultFS', 'hdfs://127.0.0.1:' + server.getAddress().port + '/');
    const output = [], errors = [];
    const stream = chunks => new Writable({ write(chunk, _encoding, callback) { chunks.push(chunk.toString()); callback(); } });
    const io = { stdout: stream(output), stderr: stream(errors) };
    const shell = new FsShell(shellConfig, io), cache = new CacheAdmin(shellConfig, io), ec = new EcAdmin(shellConfig, io);
    const run = async (tool, args, expected = 0) => {
      output.length = 0; errors.length = 0;
      const code = await tool.run(args);
      expect(code, args.join(' ') + ': ' + errors.join('')).toBe(expected);
      return output.join('');
    };
    await run(shell, ['-mkdir', '-p', '/shell-admin']);
    try {
      await write(rpc, '/shell-admin/file', 'cached data');
      await run(shell, ['-setfacl', '-m', 'user:user03:r--', '/shell-admin']);
      expect(await run(shell, ['-getfacl', '-R', '/shell-admin'])).toContain('user:user03:r--');
      await run(shell, ['-setfacl', '-x', 'user:user03', '/shell-admin']);
      await run(shell, ['-setfattr', '-n', 'user.label', '-v', '0x6869', '/shell-admin/file']);
      expect(await run(shell, ['-getfattr', '-n', 'user.label', '-e', 'base64', '/shell-admin/file'])).toContain('user.label=0saGk=');
      for (const value of ['0saGk=', '"hi"', 'hi']) {
        await run(shell, ['-setfattr', '-n', 'user.label', '-v', value, '/shell-admin/file']);
        expect(await run(shell, ['-getfattr', '-n', 'user.label', '-e', 'hex', '/shell-admin/file'])).toContain('user.label=0x6869');
      }
      await run(shell, ['-setfattr', '-n', 'user.label', '-v', '0s%', '/shell-admin/file'], 2);
      await run(shell, ['-setfattr', '-x', 'user.label', '/shell-admin/file']);
      await run(shell, ['-setrep', '-w', '1', '/shell-admin/file']);
      await run(shell, ['-setStoragePolicy', '/shell-admin', 'HOT']);
      expect(await run(shell, ['-getStoragePolicy', '/shell-admin'])).toContain('HOT');
      expect(await run(shell, ['-listStoragePolicies'])).toContain('HOT');
      await run(shell, ['-unsetStoragePolicy', '/shell-admin']);
      await run(shell, ['-allowSnapshot', '/shell-admin']);
      await run(shell, ['-createSnapshot', '/shell-admin', 'before']);
      await write(rpc, '/shell-admin/new', 'new');
      expect(await run(shell, ['-snapshotDiff', '/shell-admin', 'before', '.'])).toContain('./new');
      await run(shell, ['-renameSnapshot', '/shell-admin', 'before', 'after']);
      await run(shell, ['-deleteSnapshot', '/shell-admin', 'after']);
      await run(shell, ['-disallowSnapshot', '/shell-admin']);
      await run(cache, ['-addPool', 'shell-pool', '-mode', '755', '-limit', '1048576', '-maxTtl', '1h', '-defaultReplication', '1']);
      expect(await run(cache, ['-listPools', '-stats', 'shell-pool'])).toContain('shell-pool');
      await run(cache, ['-modifyPool', 'shell-pool', '-limit', 'unlimited', '-maxTtl', 'never']);
      const added = await run(cache, ['-addDirective', '-path', '/shell-admin/file', '-pool', 'shell-pool', '-ttl', '30m']);
      const id = /\d+/.exec(added)[0];
      expect(await run(cache, ['-listDirectives', '-stats', '-pool', 'shell-pool'])).toContain('/shell-admin/file');
      await run(cache, ['-modifyDirective', '-id', id, '-replication', '1', '-ttl', 'never']);
      const extra = await run(cache, ['-addDirective', '-path', '/shell-admin/new', '-pool', 'shell-pool']);
      await run(cache, ['-removeDirective', /\d+/.exec(extra)[0]]);
      await run(cache, ['-listDirectives', '-id', /\d+/.exec(extra)[0]], 1);
      expect(errors.join('')).toContain('No directive with ID');
      await run(cache, ['-removeDirectives', '-path', '/shell-admin/file']);
      await run(cache, ['-removePool', 'shell-pool']);
      expect(await run(ec, ['-listPolicies'])).toContain('RS-3-2');
      expect(await run(ec, ['-listCodecs'])).toContain('rs');
      await run(ec, ['-enablePolicy', '-policy', 'RS-3-2-1024k']);
      await run(ec, ['-setPolicy', '-path', '/shell-admin', '-policy', 'RS-3-2-1024k']);
      expect(await run(ec, ['-getPolicy', '-path', '/shell-admin'])).toContain('RS-3-2-1024k');
      await run(ec, ['-unsetPolicy', '-path', '/shell-admin']);
      await run(ec, ['-disablePolicy', '-policy', 'RS-3-2-1024k']);
    } finally {
      for (const name of ['before', 'after']) await rpc.deleteSnapshot(path('/shell-admin'), name).catch(() => {});
      await rpc.disallowSnapshot(path('/shell-admin')).catch(() => {});
      await rpc.removeCachePool('shell-pool').catch(() => {});
      await rpc.delete(path('/shell-admin'), true);
    }
  }, 60_000);

  it.each(['rpc', 'web'])('performs file operations through %s', async kind => {
    const fs = kind === 'rpc' ? rpc : web;
    const base = '/' + kind;
    await fs.mkdirs(path(base + '/nested'));
    const bytes = Buffer.from('Hadoop file contents 😀\n'.repeat(1000));
    await write(fs, base + '/nested/data', bytes, { overwrite: false });
    expect((await read(fs, base + '/nested/data'))).toEqual(bytes);
    const input = await fs.open(path(base + '/nested/data'));
    try {
      input.seek(7);
      const range = Buffer.alloc(17);
      await input.readFully(range);
      expect(range).toEqual(bytes.subarray(7, 24));
    } finally { await input.close(); }
    const append = await fs.append(path(base + '/nested/data'));
    await append.write('tail');
    await append.close();
    expect((await read(fs, base + '/nested/data')).subarray(-4).toString()).toBe('tail');
    const status = await fs.getFileStatus(path(base + '/nested/data'));
    expect(status.getLen()).toBe(BigInt(bytes.length + 4));
    expect(status.getReplication()).toBe(1);
    expect(await fs.isDirectory(path(base))).toBe(true);
    await fs.setPermission(path(base + '/nested/data'), new FsPermission('640'));
    expect((await fs.getFileStatus(path(base + '/nested/data'))).getPermission().toShort()).toBe(0o640);
    await fs.setTimes(path(base + '/nested/data'), 1_700_000_000_000n, -1);
    expect((await fs.getFileStatus(path(base + '/nested/data'))).getModificationTime()).toBe(1_700_000_000_000n);
    await fs.access(path(base + '/nested/data'), FsAction.READ);
    expect((await fs.getContentSummary(path(base))).getFileCount()).toBe(1n);
    expect((await fs.getQuotaUsage(path(base))).getFileAndDirectoryCount()).toBe(3n);
    expect((await fs.getFileChecksum(path(base + '/nested/data'))).getLength()).toBeGreaterThan(0);
    expect((await fs.getFileBlockLocations(path(base + '/nested/data'), 0, 100)).length).toBeGreaterThan(0);
    expect(await fs.rename(path(base + '/nested/data'), path(base + '/nested/moved'))).toBe(true);
    expect(await fs.truncate(path(base + '/nested/moved'), 0)).toBe(true);
    expect((await read(fs, base + '/nested/moved'))).toHaveLength(0);
    expect(await fs.delete(path(base), true)).toBe(true);
    expect(await fs.exists(path(base))).toBe(false);
  }, 60_000);

  it('persists ACLs, xattrs, quotas, storage policies, and snapshots over RPC', async () => {
    const dir = path('/metadata');
    await rpc.mkdirs(dir);
    await rpc.setPermission(dir, new FsPermission('755'));
    await rpc.modifyAclEntries(dir, parseAclSpec('user:user03:r--,default:user:user06:r-x'));
    const acl = await rpc.getAclStatus(dir);
    expect(acl.entries.some(e => e.name === 'user03')).toBe(true);
    expect(acl.entries.some(e => e.name === 'user06')).toBe(true);
    await rpc.removeDefaultAcl(dir);
    await rpc.removeAclEntries(dir, parseAclSpec('user:user03', false));
    await rpc.removeAcl(dir);
    await rpc.setXAttr(dir, { namespace: XAttrNamespace.USER, name: 'label', value: Buffer.from('blue') }, [XAttrSetFlag.CREATE]);
    expect((await rpc.getXAttrs(dir))[0].value.toString()).toBe('blue');
    expect((await rpc.listXAttrs(dir))[0].name).toBe('label');
    await rpc.setXAttr(dir, { namespace: XAttrNamespace.USER, name: 'label', value: Buffer.from('green') }, [XAttrSetFlag.REPLACE]);
    await rpc.removeXAttr(dir, { namespace: XAttrNamespace.USER, name: 'label' });
    expect(await rpc.getXAttrs(dir)).toEqual([]);
    await rpc.setQuota(dir, 100, 10n * 1024n * 1024n);
    expect((await rpc.getQuotaUsage(dir)).getQuota()).toBe(100n);
    await rpc.setStoragePolicy(dir, 'HOT');
    expect((await rpc.getStoragePolicy(dir)).name).toBe('HOT');
    expect((await rpc.getAllStoragePolicies()).length).toBeGreaterThan(0);
    await rpc.unsetStoragePolicy(dir);
    await write(rpc, '/metadata/one', 'one');
    await rpc.allowSnapshot(dir);
    const snapshot = await rpc.createSnapshot(dir, 'before');
    expect(snapshot.toString()).toContain('/.snapshot/before');
    await write(rpc, '/metadata/two', 'two');
    const diff = await rpc.getSnapshotDiffReport(dir, 'before', '');
    expect(diff.entries.some(e => e.type === 'CREATE')).toBe(true);
    expect((await read(rpc, '/metadata/.snapshot/before/one')).toString()).toBe('one');
    await rpc.setSafeMode(SafeModeAction.SAFEMODE_ENTER);
    try { expect(await rpc.saveNamespace()).toBe(true); }
    finally { await rpc.setSafeMode(SafeModeAction.SAFEMODE_LEAVE); }
    await rpc.renameSnapshot(dir, 'before', 'renamed');
    await rpc.deleteSnapshot(dir, 'renamed');
    await rpc.disallowSnapshot(dir);
    await rpc.delete(dir, true);
  }, 60_000);

  it('lists paginated directories and supports NameNode administration', async () => {
    await rpc.mkdirs(path('/pages'));
    for (let i = 0; i < 5; i++) await write(rpc, '/pages/f' + i, String(i));
    const listing = [];
    for await (const entry of rpc.listLocatedStatus(path('/pages'))) listing.push(entry.status.getPath().getName());
    expect(listing).toEqual(['f0', 'f1', 'f2', 'f3', 'f4']);
    const page = await rpc.getDirectoryListing(path('/pages'));
    expect(page.partialListing).toHaveLength(2);
    expect(page.remainingEntries).toBeGreaterThan(0);
    expect(await rpc.isFileClosed(path('/pages/f0'))).toBe(true);
    expect((await rpc.getServerDefaults()).replication).toBe(1);
    expect(await rpc.setSafeMode(SafeModeAction.SAFEMODE_ENTER)).toBe(true);
    try {
      expect(await rpc.isInSafeMode()).toBe(true);
      expect(await rpc.saveNamespace()).toBe(true);
      await expect(rpc.mkdirs(path('/blocked'))).rejects.toThrow();
    } finally { await rpc.setSafeMode(SafeModeAction.SAFEMODE_LEAVE); }
    expect(await rpc.isInSafeMode()).toBe(false);
    await rpc.delete(path('/pages'), true);
  }, 60_000);

  it('manages cache pools, directives, and erasure coding policies', async () => {
    const dir = path('/policies');
    await rpc.mkdirs(dir);
    await write(rpc, '/policies/data', 'cached data');
    await rpc.addCachePool({ poolName: 'fast', limit: 100000n, mode: 0o755 });
    await rpc.addCachePool({ poolName: 'slow' });
    const id = await rpc.addCacheDirective({ path: '/policies/data', pool: 'fast', replication: 1,
      expiration: { millis: 60000n, relative: true } });
    const entries = await rpc.listCacheDirectives({ id });
    expect(entries.entries[0].info).toMatchObject({ id, pool: 'fast', replication: 1 });
    expect(entries.entries[0].stats.bytesNeeded).toBe(11n);
    await rpc.modifyCacheDirective({ id, pool: 'slow' });
    expect((await rpc.listCacheDirectives({ pool: 'slow' })).entries).toHaveLength(1);
    await rpc.modifyCachePool({ poolName: 'slow', limit: 500000n });
    expect((await rpc.listCachePools()).entries.find(e => e.info.poolName === 'slow').info.limit).toBe(500000n);
    await rpc.removeCacheDirective(id);
    await rpc.removeCachePool('fast');
    await rpc.removeCachePool('slow');
    expect((await rpc.listCachePools()).entries).toEqual([]);

    const policies = await rpc.getAllErasureCodingPolicies();
    const policy = policies.find(p => p.name === 'RS-3-2-1024k');
    expect(policy).toBeDefined();
    expect(Object.keys(await rpc.getAllErasureCodingCodecs())).toContain('rs');
    await rpc.enableErasureCodingPolicy(policy.name);
    await rpc.setErasureCodingPolicy(dir, policy.name);
    expect((await rpc.getErasureCodingPolicy(dir)).name).toBe(policy.name);
    await rpc.unsetErasureCodingPolicy(dir);
    expect(await rpc.getErasureCodingPolicy(dir)).toBeUndefined();
    await rpc.disableErasureCodingPolicy(policy.name);
    await rpc.delete(dir, true);
  }, 60_000);

  it('resolves symbolic links and applies rename options', async () => {
    await rpc.mkdirs(path('/links'));
    await write(rpc, '/links/source', 'source');
    await write(rpc, '/links/destination', 'destination');
    await rpc.createSymlink(path('/links/source'), path('/links/link'));
    expect((await rpc.getFileLinkStatus(path('/links/link'))).isSymlink()).toBe(true);
    expect((await rpc.getLinkTarget(path('/links/link'))).toString()).toContain('/links/source');
    expect((await read(rpc, '/links/link')).toString()).toBe('source');
    expect(await rpc.rename(path('/links/source'), path('/links/destination'), [RenameOption.OVERWRITE])).toBe(true);
    expect((await read(rpc, '/links/destination')).toString()).toBe('source');
    await rpc.delete(path('/links/link'));
    await rpc.delete(path('/links'), true);
  }, 60_000);

  it('handles links, ownership, concatenation and rename options over WebHDFS', async () => {
    const dir = path('/web-operations');
    const target = path('/web-operations/target');
    const source = path('/web-operations/source');
    const link = path('/web-operations/links/link');
    await web.mkdirs(dir);
    try {
      await write(web, target.toString(), 'first');
      await write(web, source.toString(), 'second');
      await web.createSymlink(target, link, true);
      expect(web.supportsSymlinks()).toBe(true);
      expect((await web.getFileLinkStatus(link)).isSymlink()).toBe(true);
      expect((await web.getLinkTarget(link)).toUri().path).toBe(target.toString());
      expect((await read(web, link.toString())).toString()).toBe('first');
      const original = await web.getFileStatus(target);
      await web.setOwner(target, original.getOwner(), original.getGroup());
      await expect(web.setOwner(target)).rejects.toThrow();
      await web.concat(target, [source]);
      expect((await read(web, target.toString())).toString()).toBe('firstsecond');
      expect(await web.exists(source)).toBe(false);
      const renamed = path('/web-operations/renamed');
      await write(web, renamed.toString(), 'old');
      expect(await web.renameFile(target, renamed)).toBe(false);
      expect(await web.renameFile(target, renamed, true)).toBe(true);
      expect((await read(web, renamed.toString())).toString()).toBe('firstsecond');
      expect(await web.getFileChecksum(renamed, 3n)).toBeUndefined();
      expect((await web.getStatus()).getCapacity()).toBeGreaterThan(0n);
    } finally {
      await web.delete(dir, true);
    }
  }, 60_000);

  it('routes virtual mounts and administers shared federation state', async () => {
    const address = { host: '127.0.0.1', port: server.getAddress().port };
    const mounts = [
      { source: '/east', nameserviceId: 'east', destination: '/federated/east' },
      { source: '/west', nameserviceId: 'west', destination: '/federated/west' },
    ];
    const store = new InMemoryFederationStateStore();
    const operations = [];
    const router = new HdfsFederationRouter({ host: '127.0.0.1', port: 0, configuration: config, maximumListingEntries: 2,
      allowSimpleAuthentication: true, nameservices: [{ id: 'east', endpoints: [address] }, { id: 'west', endpoints: [address] }],
      mounts, stateStore: store, admin: { host: '127.0.0.1', port: 0,
        authorize: (_identity, request) => { operations.push(request.operation); return true; },
        refreshSuperUserGroupsConfiguration: () => {},
      } });
    let fs, admin, client;
    try {
      await router.listen();
      const routerAddress = '127.0.0.1:' + router.getAddress().port;
      fs = new HdfsFileSystem(config, new HadoopUri('hdfs', routerAddress, '/'));
      await fs.initialize();
      expect((await fs.listStatus(path('/'))).map(s => s.getPath().getName())).toEqual(['east', 'west']);
      await fs.mkdirs(path('/east/dir'));
      await fs.mkdirs(path('/west/dir'));
      await write(fs, '/east/dir/file', 'federated');
      expect((await read(fs, '/east/dir/file')).toString()).toBe('federated');
      expect((await fs.getFileStatus(path('/east/dir/file'))).getPath().toString()).toContain('/east/dir/file');
      await expect(fs.rename(path('/east/dir/file'), path('/west/dir/file'))).rejects.toThrow();
      expect((await fs.getContentSummary(path('/'))).getFileCount()).toBe(1n);
      client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: router.getAddress().port,
        configuration: config, userInfo: { effectiveUser: userInfo().username } });
      await client.msync();
      expect(await client.getHAServiceState()).toBe('active');
      expect(await client.getCurrentEditLogTxid()).toBeGreaterThanOrEqual(0n);
      expect((await client.getStatus()).getCapacity()).toBeGreaterThan(0n);
      expect((await client.getDatanodeReport()).length).toBeGreaterThan(0);
      expect((await client.getDatanodeStorageReport()).length).toBeGreaterThan(0);
      expect((await client.getStoragePolicies()).length).toBeGreaterThan(0);
      expect((await client.getServerDefaults()).replication).toBe(1);
      await fs.createSymlink(path('/east/dir/file'), path('/east/dir/link'));
      expect((await fs.getLinkTarget(path('/east/dir/link'))).toString()).toContain('/east/dir/file');
      expect((await read(fs, '/east/dir/link')).toString()).toBe('federated');
      await fs.allowSnapshot(path('/east/dir'));
      await fs.createSnapshot(path('/east/dir'), 'before');
      await write(fs, '/east/dir/added', 'added');
      expect((await fs.getSnapshotDiffReport(path('/east/dir'), 'before', '')).entries.length).toBeGreaterThan(0);
      expect((await fs.getSnapshotListing(path('/east/dir'))).length).toBe(1);
      expect((await fs.getSnapshottableDirectoryListing()).some(e => e.status.getPath().toString().includes('/east/dir'))).toBe(true);
      const listings = [];
      for await (const listing of client.listBatchedStatus(['/east/dir', '/west/dir', '/missing'], true)) listings.push(listing);
      expect(listings.length).toBeGreaterThanOrEqual(3);
      expect((await fs.getQuotaUsage(path('/'))).getFileAndDirectoryCount()).toBeGreaterThan(0n);
      await fs.setQuota(path('/'), 1000, 100_000_000n);
      await fs.setQuota(path('/'), -1, -1n);
      await fs.deleteSnapshot(path('/east/dir'), 'before');
      await fs.disallowSnapshot(path('/east/dir'));
      admin = await HadoopRpcClient.connect({ host: '127.0.0.1', port: router.getAdminAddress().port,
        protocolName: ROUTER_ADMIN_PROTOCOL_NAME, configuration: config, userInfo: { effectiveUser: userInfo().username } });
      const call = async (methodName, request = Buffer.alloc(0)) => (await admin.callProtobuf({ methodName,
        declaringClassProtocolName: ROUTER_ADMIN_PROTOCOL_NAME, clientProtocolVersion: ROUTER_ADMIN_PROTOCOL_VERSION }, request)).payload;
      const bool = data => { const reader = new ProtobufReader(data); return reader.readBool(reader.nextField()); };
      const text = value => new ProtobufWriter().writeString(1, value).toBuffer();
      const extra = { source: '/readonly', nameserviceId: 'east', destination: '/federated/east', readOnly: true };
      const encoded = encodeRouterAdminMount(extra, 'user03', 'staff');
      expect(decodeRouterAdminMount(encoded)).toMatchObject(extra);
      expect(bool(await call('addMountTableEntry', new ProtobufWriter().writeBytes(1, encoded).toBuffer()))).toBe(true);
      expect((await store.getMountTable()).revision).toBe(1);
      expect(await fs.exists(path('/readonly/dir/file'))).toBe(true);
      await expect(fs.mkdirs(path('/readonly/new'))).rejects.toThrow();
      expect(bool(await call('enterSafeMode'))).toBe(true);
      expect(bool(await call('getSafeMode'))).toBe(true);
      await expect(fs.mkdirs(path('/east/blocked'))).rejects.toThrow();
      expect(bool(await call('leaveSafeMode'))).toBe(true);
      expect(bool(await call('disableNameservice', text('west')))).toBe(true);
      await expect(fs.getFileStatus(path('/west/dir'))).rejects.toThrow();
      expect(bool(await call('enableNameservice', text('west')))).toBe(true);
      expect(bool(await call('removeMountTableEntry', text('/readonly')))).toBe(true);
      expect(bool(await call('refreshSuperUserGroupsConfiguration'))).toBe(true);
      expect(operations).toEqual(expect.arrayContaining(['add', 'remove', 'enterSafeMode', 'disableNameservice', 'refreshGroups']));
    } finally { client?.close(); admin?.close(); await fs?.close(); await router.close(); }
    await rpc.delete(path('/federated'), true);
  }, 60_000);
});
