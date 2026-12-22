import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsPermission, HadoopUri, Path, XAttrNamespace, parseAclSpec } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsFileSystem, HdfsNameNodeServer, SafeModeAction } from '../src/hdfs/index.js';

it('replays namespace edits and restores a checkpoint after a restart', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-restart-'));
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.namenode.acls.enabled': 'true', 'dfs.namenode.xattrs.enabled': 'true',
  })) config.set(key, value);
  let nn, dn, fs;
  const start = async () => {
    nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-restart',
      host: '127.0.0.1', port: 0, configuration: config });
    await nn.listen();
    dn = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId: 'BP-restart', configuration: config,
      nameNode: { host: '127.0.0.1', port: nn.getAddress().port, heartbeatIntervalMs: 100 } });
    await dn.listen();
    fs = new HdfsFileSystem(config, new HadoopUri('hdfs', '127.0.0.1:' + nn.getAddress().port, '/'));
  };
  const stop = async () => { await fs?.close(); await dn?.close(); await nn?.close(); fs = undefined; dn = undefined; nn = undefined; };
  const write = async (name, data) => { const out = await fs.create(new Path(name), { blockSize: 1024n, replication: 1 });
    try { await out.write(data); } finally { await out.close(); } };
  const read = async name => { const input = await fs.open(new Path(name));
    try { const bytes = Buffer.alloc(Number((await fs.getFileStatus(new Path(name))).getLen())); await input.readFully(bytes); return bytes; }
    finally { await input.close(); } };
  try {
    await start();
    const dir = new Path('/replay'), file = new Path('/replay/file');
    await fs.mkdirs(dir);
    const data = Buffer.from('replay data '.repeat(350));
    await write('/replay/file', data);
    const append = await fs.append(file);
    try { await append.write('append'); } finally { await append.close(); }
    await fs.setPermission(file, new FsPermission('640'));
    await fs.modifyAclEntries(dir, parseAclSpec('user:user03:r-x'));
    await fs.setXAttr(file, { namespace: XAttrNamespace.USER, name: 'tag', value: Buffer.from('saved') });
    await fs.setQuota(dir, 100, 1_000_000n);
    await fs.setStoragePolicy(dir, 'HOT');
    await fs.allowSnapshot(dir); await fs.createSnapshot(dir, 'before');
    await fs.createSymlink(file, new Path('/replay/link'));
    await fs.rename(new Path('/replay/link'), new Path('/replay/renamed-link'));
    await write('/replay/target', Buffer.alloc(1024, 1));
    await write('/replay/source', Buffer.alloc(512, 2));
    await fs.concat(new Path('/replay/target'), [new Path('/replay/source')]);
    expect(await read('/replay/target')).toEqual(Buffer.concat([Buffer.alloc(1024, 1), Buffer.alloc(512, 2)]));
    await stop();
    await start();
    expect(await read('/replay/file')).toEqual(Buffer.concat([data, Buffer.from('append')]));
    expect((await fs.getFileStatus(file)).getPermission().toShort()).toBe(0o640);
    expect((await fs.getAclStatus(dir)).entries.some(e => e.name === 'user03')).toBe(true);
    expect((await fs.getXAttrs(file))[0].value.toString()).toBe('saved');
    expect((await read('/replay/renamed-link'))).toEqual(Buffer.concat([data, Buffer.from('append')]));
    expect((await read('/replay/target')).length).toBe(1536);
    expect(await fs.exists(new Path('/replay/source'))).toBe(false);
    expect((await read('/replay/.snapshot/before/file'))).toEqual(Buffer.concat([data, Buffer.from('append')]));
    const truncate = async length => {
      if (!await fs.truncate(file, length)) {
        for (let i = 0; i < 200 && !await fs.isFileClosed(file); i++) await sleep(25);
        expect(await fs.isFileClosed(file)).toBe(true);
      }
    };
    await fs.renameSnapshot(dir, 'before', 'after');
    await truncate(1500n);
    expect(await read('/replay/file')).toEqual(data.subarray(0, 1500));
    expect(await read('/replay/.snapshot/after/file')).toEqual(Buffer.concat([data, Buffer.from('append')]));
    await fs.deleteSnapshot(dir, 'after'); await fs.disallowSnapshot(dir);
    await truncate(1200n);
    expect(await read('/replay/file')).toEqual(data.subarray(0, 1200));
    await fs.setSafeMode(SafeModeAction.SAFEMODE_ENTER);
    try { expect(await fs.saveNamespace()).toBe(true); } finally { await fs.setSafeMode(SafeModeAction.SAFEMODE_LEAVE); }
    await stop(); await start();
    expect(await read('/replay/file')).toEqual(data.subarray(0, 1200));
    await fs.delete(dir, true);
  } finally { await stop(); await rm(root, { recursive: true, force: true }); }
}, 90_000);
