import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { Configuration, HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsNameNodeServer } from '../src/hdfs/index.js';
import { FileSystemPool } from '../src/shell/common.js';
import { moveToTrash } from '../src/shell/trash.js';

it('moves local files to trash, handles collisions and leaves trash entries in place', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hadoop-trash-'));
  vi.stubEnv('HOME', root);
  const configuration = new Configuration();
  configuration.set('fs.trash.interval', '1');
  const pool = new FileSystemPool(configuration), source = join(root, 'data');
  try {
    await writeFile(source, 'first');
    const first = await moveToTrash(pool, pool.location(source, true));
    const firstFile = pool.location(first, true).fs.pathToFile(first);
    expect(await readFile(firstFile, 'utf8')).toBe('first');
    await writeFile(source, 'second');
    const second = await moveToTrash(pool, pool.location(source, true));
    expect(second.toString()).not.toBe(first.toString());
    expect(await readFile(pool.location(second, true).fs.pathToFile(second), 'utf8')).toBe('second');
    expect(await moveToTrash(pool, pool.location(first, true))).toBeUndefined();
    await expect(moveToTrash(pool, pool.location(root, true))).rejects.toThrow(/containing its trash root/);
    configuration.set('fs.trash.interval', '0');
    await writeFile(source, 'direct');
    expect(await moveToTrash(pool, pool.location(source, true))).toBeUndefined();
    expect(await readFile(source, 'utf8')).toBe('direct');
  } finally { await pool.close(); vi.unstubAllEnvs(); await rm(root, { recursive: true, force: true }); }
});

it('uses the NameNode trash interval when moving HDFS files', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-trash-'));
  const user = userInfo().username;
  const serverConfig = new HdfsConfiguration().set('user.name', user).set('fs.trash.interval', '1')
    .set('dfs.namenode.safemode.threshold-pct', '0').set('dfs.namenode.safemode.extension', '0');
  const server = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-trash',
    host: '127.0.0.1', port: 0, configuration: serverConfig });
  let pool;
  try {
    await server.listen();
    const config = new HdfsConfiguration().set('user.name', user).set('fs.trash.interval', '0')
      .set('fs.defaultFS', 'hdfs://127.0.0.1:' + server.getAddress().port);
    pool = new FileSystemPool(config);
    const source = pool.location('/data/file');
    await source.fs.mkdirs(source.path.getParent());
    const output = await source.fs.create(source.path);
    await output.close();
    const target = await moveToTrash(pool, source);
    expect(target).toBeDefined();
    expect(await source.fs.exists(source.path)).toBe(false);
    expect(await source.fs.exists(target)).toBe(true);
    expect(await moveToTrash(pool, pool.location(target))).toBeUndefined();
  } finally { await pool?.close(); await server.close(); await rm(root, { recursive: true, force: true }); }
}, 30_000);
