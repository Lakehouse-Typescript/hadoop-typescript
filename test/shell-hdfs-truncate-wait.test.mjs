import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { Writable } from 'node:stream';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsFileSystem, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { FsShell } from '../src/shell/fs-shell.js';

it('waits for HDFS truncation and reports cancellation while waiting', async () => {
  const root = await mkdtemp(join(tmpdir(), 'shell-hdfs-truncate-'));
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0' })) config.set(key, value);
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-shell-wait',
    host: '127.0.0.1', port: 0, configuration: config });
  let dn, fs;
  const errors = [];
  const sink = new Writable({ write(_chunk, _encoding, callback) { callback(); } });
  const stderr = new Writable({ write(chunk, _encoding, callback) { errors.push(chunk.toString()); callback(); } });
  try {
    await nn.listen();
    const authority = '127.0.0.1:' + nn.getAddress().port;
    config.set('fs.defaultFS', 'hdfs://' + authority);
    dn = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId: 'BP-shell-wait', configuration: config,
      nameNode: { host: '127.0.0.1', port: nn.getAddress().port, heartbeatIntervalMs: 100 } });
    await dn.listen();
    fs = new HdfsFileSystem(config, new HadoopUri('hdfs', authority, '/'));
    for (const name of ['/first', '/second']) {
      const output = await fs.create(new Path(name), { blockSize: 1024n, replication: 1 });
      try { await output.write(Buffer.alloc(2048, 42)); } finally { await output.close(); }
    }
    const isFileClosed = HdfsFileSystem.prototype.isFileClosed;
    const wait = vi.spyOn(HdfsFileSystem.prototype, 'isFileClosed').mockImplementationOnce(async () => false)
      .mockImplementation(function (path) { return isFileClosed.call(this, path); });
    const shell = new FsShell(config, { stdout: sink, stderr });
    expect(await shell.run(['-truncate', '-w', '1500', '/first'])).toBe(0);
    expect(wait.mock.calls.length).toBeGreaterThanOrEqual(2);
    expect((await fs.getFileStatus(new Path('/first'))).getLen()).toBe(1500n);

    const controller = new AbortController();
    wait.mockImplementationOnce(async () => { controller.abort(); return false; });
    const cancelled = new FsShell(config, { stdout: sink, stderr, signal: controller.signal });
    expect(await cancelled.run(['-truncate', '-w', '1500', '/second'])).toBe(1);
    expect(errors.join('')).toContain('Wait cancelled');
  } finally {
    vi.restoreAllMocks(); await fs?.close(); await dn?.close(); await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 45_000);
