import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { Writable } from 'node:stream';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsFileSystem, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { FsShell } from '../src/shell/fs-shell.js';

function capture() {
  const chunks = [];
  return { stream: new Writable({ write(chunk, _encoding, done) { chunks.push(Buffer.from(chunk)); done(); } }),
    text: () => Buffer.concat(chunks).toString(), reset: () => { chunks.length = 0; } };
}

it('manages ACLs and extended attributes recursively without following child links', async () => {
  const root = await mkdtemp(join(tmpdir(), 'shell-hdfs-metadata-'));
  const config = new HdfsConfiguration().set('user.name', userInfo().username)
    .set('dfs.namenode.safemode.threshold-pct', '0').set('dfs.namenode.safemode.extension', '0');
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-shell-metadata',
    host: '127.0.0.1', port: 0, configuration: config });
  const stdout = capture(), stderr = capture();
  const shell = new FsShell(config, { stdout: stdout.stream, stderr: stderr.stream });
  let fs;
  try {
    await nn.listen();
    const authority = '127.0.0.1:' + nn.getAddress().port;
    config.set('fs.defaultFS', 'hdfs://' + authority);
    fs = new HdfsFileSystem(config, new HadoopUri('hdfs', authority, '/'));
    await fs.mkdirs(new Path('/tree/sub'));
    await fs.mkdirs(new Path('/outside'));
    const output = await fs.create(new Path('/tree/sub/file'));
    await output.close();
    await fs.createSymlink(new Path('/outside'), new Path('/tree/link'));
    const run = async (args, code = 0) => {
      stdout.reset(); stderr.reset();
      expect(await shell.run(args), args.join(' ') + ' ' + stderr.text()).toBe(code);
      return stdout.text();
    };
    await run(['-setfacl', '-R', '-m', 'user:user03:r--', '/tree']);
    const acl = await run(['-getfacl', '-R', '/tree']);
    expect(acl).toContain('/tree/sub/file');
    expect(acl).toContain('user:user03:r--');
    expect(acl).not.toContain('/tree/link');
    expect(await run(['-getfacl', '/outside'])).not.toContain('user:user03:');
    await run(['-setfattr', '-n', 'user.label', '-v', 'blue', '/tree/sub/file']);
    const original = new Path('/tree/sub/file'), copied = new Path('/copied');
    await fs.setTimes(original, 1700000000000n, 1700000001000n);
    await run(['-cp', '-paxt', original.toString(), copied.toString()]);
    expect((await fs.getFileStatus(copied)).hasAcl()).toBe(true);
    expect((await fs.getAclStatus(copied)).entries).toEqual((await fs.getAclStatus(original)).entries);
    expect((await fs.getXAttrs(copied))[0].value.toString()).toBe('blue');
    expect((await fs.getFileStatus(copied)).getModificationTime()).toBe(1700000000000n);
    await run(['-setfacl', '-R', '-x', 'user:user03', '/tree']);
    await run(['-setfacl', '-k', '/tree']);
    await run(['-setfacl', '-b', '/tree/sub']);
    await run(['-setfacl', '--set', 'user::rwx,group::r-x,other::---', '/tree']);
    await run(['-setfacl', '-m', 'invalid', '/tree'], 2);
    expect(await run(['-getfattr', '-R', '-d', '/tree'])).toContain('user.label="blue"');
    expect(await run(['-getfattr', '-n', 'user.label', '-e', 'hex', '/tree/sub/file'])).toContain('0x626c7565');
    expect(await run(['-getfattr', '-n', 'user.label', '-e', 'base64', '/tree/sub/file'])).toContain('0sYmx1ZQ==');
    await run(['-setfattr', '-x', 'user.label', '/tree/sub/file']);
    await run(['-setfattr', '-n', 'invalid', '/tree'], 2);
  } finally {
    await fs?.close();
    await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
