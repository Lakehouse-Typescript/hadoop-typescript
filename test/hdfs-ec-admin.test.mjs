import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { Writable } from 'node:stream';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsFileSystem, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { EcAdmin } from '../src/shell/ec-admin.js';

function capture() {
  const chunks = [];
  return { stream: new Writable({ write(chunk, _encoding, done) { chunks.push(Buffer.from(chunk)); done(); } }),
    text: () => Buffer.concat(chunks).toString(), clear: () => { chunks.length = 0; } };
}

it('adds, configures and checks erasure coding policies from the admin shell', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-ec-admin-'));
  const configuration = new HdfsConfiguration();
  configuration.set('user.name', userInfo().username);
  configuration.set('dfs.namenode.safemode.threshold-pct', '0');
  configuration.set('dfs.namenode.safemode.extension', '0');
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-ec-admin',
    host: '127.0.0.1', port: 0, configuration });
  const out = capture(), err = capture();
  let fs;
  try {
    await nn.listen();
    const authority = '127.0.0.1:' + nn.getAddress().port;
    configuration.set('fs.defaultFS', 'hdfs://' + authority);
    fs = new HdfsFileSystem(configuration, new HadoopUri('hdfs', authority, '/'));
    await fs.mkdirs(new Path('/data'));
    const admin = new EcAdmin(configuration, { stdout: out.stream, stderr: err.stream });
    const run = async (...args) => {
      out.clear(); err.clear();
      const code = await admin.run(args);
      return { code, out: out.text(), err: err.text() };
    };
    const xml = codec => `<configuration><layoutversion>1</layoutversion>
      <schemas><schema id="rack"><codec>${codec}</codec><k>4</k><m>2</m></schema></schemas>
      <policies><policy><schema>rack</schema><cellsize>4096</cellsize></policy></policies></configuration>`;
    const policy = join(root, 'policies.xml'), invalid = join(root, 'invalid.xml');
    await writeFile(policy, xml('rs'));
    await writeFile(invalid, xml('unknown'));
    expect(await run('-addPolicies', '-policyFile', pathToFileURL(policy).href))
      .toMatchObject({ code: 0, out: expect.stringContaining('RS-4-2-4k') });
    expect(await run('-addPolicies', '-policyFile', invalid))
      .toMatchObject({ code: 1, out: expect.stringContaining('Could not add') });
    expect((await run('-enablePolicy', '-policy', 'RS-4-2-4k')).code).toBe(0);
    expect((await run('-setPolicy', '-path', '/data', '-policy', 'RS-4-2-4k')).code).toBe(0);
    expect((await run('-getPolicy', '-path', '/data')).out).toContain('RS-4-2-4k');
    expect((await run('-verifyClusterSetup', '-policy', 'RS-4-2-4k')))
      .toMatchObject({ code: 2, out: expect.stringContaining('DataNodes are required') });
    expect((await run('-verifyClusterSetup', 'bad')).code).toBe(2);
    expect((await run('-setPolicy', '-path', '/data', '-replicate')).code).toBe(0);
    expect((await run('-unsetPolicy', '-path', '/data')).code).toBe(0);
    expect((await run('-disablePolicy', '-policy', 'RS-4-2-4k')).code).toBe(0);
    expect((await run('-removePolicy', '-policy', 'RS-4-2-4k')).code).toBe(0);
  } finally { await fs?.close(); await nn.close(); await rm(root, { recursive: true, force: true }); }
}, 45_000);
