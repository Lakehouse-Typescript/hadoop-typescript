import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsNameNodeServer } from '../src/hdfs/index.js';

it('validates the persisted NameNode identity when starting', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-namespace-identity-'));
  const configuration = new HdfsConfiguration();
  const options = { namespaceDirectory: root, blockPoolId: 'BP-identity', host: '127.0.0.1', port: 0, configuration };
  const identityPath = join(root, 'namespace.info.json');
  let server;
  try {
    server = new HdfsNameNodeServer(options);
    await server.listen();
    await server.close();
    const identity = JSON.parse(await readFile(identityPath, 'utf8'));
    for (const [contents, message] of [
      ['{', /identity is invalid/],
      [JSON.stringify(null), /identity is invalid/],
      [JSON.stringify({ ...identity, cTime: '18446744073709551616' }), /identity is invalid/],
      [JSON.stringify({ ...identity, namespaceId: identity.namespaceId === 1 ? 2 : 1 }), /namespace ID.*does not match/],
      [JSON.stringify({ ...identity, blockPoolId: 'BP-other' }), /block pool.*does not match/],
    ]) {
      await writeFile(identityPath, contents);
      server = new HdfsNameNodeServer(options);
      await expect(server.listen()).rejects.toThrow(message);
      await server.close();
    }
    await writeFile(identityPath, JSON.stringify(identity));
    server = new HdfsNameNodeServer(options);
    await expect(server.listen()).resolves.toBeUndefined();
  } finally { await server?.close(); await rm(root, { recursive: true, force: true }); }
}, 30_000);
