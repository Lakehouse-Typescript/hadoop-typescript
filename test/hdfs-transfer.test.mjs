import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsFileSystem, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { HdfsDelegationTokenManager } from '../src/hdfs/server/delegation-token-manager.js';
import { decodeHdfsDelegationTokenIdentifier, decodeHdfsDelegationTokenUrl,
  encodeHdfsDelegationTokenUrl, decodeHdfsDelegationToken, encodeHdfsDelegationToken } from '../src/hdfs/protocol/delegation-token.js';

it.each([
  ['authentication', {}],
  ['integrity', {}],
  ['privacy', {}],
  ['encrypted', { 'dfs.encrypt.data.transfer': 'true', 'dfs.encrypt.data.transfer.cipher.suites': 'AES/CTR/NoPadding' }],
])('replicates blocks with %s data transfer protection', async (mode, extra) => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-transfer-'));
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '2',
    'dfs.block.access.token.enable': 'true', 'dfs.namenode.safemode.threshold-pct': '0',
    'dfs.namenode.safemode.extension': '0',
    ...(mode === 'encrypted' ? {} : { 'dfs.data.transfer.protection': mode }), ...extra,
  })) config.set(key, value);
  const nodes = [0, 1].map(i => new HdfsDataNodeServer({ dataDirectory: join(root, 'dn' + i),
    blockPoolId: 'BP-transfer', configuration: config }));
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-transfer',
    dataNodes: nodes, host: '127.0.0.1', port: 0, configuration: config });
  let fs;
  try {
    await nn.listen();
    fs = new HdfsFileSystem(config, new HadoopUri('hdfs', '127.0.0.1:' + nn.getAddress().port, '/'));
    const file = new Path('/protected'), bytes = Buffer.from('protected transfer data '.repeat(1500));
    const output = await fs.create(file, { blockSize: 16384n, replication: 2 });
    try { await output.write(bytes); } finally { await output.close(); }
    const input = await fs.open(file);
    try { const received = Buffer.alloc(bytes.length); await input.readFully(received); expect(received).toEqual(bytes); }
    finally { await input.close(); }
    expect((await fs.getFileBlockLocations(file, 0, bytes.length))[0].hosts).toHaveLength(2);
  } finally {
    await fs?.close(); await nn.close(); await rm(root, { recursive: true, force: true });
  }
}, 60_000);

it('issues, renews, restores, and cancels a delegation token', () => {
  const config = new HdfsConfiguration();
  config.set('dfs.namenode.delegation.token.renew-interval', '1000');
  config.set('dfs.namenode.delegation.token.max-lifetime', '5000');
  const manager = new HdfsDelegationTokenManager(config);
  const now = BigInt(Date.now());
  const key = manager.createKeyUpdate(now, true); manager.apply(key);
  expect(manager.createKeyUpdate(now)).toBeUndefined();
  const issued = manager.createToken('user03', 'user03', '', now); manager.apply(issued.edit);
  const token = decodeHdfsDelegationTokenUrl(encodeHdfsDelegationTokenUrl(issued.token));
  expect(decodeHdfsDelegationToken(encodeHdfsDelegationToken(token))).toEqual(token);
  expect(decodeHdfsDelegationTokenIdentifier(token.identifier)).toMatchObject({ owner: 'user03', sequenceNumber: 1 });
  expect(manager.resolve(token.identifier, now).effectiveUser).toBe('user03');
  const renewal = manager.renewToken(token, 'user03', now + 500n);
  expect(renewal.expiryDate).toBe(now + 1500n); manager.apply(renewal.edit);
  const restored = new HdfsDelegationTokenManager(config); restored.restore(manager.serialize());
  expect(restored.resolve(token.identifier, now + 1200n).effectiveUser).toBe('user03');
  restored.apply(restored.cancelToken(token, 'user03'));
  expect(restored.resolve(token.identifier, now + 1200n)).toBeUndefined();
  const next = manager.createKeyUpdate(now + 100n, true); manager.apply(next);
  manager.pruneExpiredKeys(now + 1_000_000_000n);
  const expired = manager.createExpirationEdits(now + 2000n);
  expect(expired).toHaveLength(1); expired.forEach(edit => manager.apply(edit));
  expect(manager.resolve(token.identifier, now + 2000n)).toBeUndefined();
});
