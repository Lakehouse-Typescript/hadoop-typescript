import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsDataNodeReportType, HdfsFileSystem, HdfsNameNodeClient,
  HdfsNameNodeServer, HdfsNameNodeServerProtocolClient, WebHdfsFileSystem } from '../src/hdfs/index.js';
import { decodeHdfsDelegationTokenIdentifier } from '../src/hdfs/protocol/delegation-token.js';

function configuration(extra = {}) {
  const conf = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username,
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0', ...extra })) conf.set(key, value);
  return conf;
}

it('persists delegation-token renewal and cancellation across NameNode restarts', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-token-'));
  const conf = configuration({ 'dfs.namenode.delegation.token.always-use': 'true' });
  let server, client, web;
  const start = async () => {
    server = new HdfsNameNodeServer({ namespaceDirectory: root, blockPoolId: 'BP-token', host: '127.0.0.1', port: 0,
      configuration: conf, web: { httpAddress: { host: '127.0.0.1', port: 0 }, advertisedHost: '127.0.0.1' } });
    await server.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port: server.getAddress().port, configuration: conf });
    web = new WebHdfsFileSystem(conf, new HadoopUri('webhdfs', '127.0.0.1:' + server.getWebAddresses().http.port, '/'));
  };
  const stop = async () => { client?.close(); await web?.close(); await server?.close(); client = undefined; server = undefined; };
  try {
    await start();
    const webToken = await web.getDelegationToken(userInfo().username);
    expect(webToken.kind).toBe('WEBHDFS delegation');
    expect(await web.renewDelegationToken(webToken)).toBeGreaterThan(BigInt(Date.now()));
    await web.cancelDelegationToken(webToken);
    await expect(web.renewDelegationToken(webToken)).rejects.toThrow();
    const token = await client.getDelegationToken(userInfo().username);
    expect(decodeHdfsDelegationTokenIdentifier(token.identifier).owner).toBe(userInfo().username);
    expect(await client.renewDelegationToken(token)).toBeGreaterThan(BigInt(Date.now()));
    await stop(); await start();
    expect(await client.renewDelegationToken(token)).toBeGreaterThan(BigInt(Date.now()));
    await client.cancelDelegationToken(token);
    await expect(client.renewDelegationToken(token)).rejects.toThrow();
    await stop(); await start();
    await expect(client.renewDelegationToken(token)).rejects.toThrow();
  } finally { await stop(); await rm(root, { recursive: true, force: true }); }
}, 30_000);

it('reports a corrupt replica and restores the requested replication', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-replicas-'));
  const conf = configuration({ 'dfs.replication': '2', 'dfs.namenode.redundancy.interval.seconds': '1' });
  const server = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-replicas',
    host: '127.0.0.1', port: 0, configuration: conf });
  const nodes = []; let client, fs, service;
  try {
    await server.listen(); const port = server.getAddress().port;
    for (let i = 0; i < 3; i++) {
      const node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn' + i), blockPoolId: 'BP-replicas',
        configuration: conf, nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
      nodes.push(node); await node.listen();
    }
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration: conf });
    service = await HdfsNameNodeServerProtocolClient.connect({ host: '127.0.0.1', port, configuration: conf });
    fs = new HdfsFileSystem(conf, new HadoopUri('hdfs', '127.0.0.1:' + port, '/'));
    expect((await service.versionRequest()).blockPoolId).toBe('BP-replicas');
    expect(await service.getBlockKeys()).toBeDefined();
    await expect(service.getNextSPSPath()).rejects.toThrow(/disabled/);
    expect((await client.getDatanodeReport(HdfsDataNodeReportType.LIVE))).toHaveLength(3);
    expect((await client.getDatanodeStorageReport())).toHaveLength(3);
    const topology = await client.getECTopologyResultForPolicies();
    expect(typeof topology.isSupported).toBe('boolean');
    const file = new Path('/replicated'), bytes = Buffer.from('replica data '.repeat(80));
    const out = await fs.create(file, { replication: 2, blockSize: 4096n });
    try { await out.write(bytes); } finally { await out.close(); }
    expect(await client.getPreferredBlockSize(file)).toBe(4096n);
    expect((await client.getEnclosingRoot(file)).toString()).toBe('/');
    expect((await fs.getEnclosingRoot(file)).toUri().path).toBe('/');
    await expect(client.getPreferredBlockSize('/missing')).rejects.toThrow();
    const block = (await client.getBlockLocations(file, 0n, BigInt(bytes.length))).blocks[0];
    expect(block.locations).toHaveLength(2);
    await client.reportBadBlocks([{ ...block, locations: block.locations.slice(0, 1),
      storageIds: block.storageIds.slice(0, 1), storageTypes: block.storageTypes.slice(0, 1) }]);
    let restored;
    for (let i = 0; i < 150; i++) {
      restored = (await client.getBlockLocations(file, 0n, BigInt(bytes.length))).blocks[0];
      if (restored.locations.length === 2) break;
      await sleep(100);
    }
    expect(restored.locations).toHaveLength(2);
    expect(restored.locations.some(n => n.datanodeUuid === block.locations[0].datanodeUuid)).toBe(false);
    const input = await fs.open(file);
    try { const actual = Buffer.alloc(bytes.length); await input.readFully(actual); expect(actual).toEqual(bytes); }
    finally { await input.close(); }
  } finally {
    await fs?.close(); client?.close(); service?.close(); await Promise.allSettled(nodes.map(n => n.close()));
    await server.close(); await rm(root, { recursive: true, force: true });
  }
}, 35_000);
