import { createServer } from 'node:http';
import { once } from 'node:events';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path, FileNotFoundException } from '../src/common/fs/index.js';
import { encodeHadoopCredentials, withHadoopCredentials } from '../src/common/security/credentials.js';
import { WebHdfsFileSystem } from '../src/hdfs/index.js';
import { encodeHdfsDelegationTokenIdentifier } from '../src/hdfs/protocol/delegation-token.js';

async function endpoint(handler) {
  const server = createServer(handler); server.listen(0, '127.0.0.1'); await once(server, 'listening');
  return { address: '127.0.0.1:' + server.address().port,
    async close() { server.closeAllConnections(); server.close(); await once(server, 'close'); } };
}
function json(response, body, status = 200) {
  response.writeHead(status, { 'content-type': 'application/json' }); response.end(JSON.stringify(body));
}
function remote(response, exception, status = 500) {
  json(response, { RemoteException: { exception, javaClassName: 'org.apache.hadoop.' + exception, message: exception } }, status);
}
const status = { type: 'FILE', pathSuffix: '', length: 12, blockSize: 1024, replication: 1,
  permission: '644', owner: 'user03', group: 'staff', accessTime: 0, modificationTime: 0 };

it('updates the home directory for a token owner while preserving a custom working directory', async () => {
  const requests = [];
  const namenode = await endpoint((request, response) => {
    requests.push(new URL(request.url, 'http://localhost'));
    json(response, { FileStatus: status });
  });
  const configuration = new HdfsConfiguration();
  configuration.set('user.name', 'initial');
  configuration.set('hadoop.security.token.service.use_ip', 'false');
  const identifier = encodeHdfsDelegationTokenIdentifier({ owner: 'user03@REALM', renewer: 'user03', realUser: '',
    issueDate: 1n, maxDate: 10000n, sequenceNumber: 1, masterKeyId: 1 });
  const token = { alias: 'web', kind: 'WEBHDFS delegation', service: namenode.address,
    identifier, password: Buffer.from('fixture') };
  const credentials = encodeHadoopCredentials({ tokens: new Map([['web', token]]), secretKeys: new Map() });
  try {
    await withHadoopCredentials(credentials, async () => {
      for (const custom of [false, true]) {
        const fs = new WebHdfsFileSystem(configuration, new HadoopUri('webhdfs', namenode.address, '/'));
        try {
          if (custom) fs.setWorkingDirectory(new Path('/custom'));
          await fs.initialize();
          expect(fs.getHomeDirectory().toUri().path).toBe('/user/user03');
          expect(fs.getWorkingDirectory().toUri().path).toBe(custom ? '/custom' : '/user/user03');
          await fs.getFileStatus(new Path('/file'));
          expect(requests.at(-1).searchParams.has('delegation')).toBe(true);
        } finally { await fs.close(); }
      }
    });
  } finally { await namenode.close(); }
});

it('fails over from a standby WebHDFS endpoint and preserves large file lengths', async () => {
  let standbyCalls = 0, activeCalls = 0;
  const standby = await endpoint((_request, response) => { standbyCalls++; remote(response, 'StandbyException'); });
  const active = await endpoint((request, response) => {
    activeCalls++;
    if (request.url.includes('/missing')) return remote(response, 'FileNotFoundException', 404);
    response.writeHead(200, { 'content-type': 'application/json' });
    response.end('{"FileStatus":{"type":"FILE","length":9007199254740993,"permission":"644"}}');
  });
  const conf = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'dfs.ha.namenodes.cluster': 'nn1,nn2',
    'dfs.namenode.http-address.cluster.nn1': standby.address, 'dfs.namenode.http-address.cluster.nn2': active.address,
    'dfs.http.client.failover.sleep.base.millis': '0' })) conf.set(key, value);
  const fs = new WebHdfsFileSystem(conf, new HadoopUri('webhdfs', 'cluster', '/'));
  try {
    expect((await fs.getFileStatus(new Path('/file'))).getLen()).toBe(9007199254740993n);
    expect(standbyCalls).toBe(1);
    await expect(fs.getFileStatus(new Path('/missing'))).rejects.toBeInstanceOf(FileNotFoundException);
    expect(activeCalls).toBe(2);
    await fs.close(); await expect(fs.getFileStatus(new Path('/file'))).rejects.toThrow(/closed/);
  } finally { await fs.close(); await active.close(); await standby.close(); }
});

it.each(['disconnect', 'short body', 'oversized body'])('retries a DataNode %s using the excluded-node list', async failure => {
  const data = Buffer.from('hello world!');
  const failed = await endpoint((request, response) => {
    if (failure === 'disconnect') return request.socket.destroy();
    response.writeHead(200);
    response.end(failure === 'short body' ? data.subarray(0, 3) : Buffer.concat([data, Buffer.from('extra')]));
  });
  const healthy = await endpoint((_request, response) => { response.writeHead(200); response.end(data); });
  const requests = [];
  const namenode = await endpoint((request, response) => {
    const url = new URL(request.url, 'http://localhost'); requests.push(url);
    if (url.searchParams.get('op') === 'GETFILESTATUS') return json(response, { FileStatus: status });
    if (url.searchParams.get('op') === 'OPEN') {
      const target = url.searchParams.has('excludeDatanodes') ? healthy.address : failed.address;
      response.writeHead(307, { location: 'http://' + target + '/data' }); response.end(); return;
    }
    json(response, {}, 400);
  });
  const conf = new HdfsConfiguration();
  conf.set('dfs.http.client.retry.policy.enabled', 'true'); conf.set('dfs.http.client.retry.policy.spec', '1,3');
  const fs = new WebHdfsFileSystem(conf, new HadoopUri('webhdfs', namenode.address, '/'));
  try {
    const input = await fs.open(new Path('/data'));
    try { const actual = Buffer.alloc(data.length); await input.readFully(actual); expect(actual).toEqual(data); }
    finally { await input.close(); }
    const opens = requests.filter(url => url.searchParams.get('op') === 'OPEN');
    expect(opens).toHaveLength(2);
    expect(opens[1].searchParams.get('excludeDatanodes')).toBe(failed.address);
  } finally { await fs.close(); await namenode.close(); await healthy.close(); await failed.close(); }
});

it('retries a safe-mode response according to the configured policy', async () => {
  let calls = 0;
  const namenode = await endpoint((_request, response) => {
    if (++calls < 3) return remote(response, 'SafeModeException', 503);
    json(response, { FileStatus: status });
  });
  const conf = new HdfsConfiguration();
  conf.set('dfs.http.client.retry.policy.enabled', 'true'); conf.set('dfs.http.client.retry.policy.spec', '1,3');
  const fs = new WebHdfsFileSystem(conf, new HadoopUri('webhdfs', namenode.address, '/'));
  try { expect((await fs.getFileStatus(new Path('/file'))).getLen()).toBe(12n); expect(calls).toBe(3); }
  finally { await fs.close(); await namenode.close(); }
});

it('retries connection interruptions across the configured policy stages', async () => {
  let calls = 0;
  const namenode = await endpoint((request, response) => {
    if (++calls < 3) return request.socket.destroy();
    json(response, { FileStatus: status });
  });
  const conf = new HdfsConfiguration();
  conf.set('dfs.http.client.retry.policy.enabled', 'true');
  conf.set('dfs.http.client.retry.policy.spec', '1,1,1,1');
  const fs = new WebHdfsFileSystem(conf, new HadoopUri('webhdfs', namenode.address, '/'));
  try {
    expect((await fs.getFileStatus(new Path('/file'))).getLen()).toBe(12n);
    expect(calls).toBe(3);
  } finally { await fs.close(); await namenode.close(); }
});

it('moves to the next NameNode when the connection closes', async () => {
  let interrupted = 0, successful = 0;
  const first = await endpoint((request, _response) => { interrupted++; request.socket.destroy(); });
  const second = await endpoint((_request, response) => { successful++; json(response, { FileStatus: status }); });
  const conf = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'dfs.ha.namenodes.cluster': 'nn1,nn2',
    'dfs.namenode.http-address.cluster.nn1': first.address, 'dfs.namenode.http-address.cluster.nn2': second.address,
    'dfs.http.client.failover.sleep.base.millis': '0' })) conf.set(key, value);
  const fs = new WebHdfsFileSystem(conf, new HadoopUri('webhdfs', 'cluster', '/'));
  try {
    await fs.getFileStatus(new Path('/first'));
    await fs.getFileStatus(new Path('/second'));
    expect(interrupted).toBe(1); expect(successful).toBe(2);
  } finally { await fs.close(); await second.close(); await first.close(); }
});

it('fails over the NameNode after a DataNode read is interrupted', async () => {
  const bytes = Buffer.from('hello world!');
  const interrupted = await endpoint((request, _response) => request.socket.destroy());
  const healthy = await endpoint((_request, response) => { response.writeHead(200); response.end(bytes); });
  const requests = [];
  const makeNameNode = (name, target) => endpoint((request, response) => {
    const url = new URL(request.url, 'http://localhost');
    requests.push({ name, operation: url.searchParams.get('op'), excluded: url.searchParams.get('excludeDatanodes') });
    if (url.searchParams.get('op') === 'GETFILESTATUS') return json(response, { FileStatus: status });
    response.writeHead(307, { location: 'http://' + target.address + '/data' }); response.end();
  });
  const first = await makeNameNode('first', interrupted), second = await makeNameNode('second', healthy);
  const conf = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'dfs.ha.namenodes.cluster': 'nn1,nn2',
    'dfs.namenode.http-address.cluster.nn1': first.address, 'dfs.namenode.http-address.cluster.nn2': second.address,
    'dfs.http.client.failover.sleep.base.millis': '0' })) conf.set(key, value);
  const fs = new WebHdfsFileSystem(conf, new HadoopUri('webhdfs', 'cluster', '/'));
  try {
    const input = await fs.open(new Path('/data'));
    try { const actual = Buffer.alloc(bytes.length); await input.readFully(actual); expect(actual).toEqual(bytes); }
    finally { await input.close(); }
    expect(requests.filter(request => request.operation === 'OPEN')).toEqual([
      { name: 'first', operation: 'OPEN', excluded: null },
      { name: 'second', operation: 'OPEN', excluded: interrupted.address },
    ]);
  } finally { await fs.close(); await Promise.all([first, second, healthy, interrupted].map(server => server.close())); }
});
