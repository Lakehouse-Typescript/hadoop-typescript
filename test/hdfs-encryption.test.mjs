import { randomBytes } from 'node:crypto';
import { createServer } from 'node:http';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsFileSystem, HdfsNameNodeClient, HdfsNameNodeServer,
  HdfsReencryptAction, HdfsReencryptionState, WebHdfsFileSystem } from '../src/hdfs/index.js';
import { decodeHdfsBase64, encodeHdfsKmsName, getHdfsKmsCipherSuite } from '../src/hdfs/kms-client.js';

// The local KMS fixture keeps generated data keys in memory for the duration of the test.
async function startKms() {
  let version = 0;
  const keys = new Map(), operations = [];
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, 'http://localhost');
    const operation = url.searchParams.get('eek_op') ?? 'metadata';
    operations.push(operation);
    const send = (value, status = 200) => { response.writeHead(status, { 'content-type': 'application/json' }); response.end(JSON.stringify(value)); };
    if (operation === 'metadata') return send({ cipher: 'AES/CTR/NoPadding' });
    if (operation === 'generate') {
      const material = randomBytes(32).toString('base64'), iv = randomBytes(16).toString('base64');
      keys.set(material, randomBytes(32));
      return send([{ versionName: 'zone-key@' + version, iv, encryptedKeyVersion: { versionName: 'EEK', material } }]);
    }
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString());
    const key = keys.get(body.material);
    if (!key) return send({}, 404);
    if (operation === 'decrypt') return send({ versionName: 'EK', material: key.toString('base64') });
    if (operation === 'reencrypt') {
      const material = randomBytes(32).toString('base64');
      keys.set(material, key);
      return send({ versionName: 'zone-key@' + version, iv: body.iv, encryptedKeyVersion: { versionName: 'EEK', material } });
    }
    send({}, 400);
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  return { uri: 'kms://http@127.0.0.1:' + server.address().port + '/kms', operations,
    rotate() { version++; }, close: () => new Promise(resolve => server.close(resolve)) };
}

it('encrypts files, reads ranges, and re-encrypts zone keys through a local KMS', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-encryption-'));
  const kms = await startKms();
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'hadoop.security.key.provider.path': kms.uri, 'dfs.namenode.reencrypt.batch.size': '1',
  })) config.set(key, value);
  const dn = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId: 'BP-crypto', configuration: config });
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-crypto', dataNode: dn,
    host: '127.0.0.1', port: 0, configuration: config, web: { httpAddress: { host: '127.0.0.1', port: 0 }, advertisedHost: '127.0.0.1' } });
  let fs, web, client;
  try {
    await nn.listen();
    const port = nn.getAddress().port, http = nn.getWebAddresses().http.port;
    fs = new HdfsFileSystem(config, new HadoopUri('hdfs', '127.0.0.1:' + port, '/'));
    web = new WebHdfsFileSystem(config, new HadoopUri('webhdfs', '127.0.0.1:' + http, '/'));
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration: config,
      userInfo: { effectiveUser: userInfo().username } });
    expect(await getHdfsKmsCipherSuite(kms.uri, config, userInfo().username, 'zone-key')).toBe(2);
    expect(decodeHdfsBase64('aGk=', 'value').toString()).toBe('hi');
    expect(encodeHdfsKmsName('zone key')).toBe('zone%20key');
    expect(() => decodeHdfsBase64('a=', 'value')).toThrow();
    const dir = new Path('/zone'), file = new Path('/zone/file');
    await fs.mkdirs(dir);
    await fs.createEncryptionZone(dir, 'zone-key');
    expect((await client.getEncryptionZoneForPath(file)).keyName).toBe('zone-key');
    expect(await client.getEncryptionZones()).toHaveLength(1);
    const data = Buffer.from('encrypted data with a partial block\n'.repeat(200));
    const out = await fs.create(file, { blockSize: 2048n });
    try { await out.write(data); } finally { await out.close(); }
    const info = await fs.getFileEncryptionInfo(file);
    expect(info.ezKeyVersionName).toBe('zone-key@0');
    const read = async filesystem => {
      const stream = await filesystem.open(file);
      try { stream.seek(19); const bytes = Buffer.alloc(777); await stream.readFully(bytes); return bytes; }
      finally { await stream.close(); }
    };
    expect(await read(fs)).toEqual(data.subarray(19, 796));
    expect(await read(web)).toEqual(data.subarray(19, 796));
    kms.rotate();
    await fs.reencryptEncryptionZone(dir, HdfsReencryptAction.START);
    let status;
    for (let n = 0; n < 100; n++) {
      [status] = await fs.listReencryptionStatus();
      if (status?.state === HdfsReencryptionState.COMPLETED) break;
      await sleep(30);
    }
    expect(status?.state).toBe(HdfsReencryptionState.COMPLETED);
    expect(status.numReencrypted).toBe(1n);
    expect((await fs.getFileEncryptionInfo(file)).ezKeyVersionName).toBe('zone-key@1');
    expect(await read(fs)).toEqual(data.subarray(19, 796));
    expect(kms.operations).toEqual(expect.arrayContaining(['metadata', 'generate', 'decrypt', 'reencrypt']));
  } finally {
    await Promise.allSettled([fs?.close(), web?.close()]); client?.close();
    await nn.close(); await kms.close(); await rm(root, { recursive: true, force: true });
  }
}, 90_000);
