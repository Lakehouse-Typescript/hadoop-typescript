import { once } from 'node:events';
import { createServer } from 'node:http';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { AccessControlException, FileNotFoundException, HadoopUri, Path } from '../src/common/fs/index.js';
import { WebHdfsFileSystem } from '../src/hdfs/index.js';
import { encodeHdfsFileEncryptionInfo } from '../src/hdfs/protocol/file-encryption-info.js';

const bytes = Buffer.from(Array.from({ length: 96 }, (_, index) => index));
const status = { type: 'FILE', length: bytes.length, blockSize: 1024, replication: 1,
  permission: '644', owner: 'user03', group: 'staff', accessTime: 0, modificationTime: 0 };
const encryption = { cipherSuite: 2, cryptoProtocolVersion: 2, keyName: 'key', ezKeyVersionName: 'key@0',
  encryptedDataEncryptionKey: Buffer.alloc(16, 1), iv: Buffer.alloc(16, 2) };
const header = value => encodeHdfsFileEncryptionInfo(value).toString('base64');

it('reads aligned ranges, reuses cached bytes, and validates DataNode responses', async () => {
  const ranges = [];
  let address;
  const server = createServer((request, response) => {
    const url = new URL(request.url, 'http://localhost');
    const json = (value, code = 200) => { response.writeHead(code, { 'content-type': 'application/json' }); response.end(JSON.stringify(value)); };
    if (url.pathname.startsWith('/data/')) {
      const name = url.pathname.split('/').at(-1);
      if (name === 'forbidden') return json({ RemoteException: { exception: 'AccessControlException', message: 'denied' } }, 403);
      if (name === 'missing') return json({ RemoteException: { exception: 'FileNotFoundException', message: 'missing' } }, 404);
      if (name === 'redirect') { response.writeHead(307, { location: 'http://' + address + '/another' }); response.end(); return; }
      if (name === 'inconsistent') { response.writeHead(200, { 'x-hadoop-feinfo': header({ ...encryption, ezKeyVersionName: 'key@1' }) }); response.end(bytes); return; }
    }
    const op = url.searchParams.get('op');
    const name = url.pathname.split('/').at(-1);
    if (op === 'GETFILESTATUS') return json({ FileStatus: status });
    if (op !== 'OPEN') return json({}, 400);
    if (name === 'short') { response.writeHead(200); response.end(bytes.subarray(0, 2)); return; }
    if (name === 'oversized') { response.writeHead(200); response.end(bytes); return; }
    if (name === 'bad-header') { response.writeHead(200, { 'x-hadoop-feinfo': 'invalid!' }); response.end(bytes); return; }
    if (name === 'scheme') { response.writeHead(307, { location: 'https://example.invalid/data' }); response.end(); return; }
    if (name === 'plain') {
      const offset = Number(url.searchParams.get('offset')), length = Number(url.searchParams.get('length'));
      ranges.push([offset, length]); response.writeHead(200); response.end(bytes.subarray(offset, offset + length)); return;
    }
    response.writeHead(307, { location: 'http://' + address + '/data/' + name,
      ...(name === 'inconsistent' ? { 'x-hadoop-feinfo': header(encryption) } : {}) }); response.end();
  });
  server.listen(0, '127.0.0.1'); await once(server, 'listening');
  address = '127.0.0.1:' + server.address().port;
  const configuration = new HdfsConfiguration();
  configuration.set('io.file.buffer.size', '8');
  configuration.set('dfs.http.client.retry.policy.enabled', 'false');
  const fs = new WebHdfsFileSystem(configuration, new HadoopUri('webhdfs', address, '/'));
  try {
    const stream = await fs.open(new Path('/plain'));
    try {
      for (const [offset, length] of [[19, 3], [20, 2], [35, 4]]) {
        stream.seek(offset); const actual = Buffer.alloc(length); await stream.readFully(actual);
        expect(actual).toEqual(bytes.subarray(offset, offset + length));
      }
      expect(ranges).toEqual([[16, 11], [32, 11]]);
      const parts = await stream.readVectored([{ offset: 90, length: 6 }, { offset: 3, length: 3 }], { maxReadSize: 0 });
      expect(parts).toEqual([bytes.subarray(90), bytes.subarray(3, 6)]);
      expect(stream.getPos()).toBe(39);
    } finally { await stream.close(); }
    for (const [name, error] of [['short', /returned 2 of 8/], ['oversized', /exceeded.*8/],
      ['forbidden', AccessControlException], ['missing', FileNotFoundException],
      ['redirect', /Unexpected WebHDFS DataNode redirect/], ['inconsistent', /inconsistent encryption metadata/],
      ['bad-header', /base64/], ['scheme', /transport scheme/]]) {
      const input = await fs.open(new Path('/' + name));
      try { await expect(input.readFully(Buffer.alloc(1))).rejects.toThrow(error); }
      finally { await input.close(); }
    }
  } finally { await fs.close(); server.closeAllConnections(); server.close(); await once(server, 'close'); }
});
