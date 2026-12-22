import { once } from 'node:events';
import { createServer } from 'node:http';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import {
  AccessControlException, DirectoryNotEmptyException, FileAlreadyExistsException, FileNotFoundException,
  HadoopIOException, ParentNotDirectoryException, QuotaExceededException, SafeModeException,
  UnsupportedOperationException,
} from '../src/common/fs/errors.js';
import { HadoopUri, Path } from '../src/common/fs/path.js';
import { WebHdfsFileSystem } from '../src/hdfs/client/webhdfs-file-system.js';
import { HdfsSyncFlag } from '../src/hdfs/protocol/sync-flag.js';

async function fixture(handler) {
  const server = createServer(handler);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = '127.0.0.1:' + server.address().port;
  const fs = new WebHdfsFileSystem(new HdfsConfiguration(), new HadoopUri('webhdfs', address, '/'));
  return { fs, address, async close() {
    await fs.close();
    server.closeAllConnections();
    server.close();
    await once(server, 'close');
  } };
}

function json(response, value, status = 200) {
  response.writeHead(status, { 'content-type': 'application/json' });
  response.end(JSON.stringify(value));
}

it('maps remote failures and rejects malformed WebHDFS responses', async () => {
  const errors = {
    AccessControlException, DirectoryNotEmptyException, FileAlreadyExistsException, FileNotFoundException,
    ParentNotDirectoryException, QuotaExceededException, SafeModeException, UnsupportedOperationException,
  };
  const server = await fixture((request, response) => {
    const name = new URL(request.url, 'http://localhost').pathname.split('/').at(-1);
    if (name === 'bad-json') { response.writeHead(200); response.end('{'); return; }
    if (name === 'bad-link') return json(response, { FileStatus: { type: 'SYMLINK' } });
    if (name === 'not-found') { response.writeHead(404); response.end('missing'); return; }
    if (name === 'forbidden') { response.writeHead(403); response.end('forbidden'); return; }
    if (name === 'broken') { response.writeHead(500); response.end('broken'); return; }
    return json(response, { RemoteException: { exception: name, message: 'remote failure' } }, 500);
  });
  try {
    for (const [name, ErrorType] of Object.entries(errors)) {
      await expect(server.fs.getFileStatus(new Path('/' + name))).rejects.toBeInstanceOf(ErrorType);
    }
    await expect(server.fs.getFileStatus(new Path('/not-found'))).rejects.toBeInstanceOf(FileNotFoundException);
    await expect(server.fs.getFileStatus(new Path('/forbidden'))).rejects.toBeInstanceOf(AccessControlException);
    await expect(server.fs.getFileStatus(new Path('/broken'))).rejects.toBeInstanceOf(HadoopIOException);
    await expect(server.fs.getFileStatus(new Path('/bad-json'))).rejects.toThrow(/invalid JSON/);
    await expect(server.fs.getFileStatus(new Path('/bad-link'))).rejects.toThrow(/symlink target/);
  } finally { await server.close(); }
});

it('validates checksum redirects and streams writes to the DataNode', async () => {
  let address, received = Buffer.alloc(0);
  const server = await fixture((request, response) => {
    const url = new URL(request.url, 'http://localhost');
    if (url.pathname === '/data') {
      const chunks = [];
      request.on('data', chunk => chunks.push(chunk));
      request.on('end', () => { received = Buffer.concat(chunks); response.writeHead(201); response.end(); });
      return;
    }
    if (url.pathname === '/checksum-data') {
      return json(response, { FileChecksum: { algorithm: 'CRC', length: 2, bytes: 'abcd' } });
    }
    const operation = url.searchParams.get('op');
    const name = url.pathname.split('/').at(-1);
    if (operation === 'GETFILECHECKSUM') {
      if (name === 'bad-hex') return json(response, { FileChecksum: { algorithm: 'CRC', length: 1, bytes: 'zz' } });
      if (name === 'bad-length') return json(response, { FileChecksum: { algorithm: 'CRC', length: 3, bytes: 'ab' } });
      response.writeHead(307, { location: name === 'insecure' ? 'https://example.invalid/data' : 'http://' + address + '/checksum-data' });
      response.end(); return;
    }
    if (operation === 'CREATE') {
      if (name === 'missing') return json(response, {});
      if (name === 'insecure') { response.writeHead(307, { location: 'https://example.invalid/data' }); response.end(); return; }
      response.writeHead(307, { location: 'http://' + address + '/data' }); response.end(); return;
    }
    return json(response, {}, 400);
  });
  address = server.address;
  try {
    const checksum = await server.fs.getFileChecksum(new Path('/good'));
    expect(checksum.getAlgorithmName()).toBe('CRC');
    expect(checksum.getBytes()).toEqual(Buffer.from('abcd', 'hex'));
    await expect(server.fs.getFileChecksum(new Path('/bad-hex'))).rejects.toThrow(/invalid algorithm or checksum/);
    await expect(server.fs.getFileChecksum(new Path('/bad-length'))).rejects.toThrow(/invalid checksum length/);
    await expect(server.fs.getFileChecksum(new Path('/insecure'))).rejects.toThrow(/transport scheme/);
    await expect(server.fs.create(new Path('/missing'))).rejects.toThrow(/DataNode redirect/);
    await expect(server.fs.create(new Path('/insecure'))).rejects.toThrow(/transport scheme/);
    const output = await server.fs.create(new Path('/file'));
    try {
      await output.write('hello');
      await output.hflush();
      await output.hsync();
      await expect(output.hsync([HdfsSyncFlag.END_BLOCK])).rejects.toThrow(/sync flags/);
      expect(output.getPos()).toBe(5);
    } finally { await output.close(); }
    expect(received.toString()).toBe('hello');
    const aborted = await server.fs.create(new Path('/aborted'));
    await aborted.abort();
    await expect(aborted.write('later')).rejects.toThrow(/closed/);
  } finally { await server.close(); }
});
