import { once } from 'node:events';
import { Server } from 'node:http';
import { connect } from 'node:net';
import { userInfo } from 'node:os';
import { expect, it, vi } from 'vitest';
import { DirectoryNotEmptyException, ParentNotDirectoryException, Path, QuotaExceededException } from '../src/common/fs/index.js';
import { waitFor } from './helpers/hdfs-test-cluster.mjs';
import { withWebHdfs } from './helpers/webhdfs-test-server.mjs';

const user = userInfo().username;

async function uploadLocation(port, path, params = '') {
  // Keep the redirect socket separate from the interrupted upload and its retry.
  const response = await fetch(`http://127.0.0.1:${port}/webhdfs/v1${path}?op=CREATE&user.name=${user}${params}`,
    { method: 'PUT', redirect: 'manual', headers: { connection: 'close' } });
  expect(response.status).toBe(307);
  return new URL(response.headers.get('location'));
}

it('closes the partial file when a client drops its upload', () => withWebHdfs(async ({ client, port }) => {
  const data = Buffer.alloc(200_000, 7), location = await uploadLocation(port, '/partial');
  const socket = connect(port, '127.0.0.1');
  await once(socket, 'connect');
  try {
    socket.write(`PUT ${location.pathname}${location.search} HTTP/1.1\r\nHost: x\r\nContent-Length: 1000000\r\n\r\n`);
    socket.write(data);
    await waitFor(async () => await client.getFileInfo('/partial') !== undefined);
    await waitFor(async () => (await client.readRange('/partial', 0n, 1n)).length === 1);
  } finally { socket.destroy(); }
  await waitFor(async () => !(await client.getBlockLocations('/partial', 0n, 1n)).underConstruction);
  const stored = await client.readRange('/partial');
  expect(stored.length).toBeGreaterThan(0);
  expect(stored.equals(data.subarray(0, stored.length))).toBe(true);

  const retry = await fetch(await uploadLocation(port, '/partial', '&overwrite=true'), { method: 'PUT', body: data });
  expect(retry.status).toBe(201);
  expect((await client.readRange('/partial')).equals(data)).toBe(true);
}));

it('does not limit how long an upload may take', async () => {
  const listen = vi.spyOn(Server.prototype, 'listen');
  try {
    await withWebHdfs(async () => {
      expect(listen).toHaveBeenCalledTimes(1);
      const [server] = listen.mock.contexts;
      expect(server.requestTimeout).toBe(0);
      expect(server.headersTimeout).toBeGreaterThan(0);
    });
  } finally { listen.mockRestore(); }
});

it('lets a writer pause between writes for longer than the read timeout', () => withWebHdfs(async ({ client, web }) => {
  // Advance the clock only during writer pauses. The real DataNode can take
  // longer than 250 ms to finish the upload on a busy runner.
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
  try {
    const output = await web.create(new Path('/slow'));
    for (const part of ['one ', 'two ', 'three']) {
      await output.write(part);
      await vi.advanceTimersByTimeAsync(350);
    }
    await output.close();
  } finally {
    vi.useRealTimers();
  }
  expect((await client.readRange('/slow')).toString()).toBe('one two three');
}, { 'dfs.webhdfs.socket.read-timeout': '250ms' }));

it('sends the exception classes of Hadoop', () => withWebHdfs(async ({ client, port, web }) => {
  await web.mkdirs(new Path('/full/child'));
  const response = await fetch(`http://127.0.0.1:${port}/webhdfs/v1/full?op=DELETE&user.name=${user}`, { method: 'DELETE' });
  expect((await response.json()).RemoteException).toMatchObject({ exception: 'PathIsNotEmptyDirectoryException',
    javaClassName: 'org.apache.hadoop.fs.PathIsNotEmptyDirectoryException', message: expect.stringContaining('/full') });
  await expect(web.delete(new Path('/full'))).rejects.toBeInstanceOf(DirectoryNotEmptyException);
  await client.setQuota('/full', 2n, -1n);
  await expect(web.mkdirs(new Path('/full/second'))).rejects.toBeInstanceOf(QuotaExceededException);
  await (await web.create(new Path('/file'))).close();
  await expect(web.mkdirs(new Path('/file/below'))).rejects.toBeInstanceOf(ParentNotDirectoryException);
}));
