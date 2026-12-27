import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, IllegalArgumentException, Path } from '../src/common/fs/index.js';
import { WebHdfsFileSystem } from '../src/hdfs/client/webhdfs-file-system.js';

const status = { type: 'FILE', pathSuffix: '', length: 4, blockSize: 1024, replication: 1,
  permission: '644', owner: 'user03', group: 'staff', accessTime: 0, modificationTime: 0 };

function filesystem(settings = {}) {
  const configuration = new HdfsConfiguration();
  configuration.set('user.name', 'user03');
  for (const [key, value] of Object.entries(settings)) configuration.set(key, value);
  return new WebHdfsFileSystem(configuration, new HadoopUri('webhdfs', 'localhost:9870', '/'));
}

function json(value, status = 200) {
  return new Response(JSON.stringify(value), { status, headers: { 'content-type': 'application/json' } });
}

function waitForAbort(signal) {
  return new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason), { once: true }));
}

it('times out connections and stalled response bodies independently', async () => {
  const fs = filesystem({ 'dfs.webhdfs.socket.connect-timeout': '30ms', 'dfs.webhdfs.socket.read-timeout': '30ms' });
  let mode = 'connect';
  vi.stubGlobal('fetch', async (_url, { signal }) => {
    if (mode === 'connect') return waitForAbort(signal);
    return new Response(new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('{"FileStatus":'));
        signal.addEventListener('abort', () => controller.error(signal.reason), { once: true });
      },
    }), { headers: { 'content-type': 'application/json' } });
  });
  try {
    await expect(fs.getFileStatus(new Path('/file'))).rejects.toMatchObject({
      message: /Could not connect/, cause: { message: /connection timed out/ },
    });
    mode = 'read';
    await expect(fs.getFileStatus(new Path('/file'))).rejects.toThrow(/read .* timed out/);
  } finally {
    await fs.close();
    vi.unstubAllGlobals();
  }
});

it('times out a DataNode write that never responds', async () => {
  const fs = filesystem({ 'dfs.webhdfs.socket.read-timeout': '30ms' });
  vi.stubGlobal('fetch', async (url, { signal }) => {
    if (url.searchParams.get('op') === 'CREATE') {
      return new Response(null, { status: 307, headers: { location: 'http://localhost:9871/data' } });
    }
    return waitForAbort(signal);
  });
  try {
    const output = await fs.create(new Path('/file'));
    await output.write('data');
    await expect(output.close()).rejects.toMatchObject({
      message: /CREATE write failed/, cause: { message: /DataNode request timed out/ },
    });
    await output.close();
  } finally {
    await fs.close();
    vi.unstubAllGlobals();
  }
});

it('uses the default retry policy when the configured policy is invalid', async () => {
  vi.useFakeTimers();
  const random = vi.spyOn(Math, 'random').mockReturnValue(0.5);
  try {
    for (const spec of ['1,2,3', '0,2', '1,no']) {
      let calls = 0;
      vi.stubGlobal('fetch', async () => {
        if (++calls === 1) throw new Error('connection interrupted');
        return json({ FileStatus: status });
      });
      const fs = filesystem({ 'dfs.http.client.retry.policy.enabled': 'true', 'dfs.http.client.retry.policy.spec': spec,
        'dfs.webhdfs.socket.connect-timeout': '0', 'dfs.webhdfs.socket.read-timeout': '0' });
      try {
        const result = fs.getFileStatus(new Path('/file'));
        await vi.advanceTimersByTimeAsync(10_000);
        expect((await result).getLen()).toBe(4n);
        expect(calls).toBe(2);
      } finally { await fs.close(); }
    }
  } finally {
    random.mockRestore();
    vi.unstubAllGlobals();
    vi.useRealTimers();
  }
});

it('falls back to home trash and unpaginated snapshots on older servers', async () => {
  const requests = [];
  const fs = filesystem();
  vi.stubGlobal('fetch', async url => {
    const operation = url.searchParams.get('op');
    requests.push(operation);
    if (['GETTRASHROOT', 'GETTRASHROOTS'].includes(operation)) return json({}, 404);
    if (operation === 'GETFILESTATUS') return json({ FileStatus: status });
    if (operation === 'GETSNAPSHOTDIFFLISTING') {
      return json({ RemoteException: { exception: 'UnsupportedOperationException', message: 'older server' } }, 400);
    }
    if (operation === 'GETSNAPSHOTDIFF') {
      return json({ SnapshotDiffReport: { snapshotRoot: '/data', fromSnapshot: 'a', toSnapshot: 'b', diffList: [] } });
    }
    throw new Error('Unexpected operation ' + operation);
  });
  try {
    expect((await fs.getTrashRoot(new Path('/file'))).toUri().path).toBe('/user/user03/.Trash');
    expect((await fs.getTrashRoots(false)).map(entry => entry.getPath().toUri().path)).toEqual(['/user/user03/.Trash']);
    await expect(fs.getTrashRoot(new Path('hdfs://other/file'))).rejects.toBeInstanceOf(IllegalArgumentException);
    expect((await fs.getSnapshotDiffReport(new Path('/data'), 'a', 'b')).entries).toEqual([]);
    expect(requests.slice(-2)).toEqual(['GETSNAPSHOTDIFFLISTING', 'GETSNAPSHOTDIFF']);
  } finally {
    await fs.close();
    vi.unstubAllGlobals();
  }
});

it('preserves non-I/O errors while reading trash roots', async () => {
  const fs = filesystem();
  vi.stubGlobal('fetch', async () => new Response(new ReadableStream({
    start(controller) { controller.error(new TypeError('response stream failed')); },
  })));
  try {
    await expect(fs.getTrashRoot()).rejects.toThrow(/response stream failed/);
    await expect(fs.getTrashRoots(false)).rejects.toThrow(/response stream failed/);
  } finally {
    await fs.close();
    vi.unstubAllGlobals();
  }
});

it('cancels a stalled response even when its transport ignores the read deadline', async () => {
  const fs = filesystem({ 'dfs.webhdfs.socket.read-timeout': '30ms' });
  const cancel = vi.fn(() => new Promise(() => {}));
  const body = new ReadableStream({ cancel });
  vi.stubGlobal('fetch', async () => new Response(body, { headers: { 'content-type': 'application/json' } }));
  try {
    await expect(fs.getFileStatus(new Path('/file'))).rejects.toThrow(/read .* timed out/);
    expect(cancel).toHaveBeenCalledOnce();
    expect(body.locked).toBe(false);
  } finally {
    await fs.close();
    vi.unstubAllGlobals();
  }
});
