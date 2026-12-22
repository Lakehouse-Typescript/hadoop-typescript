import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { ProtobufReader, ProtobufWriter } from '../src/common/io/index.js';
import { HdfsNameNodeClient } from '../src/hdfs/client/name-node-client.js';

function status(name, directory = false, flags = 0) {
  return new ProtobufWriter().writeEnum(1, directory ? 1 : 2).writeString(2, name)
    .writeUInt64(3, directory ? 0n : 12n).writeMessage(4, new ProtobufWriter().writeUInt32(1, 0o755))
    .writeString(5, 'user03').writeString(6, 'users').writeUInt64(7, 123n).writeUInt64(8, 100n)
    .writeUInt32(10, 1).writeUInt64(11, 4096n).writeUInt64(13, 42n).writeUInt32(18, flags);
}

function clientFor(callProtobuf) {
  return HdfsNameNodeClient.fromTransport({
    transport: { callProtobuf, close() {} }, configuration: new HdfsConfiguration(),
    effectiveUser: 'user03', tokenEndpoint: { host: 'localhost', port: 8020 },
  });
}

function listing(names, remaining) {
  const page = new ProtobufWriter();
  for (const name of names) page.writeMessage(1, status(name));
  return new ProtobufWriter().writeMessage(1, page.writeUInt32(2, remaining)).toBuffer();
}

function requestCursor(request) {
  const reader = new ProtobufReader(request);
  let field, cursor = Buffer.alloc(0);
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 2) cursor = Buffer.from(reader.readBytes(field));
    else reader.skipField(field);
  }
  return cursor.toString();
}

it('reads snapshot and snapshottable directory metadata from protocol responses', async () => {
  const snapshot = new ProtobufWriter().writeMessage(1, status('s1', true, 8))
    .writeUInt32(2, 7).writeString(3, '/data').writeBool(4, false).writeUInt32(9, 1);
  const directory = new ProtobufWriter().writeMessage(1, status('data', true, 8))
    .writeUInt32(2, 64).writeUInt32(3, 1).writeString(4, '/').writeUInt32(9, 1);
  const wrap = entry => new ProtobufWriter().writeMessage(1,
    new ProtobufWriter().writeMessage(1, entry).writeUInt32(9, 1)).writeUInt32(9, 1).toBuffer();
  const call = vi.fn(async header => ({ payload: wrap(header.methodName === 'getSnapshotListing' ? snapshot : directory) }));
  const client = clientFor(call);
  try {
    const [entry] = await client.getSnapshotListing('/data');
    expect(entry.status.getPath().toString()).toBe('/data/.snapshot/s1');
    expect(entry.status.isDirectory()).toBe(true);
    expect(entry.status.isSnapshotEnabled()).toBe(true);
    expect(entry.snapshotId).toBe(7);
    expect(entry.parentPath.toString()).toBe('/data');
    expect(entry.isDeleted).toBe(false);
    const [root] = await client.getSnapshottableDirectoryListing();
    expect(root.status.getPath().toString()).toBe('/data');
    expect(root.snapshotQuota).toBe(64);
    expect(root.snapshotNumber).toBe(1);
    expect(call.mock.calls.map(([header]) => header.methodName)).toEqual(['getSnapshotListing', 'getSnapshottableDirListing']);
  } finally { client.close(); }
});

it('reports incomplete snapshot metadata', async () => {
  const incomplete = new ProtobufWriter().writeMessage(1, status('s1', true)).writeUInt32(2, 1);
  const call = vi.fn(async () => ({ payload: new ProtobufWriter().writeMessage(1,
    new ProtobufWriter().writeMessage(1, incomplete)).toBuffer() }));
  const client = clientFor(call);
  try {
    await expect(client.getSnapshotListing('/data')).rejects.toThrow(/SnapshotStatusProto is missing/);
    await expect(client.getSnapshottableDirectoryListing()).rejects.toThrow(/SnapshottableDirectoryStatusProto is missing/);
  } finally { client.close(); }
});

it('advances directory cursors and rejects pages that cannot advance', async () => {
  const call = vi.fn(async (_header, request) => ({
    payload: requestCursor(request) === '' ? listing(['a'], 1) : listing(['b'], 0),
  }));
  const client = clientFor(call);
  try {
    expect((await client.listStatus('/data')).map(file => file.getPath().toString())).toEqual(['/data/a', '/data/b']);
    expect(call.mock.calls.map(([, request]) => requestCursor(request))).toEqual(['', 'a']);
    const located = [];
    for await (const file of client.listLocatedStatus('/data')) located.push(file.status.getPath().toString());
    expect(located).toEqual(['/data/a', '/data/b']);
    call.mockResolvedValueOnce({ payload: listing([], 1) });
    await expect(client.listStatus('/data')).rejects.toThrow(/empty page/);
    call.mockResolvedValue({ payload: listing(['a'], 1) });
    await expect(client.listStatus('/data')).rejects.toThrow(/did not advance/);
    const stalled = client.listLocatedStatus('/data');
    await expect(stalled.next()).resolves.toMatchObject({ done: false });
    await expect(stalled.next()).resolves.toMatchObject({ done: false });
    await expect(stalled.next()).rejects.toThrow(/did not advance/);
    call.mockResolvedValue({ payload: Buffer.alloc(0) });
    await expect(client.listStatus('/missing')).resolves.toBeUndefined();
    await expect(client.listLocatedStatus('/missing').next()).rejects.toThrow(/does not exist/);
    call.mockResolvedValueOnce({ payload: listing(['a'], 1) }).mockResolvedValueOnce({ payload: Buffer.alloc(0) });
    expect((await client.listStatus('/data')).map(file => file.getPath().toString())).toEqual(['/data/a']);
  } finally { client.close(); }
});

it('pages batched listings while preserving per-path errors', async () => {
  const entry = new ProtobufWriter().writeMessage(1, status('a')).writeUInt32(2, 0);
  const error = new ProtobufWriter().writeString(1, 'FileNotFoundException').writeString(2, 'missing').writeUInt32(9, 1);
  const missing = new ProtobufWriter().writeUInt32(2, 1).writeMessage(3, error).writeUInt32(9, 1);
  const next = new ProtobufWriter().writeMessage(1, status('b')).writeUInt32(2, 0);
  const page = (more, cursor) => new ProtobufWriter().writeMessage(1, entry).writeMessage(1, missing)
    .writeBool(2, more).writeString(3, cursor).writeUInt32(9, 1).toBuffer();
  const call = vi.fn(async (_header, request) => ({ payload: requestCursor(request) === '' ? page(true, 'a')
    : new ProtobufWriter().writeMessage(1, next).writeBool(2, false).writeString(3, '').toBuffer() }));
  const client = clientFor(call);
  try {
    const results = [];
    for await (const result of client.listBatchedStatus(['/data', '/missing'], true)) results.push(result);
    expect(results).toHaveLength(3);
    expect(results[0].locatedListing[0].status.getPath().toString()).toBe('/data/a');
    expect(results[1]).toMatchObject({ parentIndex: 1, exception: { className: 'FileNotFoundException', message: 'missing' } });
    expect(results[2].partialListing[0].getPath().toString()).toBe('/data/b');
    expect(call.mock.calls.map(([, request]) => requestCursor(request))).toEqual(['', 'a']);
    call.mockResolvedValue({ payload: page(true, '') });
    const stalled = client.listBatchedStatus(['/data', '/missing']);
    await expect(stalled.next()).resolves.toMatchObject({ done: false });
    await expect(stalled.next()).resolves.toMatchObject({ done: false });
    await expect(stalled.next()).rejects.toThrow(/did not advance/);
    call.mockResolvedValue({ payload: new ProtobufWriter().writeMessage(1,
      new ProtobufWriter().writeUInt32(2, 2)).writeBool(2, false).writeString(3, '').toBuffer() });
    await expect(client.getBatchedListing(['/data'])).rejects.toThrow(/invalid parent index/);
    call.mockResolvedValue({ payload: Buffer.alloc(0) });
    await expect(client.getBatchedListing(['/data'])).rejects.toThrow(/missing required fields/);
  } finally { client.close(); }
});
