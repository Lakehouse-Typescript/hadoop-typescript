import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { RemoteRpcException } from '../src/common/ipc/index.js';
import { ChecksumType, ProtobufWriter } from '../src/common/io/index.js';
import { HdfsNameNodeClient } from '../src/hdfs/client/name-node-client.js';
import { encodeHdfsDataTransferEncryptionKey } from '../src/hdfs/protocol/block-token.js';
import { encodeHdfsEncryptionZoneProto } from '../src/hdfs/protocol/encryption-zone.js';
import { encodeHdfsZoneReencryptionStatus, HdfsReencryptionState } from '../src/hdfs/protocol/reencryption.js';
import { encodeSnapshotDiffReport } from '../src/hdfs/protocol/snapshot-diff.js';
import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';

function clientFor(callProtobuf, configuration = new HdfsConfiguration()) {
  return HdfsNameNodeClient.fromTransport({ transport: { callProtobuf, close() {} }, configuration,
    effectiveUser: 'user03', tokenEndpoint: { host: 'localhost', port: 8020 } });
}

const page = (values, more) => ({ payload: addProtobufForwardFields(values.reduce(
  (writer, value) => writer.writeMessage(1, value), new ProtobufWriter()).writeBool(2, more).toBuffer()) });

it('pages encryption metadata and rejects incomplete or stalled listings', async () => {
  const zone = { id: 1n, path: '/secure', cipherSuite: 1, cryptoProtocolVersion: 2, keyName: 'key' };
  const status = { id: 1n, path: '/secure', state: HdfsReencryptionState.PROCESSING, ezKeyVersionName: 'key@2',
    submissionTime: 1n, canceled: false, numReencrypted: 2n, numFailures: 0n };
  const call = vi.fn();
  const client = clientFor(call);
  try {
    call.mockResolvedValueOnce(page([encodeHdfsEncryptionZoneProto(zone)], true))
      .mockResolvedValueOnce(page([encodeHdfsEncryptionZoneProto({ ...zone, id: 2n, path: '/other' })], false));
    expect(await client.getEncryptionZones()).toEqual([zone, { ...zone, id: 2n, path: '/other' }]);
    call.mockResolvedValueOnce(page([], true));
    await expect(client.getEncryptionZones()).rejects.toThrow(/no progress/);
    call.mockResolvedValueOnce(page([encodeHdfsEncryptionZoneProto(zone), encodeHdfsEncryptionZoneProto(zone)], false));
    await expect(client.getEncryptionZones()).rejects.toThrow(/not ordered/);
    call.mockResolvedValueOnce({ payload: Buffer.alloc(0) });
    await expect(client.getEncryptionZones()).rejects.toThrow(/missing hasMore/);
    call.mockResolvedValueOnce(page([encodeHdfsZoneReencryptionStatus(status)], true))
      .mockResolvedValueOnce(page([], false));
    expect(await client.listReencryptionStatus()).toEqual([status]);
    call.mockResolvedValueOnce(page([], true));
    await expect(client.listReencryptionStatus()).rejects.toThrow(/no progress/);
    call.mockResolvedValueOnce(page([encodeHdfsZoneReencryptionStatus(status), encodeHdfsZoneReencryptionStatus(status)], false));
    await expect(client.listReencryptionStatus()).rejects.toThrow(/not ordered/);
    call.mockResolvedValueOnce({ payload: Buffer.alloc(0) });
    await expect(client.listReencryptionStatus()).rejects.toThrow(/missing hasMore/);
    await expect(client.reencryptEncryptionZone('/secure', 99)).rejects.toThrow(/Invalid HDFS re-encryption action/);
  } finally { client.close(); }
});

it('refreshes expired transfer keys and recovers after an incomplete response', async () => {
  const key = { keyId: 1, blockPoolId: 'BP-test', nonce: Buffer.from('nonce'),
    encryptionKey: Buffer.from('fixture'), expiryDate: BigInt(Date.now()) + 60_000n };
  const response = value => ({ payload: new ProtobufWriter().writeMessage(1,
    addProtobufForwardFields(encodeHdfsDataTransferEncryptionKey(value))).writeUInt32(99, 1).toBuffer() });
  const call = vi.fn().mockResolvedValueOnce({ payload: new ProtobufWriter().writeUInt32(99, 1).toBuffer() })
    .mockResolvedValueOnce(response({ ...key, expiryDate: 1n })).mockResolvedValueOnce(response(key))
    .mockResolvedValueOnce(response({ ...key, keyId: 2 }));
  const client = clientFor(call);
  try {
    await expect(client.getDataTransferEncryptionKey()).rejects.toThrow(/no HDFS data transfer encryption key/);
    expect((await client.getDataTransferEncryptionKey()).expiryDate).toBe(1n);
    expect(await client.getDataTransferEncryptionKey()).toEqual(key);
    expect(await client.getDataTransferEncryptionKey()).toEqual(key);
    expect((await client.refreshDataTransferEncryptionKey()).keyId).toBe(2);
    expect(call).toHaveBeenCalledTimes(4);
  } finally { client.close(); }
});

it('falls back to a single snapshot report when listing is unsupported', async () => {
  const report = { snapshotRoot: '/data', fromSnapshot: 'a', toSnapshot: 'b',
    entries: [{ type: 'CREATE', sourcePath: Buffer.from('file') }] };
  const call = vi.fn(async header => {
    if (header.methodName === 'getSnapshotDiffReportListing') {
      throw new RemoteRpcException({ exceptionClassName: 'UnsupportedOperationException', errorMsg: 'unsupported' });
    }
    return { payload: new ProtobufWriter().writeMessage(1, encodeSnapshotDiffReport(report)).toBuffer() };
  });
  const client = clientFor(call);
  try {
    expect(await client.getSnapshotDiffReport('/data', 'a', 'b')).toEqual(report);
    expect(call.mock.calls.map(([header]) => header.methodName)).toEqual(['getSnapshotDiffReportListing', 'getSnapshotDiffReport']);
    call.mockClear();
    expect(await client.getSnapshotDiffReport('/data', '', 'b')).toEqual(report);
    expect(call.mock.calls.map(([header]) => header.methodName)).toEqual(['getSnapshotDiffReport']);
  } finally { client.close(); }
});

it('validates client options before issuing requests', async () => {
  const call = vi.fn();
  const configuration = new HdfsConfiguration();
  const client = clientFor(call, configuration);
  try {
    await expect(client.setQuota('/data', 1.5, 10n)).rejects.toThrow(/safe integer/);
    await expect(client.setQuota('/data', -2n, 10n)).rejects.toThrow(/quota range/);
    await expect(client.setReplication('/data', 32768)).rejects.toThrow(/16-bit/);
    await expect(client.concat('/data', [])).rejects.toThrow(/source count/);
    await expect(client.create('/data', { replication: 0 })).rejects.toThrow(/replication factor/);
    await expect(client.create('file:///data')).rejects.toThrow(/Expected an HDFS path/);
    await expect(client.create('/data', { blockSize: 1.5 })).rejects.toThrow(/safe integer/);
    for (const type of ['NULL', 'CRC32']) {
      configuration.set('dfs.checksum.type', type);
      await expect(client.createOutputStream('/data', { completeRetries: -1 })).rejects.toThrow(/retry count/);
    }
    configuration.set('dfs.checksum.type', 'CRC32C');
    await expect(client.createOutputStream('/data', { completeRetryDelayMs: -1 })).rejects.toThrow(/retry delay/);
    await expect(client.createOutputStream('/data', { completeRetryDelayMs: 10, completeRetryMaxDelayMs: 1 }))
      .rejects.toThrow(/maximum HDFS completion retry delay/);
    configuration.set('dfs.checksum.type', 'unknown');
    await expect(client.createOutputStream('/data')).rejects.toThrow(/Unsupported HDFS checksum type/);
    expect(call).not.toHaveBeenCalled();
  } finally { client.close(); }
});

it('validates server defaults and preserves checksum types in newer responses', async () => {
  const call = vi.fn();
  const client = clientFor(call);
  const defaults = (blockSize, checksum) => new ProtobufWriter().writeUInt64(1, blockSize).writeUInt32(2, 512)
    .writeUInt32(3, 65536).writeUInt32(4, 1).writeUInt32(5, 4096).writeEnum(8, checksum).toBuffer();
  const response = value => ({ payload: addProtobufForwardFields(new ProtobufWriter().writeMessage(1, value).toBuffer(), { 1: {} }) });
  try {
    for (const type of [ChecksumType.NULL, ChecksumType.CRC32, ChecksumType.CRC32C]) {
      call.mockResolvedValueOnce(response(defaults(1024n, type)));
      expect((await client.getServerDefaults()).checksumType).toBe(type);
    }
    call.mockResolvedValueOnce(response(defaults(0n, 1)));
    await expect(client.getServerDefaults()).rejects.toThrow(/zero-valued/);
    call.mockResolvedValueOnce(response(defaults(1024n, 99)));
    await expect(client.getServerDefaults()).rejects.toThrow(/unknown checksum type/);
    call.mockResolvedValueOnce(response(Buffer.alloc(0)));
    await expect(client.getServerDefaults()).rejects.toThrow(/missing a required field/);
    call.mockResolvedValueOnce(response(new ProtobufWriter().writeString(1, 'rs').writeString(2, 'rs-java').toBuffer()));
    expect(await client.getErasureCodingCodecs()).toEqual({ rs: 'rs-java' });
    call.mockResolvedValueOnce(response(new ProtobufWriter().writeString(1, 'rs').toBuffer()));
    await expect(client.getErasureCodingCodecs()).rejects.toThrow(/missing codec or coders/);
  } finally { client.close(); }
});

it('rejects incomplete, unknown and invalid file status metadata', async () => {
  const call = vi.fn();
  const client = clientFor(call);
  const status = (type, path, target) => {
    const writer = new ProtobufWriter().writeEnum(1, type).writeBytes(2, path).writeUInt64(3, 0n)
      .writeMessage(4, new ProtobufWriter().writeUInt32(1, 0o755)).writeString(5, 'user03')
      .writeString(6, 'users').writeUInt64(7, 1n).writeUInt64(8, 1n);
    if (target !== undefined) writer.writeBytes(9, target);
    return { payload: addProtobufForwardFields(new ProtobufWriter().writeMessage(1, writer).toBuffer(), { 1: { 4: {} } }) };
  };
  try {
    for (const [payload, message] of [
      [{ payload: new ProtobufWriter().writeMessage(1, Buffer.alloc(0)).toBuffer() }, /missing required fields/],
      [status(9, Buffer.from('file')), /unknown file type/],
      [status(2, Buffer.from([0xff])), /Invalid UTF-8/],
      [status(3, Buffer.from('link')), /missing symlink target/],
    ]) {
      call.mockResolvedValueOnce(payload);
      await expect(client.getFileInfo('/data')).rejects.toThrow(message);
    }
    call.mockResolvedValueOnce(status(3, Buffer.from('link'), Buffer.from('/target')));
    expect((await client.getFileInfo('/link')).getSymlink().toString()).toBe('/target');
  } finally { client.close(); }
});
