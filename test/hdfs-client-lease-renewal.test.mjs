import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FileStatus, Path } from '../src/common/fs/index.js';
import { HdfsNameNodeClient } from '../src/hdfs/client/name-node-client.js';

it('renews active leases without overlapping requests and stops when streams close', async () => {
  vi.useFakeTimers();
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.client.socket-timeout', '20');
  const transport = { callProtobuf: vi.fn(), close: vi.fn() };
  const client = HdfsNameNodeClient.fromTransport({ transport, configuration, effectiveUser: 'worker',
    tokenEndpoint: { host: 'localhost', port: 8020 } });
  const status = new FileStatus({ path: new Path('/file'), fileId: 1n, blockSize: 1024n });
  vi.spyOn(client, 'createWithStatus').mockResolvedValue(undefined);
  vi.spyOn(client, 'getFileInfo').mockResolvedValue(status);
  vi.spyOn(client, 'getDataTransferProtection').mockResolvedValue(undefined);
  vi.spyOn(client, 'complete').mockResolvedValue(true);
  let rejectFirst;
  const renew = vi.spyOn(client, 'renewLease').mockImplementationOnce(() => new Promise((_resolve, reject) => { rejectFirst = reject; }))
    .mockResolvedValue(undefined);
  let first, second;
  try {
    first = await client.createOutputStream('/first');
    second = await client.createOutputStream('/second');
    await vi.advanceTimersByTimeAsync(30);
    expect(renew).toHaveBeenCalledTimes(1);
    rejectFirst(new Error('temporary failure'));
    await vi.advanceTimersByTimeAsync(10);
    expect(renew).toHaveBeenCalledTimes(2);
    await first.close();
    await vi.advanceTimersByTimeAsync(10);
    expect(renew).toHaveBeenCalledTimes(3);
    await second.close();
    await vi.advanceTimersByTimeAsync(100);
    expect(renew).toHaveBeenCalledTimes(3);
  } finally {
    await first?.abort(); await second?.abort(); client.close();
    vi.restoreAllMocks(); vi.useRealTimers();
  }
});
