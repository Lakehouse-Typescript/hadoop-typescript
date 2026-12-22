import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopRpcClient, RemoteRpcException } from '../src/common/ipc/index.js';
import { ProtobufWriter } from '../src/common/io/index.js';
import { HdfsNameNodeClient } from '../src/hdfs/client/name-node-client.js';

it('resolves visible lengths across replicas and closes each connection', async () => {
  const nodes = ['first', 'second'].map((host, index) => ({ ipAddress: host, hostName: host + '.example',
    datanodeUuid: host, xferPort: 1000 + index, infoPort: 2000 + index, ipcPort: 3000 + index }));
  const block = { blockPoolId: 'BP-visible', blockId: 42n, generationStamp: 10n, numBytes: 0n, fileOffset: 100n,
    corrupt: false, locations: nodes, storageIds: [], storageTypes: [],
    blockToken: { identifier: Buffer.alloc(0), password: Buffer.alloc(0), kind: '', service: '' } };
  const located = { fileLength: 100n, underConstruction: true, isLastBlockComplete: false, blocks: [], lastBlock: block };
  const client = HdfsNameNodeClient.fromTransport({ transport: { callProtobuf: vi.fn(), close() {} },
    configuration: new HdfsConfiguration(), effectiveUser: 'user03', tokenEndpoint: { host: 'localhost', port: 8020 } });
  const locations = vi.spyOn(client, 'getBlockLocations').mockResolvedValue(located);
  const close = vi.fn();
  const missing = new RemoteRpcException({ exceptionClassName: 'org.apache.hadoop.hdfs.server.datanode.ReplicaNotFoundException' });
  const responses = [];
  const connect = vi.spyOn(HadoopRpcClient, 'connect').mockImplementation(async () => ({ close,
    async callProtobuf() { const response = responses.shift(); if (response instanceof Error) throw response; return { payload: response }; } }));
  try {
    responses.push(missing, new ProtobufWriter().writeUInt64(1, 37n).writeString(9, 'future').toBuffer());
    expect(await client.getVisibleFileLength('/open', { useDataNodeHostname: true })).toBe(137n);
    expect(connect.mock.calls.map(([options]) => options.host)).toEqual(['first.example', 'second.example']);
    expect(close).toHaveBeenCalledTimes(2);
    responses.push(missing, missing);
    expect(await client.getVisibleFileLength('/open')).toBe(100n);
    responses.push(missing, new Error('DataNode unavailable'));
    const error = await client.getVisibleFileLength('/open').catch(value => value);
    expect(error.message).toMatch(/Could not read the visible length/);
    expect(error.cause.errors).toHaveLength(2);
    responses.push(Buffer.alloc(0), Buffer.alloc(0));
    await expect(client.getVisibleFileLength('/open')).rejects.toThrow(/Could not read the visible length/);
    locations.mockResolvedValue({ ...located, lastBlock: { ...block, locations: [] } });
    expect(await client.getVisibleFileLength('/open')).toBe(100n);
    locations.mockResolvedValue({ ...located, isLastBlockComplete: true });
    expect(await client.getVisibleFileLength('/open')).toBe(100n);
    expect(close).toHaveBeenCalledTimes(8);
  } finally { connect.mockRestore(); locations.mockRestore(); client.close(); }
});
