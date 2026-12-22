import { once } from 'node:events';
import { createServer } from 'node:http';
import { expect, it } from 'vitest';
import { Configuration, HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri, Path } from '../src/common/fs/index.js';
import { HdfsErasureCodingPolicyState as State, WebHdfsFileSystem } from '../src/hdfs/index.js';

const policy = {
  name: 'RS-3-2-1024k', id: 2, cellSize: 1048576,
  schema: { codecName: 'rs', numDataUnits: 3, numParityUnits: 2, extraOptions: { implementation: 'java' } },
};
const storage = { id: 7, name: 'HOT', storageTypes: ['DISK'], creationFallbacks: [], replicationFallbacks: ['ARCHIVE'] };

async function fixture(handler, run, configuration = new HdfsConfiguration()) {
  const server = createServer((request, response) => {
    const url = new URL(request.url, 'http://localhost');
    const value = handler(url, request.method);
    response.writeHead(200, { 'content-type': 'application/json' });
    response.end(JSON.stringify(value));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const fs = new WebHdfsFileSystem(configuration, new HadoopUri('webhdfs', '127.0.0.1:' + server.address().port, '/'));
  try { await run(fs); }
  finally { await fs.close(); server.closeAllConnections(); server.close(); await once(server, 'close'); }
}

it('uses a general configuration for WebHDFS requests', async () => {
  const configuration = new Configuration({ loadDefaults: false });
  configuration.set('user.name', 'test-reader');
  configuration.set('dfs.replication', '2');
  let requestedUser;
  await fixture(url => {
    requestedUser = url.searchParams.get('user.name');
    return { FsServerDefaults: { blockSize: 1024, bytesPerChecksum: 512, writePacketSize: 65536,
      replication: 2, fileBufferSize: 4096, checksumType: 1, encryptDataTransfer: false,
      snapshotTrashRootEnabled: false } };
  }, async fs => {
    expect((await fs.getServerDefaults()).replication).toBe(2);
    expect(requestedUser).toBe('test-reader');
  }, configuration);
});

it('decodes policy variants and sends policy changes with the expected parameters', async () => {
  const requests = [];
  await fixture((url, method) => {
    const operation = url.searchParams.get('op');
    requests.push({ operation, method, policy: url.searchParams.get('ecpolicy') });
    switch (operation) {
      case 'GETECPOLICY':
        if (url.pathname.endsWith('/none')) return null;
        if (url.pathname.endsWith('/wrapped')) return { ECPolicy: policy };
        return { ...policy, schema: undefined, codecName: 'rs', numDataUnits: 3, numParityUnits: 2 };
      case 'GETECPOLICIES': return { ErasureCodingPolicies: { ErasureCodingPolicyInfo: [
        { policy, state: 'disabled' }, { policy, state: 'REMOVED' },
      ] } };
      case 'GETECCODECS': return { ErasureCodingCodecs: { rs: 'java', xor: 'native' } };
      case 'GETSTORAGEPOLICY': return { BlockStoragePolicy: storage };
      case 'GETALLSTORAGEPOLICY': return { BlockStoragePolicies: { BlockStoragePolicy: [storage] } };
      default: return {};
    }
  }, async fs => {
    const decoded = await fs.getErasureCodingPolicy(new Path('/wrapped'));
    expect(decoded).toMatchObject({ name: policy.name, id: 2, cellSize: 1048576, state: State.ENABLED,
      schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2, options: { implementation: 'java' } } });
    expect((await fs.getErasureCodingPolicy(new Path('/flat'))).schema).toEqual({ codecName: 'rs', dataUnits: 3, parityUnits: 2 });
    expect(await fs.getErasureCodingPolicy(new Path('/none'))).toBeUndefined();
    expect((await fs.getAllErasureCodingPolicies()).map(entry => entry.state)).toEqual([State.DISABLED, State.REMOVED]);
    expect(await fs.getAllErasureCodingCodecs()).toEqual({ rs: 'java', xor: 'native' });
    expect((await fs.getStoragePolicy(new Path('/file'))).name).toBe('HOT');
    expect((await fs.getAllStoragePolicies()).map(entry => entry.name)).toEqual(['HOT']);
    await fs.setErasureCodingPolicy(new Path('/dir'), policy.name);
    await fs.setErasureCodingPolicy(new Path('/default'));
    await fs.unsetErasureCodingPolicy(new Path('/dir'));
    await fs.enableErasureCodingPolicy(policy.name);
    await fs.disableErasureCodingPolicy(policy.name);
    expect(requests.slice(-5)).toEqual([
      { operation: 'SETECPOLICY', method: 'PUT', policy: policy.name },
      { operation: 'SETECPOLICY', method: 'PUT', policy: null },
      { operation: 'UNSETECPOLICY', method: 'POST', policy: null },
      { operation: 'ENABLEECPOLICY', method: 'PUT', policy: policy.name },
      { operation: 'DISABLEECPOLICY', method: 'PUT', policy: policy.name },
    ]);
  });
});

it('rejects malformed policy responses with useful errors', async () => {
  const invalid = {
    '/state': { ...policy, state: 'UNKNOWN' },
    '/option': { ...policy, schema: { ...policy.schema, extraOptions: { tuning: 1 } } },
    '/schema': { ...policy, schema: { ...policy.schema, numDataUnits: 0 } },
    '/missing': { ...policy, schema: null },
    '/id': { ...policy, id: -1 },
  };
  await fixture((url) => {
    const path = url.pathname.slice(url.pathname.lastIndexOf('/'));
    if (url.searchParams.get('op') === 'GETECPOLICY') return invalid[path];
    if (url.searchParams.get('op') === 'GETECCODECS') return { ErasureCodingCodecs: { rs: 42 } };
    if (url.searchParams.get('op') === 'GETSTORAGEPOLICY') return { BlockStoragePolicy: { ...storage, storageTypes: ['UNKNOWN'] } };
    return { ErasureCodingPolicies: { ErasureCodingPolicyInfo: [null] } };
  }, async fs => {
    for (const [path, message] of Object.entries({ state: /unknown state/, option: /must be a string/,
      schema: /policy is invalid/, missing: /missing schema/, id: /policy ID/ })) {
      await expect(fs.getErasureCodingPolicy(new Path('/' + path))).rejects.toThrow(message);
    }
    await expect(fs.getAllErasureCodingPolicies()).rejects.toThrow(/invalid policy entry/);
    await expect(fs.getAllErasureCodingCodecs()).rejects.toThrow(/must be a string/);
    await expect(fs.getStoragePolicy(new Path('/file'))).rejects.toThrow(/UNKNOWN/);
  });
});

it('reads server defaults from numeric and string representations', async () => {
  const defaults = { blockSize: '134217728', bytesPerChecksum: '512', writePacketSize: '65536', replication: '3',
    fileBufferSize: '4096', checksumType: '1', encryptDataTransfer: 'false', snapshotTrashRootEnabled: 'TRUE' };
  let response = defaults;
  await fixture(() => ({ FsServerDefaults: response }), async fs => {
    expect(await fs.getServerDefaults()).toMatchObject({ blockSize: 134217728n, bytesPerChecksum: 512,
      checksumType: 1, encryptDataTransfer: false, snapshotTrashRootEnabled: true });
    response = { ...defaults, checksumType: 0, encryptDataTransfer: 'true', snapshotTrashRootEnabled: 'false' };
    expect(await fs.getServerDefaults()).toMatchObject({ checksumType: 0, encryptDataTransfer: true, snapshotTrashRootEnabled: false });
    for (const [change, error] of [[{ replication: 0 }, /zero or negative/], [{ checksumType: 9 }, /checksum type/],
      [{ keyProviderUri: 4 }, /keyProviderUri/], [{ encryptDataTransfer: 'invalid' }, /not a boolean/],
      [{ bytesPerChecksum: '9007199254740992' }, /safe integer/]]) {
      response = { ...defaults, ...change };
      await expect(fs.getServerDefaults()).rejects.toThrow(error);
    }
  });
});

it('reports incomplete policy and snapshot responses and invalid request values', async () => {
  let response = {};
  await fixture(() => response, async fs => {
    const path = new Path('/data');
    response = { ErasureCodingPolicies: {} };
    await expect(fs.getAllErasureCodingPolicies()).rejects.toThrow(/missing ErasureCodingPolicyInfo/);
    response = { BlockStoragePolicies: {} };
    await expect(fs.getAllStoragePolicies()).rejects.toThrow(/missing BlockStoragePolicy entries/);
    response = { BlockStoragePolicy: { ...storage, id: 256 } };
    await expect(fs.getStoragePolicy(path)).rejects.toThrow(/invalid ID or name/);
    response = { ECPolicy: { name: policy.name, schema: {} } };
    await expect(fs.getErasureCodingPolicy(path)).rejects.toThrow(/missing name or codecName/);
    response = { SnapshotList: [{ fullPath: '/data', deletionStatus: 'UNKNOWN' }] };
    await expect(fs.getSnapshotListing(path)).rejects.toThrow(/unknown deletionStatus/);
    await expect(fs.access(path, 8)).rejects.toThrow(/Invalid HDFS access action/);
    await expect(fs.setQuota(path, 1.5, 100n)).rejects.toThrow(/safe integer/);
    await expect(fs.setQuota(path, -2n, 100n)).rejects.toThrow(/quota range/);
    await expect(fs.create(path, { storagePolicy: 'HOT' })).rejects.toThrow(/storage policy/);
  });
});
