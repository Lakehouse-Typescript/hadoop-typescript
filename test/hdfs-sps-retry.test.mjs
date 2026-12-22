import { afterEach, expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FileNotFoundException, FileStatus, Path, XAttrNamespace } from '../src/common/fs/index.js';
import { HdfsNameNodeClient } from '../src/hdfs/client/name-node-client.js';
import { HdfsNameNodeServerProtocolClient } from '../src/hdfs/client/name-node-server-protocol-client.js';
import { moveHdfsBlock } from '../src/hdfs/client/block-mover.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import { HdfsDataNodeAdminState } from '../src/hdfs/protocol/data-node-report.js';
import { getHdfsBlockStoragePolicyByName } from '../src/hdfs/protocol/storage-policy.js';
import { HdfsStoragePolicySatisfier } from '../src/hdfs/server/storage-policy-satisfier.js';

vi.mock('../src/hdfs/client/block-mover.js', () => ({ moveHdfsBlock: vi.fn() }));
afterEach(() => { vi.restoreAllMocks(); vi.clearAllMocks(); });

it('retries incomplete files and failed moves, then removes the satisfaction hint', async () => {
  let now = Date.now(), complete = false, moved = false;
  vi.spyOn(Date, 'now').mockImplementation(() => now);
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'dfs.block.access.token.enable': 'false',
    'dfs.storage.policy.satisfier.self.retry.timeout.millis': '50',
    'dfs.storage.policy.satisfier.recheck.timeout.millis': '10',
    'dfs.storage.policy.satisfier.move.task.retry.max.attempts': '1' })) config.set(key, value);
  const status = new FileStatus({ path: new Path('/file'), fileId: 42n, replication: 1 });
  const node = { datanodeUuid: 'node', networkLocation: '/rack', adminState: HdfsDataNodeAdminState.NORMAL };
  const block = { blockPoolId: 'BP', blockId: 1n, generationStamp: 2n, numBytes: 100n, fileOffset: 0n,
    corrupt: false, locations: [node] };
  const client = {
    getServerDefaults: vi.fn(async () => ({ encryptDataTransfer: false })),
    getFileInfo: vi.fn(async () => status),
    listXAttrs: vi.fn(async () => [{ namespace: XAttrNamespace.USER, name: 'hdfs.sps' }]),
    getLocatedFileInfo: vi.fn(async () => ({ status, locations: { isLastBlockComplete: complete,
      blocks: [{ ...block, storageIds: [moved ? 'ssd' : 'disk'],
        storageTypes: [moved ? HdfsStorageType.SSD : HdfsStorageType.DISK] }] } })),
    getStoragePolicy: vi.fn(async () => getHdfsBlockStoragePolicyByName('ALL_SSD')),
    getDatanodeStorageReport: vi.fn(async () => [{ dataNode: node, storageReports: [
      { storageUuid: 'disk', storageType: HdfsStorageType.DISK, remaining: 1000n },
      { storageUuid: 'ssd', storageType: HdfsStorageType.SSD, remaining: 1000n },
    ] }]),
    removeXAttr: vi.fn(async () => {}), close: vi.fn(),
  };
  const server = { versionRequest: vi.fn(async () => ({ blockPoolId: 'BP' })), getBlockKeys: vi.fn(async () => undefined),
    getNextSPSPath: vi.fn().mockResolvedValueOnce(42n).mockResolvedValue(undefined), close: vi.fn() };
  vi.spyOn(HdfsNameNodeClient, 'connect').mockResolvedValue(client);
  vi.spyOn(HdfsNameNodeServerProtocolClient, 'connect').mockResolvedValue(server);
  vi.mocked(moveHdfsBlock).mockRejectedValueOnce(new Error('temporary move failure')).mockImplementationOnce(async () => { moved = true; });
  const service = await HdfsStoragePolicySatisfier.connect({ configuration: config });
  try {
    expect(await service.runOnce()).toBe(true);
    expect(await service.runOnce()).toBe(false);
    expect(moveHdfsBlock).not.toHaveBeenCalled();
    now += 51; complete = true;
    expect(await service.runOnce()).toBe(true);
    expect(moveHdfsBlock).toHaveBeenCalledTimes(2);
    expect(client.removeXAttr).not.toHaveBeenCalled();
    now += 11;
    expect(await service.runOnce()).toBe(true);
    expect(client.removeXAttr).toHaveBeenCalledWith('/.reserved/.inodes/42', { namespace: XAttrNamespace.USER, name: 'hdfs.sps' });
    expect(await service.runOnce()).toBe(false);
  } finally { await service.close(); }
  expect(await service.runOnce()).toBe(false);
  expect(() => service.start()).toThrow(/closed/);
  expect(client.close).toHaveBeenCalledOnce();
  expect(server.close).toHaveBeenCalledOnce();
});

it('closes the client if the satisfier cannot connect to the NameNode protocol', async () => {
  const client = { close: vi.fn() };
  vi.spyOn(HdfsNameNodeClient, 'connect').mockResolvedValue(client);
  vi.spyOn(HdfsNameNodeServerProtocolClient, 'connect').mockRejectedValue(new FileNotFoundException('unavailable'));
  await expect(HdfsStoragePolicySatisfier.connect({ configuration: new HdfsConfiguration() })).rejects.toThrow(/unavailable/);
  expect(client.close).toHaveBeenCalledOnce();
});

it.each(['missing file', 'missing attributes', 'removed hint'])('discards a pending request with %s', async reason => {
  const config = new HdfsConfiguration();
  const status = new FileStatus({ path: new Path('/file'), fileId: 42n });
  const client = {
    getServerDefaults: async () => ({ encryptDataTransfer: false }),
    getFileInfo: vi.fn(async () => {
      if (reason === 'missing file') throw new FileNotFoundException('removed');
      return status;
    }),
    listXAttrs: vi.fn(async () => {
      if (reason === 'missing attributes') throw new FileNotFoundException('removed');
      return [];
    }),
    removeXAttr: vi.fn(), close: vi.fn(),
  };
  const server = { versionRequest: async () => ({ blockPoolId: 'BP' }), getBlockKeys: async () => undefined,
    getNextSPSPath: vi.fn().mockResolvedValueOnce(42n).mockResolvedValue(undefined), close: vi.fn() };
  vi.spyOn(HdfsNameNodeClient, 'connect').mockResolvedValue(client);
  vi.spyOn(HdfsNameNodeServerProtocolClient, 'connect').mockResolvedValue(server);
  const service = await HdfsStoragePolicySatisfier.connect({ configuration: config });
  try {
    expect(await service.runOnce()).toBe(true);
    expect(await service.runOnce()).toBe(false);
    expect(client.removeXAttr).not.toHaveBeenCalled();
    expect(client.listXAttrs).toHaveBeenCalledTimes(reason === 'missing file' ? 0 : 1);
  } finally { await service.close(); }
});

it('retries transient errors and retires a request after its attempt limit', async () => {
  let now = Date.now();
  vi.spyOn(Date, 'now').mockImplementation(() => now);
  const warning = vi.spyOn(console, 'warn').mockImplementation(() => {});
  const config = new HdfsConfiguration();
  config.set('dfs.storage.policy.satisfier.self.retry.timeout.millis', '50');
  config.set('dfs.storage.policy.satisfier.retry.max.attempts', '1');
  const status = new FileStatus({ path: new Path('/file'), fileId: 42n });
  const client = {
    getServerDefaults: async () => ({ encryptDataTransfer: false }),
    getFileInfo: vi.fn().mockRejectedValueOnce(new Error('temporarily unavailable')).mockResolvedValue(status),
    listXAttrs: async () => [{ namespace: XAttrNamespace.USER, name: 'hdfs.sps' }],
    getLocatedFileInfo: async () => ({ status, locations: { isLastBlockComplete: false } }),
    removeXAttr: vi.fn(async () => {}), close: vi.fn(),
  };
  const server = { versionRequest: async () => ({ blockPoolId: 'BP' }), getBlockKeys: async () => undefined,
    getNextSPSPath: vi.fn().mockResolvedValueOnce(42n).mockResolvedValue(undefined), close: vi.fn() };
  vi.spyOn(HdfsNameNodeClient, 'connect').mockResolvedValue(client);
  vi.spyOn(HdfsNameNodeServerProtocolClient, 'connect').mockResolvedValue(server);
  const service = await HdfsStoragePolicySatisfier.connect({ configuration: config });
  try {
    expect(await service.runOnce()).toBe(true);
    expect(await service.runOnce()).toBe(false);
    now += 51;
    expect(await service.runOnce()).toBe(true);
    now += 51;
    expect(await service.runOnce()).toBe(true);
    expect(client.removeXAttr).toHaveBeenCalledOnce();
    expect(warning).toHaveBeenCalledTimes(2);
    expect(await service.runOnce()).toBe(false);
  } finally { await service.close(); }
});

it('walks paginated directories before removing a satisfaction hint', async () => {
  const status = (id, directory = false) => new FileStatus({ path: new Path(`/entry-${id}`), fileId: BigInt(id), directory });
  const root = status(42, true), subdir = status(43, true), first = status(44), second = status(45);
  const client = {
    getServerDefaults: async () => ({ encryptDataTransfer: false }),
    getFileInfo: async () => root,
    listXAttrs: async () => [{ namespace: XAttrNamespace.USER, name: 'hdfs.sps' }],
    getListing: vi.fn(async (path, after) => {
      if (path.endsWith('/43')) return { partialListing: [first], remainingEntries: 0, lastName: Buffer.alloc(0) };
      if (after.length === 0) return { partialListing: [subdir], remainingEntries: 1, lastName: Buffer.from('subdir') };
      return { partialListing: [second], remainingEntries: 0, lastName: Buffer.alloc(0) };
    }),
    getLocatedFileInfo: vi.fn(async () => ({ locations: { isLastBlockComplete: true, blocks: [] } })),
    removeXAttr: vi.fn(async () => {}), close: vi.fn(),
  };
  const server = { versionRequest: async () => ({ blockPoolId: 'BP' }), getBlockKeys: async () => undefined,
    getNextSPSPath: vi.fn().mockResolvedValueOnce(42n).mockResolvedValue(undefined), close: vi.fn() };
  vi.spyOn(HdfsNameNodeClient, 'connect').mockResolvedValue(client);
  vi.spyOn(HdfsNameNodeServerProtocolClient, 'connect').mockResolvedValue(server);
  const service = await HdfsStoragePolicySatisfier.connect({ configuration: new HdfsConfiguration() });
  try {
    expect(await service.runOnce()).toBe(true);
    expect(client.getListing.mock.calls.map(([path, after]) => [path, after.toString()])).toEqual([
      ['/.reserved/.inodes/42', ''], ['/.reserved/.inodes/43', ''], ['/.reserved/.inodes/42', 'subdir'],
    ]);
    expect(client.getLocatedFileInfo.mock.calls.map(([path]) => path)).toEqual(['/.reserved/.inodes/44', '/.reserved/.inodes/45']);
    expect(client.removeXAttr).toHaveBeenCalledOnce();
    expect(await service.runOnce()).toBe(false);
  } finally { await service.close(); }
});
