import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsPermission } from '../src/common/fs/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';

it('replaces, updates and abandons a live write pipeline over RPC', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-pipeline-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username, 'dfs.replication': '2',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0',
    'dfs.ls.limit': '2', 'dfs.batched.ls.limit': '4',
  })) configuration.set(key, value);
  const blockPoolId = 'BP-pipeline';
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId,
    host: '127.0.0.1', port: 0, configuration });
  const nodes = [];
  let client;
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    for (let i = 0; i < 2; i++) {
      const node = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn' + i), blockPoolId, configuration,
        nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
      nodes.push(node);
      await node.listen();
    }
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    const status = await client.create('/file', { blockSize: 4096n, replication: 2 }) ?? await client.getFileInfo('/file');
    const fileId = status.getFileId();
    const block = await client.addBlock('/file', { fileId });
    expect(block.locations).toHaveLength(2);
    const replacement = await client.getAdditionalDatanode('/file', block, {
      fileId, existingNodes: [block.locations[0]], numAdditionalNodes: 1,
    });
    expect(replacement.locations).toHaveLength(2);
    expect(replacement.locations[0].datanodeUuid).toBe(block.locations[0].datanodeUuid);
    const excluded = await client.getAdditionalDatanode('/file', block, {
      fileId, existingNodes: [block.locations[0]], excludedNodes: [block.locations[1]], numAdditionalNodes: 1,
    });
    expect(excluded.locations).toHaveLength(1);
    await expect(client.getAdditionalDatanode('/file', block, { fileId, numAdditionalNodes: -1 })).rejects.toThrow();
    await expect(client.getAdditionalDatanode('/file', block, {
      fileId, existingNodes: [block.locations[0]], existingStorageIds: [],
    })).rejects.toThrow();

    const updated = await client.updateBlockForPipeline(block);
    expect(updated.generationStamp).toBeGreaterThan(block.generationStamp);
    await client.updatePipeline(block, { ...updated, locations: block.locations, storageIds: block.storageIds });
    await expect(client.getAdditionalDatanode('/file', block, { fileId })).rejects.toThrow();
    await client.abandonBlock('/file', updated, { fileId });
    expect(await client.complete('/file', { fileId })).toBe(true);
    expect(await client.isFileClosed('/file')).toBe(true);
    expect((await client.getFileInfo('/file')).getLen()).toBe(0n);

    await client.mkdirs('/batch', new FsPermission(0o755));
    await client.mkdirs('/other', new FsPermission(0o755));
    for (const name of ['a', 'b', 'c']) {
      const path = '/batch/' + name;
      const status = await client.create(path) ?? await client.getFileInfo(path);
      expect(await client.complete(path, { fileId: status.getFileId() })).toBe(true);
    }
    const paths = ['/batch', '/missing', '/other'];
    const first = await client.getBatchedListing(paths, Buffer.alloc(0), true);
    expect(first.hasMore).toBe(true);
    expect(first.listings[0].locatedListing).toHaveLength(2);
    await expect(client.getBatchedListing(['/different'], first.startAfter, true)).rejects.toThrow();
    await expect(client.getBatchedListing([...paths, '/fourth', '/fifth'])).rejects.toThrow();
    const pages = [];
    for await (const listing of client.listBatchedStatus(paths, true)) pages.push(listing);
    expect(pages.filter(page => page.parentIndex === 0).flatMap(page => page.partialListing)
      .map(status => status.getPath().getName())).toEqual(['a', 'b', 'c']);
    expect(pages.find(page => page.parentIndex === 1).exception.className).toMatch(/FileNotFoundException/);
    expect(pages.find(page => page.parentIndex === 2).partialListing).toEqual([]);
  } finally {
    client?.close();
    await Promise.allSettled(nodes.map(node => node.close()));
    await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 40_000);
