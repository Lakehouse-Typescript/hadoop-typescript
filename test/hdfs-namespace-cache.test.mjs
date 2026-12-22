import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const dir = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...dir, permission: 0o644, overwrite: false, replication: 1, blockSize: 4096n,
  clientName: 'writer', clientMachine: 'localhost' };

it('resolves directory cache directives and striped internal blocks', async () => {
  const root = await mkdtemp(join(tmpdir(), 'namespace-cache-'));
  try {
    const ns = new HdfsNamespace(root);
    await ns.initialize();
    await ns.mkdirs('/data/ec', dir, user);
    const policy = 'RS-3-2-1024k';
    await ns.updateErasureCodingPolicy(policy, 'enable');
    await ns.setErasureCodingPolicy('/data/ec', policy, user);
    const create = async (path, numBytes) => {
      await ns.createFile(path, file, user);
      const { block } = await ns.addBlock(path, 'writer', undefined, user);
      expect((await ns.complete(path, 'writer', { ...block, numBytes }, user)).result).toBe(true);
      return block;
    };
    const ordinary = await create('/data/file', 500n);
    const striped = await create('/data/ec/file', 1500n);
    await ns.createSymlink('/data/link', '/data/file', dir, user);
    await ns.addCachePool({ poolName: 'pool' }, user);
    const directory = await ns.addCacheDirective({ path: '/data', pool: 'pool' }, user);
    const ec = await ns.addCacheDirective({ path: '/data/ec', pool: 'pool' }, user);
    await ns.addCacheDirective({ path: '/data/link', pool: 'pool' }, user);
    await ns.addCacheDirective({ path: '/missing', pool: 'pool' }, user);
    const requirements = await ns.getCacheRequirements();
    expect([...requirements.keys()].sort()).toEqual([ordinary.blockId, striped.blockId, striped.blockId + 3n,
      striped.blockId + 4n].sort());
    expect(requirements.get(striped.blockId)).toMatchObject({ numBytes: 1500n, replication: 1 });
    await ns.processCacheReport('node-a', [ordinary.blockId, striped.blockId]);
    expect(await ns.getCachedNodes(ordinary.blockId)).toEqual(['node-a']);
    const listing = await ns.listCacheDirectives(0n, {}, user);
    expect(listing.entries.find(entry => entry.info.id === directory).stats).toMatchObject({ bytesCached: 500n, filesCached: 1n });
    expect(listing.entries.find(entry => entry.info.id === ec).stats).toMatchObject({ bytesCached: 1500n });
    await ns.forgetCachedDataNode('node-a');
    expect(await ns.getCachedNodes(ordinary.blockId)).toEqual([]);
  } finally { await rm(root, { recursive: true, force: true }); }
});
