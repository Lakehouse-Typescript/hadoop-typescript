import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const root = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 2, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };
const unlimited = 0x7fffffffffffffffn;

async function withNamespace(run) {
  const path = await mkdtemp(join(tmpdir(), 'namespace-transactions-'));
  const open = async () => {
    const ns = new HdfsNamespace(path);
    await ns.initialize();
    return ns;
  };
  try { await run(await open(), open, path); } finally { await rm(path, { recursive: true, force: true }); }
}

async function writeFile(ns, path, numBytes) {
  await ns.createFile(path, file, root);
  const { block } = await ns.addBlock(path, 'writer', undefined, root);
  await ns.complete(path, 'writer', { ...block, numBytes }, root);
}

const usage = async (ns, path) => {
  const value = await ns.getQuotaUsage(path, root);
  return [value.getFileAndDirectoryCount(), value.getSpaceConsumed()];
};

/** Lists every path below a directory with the attributes that a restart must keep. */
async function tree(ns, path = '/') {
  const { entries } = await ns.listChildren(path, Buffer.alloc(0), 1000, root);
  const found = [];
  for (const { path: child, fileId, directory: isDirectory, modificationTime, accessTime, length, permission } of entries) {
    found.push({ child, fileId, isDirectory, modificationTime, accessTime, length, permission });
    if (isDirectory) found.push(...await tree(ns, child));
  }
  return found;
}

it('undoes every part of a change that breaks a quota', () => withNamespace(async (ns, open) => {
  await ns.mkdirs('/limited', directory, root);
  await ns.mkdirs('/free/a/b', directory, root);
  await writeFile(ns, '/free/a/file', 1000n);
  await ns.setQuota('/limited', 3n, 2500n, root);
  const before = await tree(ns);
  const quotaError = { name: expect.stringMatching(/QuotaExceededException$/) };
  await expect(ns.mkdirs('/limited/x/y/z', directory, root)).rejects.toMatchObject(quotaError);
  await expect(ns.renameWithOptions('/free/a', '/limited/a', root, false)).rejects.toMatchObject(quotaError);
  expect(await tree(ns)).toEqual(before);
  expect(await usage(ns, '/limited')).toEqual([1n, 0n]);
  await ns.rename('/free/a/file', '/limited/file', root);
  expect(await usage(ns, '/limited')).toEqual([2n, 2000n]);
  await ns.createFile('/limited/second', file, root);
  await expect(ns.addBlock('/limited/second', 'writer', undefined, root)).rejects.toMatchObject(quotaError);
  expect((await ns.getStatus('/limited/second', root, true)).blocks).toEqual([]);
  const reopened = await open();
  expect(await tree(reopened)).toEqual(await tree(ns));
  expect(await usage(reopened, '/limited')).toEqual([3n, 2000n]);
}));

it('keeps quota usage right over moves, deletes and restarts', () => withNamespace(async (ns, open) => {
  for (const path of ['/outer/inner/deep', '/other']) await ns.mkdirs(path, directory, root);
  await ns.setQuota('/outer', 6n, unlimited, root);
  await ns.setQuota('/outer/inner', unlimited, 10_000n, root);
  await writeFile(ns, '/outer/inner/deep/one', 500n);
  await writeFile(ns, '/outer/inner/two', 700n);
  expect(await usage(ns, '/outer')).toEqual([5n, 2400n]);
  await ns.rename('/outer/inner/deep', '/other/deep', root);
  expect(await usage(ns, '/outer')).toEqual([3n, 1400n]);
  let current = await open();
  await current.mkdirs('/outer/a/b/c', directory, root);
  await expect(current.mkdirs('/outer/d', directory, root)).rejects.toThrow(/quota/i);
  await current.delete('/outer/a', true, root);
  await current.rename('/other/deep', '/outer/inner/deep', root);
  expect(await usage(current, '/outer')).toEqual([5n, 2400n]);
  await current.setReplication('/outer/inner/two', 1, root, 1, 512);
  expect(await usage(current, '/outer/inner')).toEqual([4n, 1700n]);
  await current.delete('/outer/inner', true, root);
  current = await open();
  await current.mkdirs('/outer/1/2/3/4/5', directory, root);
  await expect(current.mkdirs('/outer/6', directory, root)).rejects.toThrow(/quota/i);
}));

it('records nested directories in the edit log with one timestamp', () => withNamespace(async (ns, open, path) => {
  await ns.mkdirs('/first', directory, root);
  const checkpoint = async () => {
    const names = (await readdir(path, { recursive: true })).filter((name) => /fsimage/.test(name)).sort();
    const marker = names.find((name) => /marker|latest|current/i.test(name));
    return { names, marker: marker === undefined ? undefined : await readFile(join(path, marker), 'utf8') };
  };
  const before = await checkpoint();
  await ns.mkdirs('/first/a/b/c', directory, root);
  await ns.mkdirs('/second/a', directory, root);
  expect(await checkpoint()).toEqual(before);
  const written = await tree(ns);
  const created = written.filter(({ child }) => child.startsWith('/first/'));
  expect(created).toHaveLength(3);
  expect(new Set(created.map(({ modificationTime }) => modificationTime)).size).toBe(1);
  expect(created.every(({ accessTime }) => accessTime === 0n)).toBe(true);
  expect(await tree(await open())).toEqual(written);
}));
