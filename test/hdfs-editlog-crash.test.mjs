import { mkdir, mkdtemp, readFile, readdir, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { createHdfsEditLogHeader, encodeHdfsEditLogOperation, encodeHdfsEditLogSegmentStart } from '../src/hdfs/server/editlog.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };
const logName = transactionId => `edits_inprogress_${String(transactionId).padStart(19, '0')}`;

async function withRoot(run) {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-edit-crash-'));
  try { await run(root); } finally { await rm(root, { recursive: true, force: true }); }
}

async function start(root, configuration) {
  const namespace = new HdfsNamespace(root, configuration === undefined ? {} : { configuration });
  await namespace.initialize();
  return namespace;
}

it('keeps its edit log readable over restarts with delegation tokens and no other changes', () => withRoot(async root => {
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.namenode.delegation.token.always-use', 'true');
  await start(root, configuration);
  const namespace = await start(root, configuration);
  const token = await namespace.getDelegationToken('alice', 'alice');
  await namespace.mkdirs('/after', directory, user);
  const restarted = await start(root, configuration);
  expect((await restarted.getStatus('/after', user, true)).directory).toBe(true);
  expect(restarted.resolveDelegationToken(token.identifier)?.effectiveUser).toBe('alice');
}));

const segmentStart = Buffer.concat([createHdfsEditLogHeader(), encodeHdfsEditLogSegmentStart(1n)]);

it.each([
  ['nothing', Buffer.alloc(0)],
  ['only a header', createHdfsEditLogHeader()],
  ['half of its first record', segmentStart.subarray(0, -3)],
  ['zeros', Buffer.alloc(segmentStart.length)],
])('starts and accepts changes after a crash left a new edit log with %s', (_description, contents) => withRoot(async root => {
  for (const tokens of ['false', 'true']) {
    const configuration = new HdfsConfiguration();
    configuration.set('dfs.namenode.delegation.token.always-use', tokens);
    const path = join(root, tokens);
    await (await start(path, configuration)).getCurrentEditLogTxid(user);
    const checkpoint = BigInt((await readFile(join(path, 'fsimage-checkpoints', 'CURRENT'), 'utf8')).trim());
    await writeFile(join(path, logName(checkpoint + 1n)), contents);
    const namespace = await start(path, configuration);
    await namespace.mkdirs('/after', directory, user);
    expect((await (await start(path, configuration)).getStatus('/after', user, true)).directory).toBe(true);
  }
}));

it('ignores a damaged end of the active edit log, but not damage before a valid record', () => withRoot(async root => {
  const mkdirRecord = (transactionId, path) => encodeHdfsEditLogOperation(transactionId, {
    kind: 'mkdir', inodeId: 16384n + transactionId, path, timestamp: 100n, permission: 0o755, owner: 'root', group: 'supergroup',
  });
  const damaged = Buffer.from(mkdirRecord(3n, '/second'));
  damaged[damaged.length - 6] ^= 1;
  const log = Buffer.concat([segmentStart, mkdirRecord(2n, '/first')]);
  for (const [name, tail] of [['zeros', Buffer.alloc(300)], ['damaged', damaged], ['half-zero', Buffer.concat([damaged.subarray(0, 20), Buffer.alloc(80)])]]) {
    const path = join(root, name);
    await mkdir(path);
    await writeFile(join(path, logName(1)), Buffer.concat([log, tail]));
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const namespace = await start(path);
    expect(warn.mock.calls.length).toBe(name === 'zeros' ? 0 : 1);
    warn.mockRestore();
    expect((await namespace.getStatus('/first', user, true)).directory).toBe(true);
    expect(await namespace.getStatus('/second', user, true)).toBeUndefined();
    await namespace.mkdirs('/third', directory, user);
    expect((await (await start(path)).getStatus('/third', user, true)).directory).toBe(true);
  }
  for (const [name, fileName, contents] of [
    ['middle', logName(1), Buffer.concat([log, damaged, mkdirRecord(4n, '/later')])],
    ['zero-middle', logName(1), Buffer.concat([log, Buffer.alloc(40), mkdirRecord(4n, '/later')])],
    ['finalized', 'edits_0000000000000000001-0000000000000000003', Buffer.concat([log, damaged])],
  ]) {
    await mkdir(join(root, name));
    await writeFile(join(root, name, fileName), contents);
    await expect(start(join(root, name))).rejects.toThrow(/parse HDFS edit log/);
  }
}));

it.each(['current', 'older'])('keeps delegation tokens after a crash during a checkpoint by the %s version', version => withRoot(async root => {
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.namenode.delegation.token.always-use', 'true');
  const namespace = await start(root, configuration);
  const cancelled = await namespace.getDelegationToken('alice', 'alice');
  namespace.setInSafeMode(true);
  await namespace.saveNamespace(0n, 0n);
  namespace.setInSafeMode(false);
  const kept = await namespace.getDelegationToken('bob', 'bob');
  await namespace.cancelDelegationToken(cancelled, 'alice');

  // The new snapshot is in place, but the marker of the FSImage still names the old one.
  const marker = join(root, 'fsimage-checkpoints', 'CURRENT'), saved = join(root, 'saved-marker');
  await rename(marker, saved);
  await mkdir(marker);
  namespace.setInSafeMode(true);
  await expect(namespace.saveNamespace(0n, 0n)).rejects.toThrow(/checkpoint marker/);
  await rm(marker, { recursive: true });
  await rename(saved, marker);
  const snapshotPath = join(root, 'namespace.snapshot.json');
  const snapshot = JSON.parse(await readFile(snapshotPath, 'utf8'));
  expect(BigInt(snapshot.transactionId)).toBeGreaterThan(BigInt((await readFile(marker, 'utf8')).trim()));
  if (version === 'older') {
    delete snapshot.secretManager;
    await writeFile(snapshotPath, JSON.stringify(snapshot));
  } else {
    for (const name of await readdir(root)) if (name.startsWith('edits_')) await rm(join(root, name));
  }

  for (let restarts = 0; restarts < 2; restarts++) {
    const restored = await start(root, configuration);
    expect(restored.resolveDelegationToken(kept.identifier)?.effectiveUser).toBe('bob');
    expect(restored.resolveDelegationToken(cancelled.identifier)).toBeUndefined();
  }
}));

it('keeps recovered block lengths and never reuses a recovery ID after a restart', () => withRoot(async root => {
  const namespace = await start(root);
  for (const path of ['/first', '/second']) {
    await namespace.createFile(path, file, user);
    await namespace.addBlock(path, 'writer', undefined, user);
  }
  const { block, recoveryId } = await namespace.beginBlockRecovery('/first');
  const restarted = await start(root);
  const later = await restarted.beginBlockRecovery('/second');
  expect(later.recoveryId).toBeGreaterThan(recoveryId);

  await restarted.commitBlockSynchronization(block.blockId, block.generationStamp, recoveryId, 600n, false, false);
  await restarted.commitBlockSynchronization(later.block.blockId, later.block.generationStamp, later.recoveryId, 0n, false, true);
  const restored = await start(root);
  expect((await restored.getStatus('/first', user, true)).blocks).toMatchObject([{ generationStamp: recoveryId, numBytes: 600n, complete: false }]);
  expect((await restored.getStatus('/second', user, true)).blocks).toEqual([]);
}));
