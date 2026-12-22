import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, expect, it } from 'vitest';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';
import { HdfsReencryptionState } from '../src/hdfs/protocol/reencryption.js';

const roots = [];
const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { createParent: true, permission: 0o755, owner: 'root', group: 'supergroup' };
const file = { ...directory, permission: 0o644, overwrite: false, replication: 1, blockSize: 1024n,
  clientName: 'writer', clientMachine: 'localhost' };
afterEach(async () => { await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))); });

async function namespace() {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-zone-state-'));
  roots.push(root);
  const ns = new HdfsNamespace(root);
  await ns.initialize();
  return ns;
}

it('checkpoints only in safe mode and respects the transaction gap', async () => {
  const ns = await namespace();
  expect(() => ns.saveNamespace(-1n, 0n)).toThrow(RangeError);
  expect(() => ns.saveNamespace(0n, -1n)).toThrow(RangeError);
  await expect(ns.saveNamespace(0n, 0n)).rejects.toThrow(/safe mode/i);
  ns.setInSafeMode(true);
  expect(await ns.saveNamespace(0n, 0n)).toBe(true);
  expect(await ns.saveNamespace(60n, 10n)).toBe(false);
  ns.setInSafeMode(false);
  await ns.mkdirs('/data', directory, user);
  ns.setInSafeMode(true);
  expect(await ns.saveNamespace(60n, 10n)).toBe(false);
  expect(await ns.saveNamespace(60n, 0n)).toBe(true);
});

it('tracks re-encryption batches, failed updates, and cancellation', async () => {
  const ns = await namespace();
  await ns.mkdirs('/zone', directory, user);
  await ns.createEncryptionZone('/zone', 'zone-key', 2, user);
  const zone = await ns.getReencryptionZone('/zone', user);
  const info = { cipherSuite: 2, cryptoProtocolVersion: 2, keyName: 'zone-key', ezKeyVersionName: 'zone-key@0',
    encryptedDataEncryptionKey: Buffer.from('fixture'), iv: Buffer.alloc(16, 1) };
  for (const name of ['a', 'b', 'c', 'd']) {
    const path = '/zone/' + name;
    await ns.createFile(path, { ...file, encryption: { zone, info } }, user);
    await ns.complete(path, 'writer', undefined, user);
  }
  await expect(ns.cancelZoneReencryption('/zone', user)).rejects.toThrow(/no active/);
  await ns.startZoneReencryption('/zone', 'zone-key@1', zone, user);
  await expect(ns.startZoneReencryption('/zone', 'zone-key@1', zone, user)).rejects.toThrow(/already/);
  const [submitted] = await ns.listZoneReencryptionStatus(user);
  expect(submitted.state).toBe(HdfsReencryptionState.SUBMITTED);
  const files = await ns.getZoneReencryptionBatch(zone.id, 10);
  expect(files.map(entry => entry.path)).toEqual(['/zone/a', '/zone/b', '/zone/c', '/zone/d']);
  const updated = { ...info, ezKeyVersionName: 'zone-key@1', encryptedDataEncryptionKey: Buffer.from('updated fixture') };
  await ns.commitZoneReencryptionBatch(zone.id, submitted.submissionTime + 1n, files);
  expect((await ns.listZoneReencryptionStatus(user))[0].state).toBe(HdfsReencryptionState.SUBMITTED);
  await ns.commitZoneReencryptionBatch(zone.id, submitted.submissionTime, [
    { ...files[0], updated }, { ...files[1], failed: true },
    { ...files[2], updated: { ...updated, keyName: 'different' } },
  ]);
  const [processing] = await ns.listZoneReencryptionStatus(user);
  expect([processing.state, processing.numReencrypted, processing.numFailures, processing.lastFile])
    .toEqual([HdfsReencryptionState.PROCESSING, 1n, 2n, '/zone/c']);
  expect((await ns.getFileEncryptionInfo('/zone/a')).ezKeyVersionName).toBe('zone-key@1');
  expect((await ns.getZoneReencryptionBatch(zone.id, 1))[0].path).toBe('/zone/d');
  await ns.commitZoneReencryptionBatch(zone.id, submitted.submissionTime, [
    { ...files[2], updated }, { ...files[3], info: { ...info, ezKeyVersionName: 'old' }, updated },
  ]);
  await ns.finishZoneReencryption(zone.id, submitted.submissionTime);
  const [done] = await ns.listZoneReencryptionStatus(user);
  expect([done.state, done.numReencrypted, done.numFailures]).toEqual([HdfsReencryptionState.COMPLETED, 1n, 2n]);
  expect(await ns.getZoneReencryptionBatch(zone.id, 1)).toBeUndefined();
  await ns.startZoneReencryption('/zone', 'zone-key@2', zone, user);
  expect(await ns.getActiveZoneReencryptions()).toHaveLength(1);
  await ns.cancelZoneReencryption('/zone', user);
  const [canceled] = await ns.listZoneReencryptionStatus(user);
  expect([canceled.state, canceled.canceled]).toEqual([HdfsReencryptionState.COMPLETED, true]);
  expect(await ns.getActiveZoneReencryptions()).toHaveLength(0);
});

it('recovers create, append and policy retry results from the edit log', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-retry-replay-'));
  roots.push(root);
  const ns = new HdfsNamespace(root);
  await ns.initialize();
  await ns.mkdirs('/zone', directory, user);
  await ns.createEncryptionZone('/zone', 'zone-key', 2, user);
  const zone = await ns.getReencryptionZone('/zone', user);
  const info = { cipherSuite: 2, cryptoProtocolVersion: 2, keyName: 'zone-key', ezKeyVersionName: 'zone-key@0',
    encryptedDataEncryptionKey: Buffer.from('fixture'), iv: Buffer.alloc(16, 1) };
  const id = callId => ({ clientId: Buffer.alloc(16, 7), callId });
  await ns.withRpcRetry(id(1), 'create', () => ns.createFile('/zone/file', { ...file, encryption: { zone, info } }, user));
  await ns.complete('/zone/file', 'writer', undefined, user);
  await ns.withRpcRetry(id(2), 'append', () => ns.append('/zone/file', 'writer', user, 'localhost', true));
  await ns.complete('/zone/file', 'writer', undefined, user);
  const definitions = [
    { schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2 }, cellSize: 2048 },
    { schema: { codecName: 'rs', dataUnits: 4, parityUnits: 2 }, cellSize: 2048 },
  ];
  const results = await ns.withRpcRetry(id(3), 'addErasureCodingPolicies', () => ns.addErasureCodingPolicies(definitions));
  expect(results.every(result => result.succeed)).toBe(true);
  await ns.sync();
  const restored = new HdfsNamespace(root);
  await restored.initialize();
  const recovered = restored.takeRecoveredRpcEntries();
  expect(recovered.map(entry => [entry.id.callId, entry.method])).toEqual([
    [1, 'create'], [2, 'append'], [3, 'addErasureCodingPolicies'],
  ]);
  expect(recovered[0].encryption).toEqual(info);
  expect(recovered[1]).toMatchObject({ newBlock: true, encryption: info });
  expect(recovered[2].policiesBefore.some(policy => policy.name === results[0].policy.name)).toBe(false);
  expect(restored.takeRecoveredRpcEntries()).toEqual([]);
  expect(restored.getErasureCodingPolicies().some(policy => policy.name === results[1].policy.name)).toBe(true);
});
