import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { createHdfsEditLogHeader, encodeHdfsEditLogOperation, encodeHdfsEditLogSegmentStart } from '../src/hdfs/server/editlog.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

const user = { name: 'root', groups: ['supergroup'], isSuperuser: true, permissionsEnabled: true };
const directory = { kind: 'mkdir', inodeId: 16386n, path: '/data', timestamp: 100n,
  permission: 0o755, owner: 'root', group: 'supergroup' };
const prefix = Buffer.concat([createHdfsEditLogHeader(), encodeHdfsEditLogSegmentStart(1n),
  encodeHdfsEditLogOperation(2n, directory)]);
const next = encodeHdfsEditLogOperation(3n, { ...directory, inodeId: 16387n, path: '/data/child' });

async function withLog(run) {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-edit-files-'));
  try { await run(root); } finally { await rm(root, { recursive: true, force: true }); }
}

it('recovers complete transactions from a partially written active log', () => withLog(async root => {
  await writeFile(join(root, 'edits_inprogress_0000000000000000001'), Buffer.concat([prefix, next.subarray(0, -3)]));
  await writeFile(join(root, 'unrelated-file'), 'ignored');
  const namespace = new HdfsNamespace(root);
  await namespace.initialize();
  expect((await namespace.getStatus('/data', user, true)).directory).toBe(true);
  expect(await namespace.getStatus('/data/child', user, true)).toBeUndefined();
}));

it.each([
  ['finalized incomplete log', 'edits_0000000000000000001-0000000000000000003', () => Buffer.concat([prefix, next.subarray(0, -3)]), /incomplete record/],
  ['invalid log header', 'edits_inprogress_0000000000000000001', () => Buffer.from('bad header'), /parse HDFS edit log/],
  ['transaction gap', 'edits_inprogress_0000000000000000001', () => Buffer.concat([prefix,
    encodeHdfsEditLogOperation(4n, { ...directory, inodeId: 16387n, path: '/data/child' })]), /transaction gap/],
])('reports a %s', (_description, name, contents, message) => withLog(async root => {
  await writeFile(join(root, name), contents());
  await expect(new HdfsNamespace(root).initialize()).rejects.toThrow(message);
}));

it('reports an edit log that cannot be read', () => withLog(async root => {
  await mkdir(join(root, 'edits_inprogress_0000000000000000001'));
  await expect(new HdfsNamespace(root).initialize()).rejects.toThrow(/read HDFS edit log/);
}));
