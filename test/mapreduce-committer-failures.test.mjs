import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { Path, RawLocalFileSystem } from '../src/common/fs/index.js';
import { JobID, TaskID, TaskAttemptID, TaskType } from '../src/mapreduce/ids.js';
import { LocalTaskAttemptContext } from '../src/mapreduce/local-job-runner.js';
import {
  FileOutputCommitter, FILE_OUTPUT_COMMITTER_ALGORITHM_VERSION as VERSION,
  FILE_OUTPUT_COMMITTER_APPLICATION_ATTEMPT_ID as ATTEMPT,
  FILE_OUTPUT_COMMITTER_CLEANUP_FAILURES_IGNORED as IGNORE_CLEANUP,
  FILE_OUTPUT_COMMITTER_CLEANUP_SKIPPED as SKIP_CLEANUP,
  FILE_OUTPUT_COMMITTER_FAILURE_ATTEMPTS as RETRIES,
  FILE_OUTPUT_COMMITTER_MARK_SUCCESSFUL_JOBS as MARK_SUCCESS,
} from '../src/mapreduce/output/file-output-committer.js';

async function fixture(run, version = 2) {
  const root = await mkdtemp(join(tmpdir(), 'mr-commit-failure-'));
  const fs = new RawLocalFileSystem(), conf = new Configuration();
  conf.setInt(VERSION, version);
  const output = new Path(pathToFileURL(join(root, 'out')));
  const context = new LocalTaskAttemptContext(conf, new TaskAttemptID(new TaskID(new JobID('123', 1), TaskType.MAP, 0), 0));
  const committer = new FileOutputCommitter(fs, output, conf);
  try { await run({ fs, conf, output, context, committer }); }
  finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
}

it('retries a repeatable job commit after a marker write fails', () => fixture(async ({ fs, conf, output, context, committer }) => {
  conf.setInt(RETRIES, 2);
  await committer.setupJob(context);
  const create = fs.create.bind(fs);
  let markers = 0;
  fs.create = async (path, options) => {
    if (path.getName() === '_SUCCESS' && ++markers === 1) throw new Error('temporary write failure');
    return create(path, options);
  };
  await committer.commitJob(context);
  expect(markers).toBe(2);
  expect(await fs.exists(new Path(output, '_SUCCESS'))).toBe(true);
  conf.setInt(RETRIES, 0);
  await expect(committer.commitJob(context)).rejects.toThrow(/positive/);
}));

it.each(['fail', 'ignore', 'skip'])('handles job cleanup mode %s', mode => fixture(async ({ fs, conf, output, context, committer }) => {
  await committer.setupJob(context);
  conf.setBoolean(IGNORE_CLEANUP, mode === 'ignore');
  conf.setBoolean(SKIP_CLEANUP, mode === 'skip');
  conf.setBoolean(MARK_SUCCESS, false);
  const remove = fs.delete.bind(fs);
  let attempts = 0;
  fs.delete = async (path, recursive) => {
    if (path.getName() === '_temporary') { attempts++; return false; }
    return remove(path, recursive);
  };
  if (mode === 'fail') await expect(committer.commitJob(context)).rejects.toThrow(/Could not delete/);
  else await committer.commitJob(context);
  expect(attempts).toBe(mode === 'skip' ? 0 : 1);
  expect(await fs.exists(new Path(output, '_temporary'))).toBe(true);
  expect(await fs.exists(new Path(output, '_SUCCESS'))).toBe(false);
}));

it('reports failed task moves and recovers after a retry', () => fixture(async ({ fs, conf, output, context, committer }) => {
  await committer.setupJob(context);
  await expect(committer.recoverTask(context)).rejects.toThrow(/first application attempt/);
  const work = committer.getWorkPath(context);
  await fs.mkdirs(work);
  const stream = await fs.create(new Path(work, 'part'));
  await stream.write('data'); await stream.close();
  const rename = fs.rename.bind(fs);
  fs.rename = async () => false;
  await expect(committer.commitTask(context)).rejects.toThrow(/Could not commit task/);
  fs.rename = rename;
  await committer.commitTask(context);
  conf.setInt(ATTEMPT, 1);
  await committer.setupJob(context);
  fs.rename = async () => false;
  await expect(committer.recoverTask(context)).rejects.toThrow(/Could not recover/);
  fs.rename = rename;
  await committer.recoverTask(context);
  await committer.commitJob(context);
  const path = new Path(output, 'part');
  expect(await readFile(fileURLToPath(path.toString()), 'utf8')).toBe('data');
}, 1));

it('validates output committer versions and attempt paths', () => fixture(async ({ fs, conf, output, context, committer }) => {
  expect(committer.getAlgorithmVersion()).toBe(2);
  conf.setInt(VERSION, 3);
  expect(() => new FileOutputCommitter(fs, output, conf)).toThrow(/must be 1 or 2/);
  expect(() => committer.getTaskAttemptPath(context, -1)).toThrow(/attempt ID/);
  conf.setInt(ATTEMPT, -1);
  expect(() => committer.getJobAttemptPath(context)).toThrow(/attempt ID/);
}));

it('reports setup and task cleanup failures while preserving staged output', () => fixture(async ({ fs, context, committer }) => {
  const mkdirs = fs.mkdirs.bind(fs);
  fs.mkdirs = async () => false;
  await expect(committer.setupJob(context)).rejects.toThrow(/job attempt directory/);
  fs.mkdirs = mkdirs;
  await committer.setupJob(context);
  const work = committer.getWorkPath(context);
  await fs.mkdirs(work);
  const remove = fs.delete.bind(fs);
  fs.delete = async () => false;
  await expect(committer.abortTask(context)).rejects.toThrow(/Could not delete/);
  expect(await fs.exists(work)).toBe(true);
  fs.delete = remove;
  await committer.abortTask(context);
  expect(await fs.exists(work)).toBe(false);
}));

it('replaces a file with a committed directory in algorithm 1', () => fixture(async ({ fs, output, context, committer }) => {
  await committer.setupJob(context);
  const old = await fs.create(new Path(output, 'nested'));
  await old.write('old'); await old.close();
  const work = committer.getWorkPath(context);
  await fs.mkdirs(new Path(work, 'nested'));
  const part = await fs.create(new Path(work, 'nested/part'));
  await part.write('new'); await part.close();
  await committer.commitTask(context);
  await committer.commitJob(context);
  expect(await readFile(fileURLToPath(new Path(output, 'nested/part').toString()), 'utf8')).toBe('new');
}, 1));

it('reports failed output moves and permits a later commit attempt', () => fixture(async ({ fs, output, context, committer }) => {
  await committer.setupJob(context);
  const work = committer.getWorkPath(context);
  await fs.mkdirs(work);
  const part = await fs.create(new Path(work, 'part'));
  await part.write('data'); await part.close();
  const rename = fs.rename.bind(fs);
  fs.rename = async () => false;
  await expect(committer.commitTask(context)).rejects.toThrow(/Could not move/);
  fs.rename = rename;
  await committer.commitTask(context);
  await committer.commitJob(context);
  expect(await readFile(fileURLToPath(new Path(output, 'part').toString()), 'utf8')).toBe('data');
}));

it('fails an algorithm 1 job commit when the committed task output is gone', () => fixture(async ({ fs, output, context, committer }) => {
  await committer.setupJob(context);
  await committer.abortJob(context, 'FAILED');
  await expect(committer.commitJob(context)).rejects.toThrow(/_temporary/);
  expect(await fs.exists(new Path(output, '_SUCCESS'))).toBe(false);
  await committer.setupJob(context);
  await committer.commitJob(context);
  expect(await fs.exists(new Path(output, '_SUCCESS'))).toBe(true);
}, 1));

it.each([1, 2])('replaces an existing success marker with algorithm %s', version => fixture(async ({ fs, output, context, committer }) => {
  await committer.setupJob(context);
  const old = await fs.create(new Path(output, '_SUCCESS'));
  await old.write('old'); await old.close();
  await committer.commitJob(context);
  expect(await readFile(fileURLToPath(new Path(output, '_SUCCESS').toString()), 'utf8')).toBe('');
}, version));
