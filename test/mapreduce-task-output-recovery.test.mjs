import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { Path, RawLocalFileSystem } from '../src/common/fs/index.js';
import { JobID, TaskID, TaskAttemptID, TaskType } from '../src/mapreduce/ids.js';
import { LocalTaskAttemptContext } from '../src/mapreduce/local-job-runner.js';
import { FileOutputCommitter, FILE_OUTPUT_COMMITTER_ALGORITHM_VERSION as VERSION,
  FILE_OUTPUT_COMMITTER_APPLICATION_ATTEMPT_ID as ATTEMPT } from '../src/mapreduce/output/file-output-committer.js';
import { YarnJobRecovery } from '../src/mapreduce/yarn-job-recovery.js';

async function fixture(version, run) {
  const root = await mkdtemp(join(tmpdir(), 'mr-output-recovery-'));
  const fs = new RawLocalFileSystem(), config = new Configuration();
  config.setInt(VERSION, version);
  config.setInt(ATTEMPT, 2);
  const directory = new Path(root), output = new Path(directory, 'output');
  const context = new LocalTaskAttemptContext(config, new TaskAttemptID(new TaskID(new JobID('123', 1), TaskType.MAP, 0), 0));
  const committer = new FileOutputCommitter(fs, output, config);
  const taskCommitter = new FileOutputCommitter(fs, new Path(directory, 'task-output'), config);
  const recovery = new YarnJobRecovery(fs, directory, 2, 1, 0);
  const result = { applicationAttempt: 1, attempt: 1, hasOutput: true };
  const write = async path => {
    await fs.mkdirs(path);
    const output = await fs.create(new Path(path, 'part'));
    try { await output.write('data'); } finally { await output.close(); }
  };
  const read = async path => {
    const input = await fs.open(path);
    try {
      const bytes = Buffer.alloc(await input.available());
      await input.readFully(bytes);
      return bytes.toString();
    } finally { await input.close(); }
  };
  try { await run({ fs, output, context, committer, taskCommitter, recovery, result, write, read }); }
  finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
}

it('moves previously committed task output into the current application attempt', () => fixture(1, async f => {
  const { fs, context, committer, taskCommitter, recovery, result, write, read } = f;
  const previous = committer.getCommittedTaskPath(context, 1), current = committer.getCommittedTaskPath(context);
  await write(previous);
  await recovery.commitFileTask(committer, taskCommitter, context, 'm-0', result, false, true);
  expect(await fs.exists(previous)).toBe(false);
  expect(await read(new Path(current, 'part'))).toBe('data');
  await recovery.commitFileTask(committer, taskCommitter, context, 'm-0', result, false, true);
}));

it.each([1, 2])('recovers a previous task work directory with committer version %s', version => fixture(version, async f => {
  const { fs, output, context, committer, taskCommitter, recovery, result, write, read } = f;
  const previous = taskCommitter.getTaskAttemptPath(context, 1);
  await write(previous);
  await recovery.commitFileTask(committer, taskCommitter, context, 'm-0', result, false, true);
  expect(await fs.exists(previous)).toBe(false);
  expect(await recovery.taskCommitStarted('m-0', false)).toBe(true);
  const destination = version === 1 ? committer.getCommittedTaskPath(context) : output;
  expect(await read(new Path(destination, 'part'))).toBe('data');
}));

it('recognizes completed commits and reports missing task output', () => fixture(2, async f => {
  const { context, committer, taskCommitter, recovery, result } = f;
  const commit = (value, started = false, previous = false) =>
    recovery.commitFileTask(committer, taskCommitter, context, 'm-0', value, started, previous);
  await commit({ ...result, hasOutput: false });
  await expect(commit(result)).rejects.toThrow(/Missing MapReduce task output/);
  await commit(result, true);
  await recovery.markTaskCommit('m-0');
  await commit(result);
}));
