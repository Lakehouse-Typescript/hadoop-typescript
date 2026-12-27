import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { FileNotFoundException, FileSystem, Path, UnsupportedOperationException } from '../src/common/fs/index.js';
import { YarnJobHistory } from '../src/mapreduce/history/yarn-job-history.js';
import { YarnJobRecovery, restoreTaskStatus, writeAtomicJobArtifact, markPublication,
  publicationMatches, removePublicationMarker } from '../src/mapreduce/yarn-job-recovery.js';
import { taskAttemptDirectory, uploadSegment, downloadSegment } from '../src/mapreduce/yarn-job-artifacts.js';
import { YarnMapReduceSpeculator } from '../src/mapreduce/yarn-speculator.js';
import { YarnTaskProgressReporter, readYarnTaskProgress } from '../src/mapreduce/yarn-task-progress.js';

it('publishes immutable checkpoints with one winner and cleans up simultaneous retries', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-checkpoint-'));
  const path = new Path(root, 'result'), fs = FileSystem.get(path, new YarnConfiguration());
  try {
    const publish = value => writeAtomicJobArtifact(fs, path, Buffer.from(value));
    const rename = vi.spyOn(fs, 'renameFile');
    const results = await Promise.allSettled(['a', 'b', 'b', 'a'].map(publish));
    const winner = await readFile(join(root, 'result'), 'utf8');
    expect(['a', 'b']).toContain(winner);
    expect(rename).toHaveBeenCalledTimes(4);
    expect(results.filter(r => r.status === 'fulfilled')).toHaveLength(2);
    for (const failure of results.filter(r => r.status === 'rejected')) expect(failure.reason.message).toMatch(/Conflicting/);
    expect(await readdir(root)).toEqual(['result']);
    rename.mockRejectedValue(new UnsupportedOperationException('legacy rename'));
    await publish(winner);
    await expect(publish('other')).rejects.toThrow(/Conflicting/);
    await fs.delete(path);
    await publish('other');
    expect(await readFile(join(root, 'result'), 'utf8')).toBe('other');
    rename.mockRejectedValue(new Error('permission denied'));
    await expect(publish('other')).rejects.toThrow(/permission denied/);
    expect(await readdir(root)).toEqual(['result']);
  } finally { vi.restoreAllMocks(); await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('retains the first YARN start time on replay and rejects a different attempt identity', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-history-'));
  const config = new YarnConfiguration(), directory = new Path(root), fs = FileSystem.get(directory, config);
  const attempt = { applicationId: { clusterTimestamp: 123n, id: 1 }, attemptId: 2 };
  const start = () => new YarnJobHistory(fs, directory, { jobId: 'job_123_0001' }, config, attempt).start();
  try {
    await Promise.all([start(), start()]);
    const file = join(root, 'history-apps', 'app-2.json');
    const saved = { ...JSON.parse(await readFile(file, 'utf8')), timeMs: 123 };
    await writeFile(file, JSON.stringify(saved));
    await start();
    expect(JSON.parse(await readFile(file, 'utf8'))).toEqual(saved);
    for (const change of [{ id: 'another' }, { containerId: 'other' }, { host: 'other' }, { timeMs: -1 }]) {
      const conflict = JSON.stringify({ ...saved, ...change });
      await writeFile(file, conflict);
      await expect(start()).rejects.toThrow(/Conflicting MapReduce application start/);
      expect(await readFile(file, 'utf8')).toBe(conflict);
    }
    expect(await readdir(join(root, 'history-apps'))).toEqual(['app-2.json']);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('recovers task checkpoints and publishes shuffle segments atomically', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-recovery-'));
  const config = new YarnConfiguration(), directory = new Path(root), fs = FileSystem.get(directory, config);
  try {
    const first = new YarnJobRecovery(fs, directory, 1, 2, 1);
    expect((await first.load()).size).toBe(0);
    await first.record({ taskId: 'm-0', state: 'RUNNING', attempts: 1 });
    await first.record({ taskId: 'm-0', state: 'PENDING', attempts: 1, failedAttempts: 1, diagnostics: 'retry' });
    await first.record({ taskId: 'm-0', state: 'RUNNING', attempts: 2, failedAttempts: 1 });
    const result = { applicationAttempt: 1, attempt: 2, hasOutput: true, durationMs: 123 };
    await first.record({ taskId: 'm-0', state: 'SUCCEEDED', attempts: 2, failedAttempts: 1 }, result);
    await first.record({ taskId: 'r-0', state: 'RUNNING', attempts: 1 });
    await first.markTaskCommit('m-0');
    await first.markJobCommit();
    await expect(first.record({ taskId: 'm-9', state: 'RUNNING', attempts: 1 })).rejects.toThrow(/Unknown/);
    const next = new YarnJobRecovery(fs, directory, 2, 2, 1);
    const checkpoints = await next.load();
    expect(checkpoints.size).toBe(2);
    expect(restoreTaskStatus(checkpoints.get('m-0'), true)).toMatchObject({ state: 'SUCCEEDED', successfulAttempt: 2 });
    expect(restoreTaskStatus(checkpoints.get('r-0'), true)).toMatchObject({ state: 'PENDING', interruptedAttempts: 1 });
    expect(restoreTaskStatus(checkpoints.get('m-0'), false)).toMatchObject({ state: 'PENDING', interruptedAttempts: 2 });
    expect(await next.jobCommitStarted()).toBe(true);
    expect(await next.taskCommitStarted('m-0', true)).toBe(true);
    expect(await next.taskCommitStarted('m-0', false)).toBe(false);
    const artifact = new Path(directory, 'atomic');
    await writeAtomicJobArtifact(fs, artifact, Buffer.from('same'));
    await writeAtomicJobArtifact(fs, artifact, Buffer.from('same'));
    await expect(writeAtomicJobArtifact(fs, artifact, Buffer.from('different'))).rejects.toThrow(/Conflicting/);
    const output = new Path(directory, 'output'); await fs.mkdirs(output);
    const staging = new Path(directory, 'staging');
    expect(await publicationMatches(fs, output, staging)).toBe(false);
    await markPublication(fs, output, staging);
    expect(await publicationMatches(fs, output, staging)).toBe(true);
    await removePublicationMarker(fs, output, staging);
    expect(await publicationMatches(fs, output, staging)).toBe(false);
    const source = join(root, 'source'), copy = join(root, 'copy');
    await writeFile(source, '0123456789');
    const segment = new Path(directory, 'segment');
    await uploadSegment(fs, segment, source, 2, 5);
    await downloadSegment(fs, segment, copy, 5);
    expect(await readFile(copy, 'utf8')).toBe('23456');
    await expect(downloadSegment(fs, segment, join(root, 'bad'), 6)).rejects.toThrow(/length changed/);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
}, 30_000);

it('selects a slow map using published progress and discards stale selections', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-speculation-'));
  const config = new YarnConfiguration();
  config.set('mapreduce.job.speculative.retry-after-no-speculate', '1');
  config.set('mapreduce.job.speculative.retry-after-speculate', '1');
  config.set('mapreduce.task.progress-report.interval', '1');
  const directory = new Path(root), fs = FileSystem.get(directory, config);
  const attempt = taskAttemptDirectory(directory, 'm', 1, 1, 1);
  await mkdir(attempt.toUri().path, { recursive: true });
  const reporter = new YarnTaskProgressReporter(fs, attempt, config);
  const speculator = new YarnMapReduceSpeculator(fs, directory, 1, config, 2, 0);
  try {
    reporter.setProgress(0.1); reporter.start();
    await reporter.close();
    expect((await readYarnTaskProgress(fs, attempt)).progress).toBe(0.1);
    speculator.complete('m-0', 100);
    speculator.start('m-1', 1);
    expect(speculator.duration('m-1', 1)).toBeGreaterThanOrEqual(1);
    const task = { taskId: 'm-1', stage: 0, speculationRequested: false,
      attempts: [{ attempt: 1, startedAtMs: performance.now() - 5000 }] };
    let selected = [];
    for (let i = 0; i < 100 && selected.length === 0; i++) {
      selected = speculator.select([task]);
      if (!selected.length) await sleep(10);
    }
    expect(selected).toEqual(['m-1']);
    await sleep(20);
    expect(speculator.select([{ ...task, speculationRequested: true }])).toEqual([]);
    speculator.clearAttempts('m-1');
    expect(speculator.duration('m-1', 1)).toBeUndefined();
    speculator.close();
    expect(speculator.select([task])).toEqual([]);
  } finally { await reporter.close(); speculator.close(); await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('lets the master and the client remove the publication marker at the same time', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-marker-'));
  const directory = new Path(root), fs = FileSystem.get(directory, new YarnConfiguration());
  const output = new Path(directory, 'output'), staging = new Path(directory, 'staging');
  try {
    await fs.mkdirs(output);
    const create = vi.spyOn(fs, 'create');
    await markPublication(fs, output, staging);
    // A temporary file left by a crash must not end up in the published output.
    expect(create.mock.calls.map(([path]) => path.getParent().getName())).toEqual(['staging.tasks']);

    const { open, delete: remove } = fs;
    for (const [name, original] of [['open', open], ['delete', remove]]) {
      const marker = vi.spyOn(fs, name).mockImplementationOnce(async function (path, ...args) {
        await remove.call(fs, path);
        return original === open ? open.call(fs, path, ...args) : Promise.reject(new FileNotFoundException(path.toString()));
      });
      await removePublicationMarker(fs, output, staging);
      expect(marker).toHaveBeenCalled();
      marker.mockRestore();
      expect(await publicationMatches(fs, output, staging)).toBe(false);
      await markPublication(fs, output, staging);
    }
    const denied = vi.spyOn(fs, 'delete').mockRejectedValue(new Error('Permission denied'));
    await expect(removePublicationMarker(fs, output, staging)).rejects.toThrow('Permission denied');
    denied.mockRestore();
  } finally { vi.restoreAllMocks(); await fs.close(); await rm(root, { recursive: true, force: true }); }
});
