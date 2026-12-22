import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it, vi } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { FileSystem, Path } from '../src/common/fs/index.js';
import { Mapper } from '../src/mapreduce/index.js';
import { FileSplit } from '../src/mapreduce/input/file-split.js';
import { writeYarnJobSplits } from '../src/mapreduce/yarn-job-artifacts.js';
import { loadYarnJob, runYarnMapReduceTask } from '../src/mapreduce/yarn-task-runtime.js';

function manifestFor(root, overrides = {}) {
  return {
    version: 1, jobId: 'job_123_0001',
    configuration: [['fs.defaultFS', 'file:///'], ['mapreduce.map.speculative', 'false'],
      ['mapreduce.reduce.speculative', 'false']],
    outputStagingPath: pathToFileURL(join(root, 'output')).href,
    command: ['fixture'], localResources: '', taskResource: '', mapCount: 1, reduceCount: 1,
    ...overrides,
  };
}

it('loads registered job modules and validates task identities', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-task-module-'));
  try {
    const modulePath = join(root, 'job.mjs');
    await writeFile(modulePath, `export async function registerMapReduceClasses(registry) {
      await Promise.resolve();
      const Base = registry.getClass('org.apache.hadoop.mapreduce.Mapper', 'mapper');
      registry.register('example.Mapper', 'mapper', class extends Base {});
    }`);
    const manifest = manifestFor(root, { modulePath });
    const job = await loadYarnJob(manifest);
    expect(job.getClassRegistry().getClass('example.Mapper', 'mapper')).toBeDefined();
    const invalidModule = join(root, 'invalid.mjs');
    await writeFile(invalidModule, 'export const value = 1;');
    await expect(loadYarnJob({ ...manifest, modulePath: invalidModule })).rejects.toThrow(/registerMapReduceClasses/);
    const directory = new Path(pathToFileURL(root).href);
    for (const [kind, index, attempt, applicationAttempt] of [
      ['m', -1, 1, 1], ['m', 1, 1, 1], ['r', 0, 0, 1], ['r', 0, 1, 0],
    ]) {
      await expect(runYarnMapReduceTask(manifest, directory, kind, index, attempt, applicationAttempt))
        .rejects.toThrow(/Invalid MapReduce task identity/);
    }
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('cleans up a failed map-only task and rejects invalid shuffle selections', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-task-recovery-'));
  const directory = new Path(pathToFileURL(root).href);
  const config = new Configuration();
  config.set('fs.defaultFS', 'file:///');
  const fileSystem = FileSystem.get(directory, config);
  const input = join(root, 'input');
  const map = vi.spyOn(Mapper.prototype, 'map').mockImplementation(() => { throw new Error('Map failed'); });
  try {
    await writeFile(input, 'one\ntwo\n');
    await writeYarnJobSplits(fileSystem, directory, [new FileSplit(pathToFileURL(input).href, 0n, 8n)]);
    await expect(runYarnMapReduceTask(manifestFor(root, { reduceCount: 0 }), directory, 'm', 0, 1, 1))
      .rejects.toThrow('Map failed');
    map.mockRestore();

    const recovery = join(root, 'recovery', 'app-1');
    await mkdir(recovery, { recursive: true });
    const winners = join(recovery, 'map-winners.json');
    for (const invalid of [null, [null], [{ applicationAttempt: 2, attempt: 1 }]]) {
      await writeFile(winners, JSON.stringify(invalid));
      await expect(runYarnMapReduceTask(manifestFor(root), directory, 'r', 0, 1, 1))
        .rejects.toThrow(/Invalid map attempt selection/);
    }
    await writeFile(winners, JSON.stringify([{ applicationAttempt: 1, attempt: 1 }]));
    const task = join(root, 'tasks', 'app-1', 'm-0', 'attempt-1');
    await mkdir(task, { recursive: true });
    for (const metadata of [null, [null], [{ index: 0, partition: 1, length: 2 }]]) {
      await writeFile(join(task, 'segments.json'), JSON.stringify(metadata));
      await expect(runYarnMapReduceTask(manifestFor(root), directory, 'r', 0, 1, 1))
        .rejects.toThrow(/Invalid map output (metadata|segment)/);
    }
    expect(await readFile(input, 'utf8')).toBe('one\ntwo\n');
  } finally { map.mockRestore(); await rm(root, { recursive: true, force: true }); }
});
