import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, expect, it, vi } from 'vitest';
import { RawLocalFileSystem } from '../src/common/fs/index.js';
import { FileInputFormat, FileOutputFormat, Job } from '../src/mapreduce/index.js';

const roots = [];
afterEach(async () => {
  vi.restoreAllMocks();
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })));
});
async function fixture() {
  const root = await mkdtemp(join(tmpdir(), 'mr-local-setup-'));
  roots.push(root);
  const input = join(root, 'input'), output = join(root, 'output');
  await writeFile(input, 'one\n');
  const job = Job.getInstance().setNumReduceTasks(0);
  FileInputFormat.setInputPaths(job, input);
  FileOutputFormat.setOutputPath(job, output);
  return { root, input, output, job };
}

it('validates local framework, input paths and reducer counts before creating output', async () => {
  const { root, output, job } = await fixture();
  job.getConfiguration().set('mapreduce.framework.name', 'yarn');
  await expect(job.runLocal()).rejects.toThrow(/not available locally/);
  job.getConfiguration().set('mapreduce.framework.name', 'local');
  job.setNumReduceTasks(-1);
  await expect(job.runLocal()).rejects.toThrow(/reduce tasks must be nonnegative/);
  job.setNumReduceTasks(0);
  FileInputFormat.setInputPaths(job);
  await expect(job.runLocal()).rejects.toThrow(/No MapReduce input paths/);
  expect(await readdir(root)).toEqual(['input']);
});

it.each(['parent', 'staging'])('cleans up when creating the %s output directory fails', async phase => {
  const { root, output, job } = await fixture();
  const original = RawLocalFileSystem.prototype.mkdirs;
  vi.spyOn(RawLocalFileSystem.prototype, 'mkdirs').mockImplementation(function (path, ...args) {
    const isStage = path.getName().startsWith('.output.');
    if ((phase === 'staging' && isStage) || (phase === 'parent' && path.toUri().path === root)) return Promise.resolve(false);
    return original.call(this, path, ...args);
  });
  await expect(job.runLocal()).rejects.toThrow(phase === 'parent' ? /output parent/ : /temporary output/);
  expect(await readdir(root)).toEqual(['input']);
});

it.each(['failed rename', 'concurrent directory'])('handles %s during final output publication', async failure => {
  const { root, output, job } = await fixture();
  const original = RawLocalFileSystem.prototype.rename;
  vi.spyOn(RawLocalFileSystem.prototype, 'rename').mockImplementation(async function (source, destination) {
    if (destination.toUri().path === output && source.getName().startsWith('.output.')) {
      if (failure === 'failed rename') return false;
      await mkdir(output);
      await writeFile(join(output, 'owner'), 'other job');
    }
    return original.call(this, source, destination);
  });
  await expect(job.runLocal()).rejects.toThrow(failure === 'failed rename' ? /Could not commit/ : /already exists/);
  if (failure === 'concurrent directory') {
    expect(await readdir(output)).toEqual(['owner']);
    expect(await readFile(join(output, 'owner'), 'utf8')).toBe('other job');
    expect((await readdir(root)).sort()).toEqual(['input', 'output']);
  } else expect(await readdir(root)).toEqual(['input']);
});
