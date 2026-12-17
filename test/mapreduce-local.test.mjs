import assert from 'node:assert/strict';
import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'vitest';
import { pathToFileURL } from 'node:url';
import { FileInputFormat, FileOutputFormat, Job } from '../src/mapreduce/index.js';

test('Local MapReduce runs map-only and reduce jobs', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hadoop-mr-smoke-'));
  try {
    const input = join(root, 'input');
    await mkdir(input);
    await writeFile(join(input, 'data.txt'), 'pear\napple\nplum\n');
    for (const reducers of [0, 1]) {
      const output = join(root, 'out' + reducers);
      const job = Job.getInstance(undefined, 'local-smoke').setNumReduceTasks(reducers);
      FileInputFormat.setInputPaths(job, pathToFileURL(input).href);
      FileOutputFormat.setOutputPath(job, pathToFileURL(output).href);
      assert.equal(await job.waitForCompletion(), true);
      const files = await readdir(output);
      assert.ok(files.includes('_SUCCESS'));
      const part = files.find((file) => file.startsWith('part-'));
      assert.ok(part);
      assert.equal(await readFile(join(output, part), 'utf8'), '0\tpear\n5\tapple\n11\tplum\n');
    }
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
