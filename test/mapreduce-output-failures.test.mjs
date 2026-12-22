import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { FileInputFormat, FileOutputFormat, Job, TextOutputFormat } from '../src/mapreduce/index.js';

async function withJob(format, name, check) {
  const root = await mkdtemp(join(tmpdir(), 'mr-output-failure-'));
  const input = join(root, 'input'), output = join(root, 'output');
  try {
    await writeFile(input, 'one\n');
    const configuration = new YarnConfiguration();
    configuration.setInt('mapreduce.map.maxattempts', 1);
    const job = Job.getInstance(configuration).setNumReduceTasks(0)
      .registerClass(`test.${name}`, 'outputFormat', format).setOutputFormatClass(format);
    FileInputFormat.setInputPaths(job, input);
    FileOutputFormat.setOutputPath(job, output);
    await check({ job, root, output });
  } finally { await rm(root, { recursive: true, force: true }); }
}

it('preserves both errors when job commit and abort fail', async () => {
  const commitError = new Error('commit failed'), abortError = new Error('abort failed');
  const states = [];
  class FailingCommitFormat extends TextOutputFormat {
    getOutputCommitter(context) {
      const committer = super.getOutputCommitter(context);
      const abort = committer.abortJob.bind(committer);
      committer.commitJob = async () => { throw commitError; };
      committer.abortJob = async (jobContext, state) => {
        states.push(state);
        await abort(jobContext, state);
        throw abortError;
      };
      return committer;
    }
  }
  await withJob(FailingCommitFormat, 'FailingCommitFormat', async ({ job, root }) => {
    const failure = await job.waitForCompletion().catch(error => error);
    expect(failure).toBeInstanceOf(AggregateError);
    expect(failure.errors).toEqual([commitError, abortError]);
    expect(states).toEqual(['FAILED']);
    expect(await readdir(root)).toEqual(['input']);
  });
});

it('preserves an output directory created while a job is running', async () => {
  const events = [];
  class RacingFormat extends TextOutputFormat {
    getOutputCommitter(context) {
      const committer = super.getOutputCommitter(context);
      const commit = committer.commitJob.bind(committer);
      committer.commitJob = async jobContext => {
        await commit(jobContext);
        const output = context.getConfiguration().get('test.destination');
        await mkdir(output);
        await writeFile(join(output, 'owner'), 'another job');
        events.push('created');
      };
      return committer;
    }
  }
  await withJob(RacingFormat, 'RacingFormat', async ({ job, root, output }) => {
    job.getConfiguration().set('test.destination', output);
    await expect(job.waitForCompletion()).rejects.toThrow(/already exists/);
    expect(events).toEqual(['created']);
    expect(await readdir(root)).toEqual(['input', 'output']);
    expect(await readFile(join(output, 'owner'), 'utf8')).toBe('another job');
  });
});

it.each([true, false])('closes the writer after an output failure, write fails %s', async writeFails => {
  const writeError = new Error('write failed'), closeError = new Error('close failed');
  let closes = 0;
  class FailingWriterFormat extends TextOutputFormat {
    async getRecordWriter() {
      return {
        async write() { if (writeFails) throw writeError; },
        async close() { closes++; throw closeError; },
      };
    }
  }
  await withJob(FailingWriterFormat, `FailingWriterFormat${writeFails}`, async ({ job, root }) => {
    await expect(job.waitForCompletion()).rejects.toBe(writeFails ? writeError : closeError);
    expect(closes).toBe(1);
    expect(await readdir(root)).toEqual(['input']);
  });
});
