import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { gunzipSync, inflateSync } from 'node:zlib';
import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { Path, RawLocalFileSystem } from '../src/common/fs/index.js';
import { DefaultCodec, GzipCodec, NullWritable, Text } from '../src/common/io/index.js';
import { JobID, TaskID, TaskAttemptID, TaskType } from '../src/mapreduce/ids.js';
import { LocalTaskAttemptContext } from '../src/mapreduce/local-job-runner.js';
import { FileOutputCommitter, FILE_OUTPUT_COMMITTER_ALGORITHM_VERSION,
  FILE_OUTPUT_COMMITTER_APPLICATION_ATTEMPT_ID, FILE_OUTPUT_COMMITTER_TASK_CLEANUP_ENABLED } from '../src/mapreduce/output/file-output-committer.js';
import { TextOutputFormat, FILE_OUTPUT_COMPRESS, FILE_OUTPUT_COMPRESS_CODEC,
  TEXT_OUTPUT_FORMAT_SEPARATOR } from '../src/mapreduce/output/text-output-format.js';

const localPath = name => new Path(pathToFileURL(name));

it('writes nullable text records with configured separators and compression', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-output-'));
  const fs = new RawLocalFileSystem(), format = new TextOutputFormat();
  try {
    for (const [codec, suffix, decompress] of [
      [undefined, '', bytes => bytes], [GzipCodec.JAVA_CLASS_NAME, '.gz', gunzipSync],
      [DefaultCodec.JAVA_CLASS_NAME, '.deflate', inflateSync],
    ]) {
      const conf = new Configuration();
      conf.set(TEXT_OUTPUT_FORMAT_SEPARATOR, ' | ');
      if (codec) { conf.setBoolean(FILE_OUTPUT_COMPRESS, true); conf.set(FILE_OUTPUT_COMPRESS_CODEC, codec); }
      const name = join(root, codec ? suffix.slice(1) : 'plain');
      const writer = await format.getRecordWriter(fs, localPath(name), conf);
      await writer.write(new Text('key'), new Text('value'));
      await writer.write(null, 'value only');
      await writer.write('key only', NullWritable.get());
      await writer.write(undefined, null);
      await writer.write(17, false);
      await writer.close();
      expect(decompress(await readFile(name + suffix)).toString()).toBe('key | value\nvalue only\nkey only\n17 | false\n');
    }
    const invalid = new Configuration();
    invalid.setBoolean(FILE_OUTPUT_COMPRESS, true); invalid.set(FILE_OUTPUT_COMPRESS_CODEC, 'missing.Codec');
    await expect(format.getRecordWriter(fs, localPath(join(root, 'invalid')), invalid)).rejects.toThrow(/not registered/);
    invalid.set(FILE_OUTPUT_COMPRESS_CODEC, GzipCodec.JAVA_CLASS_NAME); invalid.set('zlib.compress.level', 'INVALID');
    await expect(format.getRecordWriter(fs, localPath(join(root, 'invalid')), invalid)).rejects.toThrow(/compression level/);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it.each([[1, 1], [1, 2], [2, 2]])('recovers committed output from algorithm %i to %i', async (oldVersion, newVersion) => {
  const root = await mkdtemp(join(tmpdir(), 'mr-committer-'));
  const fs = new RawLocalFileSystem(), conf = new Configuration();
  const output = localPath(join(root, 'out'));
  const task = new TaskID(new JobID('123', 1), TaskType.MAP, 0);
  const context = new LocalTaskAttemptContext(conf, new TaskAttemptID(task, 0));
  const write = async (path, data) => { const stream = await fs.create(path); await stream.write(data); await stream.close(); };
  try {
    conf.setInt(FILE_OUTPUT_COMMITTER_ALGORITHM_VERSION, oldVersion);
    conf.setInt(FILE_OUTPUT_COMMITTER_APPLICATION_ATTEMPT_ID, 1);
    conf.setBoolean(FILE_OUTPUT_COMMITTER_TASK_CLEANUP_ENABLED, true);
    const first = new FileOutputCommitter(fs, output, conf);
    await first.setupJob(context); await first.setupTask(context);
    expect(await first.needsTaskCommit(context)).toBe(false);
    const work = first.getWorkPath(context);
    await fs.mkdirs(new Path(work, 'nested'));
    await write(new Path(work, 'nested/part-0'), 'first');
    expect(await first.needsTaskCommit(context)).toBe(true);
    await first.commitTask(context);
    expect(first.isRecoverySupported(context)).toBe(true);
    expect(first.isCommitJobRepeatable(context)).toBe(oldVersion === 2);

    conf.setInt(FILE_OUTPUT_COMMITTER_ALGORITHM_VERSION, newVersion);
    conf.setInt(FILE_OUTPUT_COMMITTER_APPLICATION_ATTEMPT_ID, 2);
    const second = new FileOutputCommitter(fs, output, conf);
    await second.setupJob(context); await second.recoverTask(context);
    await second.commitJob(context);
    if (newVersion === 2) await second.commitJob(context);
    expect(await readFile(fileURLToPath(new Path(output, 'nested/part-0').toString()), 'utf8')).toBe('first');
    expect(await fs.exists(new Path(output, '_SUCCESS'))).toBe(true);
    expect(await fs.exists(new Path(output, '_temporary'))).toBe(false);
    await second.abortTask(context); await second.abortJob(context, 'KILLED');
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});
