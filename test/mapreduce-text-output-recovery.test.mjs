import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { Path } from '../src/common/fs/index.js';
import { TextOutputFormat, FILE_OUTPUT_COMPRESS } from '../src/mapreduce/output/text-output-format.js';

function compressedConfiguration() {
  const configuration = new Configuration();
  configuration.setBoolean(FILE_OUTPUT_COMPRESS, true);
  return configuration;
}

it('closes the destination when compressed output fails', async () => {
  let closed = 0;
  const fs = { create: async () => ({
    write: async () => { throw new Error('destination write failed'); },
    close: async () => { closed += 1; },
  }) };
  const writer = await new TextOutputFormat().getRecordWriter(fs, new Path('/output'), compressedConfiguration());
  let writeFailure;
  try { await writer.write('key', 'value'); } catch (error) { writeFailure = error; }
  await expect(writer.close()).rejects.toThrow(/destination write failed/);
  if (writeFailure) expect(writeFailure.message).toMatch(/destination write failed/);
  expect(closed).toBe(1);
});

it('reports non-Error failures while closing compressed output', async () => {
  const fs = { create: async () => ({ write: async () => {}, close: async () => { throw 'destination close failed'; } }) };
  const writer = await new TextOutputFormat().getRecordWriter(fs, new Path('/output'), compressedConfiguration());
  await writer.write('key', 'value');
  await expect(writer.close()).rejects.toThrow(/destination close failed/);
});
