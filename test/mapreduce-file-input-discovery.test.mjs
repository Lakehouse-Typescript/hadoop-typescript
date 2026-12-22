import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { gzipSync } from 'node:zlib';
import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { Path, RawLocalFileSystem } from '../src/common/fs/index.js';
import { MapReduceClassRegistry } from '../src/mapreduce/class-registry.js';
import { FileInputFormat, splitEscapedPaths } from '../src/mapreduce/input/file-input-format.js';
import { FileSplit } from '../src/mapreduce/input/file-split.js';
import { FILEINPUTFORMAT_INPUT_DIR_RECURSIVE, FILEINPUTFORMAT_NONRECURSIVE_IGNORE_SUBDIRS,
  FILEINPUTFORMAT_SPLIT_MAXSIZE, TextInputFormat } from '../src/mapreduce/input/text-input-format.js';
import { createRegisteredInputSplit } from '../src/mapreduce/split/input-split-factory.js';

it('round trips escaped input paths and appends paths to existing configuration', () => {
  const conf = new Configuration();
  FileInputFormat.addInputPath(conf, '/first,part');
  FileInputFormat.addInputPath(conf, new Path('/second'));
  expect(FileInputFormat.getInputPaths(conf).map(String)).toEqual(['/first,part', '/second']);
  FileInputFormat.setInputPaths(conf, '/third,part', '/fourth');
  expect(FileInputFormat.getInputPaths(conf).map(String)).toEqual(['/third,part', '/fourth']);
  expect(splitEscapedPaths('a\\,b,c\\\\d,tail\\')).toEqual(['a,b', 'c\\d', 'tail\\']);
});

it('discovers recursive, empty and compressed inputs and splits plain files', async () => {
  const root = await mkdtemp(join(tmpdir(), 'mr-discovery-'));
  const input = join(root, 'input');
  const conf = new Configuration();
  conf.set(FILEINPUTFORMAT_INPUT_DIR_RECURSIVE, 'true');
  conf.set(FILEINPUTFORMAT_SPLIT_MAXSIZE, '4');
  const fs = new RawLocalFileSystem(conf);
  try {
    await mkdir(join(input, 'nested'), { recursive: true });
    await writeFile(join(input, 'plain'), 'abcdefghijklm');
    await writeFile(join(input, 'nested', 'empty'), '');
    await writeFile(join(input, 'nested', 'data.gz'), gzipSync('compressed data'));
    await writeFile(join(input, '.hidden'), 'hidden');
    await writeFile(join(input, 'nested', 'ignored'), 'ignored');
    const format = new TextInputFormat({ configuration: conf, pathFilter: path => path.getName() !== 'ignored' });
    const splits = await format.getSplits(fs, [new Path(input)]);
    const byName = name => splits.filter(split => split.getPath().getName() === name);
    expect(byName('plain').map(split => [split.getStart(), split.getLength()]))
      .toEqual([[0n, 4n], [4n, 4n], [8n, 4n], [12n, 1n]]);
    expect(byName('empty').map(split => split.getLength())).toEqual([0n]);
    expect(byName('data.gz')).toHaveLength(1);
    expect(byName('.hidden')).toHaveLength(0); expect(byName('ignored')).toHaveLength(0);
    conf.set(FILEINPUTFORMAT_INPUT_DIR_RECURSIVE, 'false');
    conf.set(FILEINPUTFORMAT_NONRECURSIVE_IGNORE_SUBDIRS, 'true');
    const flat = await format.getSplits(fs, [new Path(input)]);
    expect(flat.every(split => split.getPath().getName() === 'plain')).toBe(true);
  } finally { await fs.close(); await rm(root, { recursive: true, force: true }); }
});

it('constructs configured split classes and reports invalid registrations', () => {
  const conf = new Configuration(), registry = new MapReduceClassRegistry(false);
  class ConfiguredSplit extends FileSplit { className = 'custom.Split'; setConf(value) { this.conf = value; } }
  class BrokenSplit { constructor() { throw new Error('construction failed'); } write() {} readFields() {} }
  class NotSplit { className = 'other'; write() {} readFields() {} }
  registry.register('custom.Split', 'writable', ConfiguredSplit);
  registry.register('broken.Split', 'writable', BrokenSplit);
  registry.register('invalid.Split', 'writable', NotSplit);
  expect(createRegisteredInputSplit(registry, 'custom.Split', conf).conf).toBe(conf);
  expect(() => createRegisteredInputSplit(registry, 'broken.Split')).toThrow(/no argument constructor/);
  expect(() => createRegisteredInputSplit(registry, 'invalid.Split')).toThrow(/not an input split/);
});
