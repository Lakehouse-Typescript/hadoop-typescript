import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Writable } from 'node:stream';
import { deflateSync, gzipSync } from 'node:zlib';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { FileSystem, Path } from '../src/common/fs/index.js';
import { BytesWritable, DoubleWritable, SequenceFileWriter, Text } from '../src/common/io/index.js';
import { formatJavaDouble, formatJavaFloat } from '../src/common/java-number.js';
import { FsShell } from '../src/shell/fs-shell.js';

// Written by avsc with a deflate codec. The expected text below was recorded from Java Hadoop 3.5.0.
const avroFile = 'T2JqAQQWYXZyby5zY2hlbWGOBnsibmFtZSI6InguUiIsInR5cGUiOiJyZWNvcmQiLCJmaWVsZHMiOlt7Im5hbWUiOiJsIiwidHlwZSI6ImxvbmcifSx7Im5hbWUiOiJkIiwidHlwZSI6ImRvdWJsZSJ9LHsibmFtZSI6ImYiLCJ0eXBlIjoiZmxvYXQifSx7Im5hbWUiOiJzIiwidHlwZSI6InN0cmluZyJ9LHsibmFtZSI6ImIiLCJ0eXBlIjoiYnl0ZXMifSx7Im5hbWUiOiJ1IiwidHlwZSI6WyJudWxsIiwibG9uZyIseyJuYW1lIjoieC5OIiwidHlwZSI6InJlY29yZCIsImZpZWxkcyI6W3sibmFtZSI6InEiLCJ0eXBlIjoiaW50In1dfV19LHsibmFtZSI6ImEiLCJ0eXBlIjp7InR5cGUiOiJhcnJheSIsIml0ZW1zIjoiYm9vbGVhbiJ9fSx7Im5hbWUiOiJtIiwidHlwZSI6eyJ0eXBlIjoibWFwIiwidmFsdWVzIjoiaW50In19XX0UYXZyby5jb2RlYw5kZWZsYXRlAAcHBwcHBwcHBwcHBwcHBwcGogFragADBQYw+GB/9swZW5nDK5XkY0oNDAzTPsyf0cDC8J+BhZGBgYkpm4nhPwwwBrx/dO2JlLcLA8OBegYGJi4GOGj4ySQawFTBkpjEwsfAAAAHBwcHBwcHBwcHBwcHBwcH';

let root, configuration;

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), 'shell-read-'));
  configuration = new Configuration().set('fs.defaultFS', 'file:///');
});

afterEach(async () => {
  vi.unstubAllEnvs();
  await rm(root, { recursive: true, force: true });
});

async function run(...args) {
  const streams = [[], []];
  const [stdout, stderr] = streams.map((chunks) => new Writable({
    write(chunk, _encoding, callback) { chunks.push(Buffer.from(chunk)); callback(); },
  }));
  const code = await new FsShell(configuration, { stdout, stderr }).run(args);
  const [out, err] = streams.map((chunks) => Buffer.concat(chunks).toString().replaceAll(root, '@'));
  return { code, out, err };
}

it('finds files by name and prints every match', async () => {
  await mkdir(join(root, 'd/sub'), { recursive: true });
  for (const name of ['d/one', 'd/two', 'd/sub/Three']) await writeFile(join(root, name), '');
  const dir = join(root, 'd');
  expect((await run('-find', dir)).out).toBe('@/d\n@/d/one\n@/d/sub\n@/d/sub/Three\n@/d/two\n');
  expect((await run('-find', dir, '-name', 't*')).out).toBe('@/d/two\n');
  expect((await run('-find', dir, '-iname', 'T*', '-print0')).out).toBe('@/d/sub/Three\0@/d/two\0');
  expect((await run('-find', dir, '-name', '*o*', '-a', '-name', 't*', '-print')).out).toBe('@/d/two\n');
  expect(await run('-find', join(root, 'missing'))).toMatchObject({ code: 1, out: '' });
  for (const expression of [['-name'], ['-a', '-print'], ['-print', '-a'], ['-size', '1']]) {
    expect((await run('-find', dir, ...expression)).code, expression.join(' ')).toBe(2);
  }
});

it('writes compressed files as text', async () => {
  await writeFile(join(root, 'plain'), 'plain\n');
  await writeFile(join(root, 'x'), 'x');
  await writeFile(join(root, 'empty'), '');
  await writeFile(join(root, 'a.gz'), gzipSync('gzip\n'));
  await writeFile(join(root, 'unnamed'), gzipSync('magic\n'));
  await writeFile(join(root, 'a.deflate'), deflateSync('deflate\n'));
  const files = ['plain', 'x', 'empty', 'a.gz', 'unnamed', 'a.deflate'].map((name) => join(root, name));
  expect(await run('-text', ...files)).toEqual({ code: 0, out: 'plain\nxgzip\nmagic\ndeflate\n', err: '' });
  await writeFile(join(root, 'cut.gz'), gzipSync('x'.repeat(5000)).subarray(0, 20));
  expect((await run('-text', join(root, 'cut.gz'))).code).toBe(1);
  expect((await run('-text', root)).err).toContain('Is a directory');
});

it('writes SequenceFiles as text', async () => {
  const writer = new SequenceFileWriter({ keyClass: Text, valueClass: BytesWritable });
  writer.append(new Text('é'), new BytesWritable(Buffer.from([0, 37, 255])));
  writer.append(new Text('empty'), new BytesWritable());
  writer.close();
  await writeFile(join(root, 'bytes.seq'), writer.toBuffer());
  expect(await run('-text', join(root, 'bytes.seq'))).toEqual({ code: 0, out: 'é\t00 25 ff\nempty\t\n', err: '' });
  const doubles = new SequenceFileWriter({ keyClass: DoubleWritable, valueClass: Text });
  doubles.append(new DoubleWritable(1e7), new Text('x'));
  doubles.close();
  await writeFile(join(root, 'doubles.seq'), doubles.toBuffer());
  expect((await run('-text', join(root, 'doubles.seq'))).out).toBe('1.0E7\tx\n');
});

it('writes Avro files as the JSON that Java prints', async () => {
  await writeFile(join(root, 'data.avro'), Buffer.from(avroFile, 'base64'));
  expect(await run('-text', join(root, 'data.avro'))).toEqual({
    code: 0,
    out: [
      String.raw`{"l":9007199254740993,"d":1.0,"f":0.1,"s":"é\"\u001F\\u001f\uD83D\uDE00","b":"\u0000ÿ","u":null,"a":[true,false],"m":{"k":1}}`,
      '{"l":-9223372036854775808,"d":1.0E21,"f":"NaN","s":"","b":"","u":{"long":5},"a":[],"m":{}}',
      '{"l":0,"d":-0.0,"f":1.0E10,"s":"x","b":"ab","u":{"x.N":{"q":7}},"a":[],"m":{}}',
      '',
    ].join('\n'),
    err: '',
  });
});

it('formats numbers as Java does, including ties and powers of two', () => {
  const doubles = [[0, '0.0'], [-0, '-0.0'], [1e-3, '0.001'], [9.99e-4, '9.99E-4'], [9999999, '9999999.0'], [1e7, '1.0E7'],
    [5e-324, '4.9E-324'], [NaN, 'NaN'], [-Infinity, '-Infinity'], [562949953421312.25, '5.629499534213122E14']];
  for (const [value, text] of doubles) expect(formatJavaDouble(value)).toBe(text);
  const floats = [[0.1, '0.1'], [1285714.25, '1285714.2'], [-1407956.25, '-1407956.2'], [2 ** -149, '1.4E-45'],
    [2 ** -96, '1.2621775E-29'], [2 ** 90, '1.2379401E27'], [16777216, '1.6777216E7']];
  for (const [value, text] of floats) expect(formatJavaFloat(value)).toBe(text);
});

it('expands braces that contain a path separator', async () => {
  for (const name of ['a/b/f', 'c/f', 'c/g']) {
    await mkdir(join(root, name, '..'), { recursive: true });
    await writeFile(join(root, name), name);
  }
  expect((await run('-ls', '-C', join(root, '{a/b,c}/f'))).out).toBe('@/a/b/f\n@/c/f\n');
  expect((await run('-cat', join(root, '{a/b}/f'))).out).toBe('a/b/f');
  expect((await run('-cat', join(root, '{a/{b,x},c}/{f,g}'))).out).toBe('a/b/fc/fc/g');
  expect((await run('-ls', join(root, '{a/x,missing/y}'))).code).toBe(1);
  const fs = FileSystem.get(new Path('file:///').toUri(), configuration);
  const glob = async (pattern) => (await fs.globStatus(new Path(join(root, pattern))))?.map((status) => status.getPath().getName());
  expect(await glob('{a/b,c}/*')).toEqual(['f', 'f', 'g']);
  expect(await glob('{a/b}/f')).toEqual(['f']);
  expect(await glob('{a/x,missing/y}')).toEqual([]);
  await writeFile(join(root, 'plain'), '');
  expect(await glob('*/f')).toEqual(['f']);
});

it('shows paths given as URIs with their slashes', async () => {
  await writeFile(join(root, 'f'), 'x');
  for (const argument of ['file:' + root, 'file://' + root, 'file:' + root + '/*']) {
    expect((await run('-ls', '-C', argument)).out, argument).toBe('file://@/f\n');
  }
  expect((await run('-find', 'file:' + root)).out).toBe('file://@\nfile://@/f\n');
  expect((await run('-ls', '-C', root)).out).toBe('@/f\n');
});

it('refuses to copy into a missing parent directory', async () => {
  const source = join(root, 'source');
  await writeFile(source, 'data');
  for (const command of ['-cp', '-put', '-get']) {
    const result = await run(command, source, join(root, 'missing/target'));
    expect(result.code, command).toBe(1);
    expect(result.err).toContain('No such file or directory');
  }
  expect(await readdir(root)).toEqual(['source']);
  expect((await run('-cp', source, join(root, 'copy'))).code).toBe(0);
  expect(await readFile(join(root, 'copy'), 'utf8')).toBe('data');
});

it('expires trash checkpoints and checkpoints the current trash', async () => {
  vi.stubEnv('HOME', root);
  const trash = join(root, '.Trash');
  const seed = async () => {
    for (const name of ['Current/x', '200102030405/x', '2001020304/x', '200102030405-3/x', '991231000000/x', 'keep']) {
      await mkdir(join(trash, name), { recursive: true });
    }
  };
  await seed();
  configuration.set('fs.trash.interval', '60');
  expect(await run('-expunge')).toEqual({ code: 0, out: '', err: '' });
  const [checkpoint, ...rest] = await readdir(trash);
  expect(checkpoint).toMatch(/^\d{12}$/);
  expect(rest).toEqual(['keep']);
  await seed();
  expect((await run('-expunge')).code).toBe(0);
  expect(await readdir(trash)).toHaveLength(3);
  await seed();
  expect((await run('-expunge', '-immediate', '-fs', 'file:///')).code).toBe(0);
  expect(await readdir(trash)).toEqual(['keep']);
  expect((await run('-expunge', 'extra')).code).toBe(2);
});

it('prints sizes, replication and truncation as Java does', async () => {
  await mkdir(join(root, 'd'));
  await writeFile(join(root, 'd/big'), 'x'.repeat(5000));
  await writeFile(join(root, 'd/small'), 'abc');
  expect((await run('-du', join(root, 'd'))).out).toBe('5000  5000  @/d/big\n3     3     @/d/small\n');
  expect((await run('-setrep', '3', join(root, 'd'))).out)
    .toBe('Replication 3 set: @/d/big\nReplication 3 set: @/d/small\n');
  expect((await run('-truncate', '2', join(root, 'd/small'))).out).toBe('Truncated @/d/small to length: 2\n');
});
