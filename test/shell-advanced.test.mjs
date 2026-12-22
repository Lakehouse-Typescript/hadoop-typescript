import { mkdtemp, mkdir, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable, Writable } from 'node:stream';
import { afterEach, expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsShell } from '../src/shell/fs-shell.js';

const roots = [];
afterEach(async () => { await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))); });

async function fixture(stdin = []) {
  const root = await mkdtemp(join(tmpdir(), 'hadoop-shell-advanced-'));
  roots.push(root);
  const capture = () => {
    const chunks = [];
    return {
      stream: new Writable({ write(chunk, _encoding, callback) { chunks.push(Buffer.from(chunk)); callback(); } }),
      reset() { chunks.length = 0; },
      text() { return Buffer.concat(chunks).toString(); },
    };
  };
  const stdout = capture(), stderr = capture();
  const shell = new FsShell(new HdfsConfiguration(), {
    stdout: stdout.stream, stderr: stderr.stream, stdin: Readable.from(stdin),
  });
  const run = async (...args) => {
    stdout.reset(); stderr.reset();
    return { code: await shell.run(args), out: stdout.text(), err: stderr.text() };
  };
  return { root, run };
}

it('appends local files or standard input and protects the destination', async () => {
  const { root, run } = await fixture(['from ', Buffer.from('stdin')]);
  const first = join(root, 'first'), second = join(root, 'second'), dest = join(root, 'dest');
  await writeFile(first, 'first');
  await writeFile(second, 'second');
  expect((await run('-appendToFile', first, second, dest)).code).toBe(0);
  expect((await run('-appendToFile', '-', dest)).code).toBe(0);
  expect(await readFile(dest, 'utf8')).toBe('firstsecondfrom stdin');
  expect((await run('-appendToFile', dest, dest)).err).toContain('itself');
  expect((await run('-appendToFile', first, root)).err).toContain('not a file');
  expect((await run('-appendToFile', root, dest)).code).toBe(1);
  expect((await run('-appendToFile', '-', first, dest)).code).toBe(2);
  expect(await readFile(dest, 'utf8')).toBe('firstsecondfrom stdin');
});

it('merges files in name order and handles empty files', async () => {
  const { root, run } = await fixture();
  const dir = join(root, 'parts'), dest = join(root, 'merged');
  await mkdir(dir);
  await mkdir(join(dir, 'subdir'));
  await writeFile(join(dir, 'b'), 'B');
  await writeFile(join(dir, 'a'), 'A');
  await writeFile(join(dir, 'empty'), '');
  expect((await run('-getmerge', '-nl', dir, dest)).code).toBe(0);
  expect(await readFile(dest, 'utf8')).toBe('A\nB\n\n');
  expect((await run('-getmerge', '-nl', '-skip-empty-file', dir, dest)).code).toBe(0);
  expect(await readFile(dest, 'utf8')).toBe('A\nB\n');
  expect((await run('-getmerge', join(dir, 'a'), join(dir, 'a'))).err).toContain('also a source');
  expect((await run('-getmerge', dir, dir)).err).toContain('directory');
});

it('updates timestamps and validates file operations', async () => {
  const { root, run } = await fixture();
  const file = join(root, 'file'), empty = join(root, 'empty');
  expect((await run('-touch', '-t', '20240101:123000', file)).code).toBe(0);
  const original = await stat(file);
  expect((await run('-touch', '-a', '-t', '20240202:123000', file)).code).toBe(0);
  const access = await stat(file);
  expect(access.mtimeMs).toBeCloseTo(original.mtimeMs, -1);
  expect(access.atimeMs).toBeGreaterThan(original.atimeMs);
  expect((await run('-touch', '-m', '-t', '20240303:123000', file)).code).toBe(0);
  expect((await stat(file)).mtimeMs).toBeGreaterThan(original.mtimeMs);
  expect((await run('-touch', '-c', empty)).code).toBe(0);
  expect((await run('-test', '-e', empty)).code).toBe(1);
  expect((await run('-touchz', empty)).code).toBe(0);
  await writeFile(file, 'abc');
  expect((await run('-touchz', file)).err).toContain('zero-length');
  expect((await run('-touchz', '-a', empty)).code).toBe(2);
  expect((await run('-truncate', '-w', '2', file)).code).toBe(0);
  expect(await readFile(file, 'utf8')).toBe('ab');
  expect((await run('-truncate', 'invalid', file)).code).toBe(2);
  expect((await run('-checksum', '-v', file)).out).toContain('BlockSize=');
  expect((await run('-checksum', root)).code).toBe(1);
});

it('concatenates and moves files while preserving source order', async () => {
  const { root, run } = await fixture();
  const target = join(root, 'target'), a = join(root, 'a'), b = join(root, 'b');
  await Promise.all([writeFile(target, 'T'), writeFile(a, 'A'), writeFile(b, 'B')]);
  expect((await run('-concat', target, b, a)).code).toBe(0);
  expect(await readFile(target, 'utf8')).toBe('TBA');
  expect((await run('-test', '-e', a)).code).toBe(1);
  expect((await run('-test', '-e', b)).code).toBe(1);
  expect((await run('-concat', target, target)).code).toBe(1);
  const dest = join(root, 'dest');
  expect((await run('-mkdir', '-p', dest)).code).toBe(0);
  expect((await run('-mv', target, dest)).code).toBe(0);
  expect(await readFile(join(dest, 'target'), 'utf8')).toBe('TBA');
  expect((await run('-setrep', '-R', '-w', '2', dest)).code).toBe(0);
  expect((await run('-setrep', '0', dest)).code).toBe(2);
});
