import { mkdtemp, rm, readFile, writeFile, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable, Writable } from 'node:stream';
import { describe, expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsShell } from '../src/shell/fs-shell.js';

function capture() {
  const chunks = [];
  return { stream: new Writable({ write(chunk, _encoding, callback) { chunks.push(Buffer.from(chunk)); callback(); } }),
    text: () => Buffer.concat(chunks).toString(), reset: () => { chunks.length = 0; } };
}

describe('filesystem shell', () => {
  it('copies, lists, inspects, and removes local files', async () => {
    const root = await mkdtemp(join(tmpdir(), 'hadoop-shell-'));
    const out = capture(), err = capture();
    const shell = new FsShell(new HdfsConfiguration(), { stdout: out.stream, stderr: err.stream,
      stdin: Readable.from(['from stdin\n']) });
    const run = async (...args) => {
      out.reset(); err.reset();
      const code = await shell.run(args);
      return { code, out: out.text(), err: err.text() };
    };
    const dir = join(root, 'dir'), input = join(root, 'input'), target = join(dir, 'file');
    try {
      await writeFile(input, 'hello world\n');
      expect((await run('-mkdir', '-p', dir)).code).toBe(0);
      expect((await run('-put', input, target)).code).toBe(0);
      expect(await readFile(target, 'utf8')).toBe('hello world\n');
      expect((await run('-put', input, target)).code).toBe(1);
      expect((await run('-put', '-f', input, target)).code).toBe(0);
      expect((await run('-cat', target)).out).toBe('hello world\n');
      expect((await run('-ls', '-C', dir)).out).toContain('file');
      expect((await run('-ls', '-R', '-h', dir)).out).toContain('file');
      expect((await run('-stat', '%n:%b:%F:%%', target)).out).toBe('file:12:regular file:%\n');
      for (const [flag, path] of [['-d', dir], ['-e', target], ['-f', target], ['-s', target], ['-r', target], ['-w', target]]) {
        expect((await run('-test', flag, path)).code).toBe(0);
      }
      expect((await run('-test', '-z', target)).code).toBe(1);
      expect((await run('-test', '-e', join(root, 'missing'))).code).toBe(1);
      expect((await run('-touchz', join(dir, 'empty'))).code).toBe(0);
      expect((await run('-test', '-z', join(dir, 'empty'))).code).toBe(0);
      expect((await run('-touch', '-t', '20240101:123000', target)).code).toBe(0);
      expect((await run('-chmod', '640', target)).code).toBe(0);
      expect((await stat(target)).mode & 0o777).toBe(0o640);
      expect((await run('-du', '-s', '-h', '-v', dir)).out).toContain('FULL_PATH_NAME');
      expect((await run('-count', '-v', dir)).out).toContain('FILE_COUNT');
      expect((await run('-df', '-h', dir)).out).toContain('Filesystem');
      const copy = join(root, 'copy');
      expect((await run('-get', target, copy)).code).toBe(0);
      expect(await readFile(copy, 'utf8')).toBe('hello world\n');
      expect((await run('-mv', copy, join(root, 'moved'))).code).toBe(0);
      expect((await run('-head', target)).out).toBe('hello world\n');
      expect((await run('-tail', target)).out).toBe('hello world\n');
      expect((await run('-put', '-', join(dir, 'stdin'))).code).toBe(0);
      expect(await readFile(join(dir, 'stdin'), 'utf8')).toBe('from stdin\n');
      expect((await run('-appendToFile', input, target)).code).toBe(0);
      expect(await readFile(target, 'utf8')).toBe('hello world\nhello world\n');
      expect((await run('-rm', '-r', '-skipTrash', dir)).code).toBe(0);
      expect((await run('-rm', '-f', join(root, 'missing'))).code).toBe(0);
      expect((await run('-help', 'ls')).out).toContain('List files');
      expect((await run('-usage', 'mkdir')).out).toContain('mkdir');
      expect((await run('-unknown')).code).toBe(2);
      expect((await run('-mkdir')).code).toBe(2);
      expect((await run('-test', '-q', dir)).code).toBe(2);
      expect((await run('-touch', '-t', '20240231:000000', target)).code).toBe(2);
    } finally { await rm(root, { recursive: true, force: true }); }
  });
});
