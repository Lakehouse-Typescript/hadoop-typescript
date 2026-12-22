import { mkdir, mkdtemp, readFile, rm, stat, symlink, utimes, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { Writable } from 'node:stream';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsShell } from '../src/shell/fs-shell.js';

function capture(onWrite = () => {}) {
  const chunks = [];
  return {
    stream: new Writable({ write(chunk, _encoding, callback) { chunks.push(Buffer.from(chunk)); onWrite(); callback(); } }),
    text: () => Buffer.concat(chunks).toString(),
    reset: () => { chunks.length = 0; },
  };
}

it('merges, truncates, concatenates and reports local files through the shell', async () => {
  const root = await mkdtemp(join(tmpdir(), 'shell-operations-'));
  const out = capture(), err = capture();
  const shell = new FsShell(new HdfsConfiguration(), { stdout: out.stream, stderr: err.stream });
  const run = async (args, expected = 0) => {
    out.reset(); err.reset();
    expect(await shell.run(args), args.join(' ') + ' ' + err.text()).toBe(expected);
    return out.text();
  };
  const dir = join(root, 'input'), first = join(dir, 'a'), second = join(dir, 'b'), empty = join(dir, 'empty');
  const merged = join(root, 'merged');
  try {
    await run(['-mkdir', '-p', dir]);
    await writeFile(first, 'alpha'); await writeFile(second, 'beta'); await writeFile(empty, '');
    await run(['-getmerge', '-nl', '-skip-empty-file', dir, merged]);
    expect(await readFile(merged, 'utf8')).toBe('alpha\nbeta\n');
    await run(['-getmerge', first, first], 1);
    expect(await run(['-checksum', '-v', merged])).toContain('BlockSize=');
    expect(await run(['-count', '-q', '-v', '-e', '-s', dir])).toContain('ERASURECODING_POLICY');
    expect(await run(['-count', '-u', '-v', '-t', 'ALL', dir])).toContain('SSD_QUOTA');
    expect(await run(['-du', '-x', '-h', dir])).toContain('input');
    expect(await run(['-ls', '-d', '-C', dir])).toContain('input');
    await run(['-chmod', '-R', '750', dir]);
    expect((await stat(first)).mode & 0o777).toBe(0o750);
    const ownership = await stat(first);
    await run(['-chown', String(ownership.uid) + ':' + String(ownership.gid), first]);
    await run(['-chgrp', String(ownership.gid), first]);
    await run(['-touch', '-a', '-t', '20240101:123000', first]);
    await run(['-touch', '-c', join(root, 'missing')]);
    await run(['-touchz', first], 1);
    await run(['-concat', first, second]);
    expect(await readFile(first, 'utf8')).toBe('alphabeta');
    await run(['-truncate', '5', first]);
    expect(await readFile(first, 'utf8')).toBe('alpha');
    await run(['-truncate', '-1', first], 2);
    await run(['-concat', first, first], 1);
    await run(['-rm', '-skipTrash', first, empty]);
    await run(['-rmdir', dir]);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('stops a following tail when its signal is cancelled', async () => {
  const root = await mkdtemp(join(tmpdir(), 'shell-tail-'));
  const file = join(root, 'log');
  const controller = new AbortController();
  const out = capture(() => setTimeout(() => controller.abort(), 10));
  const err = capture();
  const shell = new FsShell(new HdfsConfiguration(), { stdout: out.stream, stderr: err.stream, signal: controller.signal });
  try {
    await writeFile(file, 'x'.repeat(1200));
    expect(await shell.run(['-tail', '-f', file])).toBe(0);
    expect(out.text()).toBe('x'.repeat(1024));
  } finally { controller.abort(); await rm(root, { recursive: true, force: true }); }
});

it('sorts listings, traverses directories and handles directory removal', async () => {
  const root = await mkdtemp(join(tmpdir(), 'shell-listing-'));
  const out = capture(), err = capture(), config = new HdfsConfiguration();
  config.set('fs.viewfs.mounttable.default.link./mount', pathToFileURL(root).href);
  const shell = new FsShell(config, { stdout: out.stream, stderr: err.stream });
  const run = async (args, expected = 0) => {
    out.reset(); err.reset();
    expect(await shell.run(args), args.join(' ') + ' ' + err.text()).toBe(expected);
    return out.text();
  };
  try {
    const files = join(root, 'files');
    await mkdir(files);
    for (const [name, contents, time] of [['a', 'a', 100], ['b', 'bbbb', 200], ['c', 'cc', 300]]) {
      const file = join(files, name);
      await writeFile(file, contents);
      await utimes(file, time, time);
    }
    await symlink('a', join(files, 'link'));
    const names = text => text.trim().split('\n').map(path => basename(path));
    expect(names(await run(['-ls', '-C', '-S', files])).slice(0, 2)).toEqual(['b', 'c']);
    expect(names(await run(['-ls', '-C', '-t', '-u', '-r', files])).filter(name => name !== 'link')).toEqual(['a', 'b', 'c']);
    expect(await run(['-ls', '-R', '-C', root])).toContain(join(files, 'a'));
    expect(await run(['-lsr', '-C', root])).toBe(await run(['-ls', '-R', '-C', root]));
    expect(await run(['-dus', root])).toBe(await run(['-du', '-s', root]));
    expect(await run(['-ls', files])).toContain('Found 4 items');
    await run(['-ls', '-e', files], 1);
    await run(['-mkdir', '-p', files]);
    await run(['-mkdir', files], 1);
    await run(['-mkdir', join(root, 'missing', 'child')], 1);
    const empty = join(root, 'empty', 'child');
    await mkdir(empty, { recursive: true });
    await writeFile(join(root, 'empty', 'keep'), 'keep');
    await run(['-rmdir', '-p', '--ignore-fail-on-non-empty', empty]);
    expect((await stat(join(root, 'empty'))).isDirectory()).toBe(true);
    await run(['-rm', '-f', '-skipTrash', join(root, 'absent')]);
    await run(['-rm', '-skipTrash', files], 1);
    expect(await run(['-df', 'viewfs:///'])).toContain('Mounted on');
    await run(['-rmr', '-skipTrash', files]);
    await run(['-test', '-e', files], 1);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('changes permissions recursively without following child symlinks', async () => {
  const root = await mkdtemp(join(tmpdir(), 'shell-permissions-'));
  const tree = join(root, 'tree'), outside = join(root, 'outside');
  const out = capture(), err = capture();
  const shell = new FsShell(new HdfsConfiguration(), { stdout: out.stream, stderr: err.stream });
  try {
    await mkdir(join(tree, 'nested'), { recursive: true });
    await mkdir(outside);
    await writeFile(join(tree, 'nested', 'file'), 'inside');
    await writeFile(join(outside, 'file'), 'outside', { mode: 0o600 });
    await symlink(outside, join(tree, 'link'));
    expect(await shell.run(['-chmod', '-R', '750', tree]), err.text()).toBe(0);
    expect((await stat(join(tree, 'nested', 'file'))).mode & 0o777).toBe(0o750);
    expect((await stat(join(outside, 'file'))).mode & 0o777).toBe(0o600);
    expect(await shell.run(['-getfacl', '-R', tree]), err.text()).toBe(0);
    expect(out.text()).not.toContain('/link');
    expect(await shell.run(['-chmod', '640', join(tree, 'link', 'file')]), err.text()).toBe(0);
    expect((await stat(join(outside, 'file'))).mode & 0o777).toBe(0o640);
  } finally { await rm(root, { recursive: true, force: true }); }
});
