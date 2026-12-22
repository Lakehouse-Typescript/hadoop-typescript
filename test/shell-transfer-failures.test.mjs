import { mkdtemp, mkdir, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable, Writable } from 'node:stream';
import { expect, it, vi } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { CommandContext } from '../src/shell/command-context.js';
import { commands } from '../src/shell/commands.js';
import { FileSystemPool } from '../src/shell/common.js';
import { moveToTrash } from '../src/shell/trash.js';

function output() {
  const chunks = [];
  const stream = new Writable({ write(chunk, _encoding, callback) { chunks.push(Buffer.from(chunk)); callback(); } });
  return { stream, text: () => Buffer.concat(chunks).toString() };
}

it('reports transfer conflicts and keeps sources when deletion fails', async () => {
  const root = await mkdtemp(join(tmpdir(), 'shell-transfer-failures-'));
  const pool = new FileSystemPool(new Configuration());
  const stdout = output(), stderr = output();
  const io = { stdin: Readable.from([]), stdout: stdout.stream, stderr: stderr.stream };
  const run = async (command, ...args) => {
    const context = new CommandContext(command, pool, io, undefined);
    await commands.get(command).run(context, args);
    return context.errors;
  };
  const first = join(root, 'first'), second = join(root, 'second'), missing = join(root, 'missing');
  try {
    await writeFile(first, 'first');
    await writeFile(second, 'second');
    await expect(run('-cp', first, second, missing)).rejects.toThrow(/existing directory/);
    await expect(run('-mv', first, second, missing)).rejects.toThrow(/existing directory/);
    expect(await run('-mv', first, second)).toBe(1);
    expect(await run('-mv', missing, join(root, 'other'))).toBe(1);
    expect(stderr.text()).toMatch(/Destination already exists/);
    expect(await readFile(first, 'utf8')).toBe('first');
    expect(await readFile(second, 'utf8')).toBe('second');

    const fs = pool.location(first).fs;
    const deletion = vi.spyOn(fs, 'delete').mockResolvedValue(false);
    try {
      expect(await run('-moveFromLocal', first, join(root, 'copy'))).toBe(1);
      expect(await readFile(join(root, 'copy'), 'utf8')).toBe('first');
      expect(await readFile(first, 'utf8')).toBe('first');
      expect(await run('-rm', '-skipTrash', first)).toBe(1);
      expect(await run('-rm', '-f', '-skipTrash', first)).toBe(0);
    } finally { deletion.mockRestore(); }
    expect(stderr.text()).toMatch(/could not remove source/);
  } finally { await pool.close(); await rm(root, { recursive: true, force: true }); }
});

it('prints recursive stats and moves deleted files to the configured trash', async () => {
  const root = await mkdtemp(join(tmpdir(), 'shell-trash-command-'));
  vi.stubEnv('HOME', root);
  const configuration = new Configuration();
  configuration.set('fs.trash.interval', '1');
  const pool = new FileSystemPool(configuration);
  const stdout = output(), stderr = output();
  const io = { stdin: Readable.from([]), stdout: stdout.stream, stderr: stderr.stream };
  const tree = join(root, 'tree'), file = join(tree, 'file');
  try {
    await mkdir(tree);
    await writeFile(file, 'data');
    await symlink('file', join(tree, 'link'));
    const stat = new CommandContext('-stat', pool, io, undefined);
    await commands.get('-stat').run(stat, ['-R', '%n:%F', tree]);
    expect(stdout.text()).toContain('tree:directory');
    expect(stdout.text()).toContain('file:regular file');
    expect(stdout.text()).toContain('link:symlink');
    const remove = new CommandContext('-rm', pool, io, undefined);
    await commands.get('-rm').run(remove, [file]);
    expect(remove.errors).toBe(0);
    expect(stdout.text()).toMatch(/Moved: .* to trash at:/);

    await writeFile(file, 'again');
    const source = pool.location(file);
    const mkdirs = vi.spyOn(source.fs, 'mkdirs').mockResolvedValue(false);
    try { await expect(moveToTrash(pool, source)).rejects.toThrow(/create trash directory/); }
    finally { mkdirs.mockRestore(); }
    const rename = vi.spyOn(source.fs, 'rename').mockResolvedValue(false);
    try { await expect(moveToTrash(pool, source)).rejects.toThrow(/move path to trash/); }
    finally { rename.mockRestore(); }
    expect(await readFile(file, 'utf8')).toBe('again');
  } finally { await pool.close(); vi.unstubAllEnvs(); await rm(root, { recursive: true, force: true }); }
});
