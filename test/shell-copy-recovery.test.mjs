import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { FileSystemPool } from '../src/shell/common.js';
import { copyPath, writeDestination } from '../src/shell/copy.js';

it('expands nested globs, copies directories, and restores a failed replacement', async () => {
  const root = await mkdtemp(join(tmpdir(), 'shell-copy-recovery-'));
  const pool = new FileSystemPool(new Configuration({ loadDefaults: false }));
  const at = name => pool.location(join(root, name), true);
  const options = { overwrite: true, direct: false, preserve: 'pt' };
  try {
    await mkdir(join(root, 'input', 'nested'), { recursive: true });
    await writeFile(join(root, 'input', 'one.txt'), 'one');
    await writeFile(join(root, 'input', 'nested', 'two.txt'), 'two');
    expect((await pool.expand(join(root, 'input', '*', '*.txt'), true)).map(item => item.path.getName())).toEqual(['two.txt']);
    await expect(pool.expand(join(root, 'input', '*', 'missing'), true)).rejects.toThrow(/No matches/);
    const source = (await pool.expand(join(root, 'input'), true))[0];
    await copyPath(source, at('output'), options);
    expect(await readFile(join(root, 'output', 'nested', 'two.txt'), 'utf8')).toBe('two');
    await expect(copyPath(source, at('input/nested/copy'), options)).rejects.toThrow(/into itself/);
    await writeFile(join(root, 'destination'), 'original');
    const destination = at('destination');
    const rename = destination.fs.rename.bind(destination.fs);
    const spy = vi.spyOn(destination.fs, 'rename')
      .mockImplementationOnce(rename).mockResolvedValueOnce(false).mockImplementationOnce(rename);
    try {
      await expect(writeDestination(destination, options, async out => out.write('replacement'))).rejects.toThrow(/publish/);
      expect(await readFile(join(root, 'destination'), 'utf8')).toBe('original');
      expect((await readdir(root)).filter(name => name.includes('._'))).toEqual([]);
    } finally { spy.mockRestore(); }
  } finally { await pool.close(); await rm(root, { recursive: true, force: true }); }
});

it('keeps recoverable copies when publishing or removing a backup fails', async () => {
  const root = await mkdtemp(join(tmpdir(), 'shell-copy-backup-'));
  const pool = new FileSystemPool(new Configuration({ loadDefaults: false }));
  const at = name => pool.location(join(root, name), true);
  const options = { overwrite: true, direct: false, preserve: '' };
  const fs = at('destination').fs;
  const rename = fs.rename.bind(fs), remove = fs.delete.bind(fs);
  try {
    for (const failure of ['stage', 'restore', 'remove']) {
      const destination = at(failure);
      await writeFile(join(root, failure), 'original');
      const renaming = vi.spyOn(fs, 'rename').mockImplementation(async (source, target) => {
        if (failure === 'stage' && target.getName().includes('._BACKUP_')) return false;
        if (failure === 'restore' && /\._(?:COPYING|BACKUP)_/.test(source.getName())) return false;
        return rename(source, target);
      });
      const deleting = vi.spyOn(fs, 'delete').mockImplementation(async (path, recursive) => {
        if (failure === 'remove' && path.getName().includes('._BACKUP_')) return false;
        return remove(path, recursive);
      });
      try {
        const message = failure === 'stage' ? /stage existing/ : failure === 'restore'
          ? /original destination is at/ : /could not remove backup/;
        await expect(writeDestination(destination, options, out => out.write('replacement'))).rejects.toThrow(message);
      } finally { renaming.mockRestore(); deleting.mockRestore(); }
      const names = await readdir(root);
      const backup = names.find(name => name.startsWith(failure + '._BACKUP_'));
      expect(names.some(name => name.startsWith(failure + '._COPYING_'))).toBe(false);
      if (failure === 'stage') {
        expect(backup).toBeUndefined();
        expect(await readFile(join(root, failure), 'utf8')).toBe('original');
      } else {
        expect(await readFile(join(root, backup), 'utf8')).toBe('original');
        if (failure === 'remove') expect(await readFile(join(root, failure), 'utf8')).toBe('replacement');
        else expect(names).not.toContain(failure);
      }
    }
  } finally { await pool.close(); await rm(root, { recursive: true, force: true }); }
});
