import { Writable } from 'node:stream';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { CacheAdmin } from '../src/shell/cache-admin.js';
import { EcAdmin } from '../src/shell/ec-admin.js';
import { FsShell } from '../src/shell/fs-shell.js';

it.each([['hadoop-fs', FsShell], ['hadoop-ec', EcAdmin], ['hadoop-cacheadmin', CacheAdmin]])(
  '%s prints usage for every help spelling', async (name, Command) => {
    for (const option of ['-help', '--help', '-h']) {
      let output = '';
      const stdout = new Writable({ write(chunk, _encoding, callback) { output += chunk; callback(); } });
      expect(await new Command(new HdfsConfiguration(), { stdout, stderr: stdout }).run([option])).toBe(0);
      expect(output).toContain('Usage: ' + name + ' -');
    }
  },
);

it('runs the filesystem and administration command entry points', async () => {
  const argv = process.argv, exitCode = process.exitCode;
  const listeners = new Set(process.stdout.listeners('error'));
  const stdout = vi.spyOn(process.stdout, 'write').mockImplementation((_chunk, callback) => {
    if (typeof callback === 'function') queueMicrotask(callback);
    return true;
  });
  try {
    for (const [name, load] of [
      ['hadoop-fs', () => import('../src/shell/cli.ts')],
      ['hadoop-cacheadmin', () => import('../src/shell/cache-cli.ts')],
      ['hadoop-ec', () => import('../src/shell/ec-cli.ts')],
    ]) {
      process.argv = ['node', name, '-help'];
      await load();
      expect(process.exitCode).toBe(0);
    }
    expect(stdout).toHaveBeenCalled();
    const handlers = process.stdout.listeners('error').filter(listener => !listeners.has(listener));
    expect(handlers).toHaveLength(3);
    for (const handler of handlers) {
      const error = new Error('output failed');
      expect(() => handler(error)).toThrow(error);
    }
  } finally {
    for (const listener of process.stdout.listeners('error')) {
      if (!listeners.has(listener)) process.stdout.removeListener('error', listener);
    }
    process.argv = argv;
    process.exitCode = exitCode;
    stdout.mockRestore();
  }
});
