import { expect, it, vi } from 'vitest';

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
