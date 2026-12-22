import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsNameNodeServer } from '../src/hdfs/index.js';

async function waitFor(check) {
  for (let i = 0; i < 300; i++) {
    if (check()) return;
    await sleep(10);
  }
  throw new Error('Storage policy command did not reach the expected state');
}

it('shows usage, reports configuration errors and shuts down the running service', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-sps-cli-'));
  const configuration = new HdfsConfiguration();
  configuration.set('user.name', userInfo().username);
  configuration.set('dfs.storage.policy.satisfier.mode', 'external');
  configuration.set('dfs.namenode.safemode.threshold-pct', '0');
  configuration.set('dfs.namenode.safemode.extension', '0');
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-sps-cli',
    host: '127.0.0.1', port: 0, configuration });
  const argv = process.argv;
  const exitCode = process.exitCode;
  const stdout = vi.spyOn(process.stdout, 'write').mockImplementation(() => true);
  const stderr = vi.spyOn(process.stderr, 'write').mockImplementation(() => true);
  const existing = new Set(process.listeners('SIGTERM'));
  try {
    process.argv = ['node', 'hadoop-sps', '--help'];
    await import('../src/shell/sps-cli.ts?help');
    expect(stdout).toHaveBeenCalledWith(expect.stringContaining('Usage: hadoop-sps'));
    process.argv = ['node', 'hadoop-sps', 'unexpected'];
    await import('../src/shell/sps-cli.ts?invalid');
    await waitFor(() => process.exitCode === 1);
    expect(stderr).toHaveBeenCalledWith(expect.stringContaining('Usage: hadoop-sps'));
    process.exitCode = undefined;
    process.argv = ['node', 'hadoop-sps'];
    await import('../src/shell/sps-cli.ts?filesystem');
    await waitFor(() => process.exitCode === 1);
    expect(stderr).toHaveBeenCalledWith(expect.stringContaining('HDFS default filesystem'));
    process.exitCode = undefined;

    await nn.listen();
    process.argv = ['node', 'hadoop-sps', '-fs', 'hdfs://127.0.0.1:' + nn.getAddress().port,
      '-Duser.name=' + userInfo().username];
    await import('../src/shell/sps-cli.ts?service');
    await waitFor(() => process.listeners('SIGTERM').some(listener => !existing.has(listener)));
    const stop = process.listeners('SIGTERM').find(listener => !existing.has(listener));
    stop();
    await waitFor(() => !process.listeners('SIGTERM').some(listener => !existing.has(listener)));
    expect(process.exitCode).toBeUndefined();
  } finally {
    process.argv = argv;
    process.exitCode = exitCode;
    stdout.mockRestore(); stderr.mockRestore();
    await nn.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
