import { EventEmitter } from 'node:events';
import { PassThrough } from 'node:stream';
import { mkdtemp, mkdir, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawn } from 'node:child_process';
import { describe, expect, it, vi } from 'vitest';
import { YarnLinuxContainerExecutor } from '../src/yarn/server/linux-container-executor.js';

const state = vi.hoisted(() => ({ processPresent: true, pid: 2147483647 }));
vi.mock('node:child_process', async original => ({ ...await original(), spawn: vi.fn() }));
vi.mock('node:fs/promises', async original => {
  const actual = await original();
  return { ...actual, chown: vi.fn(async () => {}), lchown: vi.fn(async () => {}),
    readFile: async (path, ...args) => {
      if (path === `/proc/${state.pid}/stat`) {
        if (!state.processPresent) throw Object.assign(new Error('Process exited'), { code: 'ENOENT' });
        const fields = Array(20).fill('0'); fields[0] = 'S'; fields[2] = String(state.pid); fields[19] = '12345';
        return `1 (container) ${fields.join(' ')}`;
      }
      return actual.readFile(path, ...args);
    } };
});

describe.skipIf(process.platform !== 'linux')('Linux container execution with a simulated OS process', () => {
  it('records launch state and recovers completed and running containers', async () => {
    const root = await mkdtemp(join(tmpdir(), 'yarn-executor-'));
    const uid = vi.spyOn(process, 'getuid').mockReturnValue(0);
    const kill = vi.spyOn(process, 'kill').mockImplementation(() => { throw Object.assign(new Error('Gone'), { code: 'ESRCH' }); });
    const child = Object.assign(new EventEmitter(), { pid: state.pid, stderr: new PassThrough(), unref: vi.fn() });
    vi.mocked(spawn).mockImplementation(() => { queueMicrotask(() => child.emit('spawn')); return child; });
    const input = { user: 'worker', workingDirectory: root, launchContextSpec: {
      commands: ['echo ready'], environment: { EXAMPLE: 'value' }, tokens: Buffer.from('credentials') },
      localizedResources: new Map(), preserveProcessOnNodeManagerExit: true,
      async onProcessStarted(recovery) {
        const { exitStatusPath } = JSON.parse(recovery);
        await writeFile(exitStatusPath, '7\n');
        setImmediate(() => { child.stderr.destroy(); child.emit('exit', 7, null); });
      } };
    const executor = new YarnLinuxContainerExecutor({ resolveIdentity: () => ({ uid: 1000, gid: 1000, supplementaryGroups: [10, 10] }),
      setprivPath: process.execPath, envPath: process.execPath, shellPath: process.execPath, terminationGracePeriodMs: 0 });
    try {
      await mkdir(join(root, 'resources')); await writeFile(join(root, 'resources', 'file'), 'data');
      await symlink('file', join(root, 'resources', 'link'));
      const execution = await executor.startContainer(input);
      const args = vi.mocked(spawn).mock.calls[0][1];
      expect(args).toContain('--groups=10'); expect(args).toContain('EXAMPLE=value');
      expect(child.unref).toHaveBeenCalledOnce();
      expect(await execution.completion).toEqual({ exitStatus: 7 });
      state.processPresent = false;
      const completed = await executor.recoverContainer(input, execution.recoveryState);
      expect(await completed.completion).toEqual({ exitStatus: 7 });
      state.processPresent = true;
      const running = await executor.recoverContainer(input, execution.recoveryState);
      state.processPresent = false;
      expect(await running.completion).toEqual({ exitStatus: 7 });
      await running.stop(); await execution.stop();
    } finally { state.processPresent = true; uid.mockRestore(); kill.mockRestore(); await rm(root, { recursive: true, force: true }); }
  });

  it('validates configuration and recovery metadata before launching', async () => {
    const uid = vi.spyOn(process, 'getuid').mockReturnValue(0);
    try {
      const resolveIdentity = () => ({ uid: 0, gid: 1000, supplementaryGroups: [] });
      expect(() => new YarnLinuxContainerExecutor({ resolveIdentity, setprivPath: 'relative' })).toThrow(RangeError);
      expect(() => new YarnLinuxContainerExecutor({ resolveIdentity, terminationGracePeriodMs: -1 })).toThrow(RangeError);
      const executor = new YarnLinuxContainerExecutor({ resolveIdentity });
      await expect(executor.startContainer({ user: 'worker' })).rejects.toThrow(/non-root/);
      await expect(executor.recoverContainer({}, undefined)).rejects.toThrow(/missing/);
      await expect(executor.recoverContainer({}, 'invalid')).rejects.toThrow(/JSON/);
      await expect(executor.recoverContainer({}, '{}')).rejects.toThrow(/format/);
      await expect(executor.recoverContainer({ workingDirectory: '/tmp' }, JSON.stringify({ version: 1,
        processId: state.pid, processGroupId: state.pid, startTimeTicks: '12345', exitStatusPath: '/elsewhere/status' })))
        .rejects.toThrow(/exit-status/);
    } finally { uid.mockRestore(); }
  });

  it('validates identity and working-directory settings before starting a process', async () => {
    const root = await mkdtemp(join(tmpdir(), 'yarn-executor-validation-'));
    const uid = vi.spyOn(process, 'getuid').mockReturnValue(0);
    const valid = { uid: 1000, gid: 1000, supplementaryGroups: [] };
    const input = { user: 'worker', workingDirectory: root, launchContextSpec: { commands: ['true'] }, localizedResources: new Map() };
    try {
      const resolveIdentity = () => valid;
      for (const options of [{ envPath: 'relative' }, { shellPath: 'relative' }, { maximumDiagnosticsBytes: -1 }]) {
        expect(() => new YarnLinuxContainerExecutor({ resolveIdentity, ...options })).toThrow(RangeError);
      }
      for (const [identity, message] of [
        [{ ...valid, gid: -1 }, /numeric GID/], [{ ...valid, supplementaryGroups: [-1] }, /supplementary groups/],
        [{ ...valid, homeDirectory: 'relative' }, /home directory/],
      ]) {
        const executor = new YarnLinuxContainerExecutor({ resolveIdentity: () => identity });
        await expect(executor.startContainer(input)).rejects.toThrow(message);
      }
      const executor = new YarnLinuxContainerExecutor({ resolveIdentity, setprivPath: process.execPath,
        envPath: process.execPath, shellPath: process.execPath });
      await writeFile(join(root, 'file'), 'data');
      await expect(executor.startContainer({ ...input, workingDirectory: join(root, 'file') })).rejects.toThrow(/real directory/);
      await expect(executor.startContainer({ ...input, launchContextSpec: { environment: { 'bad=name': 'value' } } }))
        .rejects.toThrow(/invalid variable/);
    } finally { uid.mockRestore(); await rm(root, { recursive: true, force: true }); }
  });

  it('finishes recovery when the process exits before its group is cleaned up', async () => {
    const root = await mkdtemp(join(tmpdir(), 'yarn-executor-recovery-'));
    const uid = vi.spyOn(process, 'getuid').mockReturnValue(0);
    const kill = vi.spyOn(process, 'kill').mockImplementation(() => true);
    const exitStatusPath = join(root, '.yarn-container-exit-status-fixture');
    const executor = new YarnLinuxContainerExecutor({ resolveIdentity: () => ({}), terminationGracePeriodMs: 0 });
    const recovery = JSON.stringify({ version: 1, processId: state.pid, processGroupId: state.pid,
      startTimeTicks: '12345', exitStatusPath });
    try {
      state.processPresent = false;
      await writeFile(exitStatusPath, '7\n');
      const execution = await executor.recoverContainer({ workingDirectory: root }, recovery);
      expect(await execution.completion).toMatchObject({ exitStatus: 7, diagnostics: /remaining processes were stopped/ });
      expect(kill).toHaveBeenCalledWith(-state.pid, 'SIGKILL');
      kill.mockImplementation(() => { throw Object.assign(new Error('Gone'), { code: 'ESRCH' }); });
      await writeFile(exitStatusPath, 'invalid');
      await expect(executor.recoverContainer({ workingDirectory: root }, recovery)).rejects.toThrow(/no longer running/);
    } finally { state.processPresent = true; uid.mockRestore(); kill.mockRestore(); await rm(root, { recursive: true, force: true }); }
  });

  it('completes when the process exits although a background process still holds its error output', async () => {
    const root = await mkdtemp(join(tmpdir(), 'yarn-executor-background-'));
    const uid = vi.spyOn(process, 'getuid').mockReturnValue(0);
    const kill = vi.spyOn(process, 'kill').mockImplementation(() => { throw Object.assign(new Error('Gone'), { code: 'ESRCH' }); });
    // The stream never ends, as when a daemon started by the container inherited it, so 'close' is never emitted.
    const child = Object.assign(new EventEmitter(), { pid: state.pid, stderr: new PassThrough() });
    vi.mocked(spawn).mockImplementationOnce(() => { queueMicrotask(() => child.emit('spawn')); return child; });
    const executor = new YarnLinuxContainerExecutor({ resolveIdentity: () => ({ uid: 1000, gid: 1000, supplementaryGroups: [] }),
      setprivPath: process.execPath, envPath: process.execPath, shellPath: process.execPath, terminationGracePeriodMs: 0 });
    try {
      const execution = await executor.startContainer({ user: 'worker', workingDirectory: root,
        launchContextSpec: { commands: ['daemon &'] }, localizedResources: new Map() });
      child.stderr.write('started');
      child.emit('exit', 0, null);
      expect(await execution.completion).toEqual({ exitStatus: 0, diagnostics: 'started' });
      expect(child.stderr.destroyed).toBe(true);
    } finally {
      uid.mockRestore(); kill.mockRestore(); vi.mocked(spawn).mockReset();
      await rm(root, { recursive: true, force: true });
    }
  });

  it('reports launch failures, bounded diagnostics and missing recovered processes', async () => {
    const root = await mkdtemp(join(tmpdir(), 'yarn-executor-failures-'));
    const uid = vi.spyOn(process, 'getuid').mockReturnValue(0);
    const kill = vi.spyOn(process, 'kill').mockImplementation(() => { throw Object.assign(new Error('Gone'), { code: 'ESRCH' }); });
    const executor = new YarnLinuxContainerExecutor({ resolveIdentity: () => ({ uid: 1000, gid: 1000, supplementaryGroups: [] }),
      setprivPath: process.execPath, envPath: process.execPath, shellPath: process.execPath,
      terminationGracePeriodMs: 0, maximumDiagnosticsBytes: 3 });
    const input = { user: 'worker', workingDirectory: root, launchContextSpec: { commands: ['true'] }, localizedResources: new Map() };
    try {
      vi.mocked(spawn).mockImplementationOnce(() => {
        const child = new EventEmitter();
        queueMicrotask(() => child.emit('error', new Error('spawn failed')));
        return child;
      });
      await expect(executor.startContainer(input)).rejects.toThrow(/spawn failed/);
      vi.mocked(spawn).mockImplementationOnce(() => {
        const child = Object.assign(new EventEmitter(), { pid: state.pid, stderr: new PassThrough() });
        queueMicrotask(() => child.emit('spawn'));
        setImmediate(() => { child.stderr.end('diagnostics'); child.emit('exit', null, 'SIGTERM'); });
        return child;
      });
      const execution = await executor.startContainer(input);
      expect(await execution.completion).toEqual({ exitStatus: 143, diagnostics: 'dia' });
      state.processPresent = false;
      await expect(executor.recoverContainer(input, execution.recoveryState)).rejects.toThrow(/no longer running/);
      state.processPresent = true;
      const changed = JSON.parse(execution.recoveryState);
      changed.startTimeTicks = '99999';
      await expect(executor.recoverContainer(input, JSON.stringify(changed))).rejects.toThrow(/identity no longer matches/);
    } finally {
      state.processPresent = true; uid.mockRestore(); kill.mockRestore(); vi.mocked(spawn).mockReset();
      await rm(root, { recursive: true, force: true });
    }
  });
});
