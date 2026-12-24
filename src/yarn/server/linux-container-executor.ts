import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { access, chown, lchown, lstat, open, readFile, readdir, rm } from 'node:fs/promises';
import { constants as fsConstants } from 'node:fs';
import { basename, dirname, isAbsolute, join, resolve } from 'node:path';
import { IOException } from '../../common/io/index.js';
import { HADOOP_TOKEN_FILE_LOCATION_ENV } from '../protocol/amrm-token.js';
import type {
  YarnContainerExecution,
  YarnContainerExecutionResult,
  YarnContainerExecutor,
  YarnContainerExecutorInput,
} from './node-manager-server.js';

export interface YarnLinuxContainerIdentity {
  readonly uid: number;
  readonly gid: number;
  readonly supplementaryGroups: readonly number[];
  readonly homeDirectory?: string;
}

export type YarnLinuxContainerIdentityResolver = (
  user: string,
) => YarnLinuxContainerIdentity | Promise<YarnLinuxContainerIdentity>;

export interface YarnLinuxContainerExecutorOptions {
  readonly resolveIdentity: YarnLinuxContainerIdentityResolver;
  readonly setprivPath?: string;
  readonly envPath?: string;
  readonly shellPath?: string;
  readonly terminationGracePeriodMs?: number;
  readonly maximumDiagnosticsBytes?: number;
}

const defaultSetprivPath = '/usr/bin/setpriv';
const defaultEnvPath = '/usr/bin/env';
const defaultShellPath = '/bin/bash';
const defaultTerminationGracePeriodMs = 5_000;
const defaultMaximumDiagnosticsBytes = 64 * 1024;
const diagnosticsDrainTimeoutMs = 500;
const maximumLinuxId = 0xffff_ffff;

/** Runs Linux containers as their resolved operating-system users through setpriv. */
export class YarnLinuxContainerExecutor implements YarnContainerExecutor {
  readonly #resolveIdentity: YarnLinuxContainerIdentityResolver;
  readonly #setprivPath: string;
  readonly #envPath: string;
  readonly #shellPath: string;
  readonly #terminationGracePeriodMs: number;
  readonly #maximumDiagnosticsBytes: number;

  constructor(options: YarnLinuxContainerExecutorOptions) {
    if (process.platform !== 'linux') {
      throw new IOException('The Linux container executor requires a Linux NodeManager host');
    }
    if (process.getuid?.() !== 0) {
      throw new IOException('The Linux container executor requires a root NodeManager process');
    }
    if (!isAbsolute(options.setprivPath ?? defaultSetprivPath)) {
      throw new RangeError('setprivPath must be an absolute path');
    }
    if (!isAbsolute(options.envPath ?? defaultEnvPath)) {
      throw new RangeError('envPath must be an absolute path');
    }
    if (!isAbsolute(options.shellPath ?? defaultShellPath)) {
      throw new RangeError('shellPath must be an absolute path');
    }
    const terminationGracePeriodMs = options.terminationGracePeriodMs ?? defaultTerminationGracePeriodMs;
    if (!Number.isSafeInteger(terminationGracePeriodMs) || terminationGracePeriodMs < 0) {
      throw new RangeError('terminationGracePeriodMs must be a non-negative safe integer');
    }
    const maximumDiagnosticsBytes = options.maximumDiagnosticsBytes ?? defaultMaximumDiagnosticsBytes;
    if (!Number.isSafeInteger(maximumDiagnosticsBytes) || maximumDiagnosticsBytes < 0) {
      throw new RangeError('maximumDiagnosticsBytes must be a non-negative safe integer');
    }
    this.#resolveIdentity = options.resolveIdentity;
    this.#setprivPath = options.setprivPath ?? defaultSetprivPath;
    this.#envPath = options.envPath ?? defaultEnvPath;
    this.#shellPath = options.shellPath ?? defaultShellPath;
    this.#terminationGracePeriodMs = terminationGracePeriodMs;
    this.#maximumDiagnosticsBytes = maximumDiagnosticsBytes;
  }

  async startContainer(input: YarnContainerExecutorInput): Promise<YarnContainerExecution> {
    if (process.getuid?.() !== 0) {
      throw new IOException('The Linux container executor requires a root NodeManager process');
    }
    const identity = await this.#resolveIdentity(input.user);
    validateIdentity(input.user, identity);
    const workingDirectory = resolve(input.workingDirectory);
    const workDirectoryStatus = await lstat(workingDirectory);
    if (!workDirectoryStatus.isDirectory() || workDirectoryStatus.isSymbolicLink()) {
      throw new IOException(`Container working directory is not a real directory: ${workingDirectory}`);
    }
    await access(this.#setprivPath, fsConstants.X_OK);
    await access(this.#envPath, fsConstants.X_OK);
    await access(this.#shellPath, fsConstants.X_OK);

    const credentialsPath = await writeContainerCredentials(input, workingDirectory);
    const environment = createContainerEnvironment(
      input,
      identity,
      this.#shellPath,
      workingDirectory,
      credentialsPath,
    );
    const command = (input.launchContextSpec.commands ?? []).join('\n');
    if (command.includes('\0')) throw new IOException('Container launch command contains a NUL character');
    await chownTree(workingDirectory, identity.uid, identity.gid);
    const preserveAcrossRestart = input.preserveProcessOnNodeManagerExit === true;
    const exitStatusPath = preserveAcrossRestart
      ? join(workingDirectory, `.yarn-container-exit-status-${randomUUID()}`)
      : undefined;
    if (exitStatusPath !== undefined) {
      const exitStatusFile = await open(exitStatusPath, 'wx', 0o600);
      await exitStatusFile.close();
      await chown(exitStatusPath, identity.uid, identity.gid);
    }
    const shellCommand = exitStatusPath === undefined
      ? command
      : `${shellQuote(this.#shellPath)} --noprofile --norc -c ${shellQuote(command)}; `
        + `status=$?; printf '%s\\n' "$status" > ${shellQuote(exitStatusPath)}; exit "$status"`;
    const args = [
      `--reuid=${identity.uid}`,
      `--regid=${identity.gid}`,
      ...(identity.supplementaryGroups.length === 0
        ? ['--clear-groups']
        : [`--groups=${[...new Set(identity.supplementaryGroups)].join(',')}`]),
      '--no-new-privs',
      '--bounding-set=-all',
      ...(preserveAcrossRestart ? [] : ['--pdeathsig=SIGKILL']),
      '--',
      this.#envPath,
      '-i',
      '--',
      ...Object.entries(environment).map(([key, value]) => `${key}=${value}`),
      this.#shellPath,
      '--noprofile',
      '--norc',
      '-c',
      shellCommand,
    ];
    const child = spawn(this.#setprivPath, args, {
      cwd: workingDirectory,
      detached: true,
      env: { PATH: '/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin' },
      stdio: ['ignore', 'ignore', preserveAcrossRestart ? 'ignore' : 'pipe'],
    });
    if (preserveAcrossRestart) child.unref();
    const diagnosticChunks: Buffer[] = [];
    let diagnosticBytes = 0;
    let spawnError: Error | undefined;
    await new Promise<void>((resolveStarted, rejectStarted) => {
      child.once('spawn', resolveStarted);
      child.once('error', (error) => {
        spawnError = error;
        rejectStarted(error);
      });
    });
    const processId = child.pid;
    if (processId === undefined) throw new IOException('Unable to start the Linux container process');

    child.stderr?.on('data', (chunk: Buffer | string) => {
      const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      const remaining = this.#maximumDiagnosticsBytes - diagnosticBytes;
      if (remaining <= 0) return;
      const retained = bytes.subarray(0, remaining);
      diagnosticChunks.push(retained);
      diagnosticBytes += retained.byteLength;
    });
    child.on('error', (error) => {
      spawnError = error;
    });

    let groupCleanup: Promise<void> | undefined;
    const cleanupProcessGroup = (): Promise<void> => {
      groupCleanup ??= terminateProcessGroup(processId, this.#terminationGracePeriodMs);
      return groupCleanup;
    };
    let resolveCompletion: (result: YarnContainerExecutionResult) => void;
    const completion = new Promise<YarnContainerExecutionResult>((resolveResult) => {
      resolveCompletion = resolveResult;
    });
    const diagnosticsClosed = new Promise<void>((resolveClosed) => {
      if (child.stderr === null) resolveClosed();
      else child.stderr.once('close', resolveClosed);
    });
    // A process that left the group can hold stderr open long after the container exits.
    child.once('exit', (code, signal) => {
      void cleanupProcessGroup().then(async () => {
        await Promise.race([diagnosticsClosed, delayUnref(diagnosticsDrainTimeoutMs)]);
        child.stderr?.destroy();
        const diagnostics = Buffer.concat(diagnosticChunks).toString('utf8')
          + (spawnError === undefined ? '' : `${Buffer.concat(diagnosticChunks).byteLength === 0 ? '' : '\n'}${spawnError.message}`);
        resolveCompletion({
          exitStatus: spawnError === undefined ? exitStatus(code, signal) : 127,
          ...(diagnostics.length === 0 ? {} : { diagnostics }),
        });
      }, (error: unknown) => {
        const diagnostic = error instanceof Error ? error.message : String(error);
        const prior = Buffer.concat(diagnosticChunks).toString('utf8');
        resolveCompletion({ exitStatus: 1, diagnostics: prior.length === 0 ? diagnostic : `${prior}\n${diagnostic}` });
      });
    });

    let recoveryState: string;
    try {
      const processInfo = await readLinuxProcessInfo(processId);
      if (processInfo === undefined || processInfo.processGroupId !== processId) {
        throw new IOException('Unable to record the Linux container process identity');
      }
      recoveryState = encodeRecoveryState({
        processId,
        processGroupId: processInfo.processGroupId,
        startTimeTicks: processInfo.startTimeTicks,
        ...(exitStatusPath === undefined ? {} : { exitStatusPath }),
      });
      await input.onProcessStarted?.(recoveryState);
    } catch (error) {
      await cleanupProcessGroup().catch(() => undefined);
      await completion;
      throw error;
    }

    return {
      completion,
      recoveryState,
      stop: async () => {
        await cleanupProcessGroup();
        await completion;
      },
    };
  }

  async recoverContainer(
    input: YarnContainerExecutorInput,
    recoveryState: string | undefined,
  ): Promise<YarnContainerExecution> {
    if (process.getuid?.() !== 0) {
      throw new IOException('The Linux container executor requires a root NodeManager process');
    }
    if (recoveryState === undefined) throw new IOException('Container recovery state is missing');
    const identity = decodeRecoveryState(recoveryState);
    if (identity.exitStatusPath !== undefined
      && (dirname(identity.exitStatusPath) !== resolve(input.workingDirectory)
        || !basename(identity.exitStatusPath).startsWith('.yarn-container-exit-status-'))) {
      throw new IOException('Container recovery state refers to an invalid exit-status file');
    }
    let stopOperation: Promise<void> | undefined;
    const stopProcessGroup = (): Promise<void> => {
      stopOperation ??= terminateProcessGroup(identity.processGroupId, this.#terminationGracePeriodMs);
      return stopOperation;
    };
    const processInfo = await readLinuxProcessInfo(identity.processId);
    if (processInfo !== undefined
      && (processInfo.startTimeTicks !== identity.startTimeTicks
        || processInfo.processGroupId !== identity.processGroupId)) {
      throw new IOException('The saved Linux container process identity no longer matches');
    }
    if (processInfo === undefined) {
      const savedExitStatus = identity.exitStatusPath === undefined
        ? undefined
        : await readContainerExitStatus(identity.exitStatusPath);
      if (!processGroupExists(identity.processGroupId)) {
        if (savedExitStatus === undefined) throw new IOException('The Linux container process is no longer running');
        return completedExecution({ exitStatus: savedExitStatus }, recoveryState);
      }
      await stopProcessGroup();
      return completedExecution({
        exitStatus: savedExitStatus ?? 1,
        ...(savedExitStatus === undefined
          ? { diagnostics: 'Container process exited while NodeManager was unavailable; exit status could not be recovered' }
          : { diagnostics: 'Container process exited while NodeManager was unavailable; remaining processes were stopped' }),
      }, recoveryState);
    }

    const completion = watchRecoveredProcess(identity, stopProcessGroup);
    return {
      completion,
      recoveryState,
      stop: async () => {
        await stopProcessGroup();
      },
    };
  }
}

interface LinuxProcessInfo {
  readonly state: string;
  readonly processGroupId: number;
  readonly startTimeTicks: string;
}

interface LinuxContainerRecoveryIdentity {
  readonly processId: number;
  readonly processGroupId: number;
  readonly startTimeTicks: string;
  readonly exitStatusPath?: string;
}

async function readLinuxProcessInfo(processId: number): Promise<LinuxProcessInfo | undefined> {
  let stat: string;
  try {
    stat = await readFile(`/proc/${processId}/stat`, 'utf8');
  } catch (error) {
    if (hasErrorCode(error, 'ENOENT') || hasErrorCode(error, 'ESRCH')) return undefined;
    throw error;
  }
  const commandEnd = stat.lastIndexOf(')');
  if (commandEnd < 0) throw new IOException(`Unable to parse Linux process state for PID ${processId}`);
  const fields = stat.slice(commandEnd + 1).trim().split(/\s+/u);
  const processGroupId = Number(fields[2]);
  const startTimeTicks = fields[19];
  const state = fields[0];
  if (state === undefined || !Number.isSafeInteger(processGroupId) || processGroupId <= 0
    || startTimeTicks === undefined || !/^\d+$/u.test(startTimeTicks)) {
    throw new IOException(`Linux process state for PID ${processId} is incomplete`);
  }
  return { state, processGroupId, startTimeTicks };
}

function encodeRecoveryState(identity: LinuxContainerRecoveryIdentity): string {
  return JSON.stringify({ version: 1, ...identity });
}

function decodeRecoveryState(value: string): LinuxContainerRecoveryIdentity {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch {
    throw new IOException('Container recovery state is not valid JSON');
  }
  if (typeof parsed !== 'object' || parsed === null) {
    throw new IOException('Container recovery state has an unsupported format');
  }
  const record = parsed as Record<string, unknown>;
  const processId = record.processId;
  const processGroupId = record.processGroupId;
  const startTimeTicks = record.startTimeTicks;
  const exitStatusPath = record.exitStatusPath;
  if (record.version !== 1
    || typeof processId !== 'number' || !Number.isSafeInteger(processId) || processId <= 1
    || processGroupId !== processId
    || typeof startTimeTicks !== 'string' || !/^\d+$/u.test(startTimeTicks)
    || (exitStatusPath !== undefined
      && (typeof exitStatusPath !== 'string' || !isAbsolute(exitStatusPath)))) {
    throw new IOException('Container recovery state has an unsupported format');
  }
  return {
    processId,
    processGroupId,
    startTimeTicks,
    ...(typeof exitStatusPath === 'string' ? { exitStatusPath } : {}),
  };
}

async function watchRecoveredProcess(
  identity: LinuxContainerRecoveryIdentity,
  stopProcessGroup: () => Promise<void>,
): Promise<YarnContainerExecutionResult> {
  while (true) {
    const processInfo = await readLinuxProcessInfo(identity.processId);
    if (processInfo === undefined) {
      const exitStatus = identity.exitStatusPath === undefined
        ? undefined
        : await readContainerExitStatus(identity.exitStatusPath);
      if (!processGroupExists(identity.processGroupId)) {
        return recoveredExitResult(exitStatus);
      }
      await stopProcessGroup();
      return {
        ...recoveredExitResult(exitStatus),
        ...(exitStatus === undefined
          ? {}
          : { diagnostics: 'Container process exited while NodeManager was unavailable; remaining processes were stopped' }),
      };
    } else if (processInfo.startTimeTicks !== identity.startTimeTicks
      || processInfo.processGroupId !== identity.processGroupId) {
      return {
        exitStatus: 1,
        diagnostics: 'Container process identity changed while NodeManager was unavailable',
      };
    } else if (processInfo.state === 'Z') {
      const exitStatus = identity.exitStatusPath === undefined
        ? undefined
        : await readContainerExitStatus(identity.exitStatusPath);
      await stopProcessGroup();
      return recoveredExitResult(exitStatus);
    }
    await delayUnref(100);
  }
}

async function readContainerExitStatus(path: string): Promise<number | undefined> {
  let file;
  try {
    file = await open(path, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
  } catch (error) {
    if (hasErrorCode(error, 'ENOENT') || hasErrorCode(error, 'ELOOP')) return undefined;
    throw error;
  }
  try {
    const status = await file.stat();
    if (!status.isFile() || status.nlink !== 1 || status.size > 4) return undefined;
    const buffer = Buffer.alloc(8);
    const { bytesRead } = await file.read(buffer, 0, buffer.byteLength, 0);
    if (bytesRead > 4) return undefined;
    const value = buffer.subarray(0, bytesRead).toString('utf8').trim();
    if (!/^\d{1,3}$/u.test(value)) return undefined;
    const exitStatus = Number(value);
    return exitStatus <= 255 ? exitStatus : undefined;
  } finally {
    await file.close();
  }
}

function recoveredExitResult(exitStatus: number | undefined): YarnContainerExecutionResult {
  return exitStatus === undefined
    ? {
      exitStatus: 1,
      diagnostics: 'Container process exited while NodeManager was unavailable; exit status could not be recovered',
    }
    : { exitStatus };
}

function completedExecution(result: YarnContainerExecutionResult, recoveryState: string): YarnContainerExecution {
  return {
    completion: Promise.resolve(result),
    recoveryState,
    stop: () => undefined,
  };
}

function shellQuote(value: string): string {
  return `'${value.replace(/'/gu, "'\\''")}'`;
}

function validateIdentity(user: string, identity: YarnLinuxContainerIdentity): void {
  if (user.length === 0 || user.includes('\0')) throw new IOException('Container user is empty or invalid');
  if (!Number.isSafeInteger(identity.uid) || identity.uid <= 0 || identity.uid > maximumLinuxId) {
    throw new IOException(`Container user ${user} must resolve to a non-root numeric UID`);
  }
  if (!Number.isSafeInteger(identity.gid) || identity.gid < 0 || identity.gid > maximumLinuxId) {
    throw new IOException(`Container user ${user} resolved to an invalid numeric GID`);
  }
  if (!Array.isArray(identity.supplementaryGroups)
    || identity.supplementaryGroups.some((group) => !Number.isSafeInteger(group) || group < 0 || group > maximumLinuxId)) {
    throw new IOException(`Container user ${user} resolved to invalid supplementary groups`);
  }
  if (identity.homeDirectory !== undefined && (!isAbsolute(identity.homeDirectory) || identity.homeDirectory.includes('\0'))) {
    throw new IOException(`Container user ${user} resolved to an invalid home directory`);
  }
}

function createContainerEnvironment(
  input: YarnContainerExecutorInput,
  identity: YarnLinuxContainerIdentity,
  shellPath: string,
  workingDirectory: string,
  credentialsPath?: string,
): Readonly<Record<string, string>> {
  const environment: Record<string, string> = {
    PATH: '/usr/local/bin:/usr/bin:/bin',
    ...input.launchContextSpec.environment,
    ...(credentialsPath === undefined ? {} : { [HADOOP_TOKEN_FILE_LOCATION_ENV]: credentialsPath }),
    USER: input.user,
    LOGNAME: input.user,
    HOME: identity.homeDirectory ?? workingDirectory,
    PWD: workingDirectory,
    SHELL: shellPath,
  };
  for (const [key, value] of Object.entries(environment)) {
    if (key.length === 0 || key.includes('=') || key.includes('\0') || value.includes('\0')) {
      throw new IOException(`Container environment contains an invalid variable: ${key}`);
    }
  }
  return environment;
}

async function writeContainerCredentials(
  input: YarnContainerExecutorInput,
  workingDirectory: string,
): Promise<string | undefined> {
  const credentials = input.launchContextSpec.tokens;
  if (credentials === undefined || credentials.byteLength === 0) return undefined;

  const credentialsPath = join(workingDirectory, `.yarn-credentials-${randomUUID()}`);
  const file = await open(credentialsPath, 'wx', 0o600);
  try {
    await file.writeFile(Buffer.from(credentials));
    await file.sync();
  } catch (error) {
    await file.close().catch(() => undefined);
    await rm(credentialsPath, { force: true });
    throw error;
  }
  await file.close();
  return credentialsPath;
}

async function chownTree(path: string, uid: number, gid: number): Promise<void> {
  const status = await lstat(path);
  if (status.isSymbolicLink()) {
    await lchown(path, uid, gid);
    return;
  }
  if (status.isDirectory()) {
    for (const name of await readdir(path)) await chownTree(resolve(path, name), uid, gid);
    await chown(path, uid, gid);
    return;
  }
  if (!status.isFile() || status.nlink > 1) {
    throw new IOException(`Container resource is not a private regular file: ${path}`);
  }
  await chown(path, uid, gid);
}

async function terminateProcessGroup(processId: number, gracePeriodMs: number): Promise<void> {
  signalProcessGroup(processId, 'SIGTERM');
  const deadline = Date.now() + gracePeriodMs;
  while (processGroupExists(processId) && Date.now() < deadline) {
    await delay(Math.min(50, Math.max(1, deadline - Date.now())));
  }
  if (processGroupExists(processId)) signalProcessGroup(processId, 'SIGKILL');
}

function processGroupExists(processId: number): boolean {
  try {
    process.kill(-processId, 0);
    return true;
  } catch (error) {
    if (hasErrorCode(error, 'ESRCH')) return false;
    if (hasErrorCode(error, 'EPERM')) return true;
    throw error;
  }
}

function signalProcessGroup(processId: number, signal: NodeJS.Signals): void {
  try {
    process.kill(-processId, signal);
  } catch (error) {
    if (!hasErrorCode(error, 'ESRCH')) throw error;
  }
}

function hasErrorCode(error: unknown, code: string): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === code;
}

function exitStatus(code: number | null, signal: NodeJS.Signals | null): number {
  if (code !== null) return code;
  if (signal === null) return 1;
  if (signal === 'SIGTERM') return 128 + 15;
  if (signal === 'SIGKILL') return 128 + 9;
  return 1;
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolveDelay) => setTimeout(resolveDelay, milliseconds));
}

function delayUnref(milliseconds: number): Promise<void> {
  return new Promise((resolveDelay) => {
    const timer = setTimeout(resolveDelay, milliseconds);
    timer.unref();
  });
}
