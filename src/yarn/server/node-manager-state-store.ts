import { randomUUID } from 'node:crypto';
import { chmod, lstat, mkdir, open, readFile, rename, rm } from 'node:fs/promises';
import { isAbsolute, join, resolve } from 'node:path';
import { IOException } from '../../common/io/index.js';
import { YarnContainerState } from '../protocol/scheduling-protocol.js';

export interface YarnNodeManagerContainerStateRecord {
  readonly key: string;
  readonly containerId: string;
  readonly user: string;
  readonly resource: string;
  readonly launchContext: string;
  readonly state: YarnContainerState;
  readonly diagnostics: string;
  readonly exitStatus: number;
  readonly workingDirectory?: string;
  readonly cleanupPath?: string;
  readonly localizedResources?: readonly (readonly [string, string])[];
  readonly executorRecoveryState?: string;
}

export interface YarnNodeManagerStateStore {
  loadContainers(): Promise<readonly YarnNodeManagerContainerStateRecord[]>;
  saveContainer(record: YarnNodeManagerContainerStateRecord): Promise<void>;
  removeContainer(key: string): Promise<void>;
  removeContainers?(keys: readonly string[]): Promise<void>;
  close(): Promise<void>;
}

export interface YarnFileSystemNodeManagerStateStoreOptions {
  readonly directory: string;
}

/** Stores NodeManager container recovery records in an atomic local snapshot. */
export class YarnFileSystemNodeManagerStateStore implements YarnNodeManagerStateStore {
  readonly #directory: string;
  readonly #statePath: string;
  readonly #records = new Map<string, YarnNodeManagerContainerStateRecord>();
  #initialization: Promise<void> | undefined;
  #writeQueue: Promise<void> = Promise.resolve();
  #closed = false;

  constructor(options: YarnFileSystemNodeManagerStateStoreOptions) {
    this.#directory = resolve(options.directory);
    this.#statePath = join(this.#directory, 'containers.json');
  }

  async loadContainers(): Promise<readonly YarnNodeManagerContainerStateRecord[]> {
    await this.initialize();
    return [...this.#records.values()].map(cloneRecord);
  }

  async saveContainer(record: YarnNodeManagerContainerStateRecord): Promise<void> {
    await this.initialize();
    validateRecord(record);
    await this.enqueue(async () => {
      this.assertOpen();
      this.#records.set(record.key, cloneRecord(record));
      await this.persist();
    });
  }

  async removeContainer(key: string): Promise<void> {
    await this.initialize();
    await this.enqueue(async () => {
      this.assertOpen();
      if (this.#records.delete(key)) await this.persist();
    });
  }

  async removeContainers(keys: readonly string[]): Promise<void> {
    await this.initialize();
    await this.enqueue(async () => {
      this.assertOpen();
      let changed = false;
      for (const key of keys) changed = this.#records.delete(key) || changed;
      if (changed) await this.persist();
    });
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    await this.#writeQueue;
    this.#closed = true;
  }

  private async initialize(): Promise<void> {
    if (this.#closed) throw new IOException('NodeManager state store is closed');
    this.#initialization ??= this.loadSnapshot();
    await this.#initialization;
  }

  private async loadSnapshot(): Promise<void> {
    let directoryExists = true;
    try {
      const status = await lstat(this.#directory);
      if (!status.isDirectory() || status.isSymbolicLink()) {
        throw new IOException(`NodeManager recovery path is not a real directory: ${this.#directory}`);
      }
      const processUid = process.getuid?.();
      if (processUid !== undefined && status.uid !== processUid) {
        throw new IOException(`NodeManager recovery directory must be owned by the NodeManager user: ${this.#directory}`);
      }
      if ((status.mode & 0o700) !== 0o700 || (status.mode & 0o077) !== 0) {
        throw new IOException(`NodeManager recovery directory must be private (mode 0700): ${this.#directory}`);
      }
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT')) throw error;
      directoryExists = false;
    }
    await mkdir(this.#directory, { recursive: true, mode: 0o700 });
    if (!directoryExists) await chmod(this.#directory, 0o700);

    let fileStatus;
    try {
      fileStatus = await lstat(this.#statePath);
    } catch (error) {
      if (hasErrorCode(error, 'ENOENT')) return;
      throw error;
    }
    if (!fileStatus.isFile() || fileStatus.isSymbolicLink()) {
      throw new IOException(`NodeManager recovery snapshot is not a regular file: ${this.#statePath}`);
    }
    const processUid = process.getuid?.();
    if (processUid !== undefined && fileStatus.uid !== processUid) {
      throw new IOException(`NodeManager recovery snapshot must be owned by the NodeManager user: ${this.#statePath}`);
    }
    await chmod(this.#statePath, 0o600);
    let parsed: unknown;
    try {
      parsed = JSON.parse(await readFile(this.#statePath, 'utf8')) as unknown;
    } catch (error) {
      throw new IOException(`Unable to read NodeManager recovery snapshot: ${errorMessage(error)}`);
    }
    if (!isSnapshot(parsed)) throw new IOException(`NodeManager recovery snapshot has an unsupported format: ${this.#statePath}`);
    const loadedKeys = new Set<string>();
    for (const record of parsed.containers) {
      validateRecord(record);
      if (loadedKeys.has(record.key)) {
        throw new IOException(`NodeManager recovery snapshot contains duplicate container ${record.key}`);
      }
      loadedKeys.add(record.key);
      this.#records.set(record.key, cloneRecord(record));
    }
  }

  private async persist(): Promise<void> {
    const temporaryPath = `${this.#statePath}.${randomUUID()}.tmp`;
    const snapshot = JSON.stringify({ version: 1, containers: [...this.#records.values()] });
    const file = await open(temporaryPath, 'wx', 0o600);
    try {
      await file.writeFile(snapshot, 'utf8');
      await file.sync();
    } finally {
      await file.close();
    }
    try {
      await rename(temporaryPath, this.#statePath);
      const directory = await open(this.#directory, 'r');
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
    } catch (error) {
      await rm(temporaryPath, { force: true });
      throw error;
    }
  }

  private enqueue(operation: () => Promise<void>): Promise<void> {
    const result = this.#writeQueue.then(operation);
    this.#writeQueue = result.catch(() => undefined);
    return result;
  }

  private assertOpen(): void {
    if (this.#closed) throw new IOException('NodeManager state store is closed');
  }
}

function isSnapshot(value: unknown): value is { readonly version: number; readonly containers: unknown[] } {
  return typeof value === 'object' && value !== null
    && 'version' in value && value.version === 1
    && 'containers' in value && Array.isArray(value.containers);
}

function validateRecord(value: unknown): asserts value is YarnNodeManagerContainerStateRecord {
  if (typeof value !== 'object' || value === null
    || !('key' in value) || typeof value.key !== 'string' || value.key.length === 0
    || !('containerId' in value) || typeof value.containerId !== 'string'
    || !('user' in value) || typeof value.user !== 'string'
    || !('resource' in value) || typeof value.resource !== 'string'
    || !('launchContext' in value) || typeof value.launchContext !== 'string'
    || !('state' in value) || (value.state !== YarnContainerState.NEW
      && value.state !== YarnContainerState.RUNNING && value.state !== YarnContainerState.COMPLETE)
    || !('diagnostics' in value) || typeof value.diagnostics !== 'string'
    || !('exitStatus' in value) || !Number.isSafeInteger(value.exitStatus)) {
    throw new IOException('NodeManager recovery snapshot contains an invalid container record');
  }
  if ('workingDirectory' in value && value.workingDirectory !== undefined && typeof value.workingDirectory !== 'string') {
    throw new IOException('NodeManager recovery snapshot contains an invalid work directory');
  }
  if ('cleanupPath' in value && value.cleanupPath !== undefined && typeof value.cleanupPath !== 'string') {
    throw new IOException('NodeManager recovery snapshot contains an invalid cleanup path');
  }
  if ('localizedResources' in value && value.localizedResources !== undefined
    && (!Array.isArray(value.localizedResources)
      || value.localizedResources.some((entry) => !Array.isArray(entry)
        || entry.length !== 2 || typeof entry[0] !== 'string' || typeof entry[1] !== 'string'))) {
    throw new IOException('NodeManager recovery snapshot contains invalid localized resources');
  }
  if ('executorRecoveryState' in value && value.executorRecoveryState !== undefined
    && typeof value.executorRecoveryState !== 'string') {
    throw new IOException('NodeManager recovery snapshot contains invalid executor state');
  }
  const hasWorkingDirectory = 'workingDirectory' in value && typeof value.workingDirectory === 'string';
  const hasCleanupPath = 'cleanupPath' in value && typeof value.cleanupPath === 'string';
  const hasLocalizedResources = 'localizedResources' in value && Array.isArray(value.localizedResources);
  if (hasWorkingDirectory !== hasCleanupPath || hasWorkingDirectory !== hasLocalizedResources
    || (value.state !== YarnContainerState.COMPLETE && !hasWorkingDirectory)) {
    throw new IOException('NodeManager recovery snapshot contains incomplete localized container state');
  }
  if ((hasWorkingDirectory && !isAbsolute(value.workingDirectory as string))
    || (hasCleanupPath && !isAbsolute(value.cleanupPath as string))
    || (hasLocalizedResources && (value.localizedResources as readonly (readonly unknown[])[])
      .some((entry) => !isAbsolute(entry[1] as string)))) {
    throw new IOException('NodeManager recovery snapshot contains a relative container path');
  }
}

function cloneRecord(record: YarnNodeManagerContainerStateRecord): YarnNodeManagerContainerStateRecord {
  return {
    ...record,
    ...(record.localizedResources === undefined
      ? {}
      : { localizedResources: record.localizedResources.map(([name, path]) => [name, path] as const) }),
  };
}

function hasErrorCode(error: unknown, code: string): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === code;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
