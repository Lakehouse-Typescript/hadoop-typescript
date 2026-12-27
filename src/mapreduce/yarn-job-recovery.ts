import { randomUUID } from 'node:crypto';
import { FileNotFoundException, HadoopIOException, UnsupportedOperationException } from '../common/fs/errors.js';
import type { FileSystem } from '../common/fs/file-system.js';
import { Path } from '../common/fs/path.js';
import type { YarnApplicationTaskStatus } from '../yarn/application-master-task-runner.js';
import type { TaskAttemptContext } from './classes.js';
import { FileOutputCommitter } from './output/file-output-committer.js';
import {
  jobApplicationDirectory, readJobArtifact, taskOutputDirectory, writeJobArtifact, type YarnMapWinner,
} from './yarn-job-artifacts.js';

type CheckpointState = 'PENDING' | 'RUNNING' | 'SUCCEEDED' | 'FAILED';

export interface YarnTaskResult extends YarnMapWinner {
  readonly hasOutput: boolean;
  readonly durationMs?: number;
}

export interface YarnTaskCheckpoint {
  readonly version: 1;
  readonly applicationAttempt: number;
  readonly taskId: string;
  readonly state: CheckpointState;
  readonly attempts: number;
  readonly failedAttempts: number;
  readonly interruptedAttempts: number;
  readonly diagnostics?: string;
  readonly result?: YarnTaskResult;
}

const stateOrder: Record<CheckpointState, number> = { RUNNING: 0, PENDING: 1, FAILED: 2, SUCCEEDED: 2 };
const publicationMarker = '_HADOOP_TS_COMMIT';

/** Stores immutable task checkpoints before a container is launched or a result is used. */
export class YarnJobRecovery {
  readonly #fs: FileSystem;
  readonly #directory: Path;
  readonly #applicationAttempt: number;
  readonly #mapCount: number;
  readonly #reduceCount: number;
  #previousApplications: number[] = [];

  constructor(fs: FileSystem, directory: Path, applicationAttempt: number, mapCount: number, reduceCount: number) {
    this.#fs = fs;
    this.#directory = directory;
    this.#applicationAttempt = applicationAttempt;
    this.#mapCount = mapCount;
    this.#reduceCount = reduceCount;
  }

  async load(): Promise<Map<string, YarnTaskCheckpoint>> {
    const root = new Path(this.#directory, 'recovery');
    if (!await this.#fs.exists(root)) return new Map();
    const applications = await this.#fs.listStatus(root);
    this.#previousApplications = applications.flatMap((status) => {
      const match = /^app-(\d+)$/.exec(status.getPath().getName());
      const id = match === null ? 0 : Number(match[1]);
      return status.isDirectory() && Number.isSafeInteger(id) && id > 0 && id < this.#applicationAttempt ? [id] : [];
    }).sort((left, right) => right - left);

    const latest = new Map<string, {
      path: Path; application: number; attempt: number; finished: number; state: CheckpointState;
    }>();
    for (const application of this.#previousApplications) {
      const events = new Path(jobApplicationDirectory(this.#directory, application), 'events');
      if (!await this.#fs.exists(events)) continue;
      for (const entry of await this.#fs.listStatus(events)) {
        const name = entry.getPath().getName();
        if (name.startsWith('.') && name.endsWith('.tmp')) continue;
        const match = /^([mr]-\d+)\.(\d+)\.(\d+)\.(\d+)\.(PENDING|RUNNING|SUCCEEDED|FAILED)\.json$/.exec(name);
        if (match === null || !entry.isFile()) throw new HadoopIOException('Invalid MapReduce checkpoint: ' + entry.getPath());
        const taskId = match[1]!;
        const attempt = Number(match[2]);
        const failed = Number(match[3]);
        const interrupted = Number(match[4]);
        const finished = failed + interrupted;
        const state = match[5] as CheckpointState;
        this.validateTaskId(taskId);
        if (!Number.isSafeInteger(attempt) || attempt < 1 || attempt > 0x7fffffff
          || !Number.isSafeInteger(failed) || failed < 0 || !Number.isSafeInteger(interrupted)
          || interrupted < 0 || finished > attempt) {
          throw new HadoopIOException('Invalid MapReduce checkpoint attempt: ' + name);
        }
        const old = latest.get(taskId);
        if (old === undefined || application > old.application
          || (application === old.application && (attempt > old.attempt
            || (attempt === old.attempt && (finished > old.finished
              || (finished === old.finished && stateOrder[state] > stateOrder[old.state])))))) {
          latest.set(taskId, { path: entry.getPath(), application, attempt, finished, state });
        }
      }
    }

    const checkpoints = new Map<string, YarnTaskCheckpoint>();
    const entries = [...latest.entries()];
    for (let start = 0; start < entries.length; start += 32) {
      await Promise.all(entries.slice(start, start + 32).map(async ([taskId, entry]) => {
        const value: unknown = JSON.parse((await readJobArtifact(this.#fs, entry.path)).toString('utf8'));
        if (!isCheckpoint(value) || value.taskId !== taskId || value.applicationAttempt !== entry.application
          || value.attempts !== entry.attempt || value.failedAttempts + value.interruptedAttempts !== entry.finished
          || value.state !== entry.state) {
          throw new HadoopIOException('Invalid MapReduce checkpoint: ' + entry.path);
        }
        checkpoints.set(taskId, value);
      }));
    }
    return checkpoints;
  }

  async record(status: YarnApplicationTaskStatus, result?: YarnTaskResult): Promise<void> {
    if (status.attempts === 0 || status.state === 'KILLED') return;
    this.validateTaskId(status.taskId);
    const checkpoint: YarnTaskCheckpoint = {
      version: 1, applicationAttempt: this.#applicationAttempt, taskId: status.taskId,
      state: status.state, attempts: status.attempts,
      failedAttempts: status.failedAttempts ?? 0, interruptedAttempts: status.interruptedAttempts ?? 0,
      ...(status.diagnostics === undefined ? {} : { diagnostics: status.diagnostics.slice(0, 16_384) }),
      ...(result === undefined ? {} : { result }),
    };
    if (!isCheckpoint(checkpoint)) throw new HadoopIOException('Invalid MapReduce task state: ' + status.taskId);
    const events = new Path(jobApplicationDirectory(this.#directory, this.#applicationAttempt), 'events');
    const path = new Path(events, [status.taskId, status.attempts, checkpoint.failedAttempts,
      checkpoint.interruptedAttempts, status.state, 'json'].join('.'));
    await writeAtomicJobArtifact(this.#fs, path, Buffer.from(JSON.stringify(checkpoint)));
  }

  async markTaskCommit(taskId: string): Promise<void> {
    this.validateTaskId(taskId);
    await writeAtomicJobArtifact(this.#fs, this.commitTaskPath(this.#applicationAttempt, taskId), Buffer.from('1'));
  }

  async markJobCommit(): Promise<void> {
    const path = new Path(jobApplicationDirectory(this.#directory, this.#applicationAttempt), 'job-commit');
    await writeAtomicJobArtifact(this.#fs, path, Buffer.from('1'));
  }

  async jobCommitStarted(): Promise<boolean> {
    for (const application of [this.#applicationAttempt, ...this.#previousApplications]) {
      if (await this.#fs.exists(new Path(jobApplicationDirectory(this.#directory, application), 'job-commit'))) return true;
    }
    return false;
  }

  async taskCommitStarted(taskId: string, includePrevious: boolean): Promise<boolean> {
    for (const application of [this.#applicationAttempt, ...(includePrevious ? this.#previousApplications : [])]) {
      if (await this.#fs.exists(this.commitTaskPath(application, taskId))) return true;
    }
    return false;
  }

  /** Moves an earlier attempt's output into the current commit directory. */
  async commitFileTask(
    committer: FileOutputCommitter, taskCommitter: FileOutputCommitter, context: TaskAttemptContext,
    taskId: string, result: YarnTaskResult,
    jobCommitStarted: boolean, includePrevious: boolean,
  ): Promise<void> {
    if (!result.hasOutput) return;
    const current = this.#applicationAttempt;
    for (let application = current; application >= result.applicationAttempt; application -= 1) {
      const committed = committer.getCommittedTaskPath(context, application);
      if (!await this.#fs.exists(committed)) continue;
      const destination = committer.getCommittedTaskPath(context);
      if (application !== current) await movePath(this.#fs, committed, destination);
      return;
    }
    for (let application = current; application >= result.applicationAttempt; application -= 1) {
      for (const work of [committer.getTaskAttemptPath(context, application), taskCommitter.getTaskAttemptPath(context, application)]) {
        if (!await this.#fs.exists(work)) continue;
        const destination = committer.getTaskAttemptPath(context);
        if (!work.equals(destination)) await movePath(this.#fs, work, destination);
        await this.markTaskCommit(taskId);
        await committer.commitTask(context);
        return;
      }
    }
    // A completed job commit may have already moved or cleaned up task directories.
    if (jobCommitStarted
      || (committer.getAlgorithmVersion() === 2 && await this.taskCommitStarted(taskId, includePrevious))) return;
    throw new HadoopIOException('Missing MapReduce task output: ' + taskId);
  }

  private commitTaskPath(application: number, taskId: string): Path {
    return new Path(new Path(jobApplicationDirectory(this.#directory, application), 'task-commits'), taskId);
  }

  private validateTaskId(taskId: string): void {
    const match = /^([mr])-(\d+)$/.exec(taskId);
    const index = match === null ? NaN : Number(match[2]);
    const limit = match?.[1] === 'm' ? this.#mapCount : this.#reduceCount;
    if (!Number.isSafeInteger(index) || index < 0 || index >= limit || taskId !== match![1] + '-' + index) {
      throw new HadoopIOException('Unknown MapReduce task: ' + taskId);
    }
  }
}

export function restoreTaskStatus(checkpoint: YarnTaskCheckpoint, recover: boolean): YarnApplicationTaskStatus {
  if (!recover) {
    return {
      taskId: checkpoint.taskId, state: 'PENDING', attempts: checkpoint.attempts,
      failedAttempts: 0, interruptedAttempts: checkpoint.attempts,
    };
  }
  const wasRunning = checkpoint.state === 'RUNNING';
  return {
    taskId: checkpoint.taskId, state: wasRunning ? 'PENDING' : checkpoint.state,
    attempts: checkpoint.attempts, failedAttempts: checkpoint.failedAttempts,
    interruptedAttempts: wasRunning ? checkpoint.attempts - checkpoint.failedAttempts : checkpoint.interruptedAttempts,
    ...(checkpoint.result === undefined ? {} : { successfulAttempt: checkpoint.result.attempt }),
    ...(checkpoint.diagnostics === undefined ? {} : { diagnostics: checkpoint.diagnostics }),
  };
}

export async function writeAtomicJobArtifact(
  fs: FileSystem, path: Path, bytes: Uint8Array, temporaryDirectory = path.getParent(),
): Promise<void> {
  if (await publishJobArtifact(fs, path, bytes, temporaryDirectory)) return;
  const existing = await readJobArtifact(fs, path);
  if (!existing.equals(bytes)) throw new HadoopIOException('Conflicting MapReduce artifact: ' + path);
}

/** Return false when another attempt has already published this artifact. */
export async function publishJobArtifact(
  fs: FileSystem, path: Path, bytes: Uint8Array, temporaryDirectory = path.getParent(),
): Promise<boolean> {
  if (temporaryDirectory === undefined) throw new HadoopIOException('Job artifact must have a parent: ' + path);
  const temporary = new Path(temporaryDirectory, '.' + path.getName() + '.' + randomUUID() + '.tmp');
  let published = false;
  try {
    await writeJobArtifact(fs, temporary, bytes);
    try {
      published = await fs.renameFile(temporary, path);
    } catch (error) {
      if (!(error instanceof UnsupportedOperationException)) throw error;
      // Preserve support for custom filesystems with only the original rename API.
      if (await fs.exists(path)) return false;
      published = await fs.rename(temporary, path);
      if (!published && !await fs.exists(path)) throw new HadoopIOException('Could not publish MapReduce artifact: ' + path);
    }
    return published;
  } finally {
    if (!published) await fs.delete(temporary).catch(() => false);
  }
}

export async function publicationMatches(fs: FileSystem, directory: Path, stagingPath: Path): Promise<boolean> {
  try {
    return (await readJobArtifact(fs, new Path(directory, publicationMarker))).equals(Buffer.from(stagingPath.toString()));
  } catch (error) {
    if (error instanceof FileNotFoundException) return false;
    throw error;
  }
}

export async function markPublication(fs: FileSystem, directory: Path, stagingPath: Path): Promise<void> {
  // A temporary file inside the directory would be published with it if the master stopped here.
  await writeAtomicJobArtifact(fs, new Path(directory, publicationMarker), Buffer.from(stagingPath.toString()),
    taskOutputDirectory(stagingPath));
}

export async function removePublicationMarker(fs: FileSystem, directory: Path, stagingPath: Path): Promise<void> {
  if (!await publicationMatches(fs, directory, stagingPath)) return;
  try {
    await fs.delete(new Path(directory, publicationMarker));
  } catch (error) {
    // The master and the client both remove the marker, so the other one can be faster.
    if (!(error instanceof FileNotFoundException)) throw error;
  }
}

function isCheckpoint(value: unknown): value is YarnTaskCheckpoint {
  if (value === null || typeof value !== 'object') return false;
  const c = value as Partial<YarnTaskCheckpoint>;
  const count = (n: unknown): n is number => Number.isSafeInteger(n) && Number(n) >= 0 && Number(n) <= 0x7fffffff;
  if (c.version !== 1 || !count(c.applicationAttempt) || c.applicationAttempt < 1
    || typeof c.taskId !== 'string' || !/^[mr]-\d+$/.test(c.taskId)
    || c.state === undefined || !Object.hasOwn(stateOrder, c.state) || !count(c.attempts) || c.attempts < 1
    || !count(c.failedAttempts) || !count(c.interruptedAttempts) || c.failedAttempts + c.interruptedAttempts > c.attempts
    || (c.diagnostics !== undefined && typeof c.diagnostics !== 'string')) return false;
  const finished = c.failedAttempts + c.interruptedAttempts;
  if (c.state === 'RUNNING' && finished >= c.attempts) return false;
  if ((c.state === 'PENDING' || c.state === 'FAILED') && finished !== c.attempts) return false;
  if (c.state !== 'SUCCEEDED') return c.result === undefined;
  const result = c.result;
  return result !== null && typeof result === 'object' && count(result.applicationAttempt) && result.applicationAttempt >= 1
    && result.applicationAttempt <= c.applicationAttempt && count(result.attempt)
    && result.attempt >= 1 && result.attempt <= c.attempts && finished === c.attempts - 1
    && typeof result.hasOutput === 'boolean'
    && (result.durationMs === undefined || (Number.isSafeInteger(result.durationMs) && result.durationMs >= 0));
}

async function movePath(fs: FileSystem, source: Path, destination: Path): Promise<void> {
  if (source.equals(destination)) return;
  const parent = destination.getParent();
  if (parent === undefined || (!await fs.mkdirs(parent) && !await fs.exists(parent)) || await fs.exists(destination)
    || !await fs.rename(source, destination)) {
    throw new HadoopIOException('Could not recover MapReduce output from ' + source + ' to ' + destination);
  }
}
