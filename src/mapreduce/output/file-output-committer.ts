import { FileNotFoundException, HadoopIOException, IllegalArgumentException } from '../../common/fs/errors.js';
import type { FileSystem } from '../../common/fs/file-system.js';
import { Path } from '../../common/fs/path.js';
import type { Configuration } from '../../common/config/configuration.js';
import {
  OutputCommitter,
  type OutputCommitterJobContext,
  type OutputCommitterJobState,
  type TaskAttemptContext,
} from '../classes.js';

export const FILE_OUTPUT_COMMITTER_ALGORITHM_VERSION = 'mapreduce.fileoutputcommitter.algorithm.version';
export const FILE_OUTPUT_COMMITTER_ALGORITHM_VERSION_DEFAULT = 2;
export const FILE_OUTPUT_COMMITTER_MARK_SUCCESSFUL_JOBS = 'mapreduce.fileoutputcommitter.marksuccessfuljobs';
export const FILE_OUTPUT_COMMITTER_MARK_SUCCESSFUL_JOBS_DEFAULT = true;
export const FILE_OUTPUT_COMMITTER_CLEANUP_SKIPPED = 'mapreduce.fileoutputcommitter.cleanup.skipped';
export const FILE_OUTPUT_COMMITTER_CLEANUP_SKIPPED_DEFAULT = false;
export const FILE_OUTPUT_COMMITTER_CLEANUP_FAILURES_IGNORED = 'mapreduce.fileoutputcommitter.cleanup-failures.ignored';
export const FILE_OUTPUT_COMMITTER_CLEANUP_FAILURES_IGNORED_DEFAULT = false;
export const FILE_OUTPUT_COMMITTER_TASK_CLEANUP_ENABLED = 'mapreduce.fileoutputcommitter.task.cleanup.enabled';
export const FILE_OUTPUT_COMMITTER_TASK_CLEANUP_ENABLED_DEFAULT = false;
export const FILE_OUTPUT_COMMITTER_APPLICATION_ATTEMPT_ID = 'mapreduce.job.application.attempt.id';
export const FILE_OUTPUT_COMMITTER_FAILURE_ATTEMPTS = 'mapreduce.fileoutputcommitter.failures.attempts';
export const FILE_OUTPUT_COMMITTER_FAILURE_ATTEMPTS_DEFAULT = 1;

export const FILE_OUTPUT_COMMITTER_PENDING_DIRECTORY_NAME = '_temporary';
export const FILE_OUTPUT_COMMITTER_SUCCESS_MARKER_NAME = '_SUCCESS';

const temporaryDirectoryName = FILE_OUTPUT_COMMITTER_PENDING_DIRECTORY_NAME;
const successfulJobMarkerName = FILE_OUTPUT_COMMITTER_SUCCESS_MARKER_NAME;

/** Commits task files with Hadoop's FileOutputCommitter algorithms 1 and 2. */
export class FileOutputCommitter extends OutputCommitter {
  static readonly PENDING_DIR_NAME = FILE_OUTPUT_COMMITTER_PENDING_DIRECTORY_NAME;
  static readonly SUCCEEDED_FILE_NAME = FILE_OUTPUT_COMMITTER_SUCCESS_MARKER_NAME;
  static readonly SUCCESSFUL_JOB_OUTPUT_DIR_MARKER = FILE_OUTPUT_COMMITTER_MARK_SUCCESSFUL_JOBS;
  static readonly FILEOUTPUTCOMMITTER_ALGORITHM_VERSION = FILE_OUTPUT_COMMITTER_ALGORITHM_VERSION;
  static readonly FILEOUTPUTCOMMITTER_ALGORITHM_VERSION_DEFAULT = FILE_OUTPUT_COMMITTER_ALGORITHM_VERSION_DEFAULT;
  static readonly FILEOUTPUTCOMMITTER_CLEANUP_SKIPPED = FILE_OUTPUT_COMMITTER_CLEANUP_SKIPPED;
  static readonly FILEOUTPUTCOMMITTER_CLEANUP_FAILURES_IGNORED = FILE_OUTPUT_COMMITTER_CLEANUP_FAILURES_IGNORED;
  static readonly FILEOUTPUTCOMMITTER_FAILURE_ATTEMPTS = FILE_OUTPUT_COMMITTER_FAILURE_ATTEMPTS;
  static readonly FILEOUTPUTCOMMITTER_TASK_CLEANUP_ENABLED = FILE_OUTPUT_COMMITTER_TASK_CLEANUP_ENABLED;

  readonly #fileSystem: FileSystem;
  readonly #outputPath: Path;
  readonly #configuration: Configuration;
  readonly #algorithmVersion: number;

  constructor(fileSystem: FileSystem, outputPath: Path, configuration: Configuration) {
    super();
    this.#fileSystem = fileSystem;
    this.#outputPath = fileSystem.makeQualified(outputPath);
    this.#configuration = configuration;
    this.#algorithmVersion = configuration.getInt(
      FILE_OUTPUT_COMMITTER_ALGORITHM_VERSION,
      FILE_OUTPUT_COMMITTER_ALGORITHM_VERSION_DEFAULT,
    );
    if (this.#algorithmVersion !== 1 && this.#algorithmVersion !== 2) {
      throw new IllegalArgumentException(`${FILE_OUTPUT_COMMITTER_ALGORITHM_VERSION} must be 1 or 2: ${this.#algorithmVersion}`);
    }
  }

  getAlgorithmVersion(): number {
    return this.#algorithmVersion;
  }

  getTaskAttemptPath(context: TaskAttemptContext, applicationAttempt?: number): Path {
    const jobPath = applicationAttempt === undefined
      ? this.getJobAttemptPath(context) : this.getJobAttemptPathForAttempt(applicationAttempt);
    return new Path(new Path(jobPath, temporaryDirectoryName), context.getTaskAttemptID().toString());
  }

  override getWorkPath(context: TaskAttemptContext): Path {
    return this.getTaskAttemptPath(context);
  }

  async setupJob(context: OutputCommitterJobContext): Promise<void> {
    const jobAttemptPath = this.getJobAttemptPath(context);
    if (!await this.#fileSystem.mkdirs(jobAttemptPath)) {
      throw new HadoopIOException(`Could not create MapReduce job attempt directory: ${jobAttemptPath}`);
    }
  }

  override async commitJob(context: OutputCommitterJobContext): Promise<void> {
    const attempts = this.isCommitJobRepeatable(context)
      ? this.#configuration.getInt(
        FILE_OUTPUT_COMMITTER_FAILURE_ATTEMPTS,
        FILE_OUTPUT_COMMITTER_FAILURE_ATTEMPTS_DEFAULT,
      )
      : 1;
    if (!Number.isInteger(attempts) || attempts < 1) {
      throw new IllegalArgumentException(`${FILE_OUTPUT_COMMITTER_FAILURE_ATTEMPTS} must be positive: ${attempts}`);
    }

    let failure: unknown;
    for (let attempt = 0; attempt < attempts; attempt += 1) {
      try {
        await this.commitJobOnce(context);
        return;
      } catch (error) {
        failure = error;
      }
    }
    throw failure;
  }

  private async commitJobOnce(context: OutputCommitterJobContext): Promise<void> {
    if (this.#algorithmVersion === 1) {
      const jobAttemptPath = this.getJobAttemptPath(context);
      if (await this.#fileSystem.exists(jobAttemptPath)) {
        for (const status of await this.#fileSystem.listStatus(jobAttemptPath)) {
          if (status.getPath().getName() === temporaryDirectoryName) continue;
          await this.mergePath(status.getPath(), this.#outputPath);
        }
      }
    }

    if (!this.#configuration.getBoolean(
      FILE_OUTPUT_COMMITTER_CLEANUP_SKIPPED,
      FILE_OUTPUT_COMMITTER_CLEANUP_SKIPPED_DEFAULT,
    )) {
      try {
        await this.cleanupJob(context);
      } catch (error) {
        if (!this.#configuration.getBoolean(
          FILE_OUTPUT_COMMITTER_CLEANUP_FAILURES_IGNORED,
          FILE_OUTPUT_COMMITTER_CLEANUP_FAILURES_IGNORED_DEFAULT,
        )) throw error;
      }
    }

    if (this.#configuration.getBoolean(
      FILE_OUTPUT_COMMITTER_MARK_SUCCESSFUL_JOBS,
      FILE_OUTPUT_COMMITTER_MARK_SUCCESSFUL_JOBS_DEFAULT,
    )) {
      const marker = await this.#fileSystem.create(
        new Path(this.#outputPath, successfulJobMarkerName),
        { overwrite: this.isCommitJobRepeatable(context) },
      );
      await marker.close();
    }
  }

  override async abortJob(context: OutputCommitterJobContext, _state: OutputCommitterJobState): Promise<void> {
    await this.cleanupJob(context);
  }

  override isRecoverySupported(_context: OutputCommitterJobContext): boolean {
    return true;
  }

  override isCommitJobRepeatable(_context: OutputCommitterJobContext): boolean {
    return this.#algorithmVersion === 2;
  }

  async setupTask(_context: TaskAttemptContext): Promise<void> {}

  async needsTaskCommit(context: TaskAttemptContext): Promise<boolean> {
    return this.#fileSystem.exists(this.getTaskAttemptPath(context));
  }

  async commitTask(context: TaskAttemptContext): Promise<void> {
    const attemptPath = this.getTaskAttemptPath(context);
    if (!await this.#fileSystem.exists(attemptPath)) return;

    if (this.#algorithmVersion === 1) {
      const committedTaskPath = this.getCommittedTaskPath(context);
      if (await this.#fileSystem.exists(committedTaskPath)) {
        await this.deletePath(committedTaskPath);
      }
      const parent = committedTaskPath.getParent();
      if (parent !== undefined && !await this.#fileSystem.mkdirs(parent)) {
        throw new HadoopIOException(`Could not create committed task directory: ${parent}`);
      }
      if (!await this.#fileSystem.rename(attemptPath, committedTaskPath)) {
        throw new HadoopIOException(`Could not commit task output from ${attemptPath} to ${committedTaskPath}`);
      }
      return;
    }

    await this.mergePath(attemptPath, this.#outputPath);
    if (this.#configuration.getBoolean(
      FILE_OUTPUT_COMMITTER_TASK_CLEANUP_ENABLED,
      FILE_OUTPUT_COMMITTER_TASK_CLEANUP_ENABLED_DEFAULT,
    )) {
      await this.deletePath(attemptPath);
    }
  }

  async abortTask(context: TaskAttemptContext): Promise<void> {
    const attemptPath = this.getTaskAttemptPath(context);
    if (await this.#fileSystem.exists(attemptPath)) await this.deletePath(attemptPath);
  }

  override async recoverTask(context: TaskAttemptContext): Promise<void> {
    const attemptId = this.#configuration.getInt(FILE_OUTPUT_COMMITTER_APPLICATION_ATTEMPT_ID, 0);
    if (!Number.isSafeInteger(attemptId) || attemptId < 1) {
      throw new HadoopIOException('Cannot recover task output for the first application attempt');
    }

    const previousCommittedTaskPath = this.getCommittedTaskPathForAttempt(attemptId - 1, context);
    if (!await this.#fileSystem.exists(previousCommittedTaskPath)) return;

    if (this.#algorithmVersion === 1) {
      const committedTaskPath = this.getCommittedTaskPath(context);
      if (await this.#fileSystem.exists(committedTaskPath)) await this.deletePath(committedTaskPath);
      const parent = committedTaskPath.getParent();
      if (parent !== undefined && !await this.#fileSystem.exists(parent)) {
        if (!await this.#fileSystem.mkdirs(parent) && !await this.#fileSystem.exists(parent)) {
          throw new HadoopIOException(`Could not create committed task directory: ${parent}`);
        }
      }
      if (!await this.#fileSystem.rename(previousCommittedTaskPath, committedTaskPath)) {
        throw new HadoopIOException(`Could not recover task output from ${previousCommittedTaskPath} to ${committedTaskPath}`);
      }
      return;
    }

    await this.mergePath(previousCommittedTaskPath, this.#outputPath);
  }

  getJobAttemptPath(_context: OutputCommitterJobContext): Path {
    const attemptId = this.#configuration.getInt(FILE_OUTPUT_COMMITTER_APPLICATION_ATTEMPT_ID, 0);
    return this.getJobAttemptPathForAttempt(attemptId);
  }

  private getJobAttemptPathForAttempt(attemptId: number): Path {
    if (!Number.isSafeInteger(attemptId) || attemptId < 0) {
      throw new IllegalArgumentException(`Invalid MapReduce application attempt ID: ${attemptId}`);
    }
    return new Path(new Path(this.#outputPath, temporaryDirectoryName), String(attemptId));
  }

  getCommittedTaskPath(context: TaskAttemptContext, applicationAttempt?: number): Path {
    const jobPath = applicationAttempt === undefined
      ? this.getJobAttemptPath(context) : this.getJobAttemptPathForAttempt(applicationAttempt);
    return new Path(jobPath, context.getTaskAttemptID().getTaskID().toString());
  }

  private getCommittedTaskPathForAttempt(attemptId: number, context: TaskAttemptContext): Path {
    return new Path(
      new Path(new Path(this.#outputPath, temporaryDirectoryName), String(attemptId)),
      context.getTaskAttemptID().getTaskID().toString(),
    );
  }

  override async cleanupJob(_context: OutputCommitterJobContext): Promise<void> {
    const pendingPath = new Path(this.#outputPath, temporaryDirectoryName);
    if (await this.#fileSystem.exists(pendingPath)) await this.deletePath(pendingPath);
  }

  private async deletePath(path: Path): Promise<void> {
    if (!await this.#fileSystem.delete(path, true) && await this.#fileSystem.exists(path)) {
      throw new HadoopIOException(`Could not delete MapReduce output path: ${path}`);
    }
  }

  private async mergePath(source: Path, destination: Path): Promise<void> {
    let sourceStatus;
    try {
      sourceStatus = await this.#fileSystem.getFileStatus(source);
    } catch (error) {
      if (error instanceof FileNotFoundException) return;
      throw error;
    }

    if (!sourceStatus.isDirectory()) {
      if (await this.#fileSystem.exists(destination)) await this.deletePath(destination);
      if (!await this.#fileSystem.rename(source, destination)) {
        throw new HadoopIOException(`Could not move committed output from ${source} to ${destination}`);
      }
      return;
    }

    let destinationStatus;
    if (await this.#fileSystem.exists(destination)) {
      destinationStatus = await this.#fileSystem.getFileStatus(destination);
    }
    if (destinationStatus !== undefined) {
      if (!destinationStatus.isDirectory()) {
        await this.deletePath(destination);
        destinationStatus = undefined;
      }
    }

    if (destinationStatus === undefined && this.#algorithmVersion === 1) {
      if (!await this.#fileSystem.rename(source, destination)) {
        throw new HadoopIOException(`Could not move committed output from ${source} to ${destination}`);
      }
      return;
    }

    if (!await this.#fileSystem.mkdirs(destination)) {
      const destinationNowExists = await this.#fileSystem.exists(destination);
      if (!destinationNowExists) {
        throw new HadoopIOException(`Could not create committed output directory: ${destination}`);
      }
    }
    for (const child of await this.#fileSystem.listStatus(source)) {
      await this.mergePath(child.getPath(), new Path(destination, child.getPath().getName()));
    }
  }
}
