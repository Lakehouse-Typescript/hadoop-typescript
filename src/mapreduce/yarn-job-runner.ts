import { randomUUID } from 'node:crypto';
import { userInfo } from 'node:os';
import { setTimeout as delay } from 'node:timers/promises';
import { Configuration } from '../common/config/configuration.js';
import { FileSystem } from '../common/fs/file-system.js';
import { FileAlreadyExistsException, HadoopIOException } from '../common/fs/errors.js';
import { FsPermission } from '../common/fs/fs-permission.js';
import { Path } from '../common/fs/path.js';
import { DataInputBuffer } from '../common/io/index.js';
import { getHadoopCredentials, withHadoopCredentials } from '../common/security/credentials.js';
import '../common/fs/view-file-system.js';
import '../hdfs/index.js';
import { YarnClient, type YarnClientOptions } from '../yarn/client/yarn-client.js';
import { selectYarnCredentialTokens } from '../yarn/protocol/amrm-token.js';
import {
  YarnApplicationState, YarnFinalApplicationStatus,
  type YarnApplicationId, type YarnApplicationReport, type YarnResource,
} from '../yarn/protocol/application-client-protocol.js';
import {
  encodeYarnContainerLaunchContext, type YarnLocalResource,
} from '../yarn/protocol/container-management-protocol.js';
import type { InputFormat, OutputFormat } from './classes.js';
import { Counters } from './counters.js';
import { JobID } from './ids.js';
import type { Job } from './job.js';
import { MRJobConfig } from './job-config.js';
import { FileInputFormat } from './input/file-input-format.js';
import { FileSplit } from './input/file-split.js';
import { instantiate, MAPREDUCE_FRAMEWORK_NAME, sortSplitsBySize } from './local-job-runner.js';
import { FileOutputFormat } from './output/file-output-format.js';
import { createRegisteredInputSplit } from './split/input-split-factory.js';
import {
  decodeJobResources, encodeJobResource, encodeJobResources, readJobArtifact, taskOutputDirectory, writeJobArtifact, writeYarnJobSplits,
  type YarnJobManifest,
} from './yarn-job-artifacts.js';
import { removePublicationMarker } from './yarn-job-recovery.js';

export interface YarnMapReduceOptions {
  /** Executable and arguments for the localized runtime, before the master or task arguments. */
  readonly command: readonly string[];
  /** Localized JavaScript module exporting registerMapReduceClasses. */
  readonly modulePath?: string;
  readonly localResources?: ReadonlyMap<string, YarnLocalResource>;
  readonly environment?: Readonly<Record<string, string>>;
  readonly credentials?: Uint8Array;
  readonly taskCredentialKinds?: readonly string[];
  readonly stagingDirectory?: Path | string;
  readonly applicationMasterResource?: YarnResource;
  readonly taskResource?: YarnResource;
  readonly clientOptions?: Omit<YarnClientOptions, 'configuration'>;
  readonly pollIntervalMs?: number;
  readonly keepStagingFiles?: boolean;
}

export interface YarnMapReduceSubmission {
  readonly job: Job;
  readonly options: YarnMapReduceOptions;
}

export type YarnMapReduceJobFactory = () => YarnMapReduceSubmission | Promise<YarnMapReduceSubmission>;

/** Submits TypeScript MapReduce jobs to YARN using a shared filesystem for shuffle data. */
export class YarnMapReduceRunner {
  async submit(job: Job, options: YarnMapReduceOptions): Promise<YarnMapReduceJobHandle> {
    return withHadoopCredentials(options.credentials, () =>
      FileSystem.withFileSystemScope(() => this.submitInScope(job, options)));
  }

  private async submitInScope(job: Job, options: YarnMapReduceOptions): Promise<YarnMapReduceJobHandle> {
    validateOptions(options);
    const configuration = job.getConfiguration().clone({ additionalLayers: ['hdfs', 'yarn'] });
    configuration.set(MAPREDUCE_FRAMEWORK_NAME, 'yarn');
    const inputPaths = FileInputFormat.getInputPaths(configuration);
    const inputFormat = instantiate<InputFormat>(job.getInputFormatClass(), [{ configuration }]);
    if (inputFormat instanceof FileInputFormat && inputPaths.length === 0) {
      throw new HadoopIOException('No MapReduce input paths were provided');
    }
    const { fileSystem: outputFs, outputPath } = await FileOutputFormat.checkOutputSpecs(configuration);
    await instantiate<OutputFormat>(job.getOutputFormatClass()).checkOutputSpecs(outputFs, outputPath, configuration);
    const qualifiedOutputPath = outputFs.makeQualified(outputPath);
    FileOutputFormat.setOutputPath(configuration, qualifiedOutputPath);
    const reduceCount = job.getNumReduceTasks();
    if (!Number.isSafeInteger(reduceCount) || reduceCount < 0) throw new RangeError('Invalid number of reducers');
    const maximumApplicationAttempts = configuration.getInt(MRJobConfig.AM_MAX_ATTEMPTS, MRJobConfig.DEFAULT_AM_MAX_ATTEMPTS);
    if (!Number.isSafeInteger(maximumApplicationAttempts) || maximumApplicationAttempts < 1) {
      throw new RangeError('The maximum number of application attempts must be positive');
    }
    const inputSplits = sortSplitsBySize(await inputFormat.getSplits(FileSystem.get(configuration), inputPaths));
    const registeredSplits = new Set<string>();
    const splitFilesystems = new Map<string, FileSystem>();
    const splits = inputSplits.map((split) => {
      if (!registeredSplits.has(split.className)) {
        createRegisteredInputSplit(job.getClassRegistry(), split.className, configuration);
        registeredSplits.add(split.className);
      }
      if (!(split instanceof FileSplit) || split.constructor !== FileSplit) return split;
      const path = split.getPath();
      const uri = path.toUri();
      if (path.isAbsolute() && uri.scheme !== undefined && (uri.authority !== undefined || uri.scheme === 'file')) return split;
      const key = (uri.scheme ?? '') + '://' + (uri.authority ?? '');
      let filesystem = splitFilesystems.get(key);
      if (filesystem === undefined) {
        filesystem = FileSystem.get(path, configuration);
        splitFilesystems.set(key, filesystem);
      }
      const qualified = filesystem.makeQualified(path);
      return new FileSplit(qualified, split.getStart(), split.getLength(), split.getLocations());
    });
    const outputParent = qualifiedOutputPath.getParent();
    if (outputParent === undefined) throw new HadoopIOException('Output path must have a parent: ' + outputPath);
    const outputStagingPath = new Path(outputParent, '.' + qualifiedOutputPath.getName() + '.' + randomUUID() + '.tmp');
    const clientOptions = { ...options.clientOptions, configuration };
    const client = await YarnClient.connect(clientOptions);
    let directory: Path | undefined;
    let artifactFs: FileSystem | undefined;
    let submitted = false;
    try {
      const { applicationId, maximumCapability } = await client.getNewApplication();
      const jobId = new JobID(applicationId.clusterTimestamp.toString(), applicationId.id);
      const masterResource = options.applicationMasterResource ?? {
        memory: configuration.getLong('yarn.app.mapreduce.am.resource.mb', 1536n),
        virtualCores: configuration.getInt('yarn.app.mapreduce.am.resource.cpu-vcores', 1),
      };
      const taskResource = options.taskResource ?? getTaskResource(configuration, splits.length > 0, reduceCount > 0);
      checkResource(masterResource, maximumCapability);
      checkResource(taskResource, maximumCapability);
      const user = (configuration.get(MRJobConfig.USER_NAME) ?? currentUserName()).split(/[\\/@]/, 1)[0]!;
      if (user.length === 0 || user === '.' || user === '..') throw new HadoopIOException('Invalid job user');
      configuration.set(MRJobConfig.USER_NAME, user);
      const root = options.stagingDirectory === undefined
        ? new Path(new Path(new Path(configuration.get('yarn.app.mapreduce.am.staging-dir', '/tmp/hadoop-yarn/staging'), user), '.staging'))
        : options.stagingDirectory instanceof Path ? options.stagingDirectory : new Path(options.stagingDirectory);
      artifactFs = FileSystem.get(root, configuration);
      directory = artifactFs.makeQualified(new Path(root, jobId.toString() + '-' + randomUUID()));
      if (!await artifactFs.mkdirs(directory, new FsPermission(0o700))) {
        throw new HadoopIOException('Could not create job directory: ' + directory);
      }
      configuration.set(MRJobConfig.ID, jobId.toString());
      job.setJobID(jobId);
      job.getConfiguration().set(MRJobConfig.ID, jobId.toString());
      job.getConfiguration().set(MAPREDUCE_FRAMEWORK_NAME, 'yarn');
      await writeYarnJobSplits(artifactFs, directory, splits);
      const resources = options.localResources ?? new Map<string, YarnLocalResource>();
      const manifest: YarnJobManifest = {
        version: 1, jobId: jobId.toString(), submittedAt: Date.now(),
        configuration: [...configuration].map(({ name, value }) => [name, configuration.get(name, value)] as const),
        outputStagingPath: outputStagingPath.toString(), command: [...options.command],
        ...(options.modulePath === undefined ? {} : { modulePath: options.modulePath }),
        ...(options.environment === undefined ? {} : { environment: options.environment }),
        ...(options.taskCredentialKinds === undefined ? {} : { taskCredentialKinds: options.taskCredentialKinds }),
        localResources: encodeJobResources(resources), taskResource: encodeJobResource(taskResource),
        mapCount: splits.length, reduceCount,
      };
      await writeJobArtifact(artifactFs, new Path(directory, 'job.json'), Buffer.from(JSON.stringify(manifest)));
      const credentials = await getHadoopCredentials();
      const taskCredentials = credentials === undefined ? undefined
        : selectYarnCredentialTokens(credentials, options.taskCredentialKinds ?? ['HDFS_DELEGATION_TOKEN']);
      const launchContext = encodeYarnContainerLaunchContext({
        localResources: decodeJobResources(manifest.localResources),
        ...(options.environment === undefined ? {} : { environment: options.environment }),
        ...(taskCredentials === undefined ? {} : { tokens: taskCredentials }),
        commands: [yarnCommand([...options.command, 'master', directory.toString()])],
      });
      submitted = true;
      await client.submitApplication({
        applicationId, applicationMasterContainerSpec: launchContext, resource: masterResource,
        applicationName: job.getJobName() || jobId.toString(), applicationType: 'MAPREDUCE',
        queue: configuration.get('mapreduce.job.queuename', 'default'),
        maxAppAttempts: maximumApplicationAttempts, keepContainersAcrossApplicationAttempts: false,
      });
      return new YarnMapReduceJobHandle(applicationId, directory, outputStagingPath, configuration, options);
    } catch (error) {
      if (!submitted && directory !== undefined && artifactFs !== undefined) {
        await artifactFs.delete(directory, true).catch(() => false);
      }
      if (submitted && directory !== undefined) {
        throw new HadoopIOException('Submission may have reached YARN; job files remain at ' + directory, { cause: error });
      }
      throw error;
    } finally {
      client.close();
    }
  }

  async run(job: Job, options: YarnMapReduceOptions, signal?: AbortSignal): Promise<YarnApplicationReport> {
    return (await this.submit(job, options)).waitForCompletion(signal);
  }
}

/** A submitted YARN job and its staged artifacts. */
export class YarnMapReduceJobHandle {
  #counters: Promise<Counters> | undefined;
  #historyPath: Path | undefined;
  #report: YarnApplicationReport | undefined;
  #finalization: Promise<YarnApplicationReport> | undefined;
  #cleanupError: unknown;
  readonly #configuration: Configuration;
  readonly #options: YarnMapReduceOptions;

  /** @internal */
  constructor(
    readonly applicationId: YarnApplicationId,
    readonly jobDirectory: Path,
    readonly outputStagingPath: Path,
    configuration: Configuration,
    options: YarnMapReduceOptions,
  ) {
    this.#configuration = configuration;
    this.#options = options;
  }

  get cleanupError(): unknown {
    return this.#cleanupError;
  }

  async getReport(): Promise<YarnApplicationReport> {
    if (this.#report !== undefined) return this.#report;
    const client = await YarnClient.connect({ ...this.#options.clientOptions, configuration: this.#configuration });
    try {
      return await client.getApplicationReport(this.applicationId);
    } finally {
      client.close();
    }
  }

  async waitForCompletion(signal?: AbortSignal): Promise<YarnApplicationReport> {
    if (this.#report !== undefined) return this.#report;
    if (this.#finalization !== undefined) return this.#finalization;
    const client = await YarnClient.connect({ ...this.#options.clientOptions, configuration: this.#configuration });
    try {
      for (;;) {
        signal?.throwIfAborted();
        const report = await client.getApplicationReport(this.applicationId);
        if (isTerminal(report.state)) {
          this.#finalization ??= this.finalizeReport(report).catch((error: unknown) => {
            this.#finalization = undefined;
            throw error;
          });
          return await this.#finalization;
        }
        await delay(this.#options.pollIntervalMs ?? 1000, undefined, signal === undefined ? {} : { signal });
      }
    } finally {
      client.close();
    }
  }

  async getCounters(): Promise<Counters> {
    this.#counters ??= withHadoopCredentials(this.#options.credentials, () => FileSystem.withFileSystemScope(async () => {
      const fs = FileSystem.get(this.jobDirectory, this.#configuration);
      const bytes = await readJobArtifact(fs, new Path(this.jobDirectory, 'counters.bin'));
      const counters = new Counters(this.#configuration);
      counters.readFields(new DataInputBuffer(bytes));
      return counters;
    })).catch((error: unknown) => {
      this.#counters = undefined;
      throw error;
    });
    return this.#counters;
  }

  async getHistoryPath(): Promise<Path | undefined> {
    if (this.#historyPath !== undefined) return this.#historyPath;
    return withHadoopCredentials(this.#options.credentials, () => FileSystem.withFileSystemScope(async () => {
      const fs = FileSystem.get(this.jobDirectory, this.#configuration);
      const marker = new Path(this.jobDirectory, 'history-path.txt');
      if (!await fs.exists(marker)) return undefined;
      this.#historyPath = new Path((await readJobArtifact(fs, marker)).toString('utf8'));
      return this.#historyPath;
    }));
  }

  private async finalizeReport(report: YarnApplicationReport): Promise<YarnApplicationReport> {
    if (report.finalStatus === YarnFinalApplicationStatus.SUCCEEDED) {
      await this.getCounters();
      try {
        if (await this.getHistoryPath() === undefined) {
          throw new HadoopIOException('Job history was not published; staging files were retained');
        }
        await withHadoopCredentials(this.#options.credentials, () => FileSystem.withFileSystemScope(async () => {
          const outputPath = FileOutputFormat.getOutputPath(this.#configuration);
          if (outputPath !== null) {
            await removePublicationMarker(FileSystem.get(outputPath, this.#configuration), outputPath, this.outputStagingPath);
          }
          if (!this.#options.keepStagingFiles) {
            await FileSystem.get(this.outputStagingPath, this.#configuration).delete(taskOutputDirectory(this.outputStagingPath), true);
            await FileSystem.get(this.jobDirectory, this.#configuration).delete(this.jobDirectory, true);
          }
        }));
      } catch (error) {
        this.#cleanupError = error;
      }
    }
    this.#report = report;
    return report;
  }

  async cleanup(): Promise<void> {
    await this.#finalization?.catch(() => undefined);
    await this.#counters?.catch(() => undefined);
    const report = this.#report ?? await this.getReport();
    if (!isTerminal(report.state)) throw new HadoopIOException('Cannot clean up a running YARN job');
    await withHadoopCredentials(this.#options.credentials, () => FileSystem.withFileSystemScope(async () => {
      const outputFs = FileSystem.get(this.outputStagingPath, this.#configuration);
      await outputFs.delete(this.outputStagingPath, true);
      await outputFs.delete(taskOutputDirectory(this.outputStagingPath), true);
      await FileSystem.get(this.jobDirectory, this.#configuration).delete(this.jobDirectory, true);
    }));
  }
}

export function yarnCommand(parts: readonly string[]): string {
  return parts.map((part) => "'" + part.replaceAll("'", "'\\''") + "'").join(' ');
}

function validateOptions(options: YarnMapReduceOptions): void {
  if (options.command.length === 0 || options.command.some((part) => part.length === 0 || /[\0\r\n]/.test(part))) {
    throw new RangeError('The YARN runtime command must contain valid arguments');
  }
  if (options.pollIntervalMs !== undefined && (!Number.isSafeInteger(options.pollIntervalMs) || options.pollIntervalMs < 1)) {
    throw new RangeError('The YARN poll interval must be positive');
  }
  for (const [name, value] of Object.entries(options.environment ?? {})) {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name) || value.includes('\0')) throw new RangeError('Invalid YARN environment');
  }
}

function checkResource(resource: YarnResource, maximum: YarnResource): void {
  if (resource.memory <= 0n || !Number.isSafeInteger(resource.virtualCores) || resource.virtualCores <= 0
    || (maximum.memory > 0n && resource.memory > maximum.memory)
    || (maximum.virtualCores > 0 && resource.virtualCores > maximum.virtualCores)) {
    throw new RangeError('YARN resource request exceeds the available capability');
  }
}

function maxLong(left: bigint, right: bigint): bigint {
  return left > right ? left : right;
}

function getTaskResource(configuration: Configuration, hasMaps: boolean, hasReduces: boolean): YarnResource {
  const minimumMemory = configuration.getLong('yarn.scheduler.minimum-allocation-mb', 1024n);
  const minimumCores = configuration.getInt('yarn.scheduler.minimum-allocation-vcores', 1);
  const memory = (type: 'map' | 'reduce'): bigint => {
    const value = configuration.getLong('mapreduce.' + type + '.memory.mb', minimumMemory);
    return value > 0n ? value : minimumMemory;
  };
  const cores = (type: 'map' | 'reduce'): number => {
    const value = configuration.getInt('mapreduce.' + type + '.cpu.vcores', minimumCores);
    return value > 0 ? value : minimumCores;
  };
  return {
    memory: hasMaps && hasReduces ? maxLong(memory('map'), memory('reduce')) : memory(hasReduces ? 'reduce' : 'map'),
    virtualCores: hasMaps && hasReduces ? Math.max(cores('map'), cores('reduce')) : cores(hasReduces ? 'reduce' : 'map'),
  };
}

function currentUserName(): string {
  try {
    return userInfo().username;
  } catch {
    const user = process.env.USER ?? process.env.USERNAME;
    if (user === undefined) throw new HadoopIOException('Could not determine the job user');
    return user;
  }
}

function isTerminal(state: YarnApplicationState): boolean {
  return state === YarnApplicationState.FINISHED || state === YarnApplicationState.FAILED || state === YarnApplicationState.KILLED;
}
