import { FileAlreadyExistsException, HadoopIOException } from '../common/fs/errors.js';
import { FileSystem } from '../common/fs/file-system.js';
import { Path } from '../common/fs/path.js';
import { DataInputBuffer, DataOutputBuffer } from '../common/io/index.js';
import type { HadoopRpcToken } from '../common/ipc/index.js';
import {
  YarnApplicationMasterTaskRunner, type YarnApplicationMasterTaskRunResult, type YarnApplicationTaskDefinition,
  type YarnApplicationTaskStatus,
} from '../yarn/application-master-task-runner.js';
import { YarnClient } from '../yarn/client/yarn-client.js';
import {
  YarnApplicationState, YarnFinalApplicationStatus, type YarnApplicationAttemptId,
} from '../yarn/protocol/application-client-protocol.js';
import { selectYarnCredentialTokens } from '../yarn/protocol/amrm-token.js';
import type { OutputCommitterJobState } from './classes.js';
import { Counters, JobCounter, JOB_COUNTER_GROUP } from './counters.js';
import { YarnJobHistory } from './history/yarn-job-history.js';
import { JobID, TaskAttemptID, TaskID, TaskType } from './ids.js';
import { MRJobConfig } from './job-config.js';
import { LocalTaskAttemptContext } from './local-job-runner.js';
import {
  FILE_OUTPUT_COMMITTER_MARK_SUCCESSFUL_JOBS, FILE_OUTPUT_COMMITTER_MARK_SUCCESSFUL_JOBS_DEFAULT,
  FileOutputCommitter,
} from './output/file-output-committer.js';
import { FileOutputFormat } from './output/file-output-format.js';
import {
  decodeJobResource, decodeJobResources, mapWinnersPath, readJobArtifact, taskAttemptDirectory, taskOutputDirectory,
  type YarnJobManifest, type YarnMapWinner,
} from './yarn-job-artifacts.js';
import {
  markPublication, publicationMatches, removePublicationMarker, restoreTaskStatus, writeAtomicJobArtifact,
  YarnJobRecovery, type YarnTaskResult,
} from './yarn-job-recovery.js';
import { yarnCommand } from './yarn-job-runner.js';
import { YarnMapReduceSpeculator } from './yarn-speculator.js';
import { createYarnJobOutput, loadYarnJob } from './yarn-task-runtime.js';

/** Runs the application master for one submitted MapReduce job. */
export async function runYarnMapReduceApplication(
  manifest: YarnJobManifest, directory: Path, applicationAttemptId: YarnApplicationAttemptId,
  amrmToken: HadoopRpcToken, credentials?: Uint8Array, signal?: AbortSignal,
) {
  const applicationId = applicationAttemptId.applicationId;
  const applicationAttempt = applicationAttemptId.attemptId;
  const jobId = new JobID(applicationId.clusterTimestamp.toString(), applicationId.id);
  if (manifest.jobId !== jobId.toString()) throw new HadoopIOException('The job belongs to a different YARN application');
  const job = await loadYarnJob(manifest);
  const configuration = job.getConfiguration();
  const outputPath = FileOutputFormat.getOutputPath(job);
  if (outputPath === null) throw new HadoopIOException('MapReduce output directory is not set');
  const output = createYarnJobOutput(job, manifest, applicationAttempt);
  const outputFs = output.fileSystem;
  const finalPath = outputFs.makeQualified(outputPath);
  const artifactFs = FileSystem.get(directory, configuration);
  const history = new YarnJobHistory(artifactFs, directory, manifest, configuration, applicationAttemptId);
  let historyFailed = false;
  const withHistory = async (operation: () => Promise<unknown>): Promise<void> => {
    if (historyFailed) return;
    try {
      await operation();
    } catch (error) {
      historyFailed = true;
      await history.recordError(error);
    }
  };
  await withHistory(() => history.start());
  const runnerOptions = {
    applicationAttemptId, amrmToken, resource: decodeJobResource(manifest.taskResource),
    configuration, ...(signal === undefined ? {} : { signal }),
  };

  if (await outputFs.exists(finalPath)) {
    if (applicationAttempt > 1 && !await outputFs.exists(output.stagingPath)
      && await publicationMatches(outputFs, finalPath, output.stagingPath)) {
      await readJobArtifact(artifactFs, new Path(directory, 'counters.bin'));
      const recovered = await new YarnJobRecovery(artifactFs, directory, applicationAttempt,
        manifest.mapCount, manifest.reduceCount).load();
      const recoveredResults = new Map<string, YarnTaskResult>();
      for (const [taskId, checkpoint] of recovered) {
        if (checkpoint.result !== undefined) recoveredResults.set(taskId, checkpoint.result);
      }
      await withHistory(() => history.publish([...recovered.values()].map((checkpoint) => restoreTaskStatus(checkpoint, true)),
        recoveredResults, YarnFinalApplicationStatus.SUCCEEDED, ''));
      const result = await new YarnApplicationMasterTaskRunner(runnerOptions).run([]);
      if (result.finalStatus === YarnFinalApplicationStatus.SUCCEEDED) {
        await removePublicationMarker(outputFs, finalPath, output.stagingPath).catch(() => {});
      }
      return result;
    }
    const nested = new Path(finalPath, output.stagingPath.getName());
    if (await publicationMatches(outputFs, nested, output.stagingPath)) {
      await outputFs.delete(nested, true);
    }
    throw new FileAlreadyExistsException('Output directory already exists: ' + finalPath);
  }

  const recovery = new YarnJobRecovery(artifactFs, directory, applicationAttempt, manifest.mapCount, manifest.reduceCount);
  const checkpoints = await recovery.load();
  const fileCommitter = output.committer instanceof FileOutputCommitter && output.committer.constructor === FileOutputCommitter
    ? output.committer : undefined;
  const taskCommitter = fileCommitter === undefined ? undefined
    : new FileOutputCommitter(outputFs, taskOutputDirectory(output.stagingPath), output.configuration);
  const recover = configuration.getBoolean(MRJobConfig.AM_JOB_RECOVERY_ENABLE, true)
    && fileCommitter !== undefined && fileCommitter.isRecoverySupported(output.jobContext);
  const initialTaskStatuses = new Map<string, YarnApplicationTaskStatus>();
  const results = new Map<string, YarnTaskResult>();
  for (const [taskId, checkpoint] of checkpoints) {
    initialTaskStatuses.set(taskId, restoreTaskStatus(checkpoint, recover));
    if (recover && checkpoint.result !== undefined) results.set(taskId, checkpoint.result);
  }
  const initialReports = new Set(initialTaskStatuses.keys());
  const speculator = new YarnMapReduceSpeculator(
    artifactFs, directory, applicationAttempt, configuration, manifest.mapCount, manifest.reduceCount,
  );
  for (const [taskId, result] of results) speculator.complete(taskId, result.durationMs);

  const stageExists = await outputFs.exists(output.stagingPath);
  if (applicationAttempt === 1 && stageExists) {
    throw new HadoopIOException('MapReduce staging output already exists: ' + output.stagingPath);
  }
  if (applicationAttempt > 1 && !recover) {
    if (stageExists && !await outputFs.delete(output.stagingPath, true)) {
      throw new HadoopIOException('Could not reset MapReduce staging output: ' + output.stagingPath);
    }
    const countersPath = new Path(directory, 'counters.bin');
    if (await artifactFs.exists(countersPath)) await artifactFs.delete(countersPath);
  }
  const stagedComplete = recover && stageExists && await publicationMatches(outputFs, output.stagingPath, output.stagingPath);
  if (stagedComplete && (checkpoints.size !== manifest.mapCount + manifest.reduceCount
    || [...checkpoints.values()].some((checkpoint) => checkpoint.state !== 'SUCCEEDED'))) {
    throw new HadoopIOException('Published MapReduce staging output has incomplete task checkpoints');
  }
  if (!stagedComplete) {
    const parent = output.stagingPath.getParent();
    if (parent === undefined || !await outputFs.mkdirs(parent) || !await outputFs.mkdirs(output.stagingPath)) {
      throw new HadoopIOException('Could not create MapReduce staging output: ' + output.stagingPath);
    }
    await output.committer.setupJob(output.jobContext);
  }

  let completion: AbortSignal | undefined;
  let winnersWritten: Promise<void> | undefined;
  const winners = new Array<YarnMapWinner | undefined>(manifest.mapCount);
  const statuses = new Map<string, YarnApplicationTaskStatus>();
  const localResources = decodeJobResources(manifest.localResources);
  const taskCredentials = credentials === undefined ? undefined
    : selectYarnCredentialTokens(credentials, manifest.taskCredentialKinds ?? ['HDFS_DELEGATION_TOKEN']);
  const ensureWinners = (): Promise<void> => {
    if (winnersWritten !== undefined) return winnersWritten;
    if (winners.includes(undefined)) throw new HadoopIOException('Map output is not ready for reducers');
    winnersWritten = writeAtomicJobArtifact(artifactFs, mapWinnersPath(directory, applicationAttempt),
      Buffer.from(JSON.stringify(winners)));
    return winnersWritten;
  };
  const makeTask = (kind: 'm' | 'r', index: number): YarnApplicationTaskDefinition => ({
    id: kind + '-' + index,
    stage: kind === 'm' ? 0 : 1,
    maximumAttempts: configuration.getInt(
      kind === 'm' ? MRJobConfig.MAP_MAX_ATTEMPTS : MRJobConfig.REDUCE_MAX_ATTEMPTS,
      kind === 'm' ? MRJobConfig.DEFAULT_MAP_MAX_ATTEMPTS : MRJobConfig.DEFAULT_REDUCE_MAX_ATTEMPTS,
    ),
    createLaunchContext: async ({ attempt }) => {
      if (kind === 'r') await ensureWinners();
      return {
        localResources,
        ...(manifest.environment === undefined ? {} : { environment: manifest.environment }),
        ...(taskCredentials === undefined ? {} : { tokens: taskCredentials }),
        commands: [yarnCommand([...manifest.command, 'task', directory.toString(), kind, String(index),
          String(attempt), String(applicationAttempt)])],
      };
    },
  });
  const tasks: YarnApplicationTaskDefinition[] = [];
  for (let index = 0; index < manifest.mapCount; index += 1) tasks.push(makeTask('m', index));
  for (let index = 0; index < manifest.reduceCount; index += 1) tasks.push(makeTask('r', index));

  /** Returns how the job ended, or undefined when another application attempt may continue it. */
  const getEndedJobState = async (result: YarnApplicationMasterTaskRunResult): Promise<OutputCommitterJobState | undefined> => {
    const cancelled = signal?.aborted === true;
    const completionFailed = completion !== undefined && !completion.aborted;
    if (!cancelled && (completionFailed || result.tasks.some((task) => task.state === 'FAILED'))) return 'FAILED';
    const clientConfiguration = configuration.clone();
    clientConfiguration.setInt('yarn.resourcemanager.connect.max-wait.ms', 10_000);
    const client = await YarnClient.connect({ configuration: clientConfiguration });
    try {
      const report = await client.getApplicationReport(applicationId);
      if (report.state === YarnApplicationState.KILLED) return 'KILLED';
      const current = report.state === YarnApplicationState.RUNNING
        && report.currentApplicationAttemptId?.attemptId === applicationAttempt;
      if (!current) return undefined;
      return result.finalStatus === YarnFinalApplicationStatus.KILLED ? 'KILLED' : 'FAILED';
    } finally {
      client.close();
    }
  };

  const runner = new YarnApplicationMasterTaskRunner({
    ...runnerOptions, initialTaskStatuses, statusUpdateConcurrency: 32,
    selectSpeculativeTasks: (running) => fileCommitter === undefined ? [] : speculator.select(running),
    onTaskStatus: async (status) => {
      const match = /^([mr])-(\d+)$/.exec(status.taskId);
      if (match === null) throw new HadoopIOException('Invalid MapReduce task: ' + status.taskId);
      const kind = match[1] as 'm' | 'r';
      const index = Number(match[2]);
      if (status.state === 'RUNNING') speculator.start(status.taskId, status.attempts);
      if (status.state === 'PENDING' || status.state === 'FAILED') speculator.clearAttempts(status.taskId);
      let result = results.get(status.taskId);
      if (status.state === 'SUCCEEDED' && result === undefined) {
        const outputTask = kind === 'r' || manifest.reduceCount === 0;
        const winningAttempt = status.successfulAttempt ?? status.attempts;
        const taskId = new TaskID(jobId, kind === 'm' ? TaskType.MAP : TaskType.REDUCE, index);
        const context = new LocalTaskAttemptContext(output.configuration, new TaskAttemptID(taskId, winningAttempt - 1));
        const durationMs = speculator.duration(status.taskId, winningAttempt);
        result = {
          applicationAttempt, attempt: winningAttempt,
          hasOutput: outputTask && await (taskCommitter ?? output.committer).needsTaskCommit(context),
          ...(durationMs === undefined ? {} : { durationMs }),
        };
      }
      const initialReport = initialReports.delete(status.taskId);
      if (!initialReport || (recover && checkpoints.get(status.taskId)?.state === 'RUNNING')) {
        await recovery.record(status, status.state === 'SUCCEEDED' ? result : undefined);
      }
      await withHistory(() => history.record(status));
      statuses.set(status.taskId, status);
      if (status.state === 'SUCCEEDED' && result !== undefined) {
        results.set(status.taskId, result);
        speculator.complete(status.taskId, result.durationMs);
        if (kind === 'm') winners[index] = { applicationAttempt: result.applicationAttempt, attempt: result.attempt };
      }
    },
    onTasksStopped: async (result) => {
      // A commit that has started may already have published output.
      if (await recovery.jobCommitStarted()) return;
      const state = await getEndedJobState(result);
      if (state !== undefined) await output.committer.abortJob(output.jobContext, state);
    },
    onTasksComplete: async (completionSignal) => {
      completion = completionSignal;
      const checkCancelled = (): void => {
        signal?.throwIfAborted();
        completionSignal.throwIfAborted();
      };
      checkCancelled();
      const counters = new Counters(configuration);
      const jobCommitStarted = recover && await recovery.jobCommitStarted();
      for (const task of tasks) {
        checkCancelled();
        const status = statuses.get(task.id);
        if (status === undefined) throw new HadoopIOException('Missing MapReduce task status: ' + task.id);
        const match = /^([mr])-(\d+)$/.exec(status.taskId);
        const result = results.get(status.taskId);
        if (match === null || status.state !== 'SUCCEEDED' || result === undefined) {
          throw new HadoopIOException('Incomplete MapReduce task');
        }
        const kind = match[1] as 'm' | 'r';
        const index = Number(match[2]);
        if (!stagedComplete && result.hasOutput) {
          const taskId = new TaskID(jobId, kind === 'm' ? TaskType.MAP : TaskType.REDUCE, index);
          const context = new LocalTaskAttemptContext(output.configuration, new TaskAttemptID(taskId, result.attempt - 1));
          if (fileCommitter !== undefined && taskCommitter !== undefined) {
            await recovery.commitFileTask(fileCommitter, taskCommitter, context, status.taskId, result, jobCommitStarted, recover);
          } else if (await output.committer.needsTaskCommit(context)) {
            await output.committer.commitTask(context);
          }
        }
        const bytes = await readJobArtifact(artifactFs, new Path(
          taskAttemptDirectory(directory, kind, index, result.attempt, result.applicationAttempt), 'counters.bin',
        ));
        const attemptCounters = new Counters(configuration);
        attemptCounters.readFields(new DataInputBuffer(bytes));
        counters.incrAllCounters(attemptCounters);
        const group = JOB_COUNTER_GROUP;
        counters.getCounter(group, kind === 'm' ? JobCounter.TOTAL_LAUNCHED_MAPS : JobCounter.TOTAL_LAUNCHED_REDUCES)
          .increment(status.attempts);
        if (status.failedAttempts) counters.getCounter(group, kind === 'm' ? JobCounter.NUM_FAILED_MAPS : JobCounter.NUM_FAILED_REDUCES)
          .increment(status.failedAttempts);
        if (status.interruptedAttempts) counters.getCounter(group, kind === 'm' ? JobCounter.NUM_KILLED_MAPS : JobCounter.NUM_KILLED_REDUCES)
          .increment(status.interruptedAttempts);
      }
      const encoded = new DataOutputBuffer();
      counters.write(encoded);
      await writeAtomicJobArtifact(artifactFs, new Path(directory, 'counters.bin'), encoded.toBuffer());
      checkCancelled();
      if (!stagedComplete) {
        if (jobCommitStarted && fileCommitter !== undefined && output.configuration.getBoolean(
          FILE_OUTPUT_COMMITTER_MARK_SUCCESSFUL_JOBS, FILE_OUTPUT_COMMITTER_MARK_SUCCESSFUL_JOBS_DEFAULT,
        )) {
          const success = new Path(output.stagingPath, FileOutputCommitter.SUCCEEDED_FILE_NAME);
          if (await outputFs.exists(success)) await outputFs.delete(success);
        }
        await recovery.markJobCommit();
        await output.committer.commitJob(output.jobContext);
        checkCancelled();
        await markPublication(outputFs, output.stagingPath, output.stagingPath);
      }
      checkCancelled();
      if (await outputFs.exists(finalPath)) throw new FileAlreadyExistsException('Output directory already exists: ' + finalPath);
      if (!await outputFs.rename(output.stagingPath, finalPath)) {
        throw new HadoopIOException('Could not publish MapReduce output: ' + finalPath);
      }
      const nested = new Path(finalPath, output.stagingPath.getName());
      if (await publicationMatches(outputFs, nested, output.stagingPath)) {
        await outputFs.delete(nested, true);
        throw new FileAlreadyExistsException('Output directory already exists: ' + finalPath);
      }
      await withHistory(() => history.publish([...statuses.values()], results, YarnFinalApplicationStatus.SUCCEEDED, ''));
    },
  });
  try {
    const result = await runner.run(tasks);
    if (result.finalStatus === YarnFinalApplicationStatus.SUCCEEDED) {
      await removePublicationMarker(outputFs, finalPath, output.stagingPath).catch(() => {});
    } else {
      await withHistory(() => history.publish(result.tasks, results, result.finalStatus, result.diagnostics));
    }
    return result;
  } finally {
    speculator.close();
  }
}
