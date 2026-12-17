import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { FileSystem } from '../common/fs/file-system.js';
import { HadoopIOException } from '../common/fs/errors.js';
import { Path } from '../common/fs/path.js';
import { DataOutputBuffer } from '../common/io/index.js';
import type { WritableClass } from '../common/io/writable-factories.js';
import { MapReduceClassRegistry } from './class-registry.js';
import type { InputFormat, Mapper, OutputFormat, Partitioner, RecordReader, Reducer } from './classes.js';
import { FileSplit } from './input/file-split.js';
import { Counters, TaskCounter, TASK_COUNTER_GROUP } from './counters.js';
import { Job } from './job.js';
import { JobID, TaskAttemptID, TaskID, TaskType } from './ids.js';
import { FileOutputFormat } from './output/file-output-format.js';
import { FileOutputCommitter, FILE_OUTPUT_COMMITTER_APPLICATION_ATTEMPT_ID } from './output/file-output-committer.js';
import { MRJobConfig } from './job-config.js';
import {
  LocalJobCommitContext, LocalTaskAttemptContext, LocalMapperContext, LocalReducerContext,
  combineMapOutputSegments, getMapOutputCompressionCodec, getSplitRawBytes, instantiate,
  taskFileName, withFileSystemCounters, writeSpool,
} from './local-job-runner.js';
import {
  LocalMapOutputSpiller, LocalRecordSpool, LocalShuffleWorkspace, compactSortedRuns,
  compressShuffleSegments, createSpillFileCounter, decompressShuffleSegments, openMergedRecords,
  type LocalShuffleClasses, type LocalShuffleSegment,
} from './local-shuffle.js';
import {
  jobConfiguration, mapWinnersPath, readJobArtifact, readJobSplit, segmentName, taskAttemptDirectory, taskOutputDirectory,
  downloadSegment, uploadSegment, writeJobArtifact, type YarnJobManifest, type YarnMapSegment, type YarnMapWinner,
} from './yarn-job-artifacts.js';
import { YarnTaskProgressReporter } from './yarn-task-progress.js';

export async function loadYarnJob(manifest: YarnJobManifest): Promise<Job> {
  const registry = new MapReduceClassRegistry();
  if (manifest.modulePath !== undefined) {
    const module: { registerMapReduceClasses?: (registry: MapReduceClassRegistry) => void | Promise<void> } =
      await import(pathToFileURL(resolve(manifest.modulePath)).href);
    if (typeof module.registerMapReduceClasses !== 'function') {
      throw new HadoopIOException('The job module must export registerMapReduceClasses');
    }
    await module.registerMapReduceClasses(registry);
  }
  return new Job(jobConfiguration(manifest), JobID.forName(manifest.jobId)!, registry);
}

export function createYarnJobOutput(job: Job, manifest: YarnJobManifest, applicationAttempt: number, task = false) {
  const configuration = job.getConfiguration().clone();
  configuration.setInt(FILE_OUTPUT_COMMITTER_APPLICATION_ATTEMPT_ID, applicationAttempt);
  const stagingPath = new Path(manifest.outputStagingPath);
  FileOutputFormat.setOutputPath(configuration, stagingPath);
  const fileSystem = FileSystem.get(stagingPath, configuration);
  const jobId = job.getJobID()!;
  const context = new LocalTaskAttemptContext(configuration, new TaskAttemptID(new TaskID(jobId, TaskType.MAP, 0), 0));
  const format = instantiate<OutputFormat>(job.getOutputFormatClass());
  let committer = format.getOutputCommitter(context) ?? new FileOutputCommitter(fileSystem, stagingPath, configuration);
  if (task && committer.constructor === FileOutputCommitter) {
    // Workers can outlive a cancelled attempt. Keep their files outside the published tree.
    const taskRoot = taskOutputDirectory(stagingPath);
    FileOutputFormat.setOutputPath(configuration, taskRoot);
    committer = new FileOutputCommitter(fileSystem, taskRoot, configuration);
  }
  return {
    configuration, stagingPath, fileSystem, committer,
    jobContext: new LocalJobCommitContext(configuration, jobId),
  };
}

export async function runYarnMapReduceTask(
  manifest: YarnJobManifest, directory: Path, kind: 'm' | 'r', index: number, attempt: number, applicationAttempt: number,
): Promise<void> {
  if (!Number.isSafeInteger(index) || index < 0 || index >= (kind === 'm' ? manifest.mapCount : manifest.reduceCount)
    || !Number.isSafeInteger(attempt) || attempt < 1
    || !Number.isSafeInteger(applicationAttempt) || applicationAttempt < 1) {
    throw new HadoopIOException('Invalid MapReduce task identity');
  }
  const job = await loadYarnJob(manifest);
  const configuration = job.getConfiguration();
  const output = createYarnJobOutput(job, manifest, applicationAttempt, true);
  const taskId = new TaskID(job.getJobID()!, kind === 'm' ? TaskType.MAP : TaskType.REDUCE, index);
  const attemptId = new TaskAttemptID(taskId, attempt - 1);
  const context = new LocalTaskAttemptContext(output.configuration, attemptId);
  const attemptDirectory = taskAttemptDirectory(directory, kind, index, attempt, applicationAttempt);
  const artifactFs = FileSystem.get(directory, configuration);
  const progress = configuration.getBoolean(kind === 'm' ? 'mapreduce.map.speculative' : 'mapreduce.reduce.speculative', true)
    ? new YarnTaskProgressReporter(artifactFs, attemptDirectory, configuration) : undefined;
  const workPath = output.committer.getWorkPath(context)
    ?? new Path(new Path(output.stagingPath, '_temporary'), attemptId.toString());
  const counters = job.getCounters();
  const workspace = new LocalShuffleWorkspace(configuration);
  let completed = false;
  try {
    progress?.start();
    await output.committer.setupTask(context);
    await withFileSystemCounters(counters, () => kind === 'm'
      ? runMap(job, manifest, directory, index, attempt, applicationAttempt, attemptId, workPath, output.fileSystem, workspace, artifactFs, progress)
      : runReduce(job, manifest, directory, index, applicationAttempt, attemptId, workPath, output.fileSystem, workspace, artifactFs, progress));
    progress?.setProgress(1);
    const encodedCounters = new DataOutputBuffer();
    counters.write(encodedCounters);
    await writeJobArtifact(artifactFs, new Path(attemptDirectory, 'counters.bin'), encodedCounters.toBuffer());
    completed = true;
  } finally {
    try {
      await progress?.close();
      if (!completed || (kind === 'm' && manifest.reduceCount > 0)) await output.committer.abortTask(context);
    } finally {
      workspace.cleanup();
    }
  }
}

async function runMap(
  job: Job, manifest: YarnJobManifest, directory: Path, index: number, attempt: number, applicationAttempt: number,
  attemptId: TaskAttemptID, workPath: Path, outputFs: FileSystem, workspace: LocalShuffleWorkspace, artifactFs: FileSystem,
  progress: YarnTaskProgressReporter | undefined,
): Promise<void> {
  const configuration = job.getConfiguration();
  const counters = job.getCounters();
  const split = await readJobSplit(artifactFs, directory, index, manifest.mapCount, job.getClassRegistry(), configuration);
  const inputFormat = instantiate<InputFormat>(job.getInputFormatClass(), [{ configuration }]);
  const reader: RecordReader = inputFormat.createRecordReader();
  const outputClasses: LocalShuffleClasses = {
    configuration, keyClass: job.getOutputKeyClass() as WritableClass, valueClass: job.getOutputValueClass() as WritableClass,
  };
  const mapClasses: LocalShuffleClasses = {
    configuration, keyClass: job.getMapOutputKeyClass() as WritableClass, valueClass: job.getMapOutputValueClass() as WritableClass,
  };
  const partitioner = manifest.reduceCount > 0 ? instantiate<Partitioner>(job.getPartitionerClass()) : undefined;
  const sortComparator = manifest.reduceCount > 0 ? job.getSortComparator() : undefined;
  const spillCounter = createSpillFileCounter(configuration);
  const spiller = partitioner === undefined ? undefined : new LocalMapOutputSpiller(
    workspace, mapClasses, partitioner, manifest.reduceCount, sortComparator!, spillCounter,
    (count) => counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.SPILLED_RECORDS).increment(count),
  );
  const spool = manifest.reduceCount === 0 ? new LocalRecordSpool(workspace, outputClasses, 'map-output') : undefined;
  counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.SPLIT_RAW_BYTES).setValue(getSplitRawBytes(split));
  try {
    try {
      const inputFileSystem = split instanceof FileSplit ? FileSystem.get(split.getPath(), configuration) : FileSystem.get(configuration);
      await reader.initialize(inputFileSystem, split);
      progress?.setProvider(() => 0.9 * reader.getProgress());
      const mapper = instantiate<Mapper>(job.getMapperClass());
      await mapper.run(new LocalMapperContext(reader, configuration, attemptId, counters, (key, value) => {
        if (spool !== undefined) spool.write(key, value);
        else {
          const bytes = spiller!.write(key, value);
          counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_OUTPUT_BYTES).increment(bytes);
        }
      }));
      progress?.setProgress(0.9);
    } finally {
      await reader.close();
    }
  } catch (error) {
    spool?.close();
    throw error;
  }
  if (spool !== undefined) {
    try {
      progress?.setProgress(0.95);
      await writeSpool(job.getOutputFormatClass(), outputFs, new Path(workPath, taskFileName(configuration, 'm', index)),
        configuration, spool, outputClasses);
    } finally {
      spool.close();
    }
    return;
  }
  let segments = spiller!.finish();
  const combiner = job.getCombinerClass();
  if (combiner !== undefined && segments.length > 0) {
    segments = await combineMapOutputSegments(combiner, segments, workspace, mapClasses, partitioner!,
      manifest.reduceCount, sortComparator!, job.getCombinerKeyGroupingComparator(), configuration,
      spillCounter, attemptId, counters);
  }
  const partitions = new Map<number, LocalShuffleSegment[]>();
  for (const segment of segments) {
    const runs = partitions.get(segment.partition) ?? [];
    runs.push(segment);
    partitions.set(segment.partition, runs);
  }
  const sortFactor = configuration.getInt('mapreduce.task.io.sort.factor', 10);
  segments = [...partitions.values()].flatMap((runs) => compactSortedRuns(
    runs, sortFactor, workspace, mapClasses, sortComparator!, {
      mergeToSingle: true,
      onMergedRecords: (count) => counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.SPILLED_RECORDS).increment(count),
    },
  ));
  if (configuration.getBoolean(MRJobConfig.MAP_OUTPUT_COMPRESS, false) && segments.length > 0) {
    segments = await compressShuffleSegments(segments, workspace, getMapOutputCompressionCodec(configuration));
  }
  counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_OUTPUT_MATERIALIZED_BYTES)
    .increment(segments.reduce((total, segment) => total + BigInt(segment.length), 0n));
  const attemptDirectory = taskAttemptDirectory(directory, 'm', index, attempt, applicationAttempt);
  if (segments.length > 0 && !await artifactFs.mkdirs(attemptDirectory)) {
    throw new HadoopIOException('Could not create map output directory: ' + attemptDirectory);
  }
  for (let segmentIndex = 0; segmentIndex < segments.length; segmentIndex += 1) {
    const segment = segments[segmentIndex]!;
    await uploadSegment(artifactFs, new Path(attemptDirectory, segmentName(segmentIndex)), segment.file.path, segment.offset, segment.length);
    progress?.setProgress(0.92 + 0.07 * (segmentIndex + 1) / segments.length);
  }
  const metadata: YarnMapSegment[] = segments.map((segment, segmentIndex) => ({
    partition: segment.partition, index: segmentIndex, length: segment.length,
  }));
  await writeJobArtifact(artifactFs, new Path(attemptDirectory, 'segments.json'), Buffer.from(JSON.stringify(metadata)));
}

async function runReduce(
  job: Job, manifest: YarnJobManifest, directory: Path, index: number, applicationAttempt: number, attemptId: TaskAttemptID,
  workPath: Path, outputFs: FileSystem, workspace: LocalShuffleWorkspace, artifactFs: FileSystem,
  progress: YarnTaskProgressReporter | undefined,
): Promise<void> {
  const configuration = job.getConfiguration();
  const counters = job.getCounters();
  const winners: unknown = JSON.parse((await readJobArtifact(artifactFs, mapWinnersPath(directory, applicationAttempt))).toString('utf8'));
  if (!Array.isArray(winners) || winners.length !== manifest.mapCount
    || !winners.every((winner: unknown) => isMapWinner(winner, applicationAttempt))) {
    throw new HadoopIOException('Invalid map attempt selection');
  }
  const classes: LocalShuffleClasses = {
    configuration, keyClass: job.getMapOutputKeyClass() as WritableClass, valueClass: job.getMapOutputValueClass() as WritableClass,
  };
  let segments: LocalShuffleSegment[] = [];
  let shuffleBytes = 0n;
  let mapOutputs = 0;
  for (let map = 0; map < winners.length; map += 1) {
    const winner = winners[map] as YarnMapWinner;
    const attemptDirectory = taskAttemptDirectory(directory, 'm', map, winner.attempt, winner.applicationAttempt);
    const metadata: unknown = JSON.parse((await readJobArtifact(artifactFs, new Path(attemptDirectory, 'segments.json'))).toString('utf8'));
    if (!Array.isArray(metadata)) throw new HadoopIOException('Invalid map output metadata');
    let hasPartition = false;
    for (const item of metadata as YarnMapSegment[]) {
      if (item === null || typeof item !== 'object' || !Number.isSafeInteger(item.index) || item.index < 0
        || !Number.isSafeInteger(item.partition) || item.partition < 0 || item.partition >= manifest.reduceCount
        || !Number.isSafeInteger(item.length) || item.length <= 0) {
        throw new HadoopIOException('Invalid map output segment');
      }
      if (item.partition !== index) continue;
      const file = workspace.createFile('download');
      await downloadSegment(artifactFs, new Path(attemptDirectory, segmentName(item.index)), file.path, item.length);
      file.liveSegments = 1;
      segments.push({ file, partition: index, offset: 0, length: item.length, mapTaskNumber: map });
      shuffleBytes += BigInt(item.length);
      hasPartition = true;
    }
    if (hasPartition) mapOutputs += 1;
    progress?.setProgress(0.3 * (map + 1) / winners.length);
  }
  if (configuration.getBoolean(MRJobConfig.MAP_OUTPUT_COMPRESS, false) && segments.length > 0) {
    segments = await decompressShuffleSegments(segments, workspace, getMapOutputCompressionCodec(configuration));
  }
  counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.REDUCE_SHUFFLE_BYTES).setValue(shuffleBytes);
  counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.SHUFFLED_MAPS).setValue(mapOutputs);
  counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.MERGED_MAP_OUTPUTS).setValue(mapOutputs);
  segments = compactSortedRuns(segments, configuration.getInt('mapreduce.task.io.sort.factor', 10),
    workspace, classes, job.getSortComparator(), {
      onMergedRecords: (count) => counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.SPILLED_RECORDS).increment(count),
    });
  const source = openMergedRecords(segments, classes, job.getSortComparator());
  progress?.setProvider(() => 0.33 + 0.62 * source.getProgress());
  const outputClasses: LocalShuffleClasses = {
    configuration, keyClass: job.getOutputKeyClass() as WritableClass, valueClass: job.getOutputValueClass() as WritableClass,
  };
  const spool = new LocalRecordSpool(workspace, outputClasses, 'reduce-output');
  try {
    const reducer = instantiate<Reducer>(job.getReducerClass());
    await reducer.run(new LocalReducerContext(source, configuration, attemptId, counters, 'reduce',
      job.getGroupingComparator(), (key, value) => spool.write(key, value)));
    progress?.setProgress(0.95);
    await writeSpool(job.getOutputFormatClass(), outputFs, new Path(workPath, taskFileName(configuration, 'r', index)),
      configuration, spool, outputClasses);
  } finally {
    try {
      source.close();
    } finally {
      spool.close();
    }
  }
}

function isMapWinner(value: unknown, applicationAttempt: number): value is YarnMapWinner {
  if (value === null || typeof value !== 'object') return false;
  const winner = value as Partial<YarnMapWinner>;
  return Number.isSafeInteger(winner.applicationAttempt) && winner.applicationAttempt! >= 1
    && winner.applicationAttempt! <= applicationAttempt && Number.isSafeInteger(winner.attempt)
    && winner.attempt! >= 1 && winner.attempt! <= 0x7fffffff;
}
