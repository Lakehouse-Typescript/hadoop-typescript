import { randomUUID } from 'node:crypto';
import { Configuration } from '../common/config/configuration.js';
import { FileSystem } from '../common/fs/file-system.js';
import { collectFileSystemStatistics } from '../common/fs/file-system-statistics.js';
import type { FileSystemStatisticsSnapshot } from '../common/fs/file-system-statistics.js';
import {
  FileAlreadyExistsException,
  HadoopIOException,
  IllegalArgumentException,
  UnsupportedOperationException,
} from '../common/fs/errors.js';
import { Path } from '../common/fs/path.js';
import { Text } from '../common/io/bytes-writable.js';
import { DataInputBuffer } from '../common/io/data-input-buffer.js';
import { DataOutputBuffer } from '../common/io/data-output-buffer.js';
import { CompressionCodecFactory } from '../common/io/compression-codec-factory.js';
import type { CompressionCodec } from '../common/io/compression-codec.js';
import type { RawComparator } from '../common/io/writable-comparator.js';
import type { Writable } from '../common/io/writable.js';
import type { WritableClass } from '../common/io/writable-factories.js';
import type {
  InputFormat,
  Mapper,
  MapperContext,
  OutputCommitter,
  OutputCommitterJobContext,
  OutputFormat,
  Partitioner,
  RecordReader,
  RecordWriter,
  Reducer,
  ReducerContext,
  TaskAttemptContext,
} from './classes.js';
import type { Job } from './job.js';
import { JobID, TaskAttemptID, TaskID, TaskType } from './ids.js';
import {
  CounterKey,
  Counters,
  FileSystemCounter,
  JobCounter,
  JOB_COUNTER_GROUP,
  TaskCounter,
  TASK_COUNTER_GROUP,
} from './counters.js';
import { MRJobConfig } from './job-config.js';
import { FileInputFormat } from './input/file-input-format.js';
import { FileSplit } from './input/file-split.js';
import type { HadoopInputSplit } from './split/job-split-writer.js';
import { FileOutputFormat } from './output/file-output-format.js';
import { FileOutputCommitter } from './output/file-output-committer.js';
import {
  LocalMapOutputSpiller,
  LocalRecordSpool,
  LocalShuffleWorkspace,
  compactSortedRuns,
  compressShuffleSegments,
  decompressShuffleSegments,
  disposeSegments,
  openMergedRecords,
  openRecordSegment,
} from './local-shuffle.js';
import type {
  LocalRecordSource,
  LocalShuffleClasses,
  LocalShuffleRecord,
  LocalShuffleSegment,
} from './local-shuffle.js';

export const MAPREDUCE_FRAMEWORK_NAME = 'mapreduce.framework.name';
export const LOCAL_FRAMEWORK_NAME = 'local';

let nextLocalJobNumber = 0;

/** Executes configured MapReduce tasks in one process against registered filesystems. */
export class LocalJobRunner {
  async run(job: Job): Promise<void> {
    const configuration = job.getConfiguration();
    const frameworkName = configuration.getTrimmed(MAPREDUCE_FRAMEWORK_NAME, LOCAL_FRAMEWORK_NAME);
    if (frameworkName !== LOCAL_FRAMEWORK_NAME) {
      throw new UnsupportedOperationException(`The configured MapReduce framework is not available locally: ${frameworkName}`);
    }

    const inputPaths = FileInputFormat.getInputPaths(configuration);
    const { fileSystem: outputFileSystem, outputPath } = await FileOutputFormat.checkOutputSpecs(configuration);
    const inputFileSystem = FileSystem.get(configuration);
    const inputFormatClass = job.getInputFormatClass();
    const inputFormat = instantiate<InputFormat>(inputFormatClass, [{ configuration }]);
    if (inputFormat instanceof FileInputFormat && inputPaths.length === 0) {
      throw new HadoopIOException('No MapReduce input paths were provided');
    }
    const outputFormatClass = job.getOutputFormatClass();
    const outputFormat = instantiate<OutputFormat>(outputFormatClass);
    await outputFormat.checkOutputSpecs(outputFileSystem, outputPath, configuration);

    const numberOfReducers = job.getNumReduceTasks();
    if (numberOfReducers < 0) {
      throw new IllegalArgumentException(`Number of reduce tasks must be nonnegative: ${numberOfReducers}`);
    }
    const splits = sortSplitsBySize(await inputFormat.getSplits(inputFileSystem, inputPaths));
    const parent = outputPath.getParent();
    if (parent === undefined) throw new HadoopIOException(`Output path must have a parent directory: ${outputPath}`);
    if (!await outputFileSystem.mkdirs(parent)) {
      throw new HadoopIOException(`Could not create output parent directory: ${parent}`);
    }

    const stagingPath = new Path(parent, `.${outputPath.getName()}.${randomUUID()}.tmp`);
    if (!await outputFileSystem.mkdirs(stagingPath)) {
      throw new HadoopIOException(`Could not create temporary output directory: ${stagingPath}`);
    }
    let committed = false;
    let workspace: LocalShuffleWorkspace | undefined;
    let outputCommitter: OutputCommitter | undefined;
    let outputJobContext: OutputCommitterJobContext | undefined;
    let outputJobSetup = false;
    try {
      const shuffleWorkspace = new LocalShuffleWorkspace(configuration);
      workspace = shuffleWorkspace;
      const jobId = job.getJobID() ?? new JobID(`local${Date.now()}`, ++nextLocalJobNumber);
      job.setJobID(jobId);
      const committerConfiguration = configuration.clone();
      FileOutputFormat.setOutputPath(committerConfiguration, stagingPath);
      outputJobContext = new LocalJobCommitContext(committerConfiguration, jobId);
      const committerTaskContext = new LocalTaskAttemptContext(
        committerConfiguration,
        new TaskAttemptID(new TaskID(jobId, TaskType.MAP, 0), 0),
      );
      outputCommitter = outputFormat.getOutputCommitter(committerTaskContext)
        ?? new FileOutputCommitter(outputFileSystem, stagingPath, committerConfiguration);
      await outputCommitter.setupJob(outputJobContext);
      outputJobSetup = true;
      const taskOutputCommitter = outputCommitter;
      const mapperClass = job.getMapperClass();
      const combinerClass = numberOfReducers > 0 ? job.getCombinerClass() : undefined;
      const mapOutputClasses = numberOfReducers === 0 ? undefined : {
        configuration,
        keyClass: job.getMapOutputKeyClass() as WritableClass,
        valueClass: job.getMapOutputValueClass() as WritableClass,
      } satisfies LocalShuffleClasses;
      const sortComparator = numberOfReducers > 0 ? job.getSortComparator() : undefined;
      const groupingComparator = numberOfReducers > 0 ? job.getGroupingComparator() : undefined;
      const combinerGroupingComparator = numberOfReducers > 0
        ? job.getCombinerKeyGroupingComparator()
        : undefined;
      const mapOutputCompressionEnabled = numberOfReducers > 0
        && configuration.getBoolean(MRJobConfig.MAP_OUTPUT_COMPRESS, false);
      const mapOutputCodec = mapOutputCompressionEnabled
        ? getMapOutputCompressionCodec(configuration)
        : undefined;
      const partitioner = numberOfReducers > 0 ? createPartitioner(job, numberOfReducers) : undefined;
      const mapMaxAttempts = getMaxTaskAttempts(
        configuration,
        MRJobConfig.MAP_MAX_ATTEMPTS,
        MRJobConfig.DEFAULT_MAP_MAX_ATTEMPTS,
      );
      const reduceMaxAttempts = numberOfReducers > 0
        ? getMaxTaskAttempts(
          configuration,
          MRJobConfig.REDUCE_MAX_ATTEMPTS,
          MRJobConfig.DEFAULT_REDUCE_MAX_ATTEMPTS,
        )
        : 0;
      const mapOutputSegments: LocalShuffleSegment[] = [];

      for (let splitIndex = 0; splitIndex < splits.length; splitIndex += 1) {
        const split = splits[splitIndex]!;
        const fileSystem = split instanceof FileSplit ? FileSystem.get(split.getPath(), configuration) : inputFileSystem;
        const taskSegments = await runTaskAttempts(
          shuffleWorkspace,
          jobId,
          TaskType.MAP,
          splitIndex,
          mapMaxAttempts,
          configuration,
          job.getCounters(),
          (taskAttemptID, attemptCounters) => withFileSystemCounters(attemptCounters, async () => {
            const taskContext = new LocalTaskAttemptContext(committerConfiguration, taskAttemptID);
            const attemptOutputDirectory = taskOutputCommitter.getWorkPath(taskContext)
              ?? getTaskAttemptOutputDirectory(stagingPath, taskAttemptID);
            let reader: RecordReader | undefined;
            let outputSpool: LocalRecordSpool | undefined;
            let attemptOutputCommitted = false;
            attemptCounters.getCounter(TASK_COUNTER_GROUP, TaskCounter.SPLIT_RAW_BYTES)
              .setValue(getSplitRawBytes(split));
            try {
              await taskOutputCommitter.setupTask(taskContext);
              const taskInputFormat = instantiate<InputFormat>(inputFormatClass, [{ configuration }]);
              reader = taskInputFormat.createRecordReader();
              await reader.initialize(fileSystem, split);
              let mapOutputSpiller: LocalMapOutputSpiller | undefined;
              if (numberOfReducers === 0) {
                outputSpool = new LocalRecordSpool(shuffleWorkspace, configuration, `map-output-${splitIndex}`);
              } else {
                mapOutputSpiller = new LocalMapOutputSpiller(
                  shuffleWorkspace,
                  mapOutputClasses!,
                  partitioner!,
                  numberOfReducers,
                  sortComparator!,
                  undefined,
                  (recordCount) => attemptCounters
                    .getCounter(TASK_COUNTER_GROUP, TaskCounter.SPILLED_RECORDS)
                    .increment(recordCount),
                );
              }
              const mapper = instantiate<Mapper>(mapperClass);
              const context = new LocalMapperContext(
                reader,
                configuration,
                taskAttemptID,
                attemptCounters,
                numberOfReducers === 0
                  ? (key, value) => outputSpool!.write(key, value)
                  : (key, value) => {
                    const outputBytes = mapOutputSpiller!.write(key, value);
                    attemptCounters.getCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_OUTPUT_BYTES)
                      .increment(outputBytes);
                  },
              );
              await mapper.run(context);
              const completedReader = reader;
              reader = undefined;
              await completedReader.close();

              if (numberOfReducers === 0) {
                await writeSpool(
                  outputFormatClass,
                  outputFileSystem,
                  new Path(attemptOutputDirectory, taskFileName(configuration, 'm', splitIndex)),
                  configuration,
                  outputSpool!,
                );
                await outputSpool!.close();
                outputSpool = undefined;
                if (await taskOutputCommitter.needsTaskCommit(taskContext)) {
                  await taskOutputCommitter.commitTask(taskContext);
                  attemptOutputCommitted = true;
                }
                return [];
              }

              let taskSegments = mapOutputSpiller!.finish();
              if (combinerClass !== undefined && taskSegments.length > 0) {
                taskSegments = await combineMapOutputSegments(
                  combinerClass,
                  taskSegments,
                  shuffleWorkspace,
                  mapOutputClasses!,
                  partitioner!,
                  numberOfReducers,
                  sortComparator!,
                  combinerGroupingComparator!,
                  configuration,
                  taskAttemptID,
                  attemptCounters,
                );
              }
              if (mapOutputCodec !== undefined && taskSegments.length > 0) {
                taskSegments = await compressShuffleSegments(taskSegments, shuffleWorkspace, mapOutputCodec);
              }
              attemptCounters.getCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_OUTPUT_MATERIALIZED_BYTES)
                .increment(taskSegments.reduce((bytes, segment) => bytes + BigInt(segment.length), 0n));
              return taskSegments;
            } finally {
              try {
                await reader?.close();
              } finally {
                try {
                  outputSpool?.close();
                } finally {
                  if (!attemptOutputCommitted) {
                    await taskOutputCommitter.abortTask(taskContext);
                    if (await outputFileSystem.exists(attemptOutputDirectory)) {
                      await outputFileSystem.delete(attemptOutputDirectory, true);
                    }
                  }
                }
              }
            }
          }),
        );
        mapOutputSegments.push(...taskSegments.map((segment) => ({ ...segment, mapTaskNumber: splitIndex })));
      }

      if (numberOfReducers > 0) {
        const sortFactor = configuration.getInt('mapreduce.task.io.sort.factor', 10);
        for (let reduceIndex = 0; reduceIndex < numberOfReducers; reduceIndex += 1) {
          let partitionRuns = mapOutputSegments.filter((segment) => segment.partition === reduceIndex);
          const shuffleBytes = partitionRuns.reduce((bytes, segment) => bytes + BigInt(segment.length), 0n);
          const mapOutputCount = new Set(
            partitionRuns.flatMap((segment) => segment.mapTaskNumber === undefined ? [] : [segment.mapTaskNumber]),
          ).size;
          try {
            await runTaskAttempts(
              shuffleWorkspace,
              jobId,
              TaskType.REDUCE,
              reduceIndex,
              reduceMaxAttempts,
              configuration,
              job.getCounters(),
              (taskAttemptID, attemptCounters) => withFileSystemCounters(attemptCounters, async () => {
                const taskContext = new LocalTaskAttemptContext(committerConfiguration, taskAttemptID);
                const attemptOutputDirectory = taskOutputCommitter.getWorkPath(taskContext)
                  ?? getTaskAttemptOutputDirectory(stagingPath, taskAttemptID);
                let attemptInputRuns = partitionRuns;
                let ownsAttemptInputRuns = false;
                let compactedRuns: LocalShuffleSegment[] = [];
                let source: LocalRecordSource | undefined;
                let outputSpool: LocalRecordSpool | undefined;
                let sourceClosed = false;
                let attemptOutputCommitted = false;
                try {
                  await taskOutputCommitter.setupTask(taskContext);
                  if (mapOutputCodec !== undefined && partitionRuns.length > 0) {
                    attemptInputRuns = await decompressShuffleSegments(
                      partitionRuns,
                      shuffleWorkspace,
                      mapOutputCodec,
                      { preserveInputs: true },
                    );
                    ownsAttemptInputRuns = true;
                  }
                  attemptCounters.getCounter(TASK_COUNTER_GROUP, TaskCounter.REDUCE_SHUFFLE_BYTES)
                    .setValue(shuffleBytes);
                  attemptCounters.getCounter(TASK_COUNTER_GROUP, TaskCounter.SHUFFLED_MAPS)
                    .setValue(mapOutputCount);
                  attemptCounters.getCounter(TASK_COUNTER_GROUP, TaskCounter.MERGED_MAP_OUTPUTS)
                    .setValue(mapOutputCount);
                  compactedRuns = compactSortedRuns(
                    attemptInputRuns,
                    sortFactor,
                    shuffleWorkspace,
                    mapOutputClasses!,
                    sortComparator!,
                    {
                      preserveInputs: true,
                      onMergedRecords: (recordCount) => attemptCounters
                        .getCounter(TASK_COUNTER_GROUP, TaskCounter.SPILLED_RECORDS)
                        .increment(recordCount),
                    },
                  );
                  source = openMergedRecords(compactedRuns, mapOutputClasses!, sortComparator!);
                  outputSpool = new LocalRecordSpool(shuffleWorkspace, configuration, `reduce-output-${reduceIndex}`);
                  const reducer = instantiate<Reducer>(job.getReducerClass());
                  await reducer.run(new LocalReducerContext(
                    source,
                    configuration,
                    taskAttemptID,
                    attemptCounters,
                    'reduce',
                    groupingComparator!,
                    (key, value) => outputSpool!.write(key, value),
                  ));
                  try {
                    source.close();
                  } finally {
                    sourceClosed = true;
                  }
                  const completedRuns = compactedRuns;
                  compactedRuns = [];
                  disposeSegments(completedRuns);
                  await writeSpool(
                    outputFormatClass,
                    outputFileSystem,
                    new Path(attemptOutputDirectory, taskFileName(configuration, 'r', reduceIndex)),
                    configuration,
                    outputSpool,
                  );
                  await outputSpool.close();
                  outputSpool = undefined;
                  if (await taskOutputCommitter.needsTaskCommit(taskContext)) {
                    await taskOutputCommitter.commitTask(taskContext);
                    attemptOutputCommitted = true;
                  }
                } finally {
                  try {
                    if (!sourceClosed) {
                      try {
                        source?.close();
                      } finally {
                        sourceClosed = true;
                      }
                    }
                  } finally {
                    try {
                      outputSpool?.close();
                    } finally {
                      try {
                        if (!attemptOutputCommitted) {
                          await taskOutputCommitter.abortTask(taskContext);
                          if (await outputFileSystem.exists(attemptOutputDirectory)) {
                            await outputFileSystem.delete(attemptOutputDirectory, true);
                          }
                        }
                      } finally {
                        try {
                          disposeSegments(compactedRuns);
                        } finally {
                          if (ownsAttemptInputRuns) disposeSegments(attemptInputRuns);
                        }
                      }
                    }
                  }
                }
              }),
            );
          } finally {
            disposeSegments(partitionRuns);
          }
        }
      }

      await taskOutputCommitter.commitJob(outputJobContext);
      if (await outputFileSystem.exists(outputPath)) {
        throw new FileAlreadyExistsException(`Output directory already exists: ${outputPath}`);
      }
      if (!await outputFileSystem.rename(stagingPath, outputPath)) {
        throw new HadoopIOException(`Could not commit MapReduce output from ${stagingPath} to ${outputPath}`);
      }
      const nestedStagingPath = new Path(outputPath, stagingPath.getName());
      if (await outputFileSystem.exists(nestedStagingPath)) {
        await outputFileSystem.delete(nestedStagingPath, true).catch(() => false);
        throw new FileAlreadyExistsException(`Output directory already exists: ${outputPath}`);
      }
      committed = true;
    } catch (error) {
      if (outputJobSetup && outputCommitter !== undefined && outputJobContext !== undefined) {
        try {
          await outputCommitter.abortJob(outputJobContext, 'FAILED');
        } catch (abortError) {
          throw new AggregateError([error, abortError], 'MapReduce job failed and its output could not be aborted');
        }
      }
      throw error;
    } finally {
      try {
        workspace?.cleanup();
      } finally {
        if (!committed) await outputFileSystem.delete(stagingPath, true).catch(() => false);
      }
    }
  }
}

export class LocalJobCommitContext implements OutputCommitterJobContext {
  constructor(
    private readonly configuration: Configuration,
    private readonly jobId: JobID,
  ) {}

  getConfiguration(): Configuration {
    return this.configuration;
  }

  getJobID(): JobID {
    return this.jobId;
  }
}

export class LocalTaskAttemptContext implements TaskAttemptContext {
  constructor(
    private readonly configuration: Configuration,
    private readonly taskAttemptID: TaskAttemptID,
  ) {}

  getConfiguration(): Configuration {
    return this.configuration;
  }

  getJobID(): JobID {
    return this.taskAttemptID.getJobID();
  }

  getTaskAttemptID(): TaskAttemptID {
    return this.taskAttemptID;
  }
}

export class LocalMapperContext implements MapperContext<unknown, unknown, unknown, unknown> {
  constructor(
    private readonly reader: RecordReader,
    private readonly configuration: Configuration,
    private readonly taskAttemptID: TaskAttemptID,
    private readonly counters: Counters,
    private readonly output: (key: unknown, value: unknown) => void,
  ) {}

  getConfiguration(): Configuration {
    return this.configuration;
  }

  getTaskAttemptID(): TaskAttemptID {
    return this.taskAttemptID;
  }

  getJobID(): JobID {
    return this.taskAttemptID.getJobID();
  }

  getCounter(counter: CounterKey): import('./counters.js').Counter;
  getCounter(groupName: string, counterName: string): import('./counters.js').Counter;
  getCounter(keyOrGroup: CounterKey | string, counterName?: string): import('./counters.js').Counter {
    if (keyOrGroup instanceof CounterKey) return this.counters.getCounter(keyOrGroup);
    if (counterName === undefined) throw new IllegalArgumentException('A counter name is required');
    return this.counters.getCounter(keyOrGroup, counterName);
  }

  async nextKeyValue(): Promise<boolean> {
    const hasNext = await this.reader.nextKeyValue();
    if (hasNext) this.counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_INPUT_RECORDS).increment();
    return hasNext;
  }

  getCurrentKey(): unknown {
    return this.reader.getCurrentKey();
  }

  getCurrentValue(): unknown {
    return this.reader.getCurrentValue();
  }

  getProgress(): number {
    return this.reader.getProgress();
  }

  write(key: unknown, value: unknown): void {
    this.counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_OUTPUT_RECORDS).increment();
    this.output(key, value);
  }
}

export class LocalReducerContext implements ReducerContext<unknown, unknown, unknown, unknown> {
  #currentKey: Writable | null = null;
  #currentKeyBytes: Buffer | undefined;
  #firstValueRecord: LocalShuffleRecord | undefined;
  #pendingRecord: LocalShuffleRecord | undefined;
  #valuesIterator: Iterator<unknown> | undefined;
  #groupComplete = true;

  constructor(
    private readonly source: LocalRecordSource,
    private readonly configuration: Configuration,
    private readonly taskAttemptID: TaskAttemptID,
    private readonly counters: Counters,
    private readonly mode: 'combine' | 'reduce',
    private readonly groupingComparator: RawComparator<unknown>,
    private readonly output: (key: unknown, value: unknown) => void,
  ) {}

  getConfiguration(): Configuration {
    return this.configuration;
  }

  getTaskAttemptID(): TaskAttemptID {
    return this.taskAttemptID;
  }

  getJobID(): JobID {
    return this.taskAttemptID.getJobID();
  }

  getCounter(counter: CounterKey): import('./counters.js').Counter;
  getCounter(groupName: string, counterName: string): import('./counters.js').Counter;
  getCounter(keyOrGroup: CounterKey | string, counterName?: string): import('./counters.js').Counter {
    if (keyOrGroup instanceof CounterKey) return this.counters.getCounter(keyOrGroup);
    if (counterName === undefined) throw new IllegalArgumentException('A counter name is required');
    return this.counters.getCounter(keyOrGroup, counterName);
  }

  nextKey(): boolean {
    this.#drainCurrentGroup();
    const first = this.#pendingRecord ?? this.source.next();
    this.#pendingRecord = undefined;
    // The last key stays current, so cleanup() can still read it.
    if (first === undefined) return false;
    if (this.mode === 'reduce') {
      this.counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.REDUCE_INPUT_GROUPS).increment();
    }
    this.#readKey(first);
    this.#firstValueRecord = first;
    this.#valuesIterator = undefined;
    this.#groupComplete = false;
    return true;
  }

  getCurrentKey(): unknown {
    return this.#currentKey;
  }

  getProgress(): number {
    return this.source.getProgress();
  }

  getValues(): Iterable<unknown> {
    return {
      [Symbol.iterator]: () => {
        this.#valuesIterator ??= this.#createValuesIterator();
        return this.#valuesIterator;
      },
    };
  }

  write(key: unknown, value: unknown): void {
    this.counters.getCounter(
      TASK_COUNTER_GROUP,
      this.mode === 'combine' ? TaskCounter.COMBINE_OUTPUT_RECORDS : TaskCounter.REDUCE_OUTPUT_RECORDS,
    ).increment();
    this.output(key, value);
  }

  #countInputRecord(): void {
    this.counters.getCounter(
      TASK_COUNTER_GROUP,
      this.mode === 'combine' ? TaskCounter.COMBINE_INPUT_RECORDS : TaskCounter.REDUCE_INPUT_RECORDS,
    ).increment();
  }

  /** Reads every key into the same object, so a reducer's key follows the value it is reading, as in Hadoop. */
  #readKey(record: LocalShuffleRecord): void {
    if (this.#currentKey === null) this.#currentKey = record.key;
    else this.#currentKey.readFields(new DataInputBuffer(record.serializedKey));
    this.#currentKeyBytes = record.serializedKey;
  }

  #drainCurrentGroup(): void {
    if (this.#groupComplete || this.#currentKey === null) return;
    this.#valuesIterator ??= this.#createValuesIterator();
    while (!this.#valuesIterator.next().done) {}
  }

  #createValuesIterator(): Iterator<unknown> {
    const context = this;
    const values = (function* (): Generator<unknown, void, unknown> {
      let record = context.#firstValueRecord;
      context.#firstValueRecord = undefined;
      while (record !== undefined) {
        context.#countInputRecord();
        yield record.value;
        record = context.source.next();
        if (record === undefined) {
          context.#groupComplete = true;
          return;
        }
        const currentKeyBytes = context.#currentKeyBytes!;
        const compared = context.groupingComparator.compare(
          currentKeyBytes,
          0,
          currentKeyBytes.byteLength,
          record.serializedKey,
          0,
          record.serializedKey.byteLength,
        );
        if (!Number.isFinite(compared)) {
          throw new HadoopIOException('Reducer grouping comparator returned a non-finite value');
        }
        if (compared !== 0) {
          context.#pendingRecord = record;
          context.#groupComplete = true;
          return;
        }
        context.#readKey(record);
      }
      context.#groupComplete = true;
    })();
    // Keep the group available for nextKey() to drain after a for-of break.
    return { next: () => values.next() };
  }
}

export async function combineMapOutputSegments(
  combinerClass: Function,
  segments: readonly LocalShuffleSegment[],
  workspace: LocalShuffleWorkspace,
  classes: LocalShuffleClasses,
  partitioner: Partitioner,
  numberOfPartitions: number,
  sortComparator: RawComparator<unknown>,
  groupingComparator: RawComparator<unknown>,
  configuration: Configuration,
  taskAttemptID: TaskAttemptID,
  attemptCounters: Counters,
): Promise<LocalShuffleSegment[]> {
  const output = new LocalMapOutputSpiller(
    workspace,
    classes,
    partitioner,
    numberOfPartitions,
    sortComparator,
    // Hadoop limits the spills of the map output buffer, not the files its combiner writes.
    { count: 0, limit: -1 },
    (recordCount) => attemptCounters
      .getCounter(TASK_COUNTER_GROUP, TaskCounter.SPILLED_RECORDS)
      .increment(recordCount),
  );
  for (const segment of segments) {
    const source = openRecordSegment(segment, classes);
    let failed = false;
    try {
      const combiner = instantiate<Reducer>(combinerClass);
      await combiner.run(new LocalReducerContext(
        source,
        configuration,
        taskAttemptID,
        attemptCounters,
        'combine',
        groupingComparator,
        (key, value) => output.write(key, value, segment.partition),
      ));
    } catch (error) {
      failed = true;
      throw error;
    } finally {
      try {
        source.close();
      } finally {
        if (!failed) disposeSegments([segment]);
      }
    }
  }
  return output.finish();
}

export async function writeSpool(
  outputFormatClass: Function,
  fileSystem: FileSystem,
  outputPath: Path,
  configuration: Configuration,
  spool: LocalRecordSpool,
): Promise<void> {
  const segment = spool.finish();
  let writer: RecordWriter | undefined;
  let failure: unknown;
  try {
    const outputFormat = instantiate<OutputFormat>(outputFormatClass);
    writer = await outputFormat.getRecordWriter(fileSystem, outputPath, configuration);
    for (const { key, value } of spool.read(segment)) await writer.write(key, value);
  } catch (error) {
    failure = error;
    throw error;
  } finally {
    let cleanupFailure: unknown;
    try {
      disposeSegments([segment]);
    } catch (error) {
      cleanupFailure = error;
    }
    if (writer !== undefined) {
      try {
        await writer.close();
      } catch (error) {
        cleanupFailure ??= error;
      }
    }
    if (failure === undefined && cleanupFailure !== undefined) throw cleanupFailure;
  }
}

async function runTaskAttempts<T>(
  workspace: LocalShuffleWorkspace,
  jobId: JobID,
  taskType: TaskType,
  taskNumber: number,
  maxAttempts: number,
  configuration: Configuration,
  jobCounters: Counters,
  runAttempt: (taskAttemptID: TaskAttemptID, counters: Counters) => Promise<T>,
): Promise<T> {
  const taskId = new TaskID(jobId, taskType, taskNumber);
  const isMap = taskType === TaskType.MAP;
  const launchedCounter = isMap ? JobCounter.TOTAL_LAUNCHED_MAPS : JobCounter.TOTAL_LAUNCHED_REDUCES;
  const failedCounter = isMap ? JobCounter.NUM_FAILED_MAPS : JobCounter.NUM_FAILED_REDUCES;
  for (let attemptNumber = 0; attemptNumber < maxAttempts; attemptNumber += 1) {
    const checkpoint = workspace.checkpoint();
    const counters = new Counters(configuration);
    jobCounters.getCounter(JOB_COUNTER_GROUP, launchedCounter).increment();
    let result: T;
    try {
      result = await runAttempt(new TaskAttemptID(taskId, attemptNumber), counters);
    } catch (error) {
      let failure = error;
      try {
        workspace.cleanupSince(checkpoint);
      } catch (cleanupError) {
        failure = new AggregateError(
          [error, cleanupError],
          `Failed to clean up ${taskId} attempt ${attemptNumber}`,
        );
      }
      if (attemptNumber + 1 === maxAttempts) {
        jobCounters.getCounter(JOB_COUNTER_GROUP, failedCounter).increment();
        throw failure;
      }
      continue;
    }
    jobCounters.incrAllCounters(counters);
    return result;
  }
  throw new HadoopIOException(`No task attempts were configured for ${taskId}`);
}

function getMaxTaskAttempts(configuration: Configuration, key: string, defaultValue: number): number {
  const maxAttempts = configuration.getInt(key, defaultValue);
  if (maxAttempts < 1) throw new IllegalArgumentException(`${key} must be positive: ${maxAttempts}`);
  return maxAttempts;
}

const fileSystemStatisticsFields: readonly (keyof FileSystemStatisticsSnapshot)[] = [
  'bytesRead',
  'bytesWritten',
  'readOps',
  'largeReadOps',
  'writeOps',
  'bytesReadErasureCoded',
];

const fileSystemCounterByField: Record<keyof FileSystemStatisticsSnapshot, FileSystemCounter> = {
  bytesRead: FileSystemCounter.BYTES_READ,
  bytesWritten: FileSystemCounter.BYTES_WRITTEN,
  readOps: FileSystemCounter.READ_OPS,
  largeReadOps: FileSystemCounter.LARGE_READ_OPS,
  writeOps: FileSystemCounter.WRITE_OPS,
  bytesReadErasureCoded: FileSystemCounter.BYTES_READ_EC,
};

export async function withFileSystemCounters<T>(counters: Counters, operation: () => Promise<T>): Promise<T> {
  const { result, statistics } = await collectFileSystemStatistics(operation);
  updateFileSystemCounters(counters, statistics);
  return result;
}

function updateFileSystemCounters(
  counters: Counters,
  statistics: ReadonlyMap<string, FileSystemStatisticsSnapshot>,
): void {
  for (const [scheme, values] of statistics) {
    for (const field of fileSystemStatisticsFields) {
      const counter = fileSystemCounterByField[field];
      if (counter === FileSystemCounter.BYTES_READ_EC && scheme !== 'HDFS') continue;
      counters.getFileSystemCounter(scheme, counter).setValue(values[field]);
    }
  }
}

/** Orders splits as Hadoop's JobSubmitter does: the largest first, and equal sizes in listing order. */
export function sortSplitsBySize<SPLIT extends HadoopInputSplit>(splits: readonly SPLIT[]): SPLIT[] {
  return [...splits].sort((left, right) => {
    const leftLength = left.getLength();
    const rightLength = right.getLength();
    return leftLength > rightLength ? -1 : leftLength < rightLength ? 1 : 0;
  });
}

/** Hadoop uses the configured partitioner only when there is more than one reducer. */
export function createPartitioner(job: Job, numberOfReducers: number): Partitioner {
  return numberOfReducers > 1
    ? instantiate<Partitioner>(job.getPartitionerClass())
    : { getPartition: () => 0 };
}

export function getSplitRawBytes(split: HadoopInputSplit): number {
  const output = new DataOutputBuffer();
  Text.writeString(output, split.className);
  split.write(output);
  return output.getLength();
}

function getTaskAttemptOutputDirectory(stagingPath: Path, taskAttemptID: TaskAttemptID): Path {
  return new Path(new Path(stagingPath, '_temporary'), taskAttemptID.toString());
}

export function taskFileName(configuration: Configuration, taskType: 'm' | 'r', taskNumber: number): string {
  const baseName = configuration.getTrimmed('mapreduce.output.basename', 'part') || 'part';
  return `${baseName}-${taskType}-${String(taskNumber).padStart(5, '0')}`;
}

export function getMapOutputCompressionCodec(configuration: Configuration): CompressionCodec {
  const className = configuration.getTrimmed(
    MRJobConfig.MAP_OUTPUT_COMPRESS_CODEC,
    'org.apache.hadoop.io.compress.DefaultCodec',
  );
  const codec = new CompressionCodecFactory(configuration).getCodecByClassName(className);
  if (codec === undefined) {
    throw new HadoopIOException(`Map output compression codec is not registered: ${className}`);
  }
  return codec;
}

export function instantiate<T>(valueClass: Function, argumentsList: readonly unknown[] = []): T {
  return Reflect.construct(valueClass, [...argumentsList]) as T;
}
