import { IllegalArgumentException } from '../common/fs/errors.js';
import type { Configuration } from '../common/config/configuration.js';
import type { FileSystem } from '../common/fs/file-system.js';
import type { Path } from '../common/fs/path.js';
import type { TaskAttemptID } from './ids.js';
import type { Counter, CounterKey } from './counters.js';
import type { HadoopInputSplit } from './split/job-split-writer.js';

export interface RecordReader<KEY = unknown, VALUE = unknown, SPLIT extends HadoopInputSplit = HadoopInputSplit> {
  initialize(fileSystem: FileSystem, split: SPLIT): Promise<void>;
  nextKeyValue(): Promise<boolean>;
  getCurrentKey(): KEY | null;
  getCurrentValue(): VALUE | null;
  getProgress(): number;
  close(): Promise<void>;
}

export interface RecordWriter<KEY = unknown, VALUE = unknown> {
  write(key: KEY | null, value: VALUE | null): Promise<void>;
  close(): Promise<void>;
}

export interface OutputCommitterJobContext {
  getConfiguration(): Configuration;
  getJobID(): import('./ids.js').JobID | undefined;
}

export interface TaskAttemptContext extends OutputCommitterJobContext {
  getTaskAttemptID(): TaskAttemptID;
}

export type OutputCommitterJobState = 'SUCCEEDED' | 'FAILED' | 'KILLED';

export abstract class OutputCommitter {
  getWorkPath(_context: TaskAttemptContext): Path | undefined {
    return undefined;
  }

  abstract setupJob(context: OutputCommitterJobContext): Promise<void>;
  async cleanupJob(_context: OutputCommitterJobContext): Promise<void> {}

  async commitJob(context: OutputCommitterJobContext): Promise<void> {
    await this.cleanupJob(context);
  }

  async abortJob(context: OutputCommitterJobContext, _state: OutputCommitterJobState): Promise<void> {
    await this.cleanupJob(context);
  }

  abstract setupTask(context: TaskAttemptContext): Promise<void>;
  abstract needsTaskCommit(context: TaskAttemptContext): Promise<boolean>;
  abstract commitTask(context: TaskAttemptContext): Promise<void>;
  abstract abortTask(context: TaskAttemptContext): Promise<void>;

  isRecoverySupported(_context: OutputCommitterJobContext): boolean {
    return false;
  }

  isCommitJobRepeatable(_context: OutputCommitterJobContext): boolean {
    return false;
  }

  async recoverTask(_context: TaskAttemptContext): Promise<void> {}
}

export const INPUT_FORMAT_CLASS_NAME = 'org.apache.hadoop.mapreduce.InputFormat';
export const MAPPER_CLASS_NAME = 'org.apache.hadoop.mapreduce.Mapper';
export const REDUCER_CLASS_NAME = 'org.apache.hadoop.mapreduce.Reducer';
export const OUTPUT_FORMAT_CLASS_NAME = 'org.apache.hadoop.mapreduce.OutputFormat';
export const TEXT_OUTPUT_FORMAT_CLASS_NAME = 'org.apache.hadoop.mapreduce.lib.output.TextOutputFormat';
export const PARTITIONER_CLASS_NAME = 'org.apache.hadoop.mapreduce.Partitioner';
export const HASH_PARTITIONER_CLASS_NAME = 'org.apache.hadoop.mapreduce.lib.partition.HashPartitioner';

export abstract class InputFormat<SPLIT extends HadoopInputSplit = HadoopInputSplit> {
  abstract createRecordReader(): RecordReader<unknown, unknown, SPLIT>;

  abstract getSplits(
    fileSystem: FileSystem,
    inputPaths: string | readonly (Path | string)[],
  ): Promise<SPLIT[]>;
}

export interface MapperContext<KEYIN, VALUEIN, KEYOUT, VALUEOUT> extends TaskAttemptContext {
  getCounter(counter: CounterKey): Counter;
  getCounter(groupName: string, counterName: string): Counter;
  nextKeyValue(): Promise<boolean>;
  getCurrentKey(): KEYIN | null;
  getCurrentValue(): VALUEIN | null;
  getProgress(): number;
  write(key: KEYOUT, value: VALUEOUT): void;
}

export class Mapper<KEYIN = unknown, VALUEIN = unknown, KEYOUT = KEYIN, VALUEOUT = VALUEIN> {
  setup(_context: MapperContext<KEYIN, VALUEIN, KEYOUT, VALUEOUT>): void | Promise<void> {}

  map(
    key: KEYIN,
    value: VALUEIN,
    context: MapperContext<KEYIN, VALUEIN, KEYOUT, VALUEOUT>,
  ): void | Promise<void> {
    context.write(key as unknown as KEYOUT, value as unknown as VALUEOUT);
  }

  cleanup(_context: MapperContext<KEYIN, VALUEIN, KEYOUT, VALUEOUT>): void | Promise<void> {}

  async run(context: MapperContext<KEYIN, VALUEIN, KEYOUT, VALUEOUT>): Promise<void> {
    await this.setup(context);
    try {
      while (await context.nextKeyValue()) {
        await this.map(context.getCurrentKey() as KEYIN, context.getCurrentValue() as VALUEIN, context);
      }
    } finally {
      await this.cleanup(context);
    }
  }
}

export interface ReducerContext<KEYIN, VALUEIN, KEYOUT, VALUEOUT> extends TaskAttemptContext {
  getCounter(counter: CounterKey): Counter;
  getCounter(groupName: string, counterName: string): Counter;
  nextKey(): boolean;
  getCurrentKey(): KEYIN | null;
  getValues(): Iterable<VALUEIN>;
  getProgress(): number;
  write(key: KEYOUT, value: VALUEOUT): void;
}

export class Reducer<KEYIN = unknown, VALUEIN = unknown, KEYOUT = KEYIN, VALUEOUT = VALUEIN> {
  setup(_context: ReducerContext<KEYIN, VALUEIN, KEYOUT, VALUEOUT>): void | Promise<void> {}

  reduce(
    key: KEYIN,
    values: Iterable<VALUEIN>,
    context: ReducerContext<KEYIN, VALUEIN, KEYOUT, VALUEOUT>,
  ): void | Promise<void> {
    for (const value of values) context.write(key as unknown as KEYOUT, value as unknown as VALUEOUT);
  }

  cleanup(_context: ReducerContext<KEYIN, VALUEIN, KEYOUT, VALUEOUT>): void | Promise<void> {}

  async run(context: ReducerContext<KEYIN, VALUEIN, KEYOUT, VALUEOUT>): Promise<void> {
    await this.setup(context);
    try {
      while (context.nextKey()) {
        await this.reduce(
          context.getCurrentKey() as KEYIN,
          context.getValues() as Iterable<VALUEIN>,
          context,
        );
      }
    } finally {
      await this.cleanup(context);
    }
  }
}

export abstract class OutputFormat {
  abstract getRecordWriter(
    fileSystem: FileSystem,
    path: Path,
    configuration: Configuration,
  ): Promise<RecordWriter>;

  async checkOutputSpecs(
    _fileSystem: FileSystem,
    _outputPath: Path,
    _configuration: Configuration,
  ): Promise<void> {}

  getOutputCommitter(_context: TaskAttemptContext): OutputCommitter | undefined {
    return undefined;
  }
}

export abstract class Partitioner<KEY = unknown> {
  abstract getPartition(key: KEY, numberOfPartitions: number): number;
}

export class HashPartitioner<KEY = unknown> extends Partitioner<KEY> {
  override getPartition(key: KEY, numberOfPartitions: number): number {
    if (!Number.isInteger(numberOfPartitions) || numberOfPartitions <= 0) {
      throw new IllegalArgumentException(`Number of partitions must be positive: ${numberOfPartitions}`);
    }
    const hash = hashCode(key);
    return (hash & 0x7fff_ffff) % numberOfPartitions;
  }
}

function hashCode(value: unknown): number {
  if (value === null || value === undefined) throw new TypeError('Partition key must not be null');
  if (typeof value === 'object' || typeof value === 'function') {
    const method = (value as { hashCode?: () => number }).hashCode;
    if (typeof method === 'function') return method.call(value) | 0;
  }
  if (typeof value === 'number') return value | 0;
  if (typeof value === 'bigint') return Number(BigInt.asIntN(32, value));
  if (typeof value === 'boolean') return value ? 1231 : 1237;
  return javaStringHash(String(value));
}

function javaStringHash(value: string): number {
  let hash = 0;
  for (let index = 0; index < value.length; index += 1) {
    hash = (Math.imul(hash, 31) + value.charCodeAt(index)) | 0;
  }
  return hash;
}
