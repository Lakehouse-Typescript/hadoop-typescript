import { Configuration } from '../common/config/configuration.js';
import { MapReduceConfiguration } from '../common/config/subsystems.js';
import { IllegalArgumentException } from '../common/fs/errors.js';
import { FileSystem } from '../common/fs/file-system.js';
import { Path } from '../common/fs/path.js';
import { WritableComparator } from '../common/io/writable-comparator.js';
import type { RawComparator, WritableComparableClass } from '../common/io/writable-comparator.js';
import type { Writable, WritableComparable } from '../common/io/writable.js';
import '../common/fs/raw-local-file-system.js';
import {
  HASH_PARTITIONER_CLASS_NAME,
  MAPPER_CLASS_NAME,
  REDUCER_CLASS_NAME,
  TEXT_OUTPUT_FORMAT_CLASS_NAME,
} from './classes.js';
import type { InputFormat, Mapper, OutputFormat, Partitioner, Reducer } from './classes.js';
import { TEXT_INPUT_FORMAT_CLASS_NAME } from './input/text-input-format.js';
import {
  DEFAULT_MAPREDUCE_CLASS_REGISTRY,
  MapReduceClassRegistry,
} from './class-registry.js';
import type { MapReduceClass, MapReduceClassRole } from './class-registry.js';
import { JobID } from './ids.js';
import { MRJobConfig } from './job-config.js';

export class JobContext {
  static readonly INPUT_FORMAT_CLASS_ATTR = MRJobConfig.INPUT_FORMAT_CLASS_ATTR;
  static readonly MAP_CLASS_ATTR = MRJobConfig.MAP_CLASS_ATTR;
  static readonly COMBINE_CLASS_ATTR = MRJobConfig.COMBINE_CLASS_ATTR;
  static readonly REDUCE_CLASS_ATTR = MRJobConfig.REDUCE_CLASS_ATTR;
  static readonly OUTPUT_FORMAT_CLASS_ATTR = MRJobConfig.OUTPUT_FORMAT_CLASS_ATTR;
  static readonly PARTITIONER_CLASS_ATTR = MRJobConfig.PARTITIONER_CLASS_ATTR;
  static readonly SETUP_CLEANUP_NEEDED = MRJobConfig.SETUP_CLEANUP_NEEDED;
  static readonly TASK_CLEANUP_NEEDED = MRJobConfig.TASK_CLEANUP_NEEDED;
  static readonly JAR = MRJobConfig.JAR;
  static readonly ID = MRJobConfig.ID;
  static readonly JOB_NAME = MRJobConfig.JOB_NAME;
  static readonly USER_NAME = MRJobConfig.USER_NAME;
  static readonly NUM_REDUCES = MRJobConfig.NUM_REDUCES;
  static readonly MAP_MAX_ATTEMPTS = MRJobConfig.MAP_MAX_ATTEMPTS;
  static readonly REDUCE_MAX_ATTEMPTS = MRJobConfig.REDUCE_MAX_ATTEMPTS;
  static readonly COUNTERS_MAX_KEY = MRJobConfig.COUNTERS_MAX_KEY;
  static readonly COUNTER_GROUP_NAME_MAX_KEY = MRJobConfig.COUNTER_GROUP_NAME_MAX_KEY;
  static readonly COUNTER_NAME_MAX_KEY = MRJobConfig.COUNTER_NAME_MAX_KEY;
  static readonly COUNTER_GROUPS_MAX_KEY = MRJobConfig.COUNTER_GROUPS_MAX_KEY;
  static readonly OUTPUT_KEY_CLASS = MRJobConfig.OUTPUT_KEY_CLASS;
  static readonly OUTPUT_VALUE_CLASS = MRJobConfig.OUTPUT_VALUE_CLASS;
  static readonly MAP_OUTPUT_KEY_CLASS = MRJobConfig.MAP_OUTPUT_KEY_CLASS;
  static readonly MAP_OUTPUT_VALUE_CLASS = MRJobConfig.MAP_OUTPUT_VALUE_CLASS;
  static readonly MAP_OUTPUT_COMPRESS = MRJobConfig.MAP_OUTPUT_COMPRESS;
  static readonly MAP_OUTPUT_COMPRESS_CODEC = MRJobConfig.MAP_OUTPUT_COMPRESS_CODEC;
  static readonly KEY_COMPARATOR = MRJobConfig.KEY_COMPARATOR;
  static readonly GROUP_COMPARATOR_CLASS = MRJobConfig.GROUP_COMPARATOR_CLASS;
  static readonly COMBINER_GROUP_COMPARATOR_CLASS = MRJobConfig.COMBINER_GROUP_COMPARATOR_CLASS;
  static readonly WORKING_DIR = MRJobConfig.WORKING_DIR;

  readonly #configuration: Configuration;
  readonly #classRegistry: MapReduceClassRegistry;
  #fileSystem: FileSystem | undefined;
  #jobId: JobID | undefined;

  constructor(
    configuration: Configuration = new MapReduceConfiguration(),
    jobId?: JobID,
    classRegistry: MapReduceClassRegistry = DEFAULT_MAPREDUCE_CLASS_REGISTRY,
  ) {
    this.#configuration = configuration.clone({ additionalLayers: ['mapreduce'] });
    this.#classRegistry = classRegistry.clone();
    this.#jobId = jobId;
  }

  getConfiguration(): Configuration {
    return this.#configuration;
  }

  getClassRegistry(): MapReduceClassRegistry {
    return this.#classRegistry;
  }

  getJobID(): JobID | undefined {
    return this.#jobId;
  }

  getNumReduceTasks(): number {
    return this.#configuration.getInt(MRJobConfig.NUM_REDUCES, 1);
  }

  getWorkingDirectory(): Path {
    const configured = this.#configuration.getTrimmed(MRJobConfig.WORKING_DIR);
    if (configured !== undefined && configured.length > 0) return new Path(configured);
    this.#fileSystem ??= FileSystem.get(this.#configuration);
    const path = this.#fileSystem.getWorkingDirectory();
    this.#configuration.set(MRJobConfig.WORKING_DIR, path.toString(), 'JobContext');
    return path;
  }

  getOutputKeyClass(): MapReduceClass<Writable> {
    return this.#getClass(
      MRJobConfig.OUTPUT_KEY_CLASS,
      'org.apache.hadoop.io.LongWritable',
      'writable',
    );
  }

  getOutputValueClass(): MapReduceClass<Writable> {
    return this.#getClass(
      MRJobConfig.OUTPUT_VALUE_CLASS,
      'org.apache.hadoop.io.Text',
      'writable',
    );
  }

  getMapOutputKeyClass(): MapReduceClass<Writable> {
    const className = this.#configuration.getClassName(MRJobConfig.MAP_OUTPUT_KEY_CLASS);
    return className === undefined
      ? this.getOutputKeyClass()
      : this.#classRegistry.getClass<Writable>(className, 'writable');
  }

  getMapOutputValueClass(): MapReduceClass<Writable> {
    const className = this.#configuration.getClassName(MRJobConfig.MAP_OUTPUT_VALUE_CLASS);
    return className === undefined
      ? this.getOutputValueClass()
      : this.#classRegistry.getClass<Writable>(className, 'writable');
  }

  getSortComparator(): RawComparator<unknown> {
    return this.#getComparator(MRJobConfig.KEY_COMPARATOR) ?? this.#getDefaultSortComparator();
  }

  getGroupingComparator(): RawComparator<unknown> {
    return this.#getComparator(MRJobConfig.GROUP_COMPARATOR_CLASS) ?? this.getSortComparator();
  }

  getCombinerKeyGroupingComparator(): RawComparator<unknown> {
    return this.#getComparator(MRJobConfig.COMBINER_GROUP_COMPARATOR_CLASS) ?? this.getSortComparator();
  }

  getJobName(): string {
    return this.#configuration.get(MRJobConfig.JOB_NAME, '');
  }

  getInputFormatClass(): MapReduceClass<InputFormat> {
    return this.#getClass(
      MRJobConfig.INPUT_FORMAT_CLASS_ATTR,
      TEXT_INPUT_FORMAT_CLASS_NAME,
      'inputFormat',
    );
  }

  getMapperClass(): MapReduceClass<Mapper> {
    return this.#getClass(MRJobConfig.MAP_CLASS_ATTR, MAPPER_CLASS_NAME, 'mapper');
  }

  getCombinerClass(): MapReduceClass<Reducer> | undefined {
    const className = this.#configuration.getClassName(MRJobConfig.COMBINE_CLASS_ATTR);
    return className === undefined ? undefined : this.#classRegistry.getClass<Reducer>(className, 'reducer');
  }

  getReducerClass(): MapReduceClass<Reducer> {
    return this.#getClass(MRJobConfig.REDUCE_CLASS_ATTR, REDUCER_CLASS_NAME, 'reducer');
  }

  getOutputFormatClass(): MapReduceClass<OutputFormat> {
    return this.#getClass(
      MRJobConfig.OUTPUT_FORMAT_CLASS_ATTR,
      TEXT_OUTPUT_FORMAT_CLASS_NAME,
      'outputFormat',
    );
  }

  getPartitionerClass(): MapReduceClass<Partitioner> {
    return this.#getClass(
      MRJobConfig.PARTITIONER_CLASS_ATTR,
      HASH_PARTITIONER_CLASS_NAME,
      'partitioner',
    );
  }

  getJar(): string | undefined {
    return this.#configuration.get(MRJobConfig.JAR);
  }

  getJobSetupCleanupNeeded(): boolean {
    return this.#configuration.getBoolean(MRJobConfig.SETUP_CLEANUP_NEEDED, true);
  }

  getTaskCleanupNeeded(): boolean {
    return this.#configuration.getBoolean(MRJobConfig.TASK_CLEANUP_NEEDED, true);
  }

  getUser(): string | undefined {
    return this.#configuration.get(MRJobConfig.USER_NAME);
  }

  setJobID(jobId: JobID | undefined): void {
    this.#jobId = jobId;
  }

  protected setClass<T>(
    key: string,
    role: MapReduceClassRole,
    valueClass: MapReduceClass<T>,
  ): void {
    this.#configuration.set(key, this.#classRegistry.getClassName(valueClass, role));
  }

  #getClass<T>(key: string, defaultClassName: string, role: MapReduceClassRole): MapReduceClass<T> {
    const className = this.#configuration.getClassName(key, defaultClassName);
    if (className === undefined) throw new Error(`Missing MapReduce class configuration: ${key}`);
    return this.#classRegistry.getClass<T>(className, role);
  }

  #getComparator(key: string): RawComparator<unknown> | undefined {
    const className = this.#configuration.getClassName(key);
    if (className === undefined) return undefined;
    const comparatorClass = this.#classRegistry.getClass<RawComparator<unknown>>(className, 'comparator');
    const comparator = Reflect.construct(comparatorClass, []) as RawComparator<unknown>;
    const configurable = comparator as RawComparator<unknown> & {
      setConf?: (configuration: Configuration) => void;
    };
    configurable.setConf?.(this.#configuration);
    return comparator;
  }

  #getDefaultSortComparator(): RawComparator<unknown> {
    const keyClass = this.getMapOutputKeyClass();
    if (typeof (keyClass.prototype as { readonly compareTo?: unknown }).compareTo !== 'function') {
      throw new IllegalArgumentException(`Map output key class is not WritableComparable: ${keyClass.name}`);
    }
    return WritableComparator.get(
      keyClass as unknown as WritableComparableClass<WritableComparable<unknown>>,
      this.#configuration,
    ) as unknown as RawComparator<unknown>;
  }
}

