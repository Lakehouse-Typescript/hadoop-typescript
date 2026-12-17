import { Configuration } from '../common/config/configuration.js';
import { Path } from '../common/fs/path.js';
import type { Writable } from '../common/io/writable.js';
import type { RawComparator } from '../common/io/writable-comparator.js';
import type { InputFormat, Mapper, OutputFormat, Partitioner, Reducer } from './classes.js';
import { DEFAULT_MAPREDUCE_CLASS_REGISTRY, MapReduceClassRegistry } from './class-registry.js';
import type { MapReduceClass, MapReduceClassRole } from './class-registry.js';
import { JobID } from './ids.js';
import { Counters } from './counters.js';
import { JobContext } from './job-context.js';
import { MRJobConfig } from './job-config.js';
import { LOCAL_FRAMEWORK_NAME, LocalJobRunner, MAPREDUCE_FRAMEWORK_NAME } from './local-job-runner.js';
import type { YarnMapReduceJobHandle, YarnMapReduceOptions } from './yarn-job-runner.js';

/** The job submitter's mutable view of a MapReduce job definition. */
export class Job extends JobContext {
  readonly #counters: Counters;
  #yarnOptions: YarnMapReduceOptions | undefined;
  #yarnHandle: YarnMapReduceJobHandle | undefined;
  #yarnSubmission: Promise<YarnMapReduceJobHandle> | undefined;
  #yarnCountersApplied = false;

  constructor(
    configuration: Configuration = new Configuration(),
    jobId?: JobID,
    classRegistry: MapReduceClassRegistry = DEFAULT_MAPREDUCE_CLASS_REGISTRY,
    jobName?: string,
  ) {
    super(configuration, jobId, classRegistry);
    this.#counters = new Counters(this.getConfiguration());
    if (jobName !== undefined) this.setJobName(jobName);
  }

  static getInstance(configuration?: Configuration, jobName?: string): Job {
    return jobName === undefined
      ? new Job(configuration)
      : new Job(configuration, undefined, DEFAULT_MAPREDUCE_CLASS_REGISTRY, jobName);
  }

  async runLocal(): Promise<void> {
    this.#counters.clear();
    await new LocalJobRunner().run(this);
  }

  async waitForCompletion(_verbose = false): Promise<boolean> {
    const framework = this.getConfiguration().getTrimmed(MAPREDUCE_FRAMEWORK_NAME, LOCAL_FRAMEWORK_NAME);
    if (framework === 'yarn') {
      if (this.#yarnOptions === undefined) throw new Error('YARN execution options are required');
      const { YarnMapReduceRunner } = await import('./yarn-job-runner.js');
      const { YarnFinalApplicationStatus } = await import('../yarn/protocol/application-client-protocol.js');
      if (this.#yarnSubmission === undefined) {
        this.#counters.clear();
        this.#yarnSubmission = new YarnMapReduceRunner().submit(this, this.#yarnOptions);
      }
      const handle = await this.#yarnSubmission;
      this.#yarnHandle = handle;
      const report = await handle.waitForCompletion();
      if (report.finalStatus !== YarnFinalApplicationStatus.SUCCEEDED) return false;
      const counters = await handle.getCounters();
      if (!this.#yarnCountersApplied) {
        this.#counters.incrAllCounters(counters);
        this.#yarnCountersApplied = true;
      }
      return true;
    }
    await this.runLocal();
    return true;
  }

  setYarnExecution(options: YarnMapReduceOptions): this {
    if (this.#yarnSubmission !== undefined) throw new Error('The YARN job has already been submitted');
    this.#yarnOptions = options;
    this.getConfiguration().set(MAPREDUCE_FRAMEWORK_NAME, 'yarn');
    return this;
  }

  getYarnJobHandle(): YarnMapReduceJobHandle | undefined {
    return this.#yarnHandle;
  }

  registerClass<T>(className: string, role: MapReduceClassRole, valueClass: MapReduceClass<T>): this {
    this.getClassRegistry().register(className, role, valueClass);
    return this;
  }

  setJobName(name: string): this {
    this.getConfiguration().set(MRJobConfig.JOB_NAME, name);
    return this;
  }

  getCounters(): Counters {
    return this.#counters;
  }

  setNumReduceTasks(numberOfTasks: number): this {
    this.getConfiguration().setInt(MRJobConfig.NUM_REDUCES, numberOfTasks);
    return this;
  }

  setWorkingDirectory(directory: Path | string): this {
    const workingDirectory = new Path(this.getWorkingDirectory(), directory);
    this.getConfiguration().set(MRJobConfig.WORKING_DIR, workingDirectory.toString());
    return this;
  }

  setInputFormatClass(valueClass: MapReduceClass<InputFormat>): this {
    return this.#setClass(MRJobConfig.INPUT_FORMAT_CLASS_ATTR, 'inputFormat', valueClass);
  }

  setMapperClass(valueClass: MapReduceClass<Mapper>): this {
    return this.#setClass(MRJobConfig.MAP_CLASS_ATTR, 'mapper', valueClass);
  }

  setCombinerClass(valueClass: MapReduceClass<Reducer>): this {
    return this.#setClass(MRJobConfig.COMBINE_CLASS_ATTR, 'reducer', valueClass);
  }

  setReducerClass(valueClass: MapReduceClass<Reducer>): this {
    return this.#setClass(MRJobConfig.REDUCE_CLASS_ATTR, 'reducer', valueClass);
  }

  setOutputFormatClass(valueClass: MapReduceClass<OutputFormat>): this {
    return this.#setClass(MRJobConfig.OUTPUT_FORMAT_CLASS_ATTR, 'outputFormat', valueClass);
  }

  setPartitionerClass(valueClass: MapReduceClass<Partitioner>): this {
    return this.#setClass(MRJobConfig.PARTITIONER_CLASS_ATTR, 'partitioner', valueClass);
  }

  setSortComparatorClass<T>(valueClass: MapReduceClass<RawComparator<T>>): this {
    return this.#setClass(MRJobConfig.KEY_COMPARATOR, 'comparator', valueClass);
  }

  setGroupingComparatorClass<T>(valueClass: MapReduceClass<RawComparator<T>>): this {
    return this.#setClass(MRJobConfig.GROUP_COMPARATOR_CLASS, 'comparator', valueClass);
  }

  setCombinerKeyGroupingComparatorClass<T>(valueClass: MapReduceClass<RawComparator<T>>): this {
    return this.#setClass(MRJobConfig.COMBINER_GROUP_COMPARATOR_CLASS, 'comparator', valueClass);
  }

  setMapOutputKeyClass(valueClass: MapReduceClass<Writable>): this {
    return this.#setClass(MRJobConfig.MAP_OUTPUT_KEY_CLASS, 'writable', valueClass);
  }

  setMapOutputValueClass(valueClass: MapReduceClass<Writable>): this {
    return this.#setClass(MRJobConfig.MAP_OUTPUT_VALUE_CLASS, 'writable', valueClass);
  }

  setOutputKeyClass(valueClass: MapReduceClass<Writable>): this {
    return this.#setClass(MRJobConfig.OUTPUT_KEY_CLASS, 'writable', valueClass);
  }

  setOutputValueClass(valueClass: MapReduceClass<Writable>): this {
    return this.#setClass(MRJobConfig.OUTPUT_VALUE_CLASS, 'writable', valueClass);
  }

  setJar(jarPath: string): this {
    this.getConfiguration().set(MRJobConfig.JAR, jarPath);
    return this;
  }

  setUser(user: string): this {
    this.getConfiguration().set(MRJobConfig.USER_NAME, user);
    return this;
  }

  setJobSetupCleanupNeeded(needed: boolean): this {
    this.getConfiguration().setBoolean(MRJobConfig.SETUP_CLEANUP_NEEDED, needed);
    return this;
  }

  setTaskCleanupNeeded(needed: boolean): this {
    this.getConfiguration().setBoolean(MRJobConfig.TASK_CLEANUP_NEEDED, needed);
    return this;
  }

  #setClass<T>(key: string, role: MapReduceClassRole, valueClass: MapReduceClass<T>): this {
    this.setClass(key, role, valueClass);
    return this;
  }
}
