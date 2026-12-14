import { IllegalArgumentException } from '../common/fs/errors.js';
import { IOException } from '../common/io/errors.js';
import { Text } from '../common/io/bytes-writable.js';
import type { DataInput, DataOutput } from '../common/io/data.js';
import type { WritableComparable } from '../common/io/writable.js';
import { WritableUtils } from '../common/io/writable-utils.js';

const taskTypeOrder = [
  'MAP',
  'REDUCE',
  'JOB_SETUP',
  'JOB_CLEANUP',
  'TASK_CLEANUP',
] as const;
const taskTypeCharacters: Readonly<Record<TaskType, string>> = {
  MAP: 'm',
  REDUCE: 'r',
  JOB_SETUP: 's',
  JOB_CLEANUP: 'c',
  TASK_CLEANUP: 't',
};
const characterTaskTypes = new Map(Object.entries(taskTypeCharacters).map(([type, character]) => [
  character,
  type as TaskType,
]));

/** The identifier base used by Hadoop MapReduce job, task, and attempt IDs. */
export abstract class ID<T extends ID<T>> implements WritableComparable<T> {
  protected id: number;

  protected constructor(id = 0) {
    this.id = toInt32(id, 'ID');
  }

  getId(): number {
    return this.id;
  }

  write(output: DataOutput): void {
    output.writeInt(this.id);
  }

  readFields(input: DataInput): void {
    this.id = input.readInt();
  }

  abstract compareTo(other: T): number;

  equals(other: unknown): boolean {
    return other instanceof ID
      && other.constructor === this.constructor
      && this.id === other.getId();
  }

  hashCode(): number {
    return this.id;
  }

  toString(): string {
    return String(this.id);
  }
}

export class JobID extends ID<JobID> {
  static readonly JOB = 'job';
  static readonly JOBID_REGEX = 'job_[0-9]+_[0-9]+';

  readonly #jobTrackerIdentifier: Text;

  constructor(jobTrackerIdentifier = '', id = 0) {
    super(id);
    this.#jobTrackerIdentifier = new Text(jobTrackerIdentifier);
  }

  getJtIdentifier(): string {
    return this.#jobTrackerIdentifier.toString();
  }

  appendTo(builder: string): string {
    return `${builder}_${this.getJtIdentifier()}_${formatId(this.id, 4)}`;
  }

  override compareTo(other: JobID): number {
    const identifierOrder = this.#jobTrackerIdentifier.compareTo(other.#jobTrackerIdentifier);
    return identifierOrder === 0 ? subtractInt32(this.id, other.id) : identifierOrder;
  }

  override equals(other: unknown): boolean {
    return other instanceof JobID
      && super.equals(other)
      && this.#jobTrackerIdentifier.equals(other.#jobTrackerIdentifier);
  }

  override hashCode(): number {
    return (this.#jobTrackerIdentifier.hashCode() + this.id) | 0;
  }

  override write(output: DataOutput): void {
    super.write(output);
    this.#jobTrackerIdentifier.write(output);
  }

  override readFields(input: DataInput): void {
    super.readFields(input);
    this.#jobTrackerIdentifier.readFields(input);
  }

  override toString(): string {
    return this.appendTo(JobID.JOB);
  }

  static forName(value: string | null): JobID | null {
    if (value === null) return null;
    const parts = splitJava(value);
    if (parts.length === 3 && parts[0] === JobID.JOB) {
      try {
        return new JobID(parts[1]!, parseJavaInt(parts[2]!));
      } catch {
        // Report malformed IDs through the same public error as other parse failures.
      }
    }
    throw new IllegalArgumentException(`JobID string is not properly formed: ${value}`);
  }
}

export enum TaskType {
  MAP = 'MAP',
  REDUCE = 'REDUCE',
  JOB_SETUP = 'JOB_SETUP',
  JOB_CLEANUP = 'JOB_CLEANUP',
  TASK_CLEANUP = 'TASK_CLEANUP',
}

export class TaskID extends ID<TaskID> {
  static readonly TASK = 'task';
  static readonly TASK_ID_REGEX = 'task_(\\d+)_(\\d+)_(m|r|s|c|t)_(\\d+)';

  #jobId: JobID;
  #type: TaskType;

  constructor();
  constructor(jobId: JobID, type: TaskType, id: number);
  constructor(jobId: JobID, isMap: boolean, id: number);
  constructor(jobTrackerIdentifier: string, jobNumber: number, type: TaskType, id: number);
  constructor(jobTrackerIdentifier: string, jobNumber: number, isMap: boolean, id: number);
  constructor(
    jobIdOrTracker: JobID | string = new JobID(),
    typeOrJobNumber: TaskType | boolean | number = TaskType.REDUCE,
    idOrType: number | TaskType | boolean = 0,
    taskNumber = 0,
  ) {
    if (typeof jobIdOrTracker === 'string') {
      super(taskNumber);
      this.#jobId = new JobID(jobIdOrTracker, toInt32(typeOrJobNumber as number, 'Job number'));
      this.#type = normalizeTaskType(idOrType);
    } else {
      super(typeof idOrType === 'number' ? idOrType : 0);
      this.#jobId = jobIdOrTracker;
      this.#type = normalizeTaskType(typeOrJobNumber as TaskType | boolean);
    }
  }

  getJobID(): JobID {
    return this.#jobId;
  }

  getTaskType(): TaskType {
    return this.#type;
  }

  isMap(): boolean {
    return this.#type === TaskType.MAP;
  }

  appendTo(builder: string): string {
    return `${this.#jobId.appendTo(builder)}_${TaskID.getRepresentingCharacter(this.#type)}_${formatId(this.id, 6)}`;
  }

  override compareTo(other: TaskID): number {
    const jobOrder = this.#jobId.compareTo(other.#jobId);
    if (jobOrder !== 0) return jobOrder;
    if (this.#type !== other.#type) {
      return taskTypeOrder.indexOf(this.#type) - taskTypeOrder.indexOf(other.#type);
    }
    return subtractInt32(this.id, other.id);
  }

  override equals(other: unknown): boolean {
    return other instanceof TaskID
      && super.equals(other)
      && this.#jobId.equals(other.#jobId)
      && this.#type === other.#type;
  }

  override hashCode(): number {
    return (this.#jobId.hashCode() * 524287 + this.id) | 0;
  }

  override write(output: DataOutput): void {
    super.write(output);
    this.#jobId.write(output);
    WritableUtils.writeString(output, this.#type);
  }

  override readFields(input: DataInput): void {
    super.readFields(input);
    this.#jobId.readFields(input);
    this.#type = readTaskType(input);
  }

  override toString(): string {
    return this.appendTo(TaskID.TASK);
  }

  static getRepresentingCharacter(type: TaskType): string {
    const character = taskTypeCharacters[type];
    if (character === undefined) throw new IllegalArgumentException(`Unknown MapReduce task type: ${type}`);
    return character;
  }

  static getTaskType(character: string): TaskType | undefined {
    return character.length === 1 ? characterTaskTypes.get(character) : undefined;
  }

  static getAllTaskTypes(): string {
    return '(m|r|s|c|t)';
  }

  static forName(value: string | null): TaskID | null {
    if (value === null) return null;
    const pattern = new RegExp(`^${TaskID.TASK_ID_REGEX}$`);
    const match = pattern.exec(value);
    if (match === null) throw new IllegalArgumentException(`TaskID string is not properly formed: ${value}`);
    const type = TaskID.getTaskType(match[3]!);
    if (type === undefined) throw new IllegalArgumentException(`Unknown MapReduce task type in ID: ${value}`);
    try {
      return new TaskID(match[1]!, parseJavaInt(match[2]!), type, parseJavaInt(match[4]!));
    } catch {
      throw new IllegalArgumentException(`TaskID string is not properly formed: ${value}`);
    }
  }
}

export class TaskAttemptID extends ID<TaskAttemptID> {
  static readonly ATTEMPT = 'attempt';

  #taskId: TaskID;

  constructor();
  constructor(taskId: TaskID, id: number);
  constructor(
    jobTrackerIdentifier: string,
    jobNumber: number,
    type: TaskType,
    taskNumber: number,
    attemptNumber: number,
  );
  constructor(
    jobTrackerIdentifier: string,
    jobNumber: number,
    isMap: boolean,
    taskNumber: number,
    attemptNumber: number,
  );
  constructor(
    taskIdOrTracker: TaskID | string = new TaskID(),
    idOrJobNumber = 0,
    typeOrTaskNumber: TaskType | boolean | number = TaskType.REDUCE,
    taskNumber = 0,
    attemptNumber = 0,
  ) {
    if (typeof taskIdOrTracker === 'string') {
      super(attemptNumber);
      const type = normalizeTaskType(typeOrTaskNumber);
      this.#taskId = new TaskID(taskIdOrTracker, idOrJobNumber, type, taskNumber);
    } else {
      super(idOrJobNumber);
      this.#taskId = taskIdOrTracker;
    }
  }

  getJobID(): JobID {
    return this.#taskId.getJobID();
  }

  getTaskID(): TaskID {
    return this.#taskId;
  }

  getTaskType(): TaskType {
    return this.#taskId.getTaskType();
  }

  isMap(): boolean {
    return this.#taskId.isMap();
  }

  appendTo(builder: string): string {
    return `${this.#taskId.appendTo(builder)}_${this.id}`;
  }

  override compareTo(other: TaskAttemptID): number {
    const taskOrder = this.#taskId.compareTo(other.#taskId);
    return taskOrder === 0 ? subtractInt32(this.id, other.id) : taskOrder;
  }

  override equals(other: unknown): boolean {
    return other instanceof TaskAttemptID
      && super.equals(other)
      && this.#taskId.equals(other.#taskId);
  }

  override hashCode(): number {
    return (this.#taskId.hashCode() * 5 + this.id) | 0;
  }

  override write(output: DataOutput): void {
    super.write(output);
    this.#taskId.write(output);
  }

  override readFields(input: DataInput): void {
    super.readFields(input);
    this.#taskId.readFields(input);
  }

  override toString(): string {
    return this.appendTo(TaskAttemptID.ATTEMPT);
  }

  static forName(value: string | null): TaskAttemptID | null {
    if (value === null) return null;
    const parts = splitJava(value);
    const typeCharacter = parts[3]?.[0];
    const type = typeCharacter === undefined ? undefined : TaskID.getTaskType(typeCharacter);
    if (parts.length === 6 && parts[0] === TaskAttemptID.ATTEMPT && type !== undefined) {
      try {
        return new TaskAttemptID(
          parts[1]!,
          parseJavaInt(parts[2]!),
          type,
          parseJavaInt(parts[4]!),
          parseJavaInt(parts[5]!),
        );
      } catch {
        // Convert integer parsing failures into the public malformed-ID error.
      }
    }
    throw new IllegalArgumentException(`TaskAttemptID string is not properly formed: ${value}`);
  }
}

function normalizeTaskType(type: TaskType | boolean | number): TaskType {
  if (typeof type === 'boolean') return type ? TaskType.MAP : TaskType.REDUCE;
  if (typeof type === 'string' && taskTypeOrder.includes(type as typeof taskTypeOrder[number])) {
    return type as TaskType;
  }
  throw new IllegalArgumentException(`Unknown MapReduce task type: ${String(type)}`);
}

function readTaskType(input: DataInput): TaskType {
  const value = WritableUtils.readString(input);
  if (taskTypeOrder.includes(value as typeof taskTypeOrder[number])) return value as TaskType;
  throw new IOException(`Unknown MapReduce task type in Writable ID: ${value}`);
}

function formatId(value: number, minimumDigits: number): string {
  const digits = String(Math.abs(value)).padStart(minimumDigits, '0');
  return value < 0 ? `-${digits}` : digits;
}

function parseJavaInt(value: string): number {
  if (!/^[+-]?\d+$/.test(value)) throw new IllegalArgumentException(`Invalid integer in MapReduce ID: ${value}`);
  return toInt32(Number(value), 'MapReduce ID');
}

function splitJava(value: string): string[] {
  const parts = value.split('_');
  while (parts.at(-1) === '') parts.pop();
  return parts;
}

function subtractInt32(left: number, right: number): number {
  return (left - right) | 0;
}

function toInt32(value: number, name: string): number {
  if (!Number.isInteger(value) || value < -0x80000000 || value > 0x7fffffff) {
    throw new IllegalArgumentException(`${name} is outside the signed 32-bit range: ${value}`);
  }
  return value;
}
