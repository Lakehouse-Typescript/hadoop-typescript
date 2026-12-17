import type { DataInput, DataOutput } from '../../common/io/index.js';
import { WritableUtils } from '../../common/io/index.js';
import { Path } from '../../common/fs/path.js';
import type { HadoopInputSplit } from '../split/job-split-writer.js';

export const FILE_SPLIT_CLASS_NAME = 'org.apache.hadoop.mapreduce.lib.input.FileSplit';

/** A Hadoop FileSplit that uses the Java Writable field layout. */
export class FileSplit implements HadoopInputSplit {
  readonly className = FILE_SPLIT_CLASS_NAME;
  #path: Path;
  #start: bigint;
  #length: bigint;
  #locations: string[];

  constructor(
    path: Path | string = '/',
    start: number | bigint = 0n,
    length: number | bigint = 0n,
    locations: readonly string[] = [],
  ) {
    this.#path = path instanceof Path ? path : new Path(path);
    this.#start = toNonNegativeLong(start, 'FileSplit start');
    this.#length = toNonNegativeLong(length, 'FileSplit length');
    this.#locations = [...locations];
  }

  getPath(): Path {
    return this.#path;
  }

  getStart(): bigint {
    return this.#start;
  }

  getLength(): bigint {
    return this.#length;
  }

  getLocations(): readonly string[] {
    return [...this.#locations];
  }

  write(output: DataOutput): void {
    WritableUtils.writeString(output, this.#path.toString());
    output.writeLong(this.#start);
    output.writeLong(this.#length);
  }

  readFields(input: DataInput): void {
    const path = new Path(WritableUtils.readString(input));
    const start = input.readLong();
    const length = input.readLong();
    if (start < 0n || length < 0n) throw new RangeError('FileSplit start and length must be nonnegative');
    this.#path = path;
    this.#start = start;
    this.#length = length;
    this.#locations = [];
  }

  toString(): string {
    return `${this.#path}:${this.#start}+${this.#length}`;
  }
}

function toNonNegativeLong(value: number | bigint, name: string): bigint {
  const result = typeof value === 'bigint'
    ? value
    : Number.isSafeInteger(value) ? BigInt(value) : undefined;
  if (result === undefined || result < 0n || result > (1n << 63n) - 1n) {
    throw new RangeError(`${name} must be a nonnegative signed 64-bit integer`);
  }
  return result;
}
