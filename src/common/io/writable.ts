import type { DataInput, DataOutput } from './data.js';

export interface Writable {
  write(output: DataOutput): void;
  readFields(input: DataInput): void;
}

export interface WritableComparable<T> extends Writable {
  compareTo(other: T): number;
}
