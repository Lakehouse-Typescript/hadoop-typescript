import type { DataInput, DataOutput } from './data.js';
import type { WritableComparable } from './writable.js';

export class NullWritable implements WritableComparable<NullWritable> {
  static readonly #instance = new NullWritable();

  private constructor() {}

  static get(): NullWritable {
    return this.#instance;
  }

  write(_output: DataOutput): void {}

  readFields(_input: DataInput): void {}

  compareTo(_other: NullWritable): number {
    return 0;
  }

  equals(other: unknown): boolean {
    return other instanceof NullWritable;
  }

  hashCode(): number {
    return 0;
  }

  toString(): string {
    return '(null)';
  }
}
