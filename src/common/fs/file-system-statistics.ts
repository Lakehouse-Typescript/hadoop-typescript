import { AsyncLocalStorage } from 'node:async_hooks';

/** Cumulative filesystem activity totals for one filesystem instance. */
export interface FileSystemStatisticsSnapshot {
  readonly bytesRead: bigint;
  readonly bytesWritten: bigint;
  readonly readOps: bigint;
  readonly largeReadOps: bigint;
  readonly writeOps: bigint;
  readonly bytesReadErasureCoded: bigint;
}

type MutableFileSystemStatisticsSnapshot = {
  -readonly [Key in keyof FileSystemStatisticsSnapshot]: bigint;
};

type TaskFileSystemStatistics = Map<string, MutableFileSystemStatisticsSnapshot>;

const taskStatistics = new AsyncLocalStorage<TaskFileSystemStatistics>();

/** Records Hadoop filesystem activity using signed 64-bit counter values. */
export class FileSystemStatistics {
  #bytesRead = 0n;
  #bytesWritten = 0n;
  #readOps = 0n;
  #largeReadOps = 0n;
  #writeOps = 0n;
  #bytesReadErasureCoded = 0n;

  constructor(readonly scheme: string) {}

  incrementBytesRead(bytes: number | bigint): void {
    this.#increment('bytesRead', bytes);
  }

  incrementBytesWritten(bytes: number | bigint): void {
    this.#increment('bytesWritten', bytes);
  }

  incrementReadOps(count: number | bigint = 1n): void {
    this.#increment('readOps', count);
  }

  incrementLargeReadOps(count: number | bigint = 1n): void {
    this.#increment('largeReadOps', count);
  }

  incrementWriteOps(count: number | bigint = 1n): void {
    this.#increment('writeOps', count);
  }

  incrementBytesReadErasureCoded(bytes: number | bigint): void {
    this.#increment('bytesReadErasureCoded', bytes);
  }

  registerTaskActivity(): void {
    recordTaskActivity(this.scheme, 'bytesRead', 0n);
  }

  snapshot(): FileSystemStatisticsSnapshot {
    return {
      bytesRead: this.#bytesRead,
      bytesWritten: this.#bytesWritten,
      readOps: this.#readOps,
      largeReadOps: this.#largeReadOps,
      writeOps: this.#writeOps,
      bytesReadErasureCoded: this.#bytesReadErasureCoded,
    };
  }

  #increment(field: keyof FileSystemStatisticsSnapshot, value: number | bigint): void {
    const amount = toAmount(value);
    switch (field) {
      case 'bytesRead': this.#bytesRead += amount; break;
      case 'bytesWritten': this.#bytesWritten += amount; break;
      case 'readOps': this.#readOps += amount; break;
      case 'largeReadOps': this.#largeReadOps += amount; break;
      case 'writeOps': this.#writeOps += amount; break;
      case 'bytesReadErasureCoded': this.#bytesReadErasureCoded += amount; break;
    }
    recordTaskActivity(this.scheme, field, amount);
  }
}

export async function collectFileSystemStatistics<T>(
  operation: () => Promise<T>,
): Promise<{ readonly result: T; readonly statistics: ReadonlyMap<string, FileSystemStatisticsSnapshot> }> {
  const captured = new Map<string, MutableFileSystemStatisticsSnapshot>();
  const result = await taskStatistics.run(captured, operation);
  const statistics = new Map<string, FileSystemStatisticsSnapshot>();
  for (const [scheme, values] of captured) statistics.set(scheme, { ...values });
  return { result, statistics };
}

function recordTaskActivity(
  scheme: string,
  field: keyof FileSystemStatisticsSnapshot,
  amount: bigint,
): void {
  const captured = taskStatistics.getStore();
  if (captured === undefined) return;
  const normalizedScheme = scheme.toUpperCase();
  let values = captured.get(normalizedScheme);
  if (values === undefined) {
    values = {
      bytesRead: 0n,
      bytesWritten: 0n,
      readOps: 0n,
      largeReadOps: 0n,
      writeOps: 0n,
      bytesReadErasureCoded: 0n,
    };
    captured.set(normalizedScheme, values);
  }
  values[field] += amount;
}

function toAmount(value: number | bigint): bigint {
  if (typeof value === 'bigint') {
    if (value < 0n) throw new RangeError(`Filesystem statistic increment must be nonnegative: ${value}`);
    return value;
  }
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(`Filesystem statistic increment must be a nonnegative safe integer: ${value}`);
  }
  return BigInt(value);
}
