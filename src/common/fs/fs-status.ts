import { IllegalArgumentException } from './errors.js';

/** Capacity, used space, and remaining space reported by a filesystem. */
export class FsStatus {
  readonly #capacity: bigint;
  readonly #used: bigint;
  readonly #remaining: bigint;

  constructor(capacity: number | bigint, used: number | bigint, remaining: number | bigint) {
    this.#capacity = toLong(capacity, 'capacity');
    this.#used = toLong(used, 'used');
    this.#remaining = toLong(remaining, 'remaining');
  }

  getCapacity(): bigint { return this.#capacity; }
  getUsed(): bigint { return this.#used; }
  getRemaining(): bigint { return this.#remaining; }
}

function toLong(value: number | bigint, name: string): bigint {
  const result = typeof value === 'bigint'
    ? value
    : Number.isSafeInteger(value) ? BigInt(value) : undefined;
  if (result === undefined || result < -(1n << 63n) || result >= (1n << 63n)) {
    throw new IllegalArgumentException(`Filesystem status ${name} must be a signed 64-bit integer`);
  }
  return result;
}
