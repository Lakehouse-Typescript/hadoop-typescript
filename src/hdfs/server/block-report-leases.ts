import { randomBytes } from 'node:crypto';

interface BlockReportLease {
  readonly id: bigint;
  readonly expiresAt: number;
}

/** Limits how many DataNodes send a full block report at the same time. */
export class BlockReportLeases {
  readonly #leases = new Map<string, BlockReportLease>();
  readonly #maximumLeases: number;
  readonly #durationMs: number;
  #lastId = randomBytes(6).readUIntBE(0, 6);

  constructor(maximumLeases: number, durationMs: number) {
    if (!Number.isSafeInteger(maximumLeases) || maximumLeases < 1) {
      throw new RangeError('Cannot set the maximum number of block report leases to a value less than 1.');
    }
    if (!Number.isSafeInteger(durationMs) || durationMs < 1) {
      throw new RangeError('Cannot set full block report lease expiry period to a value less than 1.');
    }
    this.#maximumLeases = maximumLeases;
    this.#durationMs = durationMs;
  }

  /** Returns the ID of a new lease, or `undefined` while too many DataNodes hold one. */
  request(dataNodeUuid: string, now = performance.now()): bigint | undefined {
    this.release(dataNodeUuid);
    for (const [uuid, lease] of this.#leases) if (lease.expiresAt <= now) this.#leases.delete(uuid);
    if (this.#leases.size >= this.#maximumLeases) return undefined;
    this.#lastId += 1;
    const id = BigInt(this.#lastId);
    this.#leases.set(dataNodeUuid, { id, expiresAt: now + this.#durationMs });
    return id;
  }

  /** Whether a DataNode may send a report with this lease. The ID 0 is always accepted, as in Hadoop. */
  isValid(dataNodeUuid: string, id: bigint, now = performance.now()): boolean {
    if (id === 0n) return true;
    const lease = this.#leases.get(dataNodeUuid);
    return lease?.id === id && lease.expiresAt > now;
  }

  release(dataNodeUuid: string): void {
    this.#leases.delete(dataNodeUuid);
  }
}
