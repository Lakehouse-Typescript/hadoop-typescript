import { IllegalArgumentException } from './errors.js';
import type { StorageTypeQuotaInfo } from './content-summary.js';

export interface QuotaUsageOptions {
  readonly fileAndDirectoryCount: number | bigint;
  readonly quota?: number | bigint;
  readonly spaceConsumed: number | bigint;
  readonly spaceQuota?: number | bigint;
  readonly storageTypeQuotaInfos?: readonly StorageTypeQuotaInfo[];
}

/** Namespace, storage-space, and storage-type usage for a filesystem path. */
export class QuotaUsage {
  readonly #fileAndDirectoryCount: bigint;
  readonly #quota: bigint;
  readonly #spaceConsumed: bigint;
  readonly #spaceQuota: bigint;
  readonly #storageTypeQuotaInfos: readonly StorageTypeQuotaInfo[];

  constructor(options: QuotaUsageOptions) {
    this.#fileAndDirectoryCount = toNonNegativeLong(options.fileAndDirectoryCount, 'file and directory count');
    this.#quota = toQuota(options.quota ?? -1n, 'namespace quota');
    this.#spaceConsumed = toNonNegativeLong(options.spaceConsumed, 'space consumed');
    this.#spaceQuota = toQuota(options.spaceQuota ?? -1n, 'space quota');
    const types = new Map<number, StorageTypeQuotaInfo>();
    for (const info of options.storageTypeQuotaInfos ?? []) {
      if (!Number.isInteger(info.type) || info.type < 0 || info.type > 0x7fffffff || types.has(info.type)) {
        throw new IllegalArgumentException(`Invalid or duplicate storage type: ${info.type}`);
      }
      types.set(info.type, Object.freeze({
        type: info.type,
        quota: toQuota(info.quota, 'storage type quota'),
        consumed: toNonNegativeLong(info.consumed, 'storage type consumed'),
      }));
    }
    this.#storageTypeQuotaInfos = Object.freeze([...types.values()]);
  }

  getFileAndDirectoryCount(): bigint { return this.#fileAndDirectoryCount; }
  getQuota(): bigint { return this.#quota; }
  getSpaceConsumed(): bigint { return this.#spaceConsumed; }
  getSpaceQuota(): bigint { return this.#spaceQuota; }
  getStorageTypeQuotaInfos(): readonly StorageTypeQuotaInfo[] { return this.#storageTypeQuotaInfos; }
  getTypeQuota(type: number): bigint {
    return this.#storageTypeQuotaInfos.find((info) => info.type === type)?.quota ?? -1n;
  }
  getTypeConsumed(type: number): bigint {
    return this.#storageTypeQuotaInfos.find((info) => info.type === type)?.consumed ?? 0n;
  }
}

function toNonNegativeLong(value: number | bigint, name: string): bigint {
  const result = typeof value === 'bigint' ? value : toSafeBigInt(value, name);
  if (result < 0n || result > 0x7fff_ffff_ffff_ffffn) {
    throw new IllegalArgumentException(`Quota usage ${name} is out of range: ${result}`);
  }
  return result;
}

function toQuota(value: number | bigint, name: string): bigint {
  const result = typeof value === 'bigint' ? value : toSafeBigInt(value, name);
  if (result < -1n || result > 0x7fff_ffff_ffff_ffffn) {
    throw new IllegalArgumentException(`Quota usage ${name} is out of range: ${result}`);
  }
  return result;
}

function toSafeBigInt(value: number, name: string): bigint {
  if (!Number.isSafeInteger(value)) throw new IllegalArgumentException(`Quota usage ${name} must be a safe integer`);
  return BigInt(value);
}
