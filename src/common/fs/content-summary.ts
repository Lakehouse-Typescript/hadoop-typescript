import { IllegalArgumentException } from './errors.js';

export interface StorageTypeQuotaInfo {
  readonly type: number;
  readonly quota: bigint;
  readonly consumed: bigint;
}

export interface ContentSummaryOptions {
  readonly length: number | bigint;
  readonly fileCount: number | bigint;
  readonly directoryCount: number | bigint;
  readonly quota?: number | bigint;
  readonly spaceConsumed: number | bigint;
  readonly spaceQuota?: number | bigint;
  readonly storageTypeQuotaInfos?: readonly StorageTypeQuotaInfo[];
  readonly snapshotLength?: number | bigint;
  readonly snapshotFileCount?: number | bigint;
  readonly snapshotDirectoryCount?: number | bigint;
  readonly snapshotSpaceConsumed?: number | bigint;
  readonly erasureCodingPolicy?: string;
}

export class ContentSummary {
  readonly #length: bigint;
  readonly #fileCount: bigint;
  readonly #directoryCount: bigint;
  readonly #quota: bigint;
  readonly #spaceConsumed: bigint;
  readonly #spaceQuota: bigint;
  readonly #storageTypeQuotaInfos: readonly StorageTypeQuotaInfo[];
  readonly #snapshotLength: bigint;
  readonly #snapshotFileCount: bigint;
  readonly #snapshotDirectoryCount: bigint;
  readonly #snapshotSpaceConsumed: bigint;
  readonly #erasureCodingPolicy: string | undefined;

  constructor(options: ContentSummaryOptions) {
    this.#length = toNonNegativeLong(options.length, 'length');
    this.#fileCount = toNonNegativeLong(options.fileCount, 'file count');
    this.#directoryCount = toNonNegativeLong(options.directoryCount, 'directory count');
    this.#quota = toQuota(options.quota ?? -1n, 'namespace quota');
    this.#spaceConsumed = toNonNegativeLong(options.spaceConsumed, 'space consumed');
    this.#spaceQuota = toQuota(options.spaceQuota ?? -1n, 'space quota');
    this.#storageTypeQuotaInfos = Object.freeze((options.storageTypeQuotaInfos ?? []).map((info) => {
      if (!Number.isInteger(info.type) || info.type < 0 || info.type > 0x7fffffff) {
        throw new IllegalArgumentException(`Invalid storage type: ${info.type}`);
      }
      return Object.freeze({
        type: info.type,
        quota: toQuota(info.quota, 'storage type quota'),
        consumed: toNonNegativeLong(info.consumed, 'storage type consumed'),
      });
    }));
    this.#snapshotLength = toNonNegativeLong(options.snapshotLength ?? 0n, 'snapshot length');
    this.#snapshotFileCount = toNonNegativeLong(options.snapshotFileCount ?? 0n, 'snapshot file count');
    this.#snapshotDirectoryCount = toNonNegativeLong(options.snapshotDirectoryCount ?? 0n, 'snapshot directory count');
    this.#snapshotSpaceConsumed = toNonNegativeLong(options.snapshotSpaceConsumed ?? 0n, 'snapshot space consumed');
    this.#erasureCodingPolicy = options.erasureCodingPolicy;
  }

  getLength(): bigint { return this.#length; }
  getFileCount(): bigint { return this.#fileCount; }
  getDirectoryCount(): bigint { return this.#directoryCount; }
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
  getSnapshotLength(): bigint { return this.#snapshotLength; }
  getSnapshotFileCount(): bigint { return this.#snapshotFileCount; }
  getSnapshotDirectoryCount(): bigint { return this.#snapshotDirectoryCount; }
  getSnapshotSpaceConsumed(): bigint { return this.#snapshotSpaceConsumed; }
  getErasureCodingPolicy(): string | undefined { return this.#erasureCodingPolicy; }
}

function toNonNegativeLong(value: number | bigint, name: string): bigint {
  const result = typeof value === 'bigint' ? value : toSafeBigInt(value, name);
  if (result < 0n || result > 0x7fff_ffff_ffff_ffffn) {
    throw new IllegalArgumentException(`Content summary ${name} is out of range: ${result}`);
  }
  return result;
}

function toQuota(value: number | bigint, name: string): bigint {
  const result = typeof value === 'bigint' ? value : toSafeBigInt(value, name);
  if (result < -1n || result > 0x7fff_ffff_ffff_ffffn) {
    throw new IllegalArgumentException(`Content summary ${name} is out of range: ${result}`);
  }
  return result;
}

function toSafeBigInt(value: number, name: string): bigint {
  if (!Number.isSafeInteger(value)) throw new IllegalArgumentException(`Content summary ${name} must be a safe integer`);
  return BigInt(value);
}
