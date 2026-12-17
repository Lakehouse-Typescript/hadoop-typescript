import type { FileStatus } from '../../common/fs/file-status.js';
import type { ContentSummary } from '../../common/fs/content-summary.js';
import type { QuotaUsage } from '../../common/fs/quota-usage.js';
import { HdfsStorageType } from '../protocol/block-locations.js';
import {
  HdfsErasureCodingPolicyState, type HdfsErasureCodingPolicy,
} from '../protocol/erasure-coding-policy.js';

/** Serializes WebHDFS integers without losing signed 64-bit precision. */
export function webHdfsJson(value: unknown): string {
  if (typeof value === 'bigint') return value.toString();
  if (Array.isArray(value)) return `[${value.map((entry) => webHdfsJson(entry)).join(',')}]`;
  if (value !== null && typeof value === 'object') {
    return `{${Object.entries(value).filter(([, entry]) => entry !== undefined)
      .map(([key, entry]) => `${JSON.stringify(key)}:${webHdfsJson(entry)}`).join(',')}}`;
  }
  return JSON.stringify(value) ?? 'null';
}

export function webHdfsFileStatus(status: FileStatus, pathSuffix = ''): Record<string, unknown> {
  return {
    pathSuffix, type: status.isDirectory() ? 'DIRECTORY' : status.isSymlink() ? 'SYMLINK' : 'FILE',
    length: status.getLen(), fileId: status.getFileId(), owner: status.getOwner(), group: status.getGroup(),
    permission: status.getPermission().toShort().toString(8).padStart(3, '0'),
    blockSize: status.getBlockSize(), replication: status.getReplication(),
    accessTime: status.getAccessTime(), modificationTime: status.getModificationTime(),
    ...(status.isSymlink() ? { symlink: status.getSymlink().toString() } : {}),
    ...(status.hasAcl() ? { aclBit: true } : {}), ...(status.isEncrypted() ? { encBit: true } : {}),
    ...(status.isErasureCoded() ? { ecBit: true } : {}),
    ...(status.isSnapshotEnabled() ? { snapshotEnabled: true } : {}),
  };
}

export function webHdfsQuota(usage: QuotaUsage | ContentSummary): Record<string, unknown> {
  const typeQuota: Record<string, unknown> = {};
  for (const info of usage.getStorageTypeQuotaInfos()) {
    const name = HdfsStorageType[info.type];
    if (name !== undefined && info.quota !== -1n) typeQuota[name] = { quota: info.quota, consumed: info.consumed };
  }
  return { quota: usage.getQuota(), spaceConsumed: usage.getSpaceConsumed(), spaceQuota: usage.getSpaceQuota(), typeQuota };
}

export function webHdfsContentSummary(summary: ContentSummary): Record<string, unknown> {
  return {
    ...webHdfsQuota(summary), length: summary.getLength(), fileCount: summary.getFileCount(),
    directoryCount: summary.getDirectoryCount(), ecPolicy: summary.getErasureCodingPolicy(),
    snapshotLength: summary.getSnapshotLength(), snapshotFileCount: summary.getSnapshotFileCount(),
    snapshotDirectoryCount: summary.getSnapshotDirectoryCount(), snapshotSpaceConsumed: summary.getSnapshotSpaceConsumed(),
  };
}

export function webHdfsEcPolicy(policy: HdfsErasureCodingPolicy): Record<string, unknown> {
  return {
    name: policy.name, id: policy.id, cellSize: policy.cellSize, codecName: policy.schema.codecName,
    numDataUnits: policy.schema.dataUnits, numParityUnits: policy.schema.parityUnits,
    extraOptions: policy.schema.options ?? {}, state: HdfsErasureCodingPolicyState[policy.state],
  };
}

export function webHdfsStoragePolicy(policy: {
  readonly id: number; readonly name: string; readonly storageTypes: readonly number[];
  readonly creationFallbacks: readonly number[]; readonly replicationFallbacks: readonly number[];
}): Record<string, unknown> {
  const names = (types: readonly number[]): (string | undefined)[] => types.map((type) => HdfsStorageType[type]);
  return {
    id: policy.id, name: policy.name, storageTypes: names(policy.storageTypes),
    creationFallbacks: names(policy.creationFallbacks), replicationFallbacks: names(policy.replicationFallbacks),
    copyOnCreateFile: policy.name === 'LAZY_PERSIST',
  };
}
