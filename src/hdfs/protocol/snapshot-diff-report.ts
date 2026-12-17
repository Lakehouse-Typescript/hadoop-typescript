import type {
  HdfsSnapshotDiffEntry, HdfsSnapshotDiffListing, HdfsSnapshotDiffListingEntry, HdfsSnapshotDiffReport,
} from './snapshot-diff.js';

export function compareSnapshotDiffPaths(left: Buffer, right: Buffer): number {
  const components = (path: Buffer): Buffer[] => {
    if (path.length === 0) return [];
    const parts: Buffer[] = [];
    let start = 0;
    for (let index = 0; index < path.length; index += 1) {
      if (path[index] === 47) {
        parts.push(path.subarray(start, index));
        start = index + 1;
      }
    }
    parts.push(path.subarray(start));
    return parts;
  };
  const a = components(left);
  const b = components(right);
  for (let index = 0; index < Math.min(a.length, b.length); index += 1) {
    const difference = compareSnapshotDiffNames(a[index]!, b[index]!);
    if (difference !== 0) return difference;
  }
  return a.length - b.length;
}

export function compareSnapshotDiffNames(left: Buffer, right: Buffer): number {
  for (let index = 0; index < Math.min(left.length, right.length); index += 1) {
    const difference = (left[index]! ^ 0x80) - (right[index]! ^ 0x80);
    if (difference !== 0) return difference;
  }
  return left.length - right.length;
}

export function snapshotDiffReportFromListing(
  snapshotRoot: string, fromSnapshot: string, toSnapshot: string,
  listing: Pick<HdfsSnapshotDiffListing, 'modified' | 'created' | 'deleted' | 'isFromEarlier'>,
): HdfsSnapshotDiffReport {
  const children = new Map<bigint, { created: HdfsSnapshotDiffListingEntry[]; deleted: HdfsSnapshotDiffListingEntry[] }>();
  const renames = new Map<bigint, Buffer>();
  for (const [kind, entries] of [['created', listing.created], ['deleted', listing.deleted]] as const) {
    for (const entry of entries) {
      let group = children.get(entry.dirId);
      if (group === undefined) {
        group = { created: [], deleted: [] };
        children.set(entry.dirId, group);
      }
      group[kind].push(entry);
      if (kind === 'deleted' && entry.isReference && entry.targetPath !== undefined && entry.targetPath.length > 0) {
        renames.set(entry.fileId, entry.targetPath);
      }
    }
  }
  const entries: HdfsSnapshotDiffEntry[] = [];
  const modified = [...listing.modified].sort((left, right) => compareSnapshotDiffPaths(left.sourcePath, right.sourcePath));
  for (const entry of modified) {
    entries.push({ type: 'MODIFY', sourcePath: entry.sourcePath });
    const group = entry.isReference ? children.get(entry.dirId) : undefined;
    if (group === undefined) continue;
    for (const created of group.created) {
      if (!renames.has(created.fileId)) {
        entries.push({ type: listing.isFromEarlier ? 'CREATE' : 'DELETE', sourcePath: created.sourcePath });
      }
    }
    for (const deleted of group.deleted) {
      const target = renames.get(deleted.fileId);
      if (target !== undefined) {
        entries.push({
          type: 'RENAME', sourcePath: listing.isFromEarlier ? deleted.sourcePath : target,
          targetPath: listing.isFromEarlier ? target : deleted.sourcePath,
        });
      } else {
        entries.push({ type: listing.isFromEarlier ? 'DELETE' : 'CREATE', sourcePath: deleted.sourcePath });
      }
    }
  }
  return { snapshotRoot, fromSnapshot, toSnapshot, entries };
}
