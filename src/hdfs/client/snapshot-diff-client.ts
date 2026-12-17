import { snapshotDiffReportFromListing } from '../protocol/snapshot-diff-report.js';
import { iterateSnapshotDiffListings } from '../protocol/snapshot-diff-iterator.js';
import type {
  HdfsSnapshotDiffCursor, HdfsSnapshotDiffListing, HdfsSnapshotDiffListingEntry, HdfsSnapshotDiffReport,
} from '../protocol/snapshot-diff.js';

export async function collectSnapshotDiffReport(
  root: string, from: string, to: string,
  withoutListing: () => Promise<HdfsSnapshotDiffReport>,
  withListing: (cursor: HdfsSnapshotDiffCursor) => Promise<HdfsSnapshotDiffListing>,
  listingUnsupported: (error: unknown) => boolean,
): Promise<HdfsSnapshotDiffReport> {
  // The current tree can change between requests, so compare it in one request.
  if (from.length === 0 || to.length === 0) return withoutListing();
  const modified: HdfsSnapshotDiffListingEntry[] = [];
  const created: HdfsSnapshotDiffListingEntry[] = [];
  const deleted: HdfsSnapshotDiffListingEntry[] = [];
  let direction = false;
  try {
    for await (const page of iterateSnapshotDiffListings(withListing)) {
      direction = page.isFromEarlier;
      for (const entry of page.modified) modified.push(entry);
      for (const entry of page.created) created.push(entry);
      for (const entry of page.deleted) deleted.push(entry);
    }
  } catch (error) {
    if (listingUnsupported(error)) return withoutListing();
    throw error;
  }
  return snapshotDiffReportFromListing(root, from, to, { modified, created, deleted, isFromEarlier: direction });
}
