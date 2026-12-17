import { IOException } from '../../common/io/errors.js';
import type { HdfsSnapshotDiffCursor, HdfsSnapshotDiffListing } from './snapshot-diff.js';

export async function* iterateSnapshotDiffListings(
  fetch: (cursor: HdfsSnapshotDiffCursor) => Promise<HdfsSnapshotDiffListing>,
): AsyncGenerator<HdfsSnapshotDiffListing> {
  let cursor: HdfsSnapshotDiffCursor = { startPath: Buffer.alloc(0), index: -1 };
  const seen = new Set<string>();
  let direction: boolean | undefined;
  for (;;) {
    const page = await fetch(cursor);
    if (direction !== undefined && direction !== page.isFromEarlier) {
      throw new IOException('Snapshot diff direction changed between pages');
    }
    direction = page.isFromEarlier;
    cursor = page.cursor;
    const finished = cursor.startPath.length === 0 && cursor.index === -1;
    if (!finished) {
      const key = cursor.startPath.toString('hex') + ':' + cursor.index;
      if (seen.has(key)) throw new IOException('Snapshot diff cursor did not advance');
      seen.add(key);
    }
    yield page;
    if (finished) return;
  }
}
