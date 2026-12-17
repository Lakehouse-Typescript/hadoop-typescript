import { posix } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import type { AclEntry } from '../../common/fs/acl.js';
import type { XAttr } from '../../common/fs/xattr.js';
import { compareSnapshotDiffNames, compareSnapshotDiffPaths, snapshotDiffReportFromListing } from '../protocol/snapshot-diff-report.js';
import type {
  HdfsSnapshotDiffCursor, HdfsSnapshotDiffListing,
  HdfsSnapshotDiffListingEntry, HdfsSnapshotDiffReport,
} from '../protocol/snapshot-diff.js';

export interface SnapshotDiffNode {
  readonly path: string;
  readonly fileId: bigint;
  readonly directory: boolean;
  readonly symlink?: string;
  readonly permission: number;
  readonly owner: string;
  readonly group: string;
  readonly replication: number;
  readonly blockSize: bigint;
  readonly length: bigint;
  readonly storagePolicyId?: number;
  readonly erasureCodingPolicyId?: number;
  readonly aclEntries?: readonly AclEntry[];
  readonly xAttrs?: readonly XAttr[];
  readonly namespaceQuota?: bigint;
  readonly spaceQuota?: bigint;
  readonly storageTypeQuotas?: ReadonlyMap<number, bigint>;
}

interface TreeNode {
  readonly entry: SnapshotDiffNode;
  readonly path: Buffer;
  readonly name: Buffer;
  readonly parentId?: bigint;
  readonly children: Map<string, TreeNode>;
}

interface Tree {
  readonly root: TreeNode;
  readonly nodes: ReadonlyMap<bigint, TreeNode>;
}

interface DiffGroup {
  readonly modified: HdfsSnapshotDiffListingEntry;
  readonly created: readonly HdfsSnapshotDiffListingEntry[];
  readonly deleted: readonly HdfsSnapshotDiffListingEntry[];
}

export interface SnapshotDiff {
  readonly isFromEarlier: boolean;
  readonly groups: readonly DiffGroup[];
}

export function compareSnapshotTrees(
  earlier: readonly SnapshotDiffNode[], later: readonly SnapshotDiffNode[],
  scope: SnapshotDiffNode, isFromEarlier: boolean,
): SnapshotDiff {
  const before = makeTree(earlier, scope);
  const after = makeTree(later, scope);
  const groups: DiffGroup[] = [];
  const pending = [before.root];
  while (pending.length > 0) {
    const node = pending.pop()!;
    const updated = after.nodes.get(node.entry.fileId);
    if (updated === undefined) continue;
    const created: HdfsSnapshotDiffListingEntry[] = [];
    const deleted: HdfsSnapshotDiffListingEntry[] = [];
    if (node.entry.directory) {
      for (const child of sortedChildren(updated)) {
        const previous = node.children.get(child.name.toString('hex'));
        if (previous?.entry.fileId === child.entry.fileId) continue;
        created.push({
          dirId: node.entry.fileId, fileId: child.entry.fileId, sourcePath: joinPath(node.path, child.name),
          isReference: before.nodes.has(child.entry.fileId),
        });
      }
      for (const child of sortedChildren(node)) {
        const next = updated.children.get(child.name.toString('hex'));
        if (next?.entry.fileId !== child.entry.fileId) {
          const target = after.nodes.get(child.entry.fileId);
          deleted.push({
            dirId: node.entry.fileId, fileId: child.entry.fileId, sourcePath: child.path,
            isReference: target !== undefined,
            ...(target === undefined ? {} : { targetPath: target.path }),
          });
        }
        if (after.nodes.has(child.entry.fileId)) pending.push(child);
      }
    }
    if (created.length > 0 || deleted.length > 0
      || (node.entry.symlink === undefined && !sameMetadata(node.entry, updated.entry))) {
      groups.push({
        modified: {
          dirId: node.entry.fileId, fileId: node.entry.fileId, sourcePath: node.path,
          isReference: node.entry.directory,
        },
        created, deleted,
      });
    }
  }
  groups.sort((left, right) => compareSnapshotDiffPaths(left.modified.sourcePath, right.modified.sourcePath));
  return { isFromEarlier, groups };
}

export function snapshotDiffReport(
  diff: SnapshotDiff, snapshotRoot: string, fromSnapshot: string, toSnapshot: string,
): HdfsSnapshotDiffReport {
  return snapshotDiffReportFromListing(snapshotRoot, fromSnapshot, toSnapshot, {
    isFromEarlier: diff.isFromEarlier,
    modified: diff.groups.map((group) => group.modified),
    created: diff.groups.flatMap((group) => group.created),
    deleted: diff.groups.flatMap((group) => group.deleted),
  });
}

export function snapshotDiffListing(
  diff: SnapshotDiff, cursor: HdfsSnapshotDiffCursor, limit: number,
): HdfsSnapshotDiffListing {
  const modified: HdfsSnapshotDiffListingEntry[] = [];
  const created: HdfsSnapshotDiffListingEntry[] = [];
  const deleted: HdfsSnapshotDiffListingEntry[] = [];
  const result = (next: HdfsSnapshotDiffCursor): HdfsSnapshotDiffListing => ({
    modified, created, deleted, isFromEarlier: diff.isFromEarlier, cursor: next,
  });
  for (const group of diff.groups) {
    const path = group.modified.sourcePath;
    const order = compareSnapshotDiffPaths(path, cursor.startPath);
    if (order < 0) continue;
    const firstChild = order === 0 ? cursor.index : -1;
    const add = (list: HdfsSnapshotDiffListingEntry[], entry: HdfsSnapshotDiffListingEntry): boolean => {
      if (modified.length + created.length + deleted.length >= limit) return false;
      list.push(entry);
      return true;
    };
    if (firstChild < 0 && !add(modified, group.modified)) return result({ startPath: path, index: -1 });
    const children = [...group.created, ...group.deleted];
    for (let index = Math.max(0, firstChild); index < children.length; index += 1) {
      const list = index < group.created.length ? created : deleted;
      if (!add(list, children[index]!)) return result({ startPath: path, index });
    }
  }
  return result({ startPath: Buffer.alloc(0), index: -1 });
}

function makeTree(entries: readonly SnapshotDiffNode[], scope: SnapshotDiffNode): Tree {
  const rootEntry = entries.find((entry) => entry.fileId === scope.fileId);
  const root: TreeNode = { entry: rootEntry ?? scope, path: Buffer.alloc(0), name: Buffer.alloc(0), children: new Map() };
  const nodes = new Map<bigint, TreeNode>([[scope.fileId, root]]);
  if (rootEntry === undefined) return { root, nodes };
  const byPath = new Map<string, TreeNode>([[rootEntry.path, root]]);
  const descendants = entries.filter((entry) => entry.fileId !== scope.fileId
    && entry.path.startsWith(rootEntry.path === '/' ? '/' : rootEntry.path + '/'))
    .sort((left, right) => left.path.length - right.path.length);
  for (const entry of descendants) {
    const parent = byPath.get(posix.dirname(entry.path));
    if (parent === undefined) continue;
    const name = Buffer.from(posix.basename(entry.path));
    const node: TreeNode = {
      entry, name, path: joinPath(parent.path, name), parentId: parent.entry.fileId, children: new Map(),
    };
    parent.children.set(name.toString('hex'), node);
    byPath.set(entry.path, node);
    nodes.set(entry.fileId, node);
  }
  return { root, nodes };
}

function sortedChildren(node: TreeNode): TreeNode[] {
  return [...node.children.values()].sort((left, right) => compareSnapshotDiffNames(left.name, right.name));
}

function sameMetadata(left: SnapshotDiffNode, right: SnapshotDiffNode): boolean {
  if (left.permission !== right.permission || left.owner !== right.owner || left.group !== right.group
    || !isDeepStrictEqual(new Map((left.aclEntries ?? []).map((entry) => [
      [entry.scope, entry.type, entry.name ?? ''].join(':'), entry.permission,
    ])), new Map((right.aclEntries ?? []).map((entry) => [
      [entry.scope, entry.type, entry.name ?? ''].join(':'), entry.permission,
    ])))
    || !isDeepStrictEqual(new Map((left.xAttrs ?? []).map((attr) => [
      [attr.namespace, attr.name].join(':'), attr.value,
    ])), new Map((right.xAttrs ?? []).map((attr) => [
      [attr.namespace, attr.name].join(':'), attr.value,
    ])))) return false;
  if (left.directory) {
    return (left.namespaceQuota ?? -1n) === (right.namespaceQuota ?? -1n)
      && (left.spaceQuota ?? -1n) === (right.spaceQuota ?? -1n)
      && isDeepStrictEqual(left.storageTypeQuotas ?? new Map(), right.storageTypeQuotas ?? new Map());
  }
  return left.length === right.length && left.replication === right.replication && left.blockSize === right.blockSize
    && left.storagePolicyId === right.storagePolicyId && left.erasureCodingPolicyId === right.erasureCodingPolicyId;
}

function joinPath(parent: Buffer, name: Buffer): Buffer {
  return parent.length === 0 ? Buffer.from(name) : Buffer.concat([parent, Buffer.from('/'), name]);
}

