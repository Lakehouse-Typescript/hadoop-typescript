import { posix } from 'node:path';
import type { AclEntry, XAttr } from '../../common/fs/index.js';
import type { HdfsNamespaceTruncateRecovery } from './namespace.js';

export interface MutableNamespaceBlock {
  blockId: bigint;
  generationStamp: bigint;
  fileOffset: bigint;
  numBytes: bigint;
  complete: boolean;
}

export interface MutableNamespaceEntry {
  path: string;
  fileId: bigint;
  directory: boolean;
  symlink?: string;
  permission: number;
  owner: string;
  group: string;
  storagePolicyId?: number;
  erasureCodingPolicyId?: number;
  aclEntries?: AclEntry[];
  xAttrs?: XAttr[];
  modificationTime: bigint;
  accessTime: bigint;
  replication: number;
  blockSize: bigint;
  length: bigint;
  underConstruction: boolean;
  clientName?: string;
  clientMachine?: string;
  clientNewBlock?: boolean;
  truncateRecovery?: HdfsNamespaceTruncateRecovery;
  blocks: MutableNamespaceBlock[];
  namespaceQuota?: bigint;
  spaceQuota?: bigint;
  storageTypeQuotas?: Map<number, bigint>;
}

export type NamespaceEntryLookup = Pick<ReadonlyMap<string, MutableNamespaceEntry>, 'get'>;

/** The entries that an operation may have changed, by path: as they were before it, and as they are now. */
export interface NamespaceChanges {
  readonly before: ReadonlyMap<string, MutableNamespaceEntry>;
  readonly after: ReadonlyMap<string, MutableNamespaceEntry>;
}

interface NamespaceIndexes {
  readonly openFiles: Set<bigint>;
  readonly quotaDirectories: Set<bigint>;
  readonly fileByBlock: Map<bigint, bigint>;
}

export function parentOf(path: string): string {
  if (path === '/') return '/';
  return posix.dirname(path);
}

export function hasQuota(entry: MutableNamespaceEntry): boolean {
  return (entry.namespaceQuota ?? -1n) !== -1n
    || (entry.spaceQuota ?? -1n) !== -1n
    || (entry.storageTypeQuotas?.size ?? 0) > 0;
}

/** Copies an entry with everything that operations change in place. */
export function copyNamespaceEntry(entry: MutableNamespaceEntry): MutableNamespaceEntry {
  return { ...entry, blocks: entry.blocks.map((block) => ({ ...block })) };
}

/**
 * The files and directories of a namespace by path.
 *
 * Between `begin` and `commit` or `rollback`, every entry that is looked up, added or removed is first saved in a
 * journal, so that the cost of an operation depends on what it touches and not on the size of the namespace. Code
 * that changes an entry must therefore get it from `get`, `getById`, `findOpenFile` or `findFileOfBlock`; the entries
 * of the other methods are only for reading, removing and moving.
 */
export class NamespaceEntries extends Map<string, MutableNamespaceEntry> {
  readonly #byId = new Map<bigint, MutableNamespaceEntry>();
  readonly #childrenByParent = new Map<string, Map<string, MutableNamespaceEntry>>();
  #journal: Map<string, MutableNamespaceEntry | undefined> | undefined;
  #indexes: NamespaceIndexes | undefined;

  /** Looks up entries for reading only. */
  readonly view: NamespaceEntryLookup = { get: (path) => super.get(path) };

  override get(path: string): MutableNamespaceEntry | undefined {
    const entry = super.get(path);
    if (entry !== undefined) this.#remember(path, entry);
    return entry;
  }

  getById(fileId: bigint): MutableNamespaceEntry | undefined {
    const entry = this.#byId.get(fileId);
    if (entry !== undefined) this.#remember(entry.path, entry);
    return entry;
  }

  peekById(fileId: bigint): MutableNamespaceEntry | undefined {
    return this.#byId.get(fileId);
  }

  override set(path: string, entry: MutableNamespaceEntry): this {
    const previous = super.get(path);
    this.#remember(path, previous);
    if (previous !== undefined) this.#remove(path, previous);
    this.#byId.set(entry.fileId, entry);
    this.#index(entry);
    if (path !== '/') {
      const parent = parentOf(path);
      let siblings = this.#childrenByParent.get(parent);
      if (siblings === undefined) {
        siblings = new Map();
        this.#childrenByParent.set(parent, siblings);
      }
      siblings.set(path, entry);
    }
    return super.set(path, entry);
  }

  override delete(path: string): boolean {
    const entry = super.get(path);
    if (entry === undefined) return false;
    this.#remember(path, entry);
    this.#remove(path, entry);
    return super.delete(path);
  }

  override clear(): void {
    this.#byId.clear();
    this.#childrenByParent.clear();
    this.#journal = undefined;
    this.#indexes = undefined;
    super.clear();
  }

  childrenOf(path: string): readonly MutableNamespaceEntry[] {
    return [...this.#childrenByParent.get(path)?.values() ?? []];
  }

  countChildren(path: string): number {
    return this.#childrenByParent.get(path)?.size ?? 0;
  }

  /** Returns an entry and everything below it, parents first. */
  subtree(path: string): MutableNamespaceEntry[] {
    const root = super.get(path);
    if (root === undefined) return [];
    const found = [root];
    for (let index = 0; index < found.length; index += 1) {
      const entry = found[index]!;
      if (entry.directory) for (const child of this.childrenOf(entry.path)) found.push(child);
    }
    return found;
  }

  openFiles(): readonly MutableNamespaceEntry[] {
    return this.#candidates(this.#indexes?.openFiles).filter((entry) => entry.underConstruction);
  }

  quotaDirectories(): readonly MutableNamespaceEntry[] {
    return this.#candidates(this.#indexes?.quotaDirectories).filter((entry) => entry.directory && hasQuota(entry));
  }

  findOpenFile(matches: (entry: MutableNamespaceEntry) => boolean): MutableNamespaceEntry | undefined {
    const entry = this.openFiles().find(matches);
    if (entry !== undefined) this.#remember(entry.path, entry);
    return entry;
  }

  findFileOfBlock(blockId: bigint): MutableNamespaceEntry | undefined {
    const matches = (entry: MutableNamespaceEntry | undefined) => (
      entry?.blocks.some((block) => block.blockId === blockId) ?? false);
    const fileId = this.#indexes?.fileByBlock.get(blockId);
    let entry = fileId === undefined ? undefined : this.#byId.get(fileId);
    if (!matches(entry)) entry = this.#candidates(this.#indexes === undefined ? undefined : []).find(matches);
    if (entry !== undefined) this.#remember(entry.path, entry);
    return entry;
  }

  /** Builds the indexes that spare later operations a search of the whole namespace. */
  buildIndexes(): void {
    this.#indexes = { openFiles: new Set(), quotaDirectories: new Set(), fileByBlock: new Map() };
    for (const entry of this.values()) this.#index(entry);
  }

  begin(): void {
    this.#journal = new Map();
  }

  changes(): NamespaceChanges {
    const journal = this.#journal ?? new Map<string, MutableNamespaceEntry | undefined>();
    const before = new Map<string, MutableNamespaceEntry>();
    const after = new Map<string, MutableNamespaceEntry>();
    const parents = new Set<string>();
    for (const [path, previous] of journal) {
      const current = super.get(path);
      if (previous !== undefined) before.set(path, previous);
      if (current !== undefined) after.set(path, current);
      if (previous?.fileId !== current?.fileId) parents.add(parentOf(path));
    }
    // Every added, removed or moved entry comes with its parent, even if the operation left that alone.
    for (const path of parents) {
      const parent = journal.has(path) ? undefined : super.get(path);
      if (parent === undefined) continue;
      before.set(path, parent);
      after.set(path, parent);
    }
    return { before, after };
  }

  commit(): void {
    const journal = this.#journal;
    this.#journal = undefined;
    if (journal === undefined || this.#indexes === undefined) return;
    for (const previous of journal.values()) if (previous !== undefined) this.#unindex(previous);
    for (const path of journal.keys()) {
      const current = super.get(path);
      if (current !== undefined) this.#index(current);
    }
  }

  rollback(): void {
    const journal = this.#journal;
    this.#journal = undefined;
    if (journal === undefined) return;
    for (const path of journal.keys()) this.delete(path);
    for (const [path, previous] of journal) if (previous !== undefined) this.set(path, previous);
  }

  #remember(path: string, entry: MutableNamespaceEntry | undefined): void {
    if (this.#journal === undefined || this.#journal.has(path)) return;
    this.#journal.set(path, entry === undefined ? undefined : copyNamespaceEntry(entry));
  }

  #remove(path: string, entry: MutableNamespaceEntry): void {
    if (this.#byId.get(entry.fileId) === entry) this.#byId.delete(entry.fileId);
    this.#unindex(entry);
    const siblings = this.#childrenByParent.get(parentOf(path));
    siblings?.delete(path);
    if (siblings?.size === 0) this.#childrenByParent.delete(parentOf(path));
  }

  #index(entry: MutableNamespaceEntry): void {
    if (this.#indexes === undefined) return;
    const { openFiles, quotaDirectories, fileByBlock } = this.#indexes;
    if (entry.underConstruction) openFiles.add(entry.fileId);
    if (entry.directory && hasQuota(entry)) quotaDirectories.add(entry.fileId);
    for (const block of entry.blocks) fileByBlock.set(block.blockId, entry.fileId);
  }

  #unindex(entry: MutableNamespaceEntry): void {
    if (this.#indexes === undefined) return;
    const { openFiles, quotaDirectories, fileByBlock } = this.#indexes;
    openFiles.delete(entry.fileId);
    quotaDirectories.delete(entry.fileId);
    for (const block of entry.blocks) {
      if (fileByBlock.get(block.blockId) === entry.fileId) fileByBlock.delete(block.blockId);
    }
  }

  /** The indexed entries and those of the running operation, or all entries as long as there are no indexes. */
  #candidates(indexed: Iterable<bigint> | undefined): readonly MutableNamespaceEntry[] {
    if (indexed === undefined) return [...this.values()];
    const found = new Set<MutableNamespaceEntry>();
    for (const fileId of indexed) {
      const entry = this.#byId.get(fileId);
      if (entry !== undefined) found.add(entry);
    }
    for (const path of this.#journal?.keys() ?? []) {
      const entry = super.get(path);
      if (entry !== undefined) found.add(entry);
    }
    return [...found];
  }
}
