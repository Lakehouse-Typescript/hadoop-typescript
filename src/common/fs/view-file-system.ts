import type { Configuration } from '../config/configuration.js';
import type { AclEntry, AclStatus } from './acl.js';
import type { ContentSummary } from './content-summary.js';
import {
  AccessControlException, FileNotFoundException, HadoopIOException, IllegalArgumentException,
  UnsupportedOperationException,
} from './errors.js';
import type { FileBlockLocation } from './file-block-location.js';
import type { FileChecksum } from './file-checksum.js';
import { copyFileStatusWithPath as withPath, FileStatus } from './file-status.js';
import { FileSystem, type CreateOptions } from './file-system.js';
import { FsAction, FsPermission } from './fs-permission.js';
import type { FsStatus } from './fs-status.js';
import { HadoopUri, Path } from './path.js';
import { ViewFsMultiTargetFileSystem, type ViewFsMultiTargetOptions } from './view-multi-target-file-system.js';
import { ViewFsRegexMount } from './view-regex-mount.js';
import type { QuotaUsage } from './quota-usage.js';
import type { BlockStoragePolicy } from './storage-policy.js';
import type {
  HdfsAddErasureCodingPolicyResult, HdfsErasureCodingPolicy, HdfsErasureCodingPolicyDefinition,
  HdfsErasureCodingTopologyResult,
} from '../../hdfs/protocol/erasure-coding-policy.js';
import type {
  HdfsSnapshotDiffCursor, HdfsSnapshotDiffListing, HdfsSnapshotDiffReport,
} from '../../hdfs/protocol/snapshot-diff.js';
import type { FSDataInputStream, FSDataOutputStream } from './streams.js';
import { defaultXAttrSetFlags, type XAttr, type XAttrName, type XAttrSetFlag } from './xattr.js';

interface Mount {
  readonly source: string;
  readonly target: Path;
  readonly multi?: ViewFsMultiTargetOptions;
  readonly dynamic?: true;
}

interface MountNode {
  readonly children: Map<string, MountNode>;
  mount?: Mount;
}

interface Resolution {
  readonly path: Path;
  readonly node: MountNode | undefined;
  readonly mount: Mount | undefined;
}

interface Target {
  readonly mount: Mount;
  readonly fs: FileSystem;
  readonly path: Path;
}

export interface ViewFsMountStatus {
  readonly mountedOn: Path;
  readonly target: Path;
  readonly status: FsStatus;
}

type RenameStrategy = 'SAME_MOUNTPOINT' | 'SAME_TARGET_URI_ACROSS_MOUNTPOINT'
  | 'SAME_FILESYSTEM_ACROSS_MOUNTPOINT';

/** A client-side Hadoop ViewFS mount table. */
export class ViewFileSystem extends FileSystem {
  static readonly #initializing = new WeakMap<Configuration, Set<string>>();
  readonly #root: MountNode = { children: new Map() };
  readonly #mounts: Mount[] = [];
  readonly #regexMounts: ViewFsRegexMount[] = [];
  readonly #children = new Map<string, FileSystem>();
  readonly #multi = new Map<Mount, ViewFsMultiTargetFileSystem>();
  readonly #created = BigInt(Date.now());
  readonly #user: string;
  readonly #homePrefix: string;
  readonly #showLinks: boolean;
  readonly #cacheChildren: boolean;
  readonly #renameStrategy: RenameStrategy;
  readonly #table: string;
  #ancestors = new Set<string>();
  #fallback: Mount | undefined;
  #closed = false;

  constructor(configuration: Configuration, uri: HadoopUri) {
    super(new HadoopUri('viewfs', uri.authority ?? '', '/'), configuration);
    if (uri.scheme?.toLowerCase() !== 'viewfs') {
      throw new IllegalArgumentException('ViewFS requires a viewfs URI');
    }
    const table = viewTableName(uri.authority, configuration);
    this.#table = table;
    const initializing = ViewFileSystem.#initializing.get(configuration) ?? new Set<string>();
    if (initializing.has(table)) throw new HadoopIOException('Circular ViewFS mount table: ' + table);
    ViewFileSystem.#initializing.set(configuration, initializing);
    initializing.add(table);
    try {
      const prefix = 'fs.viewfs.mounttable.' + table + '.';
      this.#user = configuration.get('user.name', process.env.USER ?? process.env.USERNAME ?? 'unknown')!
        .split(/[\\/@]/, 1)[0]!;
      this.#homePrefix = configuration.get(prefix + 'homedir', '/user')!;
      if (!this.#homePrefix.startsWith('/')) {
        throw new IllegalArgumentException('ViewFS home directory prefix must be absolute');
      }
      this.#showLinks = configuration.getBoolean('fs.viewfs.mount.links.as.symlinks', true);
      this.#cacheChildren = configuration.getBoolean('fs.viewfs.enable.inner.cache', true);
      const strategy = configuration.get('fs.viewfs.rename.strategy', 'SAME_MOUNTPOINT')!;
      if (strategy !== 'SAME_MOUNTPOINT' && strategy !== 'SAME_TARGET_URI_ACROSS_MOUNTPOINT'
        && strategy !== 'SAME_FILESYSTEM_ACROSS_MOUNTPOINT') {
        throw new IllegalArgumentException('Invalid ViewFS rename strategy: ' + strategy);
      }
      this.#renameStrategy = strategy;
      const links: Mount[] = [];
      let rootMount: Mount | undefined;
      for (const entry of configuration) {
        if (!entry.name.startsWith(prefix)) continue;
        const key = entry.name.slice(prefix.length);
        if (key.startsWith('link.')) {
          const source = key.slice('link.'.length);
          const path = new Path(source);
          if (!path.isAbsoluteAndSchemeAuthorityNull() || path.isRoot() || path.toUri().path !== source) {
            throw new IllegalArgumentException('Invalid ViewFS mount point: ' + source);
          }
          links.push({ source, target: parseTarget(entry.value) });
        } else if (key.startsWith('linkMerge.')) {
          links.push(parseMultiMount(key.slice('linkMerge.'.length), entry.value, 'merge'));
        } else if (key.startsWith('linkNfly.')) {
          const settingAndPath = key.slice('linkNfly.'.length);
          const separator = settingAndPath.indexOf('.');
          if (separator < 0) throw new IllegalArgumentException('Invalid ViewFS Nfly mount: ' + key);
          links.push(parseMultiMount(settingAndPath.slice(separator + 1), entry.value, 'nfly',
            settingAndPath.slice(0, separator)));
        } else if (key.startsWith('linkRegex.')) {
          const settingAndPattern = key.slice('linkRegex.'.length);
          const separator = settingAndPattern.indexOf('#.');
          const pattern = separator < 0 ? settingAndPattern : settingAndPattern.slice(separator + 2);
          const settings = separator < 0 ? '' : settingAndPattern.slice(0, separator);
          this.#regexMounts.push(new ViewFsRegexMount(pattern, entry.value, settings));
        } else if (key === 'linkFallback') {
          this.#fallback = { source: '/', target: parseTarget(entry.value) };
        } else if (key === 'linkMergeSlash') {
          rootMount = { source: '/', target: parseTarget(entry.value) };
        } else if (key.startsWith('link')) {
          throw new UnsupportedOperationException('Unsupported ViewFS mount type: ' + key);
        }
      }
      if (rootMount !== undefined && (links.length > 0 || this.#regexMounts.length > 0 || this.#fallback !== undefined)) {
        throw new IllegalArgumentException('ViewFS linkMergeSlash cannot be combined with other links');
      }
      if (rootMount === undefined && links.length === 0 && this.#regexMounts.length === 0 && this.#fallback === undefined) {
        throw new HadoopIOException('ViewFS mount table is empty: ' + table);
      }
      if (rootMount !== undefined) {
        this.#root.mount = rootMount;
        this.#mounts.push(rootMount);
      }
      const nested = configuration.getBoolean('fs.viewfs.mounttable.nested.mount.point.supported', true);
      links.sort((a, b) => a.source.length - b.source.length);
      for (const link of links) {
        let node = this.#root;
        for (const part of link.source.slice(1).split('/')) {
          if (node.mount !== undefined && !nested) {
            throw new IllegalArgumentException('Nested ViewFS mount point: ' + link.source);
          }
          let child = node.children.get(part);
          if (child === undefined) {
            child = { children: new Map() };
            node.children.set(part, child);
          }
          node = child;
        }
        if (node.mount !== undefined || node.children.size !== 0) {
          throw new IllegalArgumentException('Duplicate ViewFS mount point: ' + link.source);
        }
        node.mount = link;
        this.#mounts.push(link);
      }
      if (this.#fallback !== undefined) this.#mounts.push(this.#fallback);
      // Initialize nested views now so cycles are detected while constructing the table.
      for (const mount of this.#mounts) {
        if ((mount.multi?.targets ?? [mount.target]).some((target) => target.toUri().scheme?.toLowerCase() === 'viewfs')) {
          this.#fileSystem(mount);
        }
      }
      this.setWorkingDirectory(this.getHomeDirectory());
    } finally {
      initializing.delete(table);
    }
  }

  override getHomeDirectory(): Path {
    const prefix = new Path(this.#homePrefix);
    return this.makeQualified(new Path(prefix, this.#user));
  }

  #resolve(path: Path, resolveLastComponent = true): Resolution {
    if (this.#closed) throw new HadoopIOException('ViewFS is closed');
    const qualified = this.makeQualified(path);
    const sourcePath = qualified.toUri().path;
    if (sourcePath !== '/' && this.#root.mount === undefined) {
      for (const regex of this.#regexMounts) {
        const match = regex.resolve(sourcePath, resolveLastComponent);
        if (match !== undefined) {
          const mount: Mount = {
            source: match.source, target: parseRegexTarget(match.target, this.getConf()), dynamic: true,
          };
          return { path: qualified, node: undefined, mount };
        }
      }
    }
    const components = sourcePath.split('/').filter(Boolean);
    let node: MountNode | undefined = this.#root;
    let mount = node.mount;
    for (const part of components) {
      node = node.children.get(part);
      if (node === undefined) break;
      mount = node.mount ?? mount;
    }
    return { path: qualified, node, mount: mount ?? this.#fallback };
  }

  #fileSystem(mount: Mount): FileSystem {
    if (this.#closed) throw new HadoopIOException('ViewFS is closed');
    if (mount.multi !== undefined) {
      let fs = this.#multi.get(mount);
      if (fs === undefined) {
        const targets = mount.multi.targets.map((root, index) => ({
          root, fs: this.#childFileSystem(root, mount.source + '#' + index),
        }));
        fs = new ViewFsMultiTargetFileSystem(this.getConf(), mount.multi, targets);
        this.#multi.set(mount, fs);
      }
      return fs;
    }
    return this.#childFileSystem(mount.target, mount.source);
  }

  #childFileSystem(target: Path, identity: string): FileSystem {
    const uri = target.toUri();
    if (uri.scheme?.toLowerCase() === 'viewfs') {
      const table = viewTableName(uri.authority, this.getConf());
      if (table === this.#table || this.#ancestors.has(table)) {
        throw new HadoopIOException('Circular ViewFS mount table: ' + table);
      }
    }
    const origin = (uri.scheme ?? '').toLowerCase() + '://' + (uri.authority ?? '').toLowerCase();
    const key = this.#cacheChildren ? origin : origin + '|' + identity;
    let fs = this.#children.get(key);
    if (fs === undefined) {
      fs = FileSystem.get(new HadoopUri(uri.scheme, uri.authority, '/'), this.getConf());
      if (fs instanceof ViewFileSystem) {
        try {
          fs.#inheritAncestors(new Set([...this.#ancestors, this.#table]));
        } catch (error) {
          void fs.close().catch(() => {});
          throw error;
        }
      }
      this.#children.set(key, fs);
    }
    return fs;
  }

  #inheritAncestors(ancestors: Set<string>): void {
    if (ancestors.has(this.#table)) throw new HadoopIOException('Circular ViewFS mount table: ' + this.#table);
    this.#ancestors = ancestors;
    const next = new Set([...ancestors, this.#table]);
    for (const child of this.#children.values()) {
      if (child instanceof ViewFileSystem) child.#inheritAncestors(next);
    }
  }

  #target(resolution: Resolution): Target {
    const mount = resolution.mount;
    if (mount === undefined) throw new FileNotFoundException('No ViewFS mount for ' + resolution.path);
    const base = mount.target.toUri();
    const sourcePath = resolution.path.toUri().path;
    const suffix = sourcePath.slice(mount.source.length).replace(/^\/+/, '');
    if (mount.multi !== undefined) {
      return { mount, fs: this.#fileSystem(mount), path: new Path('/' + suffix) };
    }
    const basePath = base.path === '' ? '/' : base.path;
    const targetPath = suffix.length === 0 ? basePath : (basePath === '/' ? '' : basePath) + '/' + suffix;
    return {
      mount,
      fs: this.#fileSystem(mount),
      path: new Path(new HadoopUri(base.scheme, base.authority, targetPath)),
    };
  }

  #isInternal(resolution: Resolution): boolean {
    return resolution.node !== undefined && resolution.node.mount === undefined
      && (resolution.mount === undefined || resolution.mount === this.#fallback);
  }

  #readTarget(path: Path): Target {
    const resolution = this.#resolve(path);
    if (this.#isInternal(resolution)) {
      throw new FileNotFoundException('ViewFS path is a directory: ' + resolution.path);
    }
    return this.#target(resolution);
  }

  #writeTarget(path: Path, operation: string, protectMount = false): Target {
    const resolveLast = operation !== 'create' && operation !== 'rename' && operation !== 'mkdirs';
    const resolution = this.#resolve(path, resolveLast);
    if (protectMount) {
      const full = resolveLast ? resolution : this.#resolve(path);
      if (full.mount?.dynamic && full.mount.source === full.path.toUri().path) {
        throw new AccessControlException('ViewFS mount table is read only: ' + operation + ' ' + full.path);
      }
    }
    if (resolution.node !== undefined && (protectMount || this.#isInternal(resolution))) {
      throw new AccessControlException('ViewFS mount table is read only: ' + operation + ' ' + resolution.path);
    }
    if (resolution.mount === undefined) {
      throw new AccessControlException('No writable ViewFS mount for ' + resolution.path);
    }
    return this.#target(resolution);
  }

  #synthetic(path: Path, mount?: Mount): FileStatus {
    return new FileStatus({
      path, directory: mount === undefined, replication: 0, permission: new FsPermission(0o555),
      modificationTime: this.#created, accessTime: this.#created, owner: this.#user,
      ...(mount === undefined ? {} : { symlink: mount.target }),
    });
  }

  override async getFileStatus(path: Path): Promise<FileStatus> {
    const resolution = this.#resolve(path);
    if (this.#isInternal(resolution)) {
      return this.#synthetic(resolution.path);
    }
    const target = this.#target(resolution);
    return withPath(await target.fs.getFileStatus(target.path), resolution.path);
  }

  override async getFileLinkStatus(path: Path): Promise<FileStatus> {
    const resolution = this.#resolve(path);
    if (resolution.node?.mount !== undefined && resolution.node !== this.#root && this.#showLinks) {
      return this.#synthetic(resolution.path, resolution.node.mount);
    }
    if (this.#isInternal(resolution)) return this.#synthetic(resolution.path);
    const target = this.#target(resolution);
    return withPath(await target.fs.getFileLinkStatus(target.path), resolution.path);
  }

  override async listStatus(path: Path): Promise<FileStatus[]> {
    const resolution = this.#resolve(path);
    const statuses = new Map<string, FileStatus>();
    if (resolution.mount !== undefined) {
      const target = this.#target(resolution);
      try {
        for (const status of await target.fs.listStatus(target.path)) {
          const self = status.getPath().toUri().path === target.path.toUri().path;
          const child = self ? resolution.path : new Path(resolution.path, status.getPath().getName());
          if (!self || resolution.node === undefined || resolution.node.mount !== undefined) {
            statuses.set(child.getName(), withPath(status, child));
          }
        }
      } catch (error) {
        if (!(error instanceof FileNotFoundException) || !this.#isInternal(resolution)) throw error;
      }
    } else if (resolution.node === undefined) {
      throw new FileNotFoundException('No ViewFS mount for ' + resolution.path);
    }
    if (resolution.node !== undefined) {
      for (const [name, child] of resolution.node.children) {
        const childPath = new Path(resolution.path, name);
        if (child.mount === undefined && !this.#isInternal(resolution) && statuses.has(name)) continue;
        if (child.mount !== undefined && !this.#showLinks) {
          statuses.set(name, await this.getFileStatus(childPath));
        } else {
          statuses.set(name, this.#synthetic(childPath, child.mount));
        }
      }
    }
    return [...statuses.values()];
  }

  override async resolvePath(path: Path): Promise<Path> {
    const resolution = this.#resolve(path);
    if (this.#isInternal(resolution)) return resolution.path;
    const target = this.#target(resolution);
    return target.fs.resolvePath(target.path);
  }

  override async open(path: Path): Promise<FSDataInputStream> {
    const target = this.#readTarget(path);
    return target.fs.open(target.path);
  }

  override async create(path: Path, options: CreateOptions = {}): Promise<FSDataOutputStream> {
    const target = this.#writeTarget(path, 'create', true);
    return target.fs.create(target.path, options);
  }

  override async append(path: Path): Promise<FSDataOutputStream> {
    const target = this.#writeTarget(path, 'append', true);
    return target.fs.append(target.path);
  }

  override async mkdirs(path: Path, permission?: FsPermission): Promise<boolean> {
    const resolution = this.#resolve(path, false);
    if (resolution.node !== undefined && (resolution.node.mount !== undefined || this.#isInternal(resolution))) return true;
    const target = this.#writeTarget(path, 'mkdirs');
    return target.fs.mkdirs(target.path, permission);
  }

  override async delete(path: Path, recursive = false): Promise<boolean> {
    const target = this.#writeTarget(path, 'delete', true);
    return target.fs.delete(target.path, recursive);
  }

  override async rename(source: Path, destination: Path): Promise<boolean> {
    const from = this.#writeTarget(source, 'rename', true);
    const to = this.#writeTarget(destination, 'rename', true);
    this.#checkRename(from, to);
    return from.fs.rename(from.path, to.path);
  }

  override async renameFile(source: Path, destination: Path, overwrite = false): Promise<boolean> {
    const from = this.#writeTarget(source, 'rename', true);
    const to = this.#writeTarget(destination, 'rename', true);
    this.#checkRename(from, to);
    if (from.mount.multi !== undefined || to.mount.multi !== undefined) {
      throw new UnsupportedOperationException('Atomic file publication requires one ViewFS target');
    }
    return from.fs.renameFile(from.path, to.path, overwrite);
  }

  #checkRename(from: Target, to: Target): void {
    if (from.mount.multi !== undefined || to.mount.multi !== undefined) {
      if (from.mount !== to.mount) throw new HadoopIOException('Renames across ViewFS mount points are not supported');
      return;
    }
    const left = from.mount.target.toUri();
    const right = to.mount.target.toUri();
    const sameFs = left.scheme?.toLowerCase() === right.scheme?.toLowerCase()
      && (left.authority ?? '').toLowerCase() === (right.authority ?? '').toLowerCase();
    const sameMount = from.mount === to.mount || (from.mount.dynamic === true && to.mount.dynamic === true
      && from.mount.source === to.mount.source && from.mount.target.toString() === to.mount.target.toString());
    const allowed = this.#renameStrategy === 'SAME_MOUNTPOINT' ? sameMount
      : this.#renameStrategy === 'SAME_TARGET_URI_ACROSS_MOUNTPOINT'
        ? sameFs && left.path === right.path : sameFs;
    if (!allowed) throw new HadoopIOException('Renames across ViewFS mount points are not supported');
  }

  override getDefaultBlockSize(path?: Path): bigint {
    if (path === undefined) return super.getDefaultBlockSize(path);
    const resolution = this.#resolve(path);
    if (resolution.mount === undefined || this.#isInternal(resolution)) {
      return super.getDefaultBlockSize(path);
    }
    const target = this.#target(resolution);
    return target.fs.getDefaultBlockSize(target.path);
  }

  override getDefaultReplication(path?: Path): number {
    if (path === undefined) return super.getDefaultReplication(path);
    const resolution = this.#resolve(path);
    if (resolution.mount === undefined || this.#isInternal(resolution)) {
      return super.getDefaultReplication(path);
    }
    const target = this.#target(resolution);
    return target.fs.getDefaultReplication(target.path);
  }

  override async getStatus(path?: Path): Promise<FsStatus> {
    const resolution = this.#resolve(path ?? new Path('/'));
    if (resolution.mount === undefined || this.#isInternal(resolution)) {
      return super.getStatus(path);
    }
    const target = this.#target(resolution);
    return target.fs.getStatus(target.path);
  }

  /** Report the backing filesystem status for the mounts matching a path. */
  async getMountPointStatuses(path: Path): Promise<readonly ViewFsMountStatus[]> {
    const resolution = this.#resolve(path);
    let mounts: readonly Mount[];
    if (!this.#isInternal(resolution)) {
      const mount = resolution.mount;
      if (mount === undefined) throw new FileNotFoundException('No ViewFS mount for ' + path);
      mounts = [mount];
    } else {
      const parent = resolution.path.toUri().path;
      mounts = this.#mounts.filter((mount) => mount.source === '/'
        ? parent === '/' : mount.source.startsWith(parent === '/' ? '/' : parent + '/'));
    }
    if (mounts.length === 0) throw new FileNotFoundException('No ViewFS mount for ' + path);
    return Promise.all(mounts.flatMap((mount) => (mount.multi?.targets ?? [mount.target]).map(async (target, index) => ({
      mountedOn: new Path(mount.source), target,
      status: await this.#childFileSystem(target, mount.multi === undefined ? mount.source : mount.source + '#' + index).getStatus(target),
    }))));
  }

  getMountTargets(path: Path): readonly Path[] {
    const resolution = this.#resolve(path);
    const mount = resolution.node?.mount ?? (resolution.mount?.dynamic
      && resolution.mount.source === resolution.path.toUri().path ? resolution.mount : undefined);
    if (mount === undefined) throw new FileNotFoundException('No ViewFS mount point for ' + path);
    return [...(mount.multi?.targets ?? [mount.target])];
  }

  override async getFileChecksum(path: Path, length?: number | bigint): Promise<FileChecksum | undefined> {
    const target = this.#readTarget(path);
    return target.fs.getFileChecksum(target.path, length);
  }

  override async getFileBlockLocations(
    path: Path, start: number | bigint, length: number | bigint,
  ): Promise<readonly FileBlockLocation[]> {
    const resolution = this.#resolve(path);
    if (this.#isInternal(resolution)) {
      return super.getFileBlockLocations(path, start, length);
    }
    const target = this.#target(resolution);
    return target.fs.getFileBlockLocations(target.path, start, length);
  }

  override async getContentSummary(path: Path): Promise<ContentSummary> {
    const resolution = this.#resolve(path);
    if (this.#isInternal(resolution)) return super.getContentSummary(path);
    const target = this.#target(resolution);
    return target.fs.getContentSummary(target.path);
  }

  override async getQuotaUsage(path: Path): Promise<QuotaUsage> {
    const resolution = this.#resolve(path);
    if (this.#isInternal(resolution)) return super.getQuotaUsage(path);
    const target = this.#target(resolution);
    return target.fs.getQuotaUsage(target.path);
  }

  override async allowSnapshot(path: Path): Promise<void> {
    const target = this.#writeTarget(path, 'allowSnapshot');
    await target.fs.allowSnapshot(target.path);
  }

  override async disallowSnapshot(path: Path): Promise<void> {
    const target = this.#writeTarget(path, 'disallowSnapshot');
    await target.fs.disallowSnapshot(target.path);
  }

  override async createSnapshot(path: Path, snapshotName?: string): Promise<Path> {
    const target = this.#writeTarget(path, 'createSnapshot');
    return target.fs.createSnapshot(target.path, snapshotName);
  }

  override async renameSnapshot(path: Path, oldName: string, newName: string): Promise<void> {
    const target = this.#writeTarget(path, 'renameSnapshot');
    await target.fs.renameSnapshot(target.path, oldName, newName);
  }

  override async deleteSnapshot(path: Path, snapshotName: string): Promise<void> {
    const target = this.#writeTarget(path, 'deleteSnapshot');
    await target.fs.deleteSnapshot(target.path, snapshotName);
  }

  override async getSnapshotDiffReport(path: Path, from: string, to: string): Promise<HdfsSnapshotDiffReport> {
    const target = this.#readTarget(path);
    return target.fs.getSnapshotDiffReport(target.path, from, to);
  }

  override async getSnapshotDiffReportListing(
    path: Path, from: string, to: string, cursor?: HdfsSnapshotDiffCursor,
  ): Promise<HdfsSnapshotDiffListing> {
    const target = this.#readTarget(path);
    return target.fs.getSnapshotDiffReportListing(target.path, from, to, cursor);
  }

  override async getEnclosingRoot(path: Path): Promise<Path> {
    const target = this.#readTarget(path);
    const mountPath = new Path(target.mount.source);
    if (target.mount.multi !== undefined) return this.makeQualified(mountPath);
    const root = (await target.fs.getEnclosingRoot(target.path)).toUri().path;
    const base = target.mount.target.toUri().path || '/';
    const inside = root === base || root.startsWith(base === '/' ? '/' : base + '/');
    const suffix = inside ? root.slice(base === '/' ? 1 : base.length + 1) : '';
    return this.makeQualified(suffix.length === 0 ? mountPath : new Path(mountPath, suffix));
  }

  override async getTrashRoot(path?: Path): Promise<Path> {
    if (path === undefined) return super.getTrashRoot(path);
    const target = this.#target(this.#resolve(path));
    if (target.mount.multi !== undefined) {
      return this.makeQualified(new Path(new Path(new Path(target.mount.source), '.Trash'), this.#user));
    }
    const trash = await target.fs.getTrashRoot(target.path);
    if (!this.getConf().getBoolean('fs.viewfs.trash.force-inside-mount-point', false)) return trash;
    const base = target.mount.target.toUri();
    const root = trash.toUri();
    const basePath = base.path || '/';
    const inside = base.scheme?.toLowerCase() === root.scheme?.toLowerCase()
      && (base.authority ?? '').toLowerCase() === (root.authority ?? '').toLowerCase()
      && (root.path === basePath || root.path.startsWith(basePath === '/' ? '/' : basePath + '/'));
    const relative = inside ? root.path.slice(basePath === '/' ? 1 : basePath.length + 1) : '';
    const mountPath = new Path(target.mount.source);
    return this.makeQualified(inside && relative.length > 0
      ? new Path(mountPath, relative)
      : new Path(new Path(mountPath, '.Trash'), this.#user));
  }

  override async getTrashRoots(allUsers: boolean): Promise<readonly FileStatus[]> {
    const roots = new Map<string, FileStatus>();
    const filesystems = this.#targetFileSystems();
    for (const fs of filesystems) {
      for (const status of await fs.getTrashRoots(allUsers)) roots.set(status.getPath().toString(), status);
    }
    if (this.getConf().getBoolean('fs.viewfs.trash.force-inside-mount-point', false)) {
      for (const mount of this.#mounts) {
        const trash = this.makeQualified(new Path(new Path(mount.source), '.Trash'));
        if (!await this.exists(trash)) continue;
        const entries = allUsers ? await this.listStatus(trash)
          : await this.exists(new Path(trash, this.#user)) ? [await this.getFileStatus(new Path(trash, this.#user))] : [];
        for (const status of entries) {
          if (mount.multi !== undefined) {
            roots.set(status.getPath().toString(), status);
            continue;
          }
          const fs = this.#fileSystem(mount);
          const targetPath = new Path(new Path(mount.target, '.Trash'), status.getPath().getName());
          roots.set(fs.makeQualified(targetPath).toString(), status);
        }
      }
    }
    return [...roots.values()];
  }

  override async setPermission(path: Path, permission: FsPermission): Promise<void> {
    const target = this.#writeTarget(path, 'setPermission');
    await target.fs.setPermission(target.path, permission);
  }

  override async setOwner(path: Path, owner?: string, group?: string): Promise<void> {
    const target = this.#writeTarget(path, 'setOwner');
    await target.fs.setOwner(target.path, owner, group);
  }

  override async modifyAclEntries(path: Path, entries: readonly AclEntry[]): Promise<void> {
    const target = this.#writeTarget(path, 'modifyAclEntries');
    await target.fs.modifyAclEntries(target.path, entries);
  }

  override async removeAclEntries(path: Path, entries: readonly AclEntry[]): Promise<void> {
    const target = this.#writeTarget(path, 'removeAclEntries');
    await target.fs.removeAclEntries(target.path, entries);
  }

  override async removeDefaultAcl(path: Path): Promise<void> {
    const target = this.#writeTarget(path, 'removeDefaultAcl');
    await target.fs.removeDefaultAcl(target.path);
  }

  override async removeAcl(path: Path): Promise<void> {
    const target = this.#writeTarget(path, 'removeAcl');
    await target.fs.removeAcl(target.path);
  }

  override async setAcl(path: Path, entries: readonly AclEntry[]): Promise<void> {
    const target = this.#writeTarget(path, 'setAcl');
    await target.fs.setAcl(target.path, entries);
  }

  override async getAclStatus(path: Path): Promise<AclStatus> {
    const target = this.#readTarget(path);
    return target.fs.getAclStatus(target.path);
  }

  override async setXAttr(path: Path, attribute: XAttr, flags = defaultXAttrSetFlags): Promise<void> {
    const target = this.#writeTarget(path, 'setXAttr');
    await target.fs.setXAttr(target.path, attribute, flags);
  }

  override async getXAttrs(path: Path, names?: readonly XAttrName[]): Promise<readonly XAttr[]> {
    const target = this.#readTarget(path);
    return target.fs.getXAttrs(target.path, names);
  }

  override async listXAttrs(path: Path): Promise<readonly XAttrName[]> {
    const target = this.#readTarget(path);
    return target.fs.listXAttrs(target.path);
  }

  override async removeXAttr(path: Path, attribute: XAttrName): Promise<void> {
    const target = this.#writeTarget(path, 'removeXAttr');
    await target.fs.removeXAttr(target.path, attribute);
  }

  override async access(path: Path, action: FsAction): Promise<void> {
    const resolution = this.#resolve(path);
    if (this.#isInternal(resolution)) {
      if ((action & FsAction.WRITE) !== 0) throw new AccessControlException('ViewFS directory is read only: ' + path);
      return;
    }
    const target = this.#target(resolution);
    await target.fs.access(target.path, action);
  }

  override async setTimes(path: Path, modificationTime: number | bigint, accessTime: number | bigint): Promise<void> {
    const target = this.#writeTarget(path, 'setTimes');
    await target.fs.setTimes(target.path, modificationTime, accessTime);
  }

  override async setReplication(path: Path, replication: number): Promise<boolean> {
    const target = this.#writeTarget(path, 'setReplication');
    return target.fs.setReplication(target.path, replication);
  }

  override async concat(path: Path, sources: readonly Path[]): Promise<void> {
    const target = this.#writeTarget(path, 'concat', true);
    const inputs = sources.map((source) => this.#writeTarget(source, 'concat', true));
    if (inputs.some((input) => input.fs !== target.fs)) {
      throw new HadoopIOException('ViewFS concat requires a single target filesystem');
    }
    await target.fs.concat(target.path, inputs.map((input) => input.path));
  }

  override async truncate(path: Path, length: number | bigint): Promise<boolean> {
    const target = this.#writeTarget(path, 'truncate', true);
    return target.fs.truncate(target.path, length);
  }

  override async getLinkTarget(path: Path): Promise<Path> {
    const resolution = this.#resolve(path);
    if (resolution.node?.mount !== undefined && resolution.node !== this.#root && this.#showLinks) {
      return resolution.node.mount.target;
    }
    const target = this.#target(resolution);
    return target.fs.getLinkTarget(target.path);
  }

  override async setStoragePolicy(path: Path, policy: string): Promise<void> {
    const target = this.#writeTarget(path, 'setStoragePolicy');
    await target.fs.setStoragePolicy(target.path, policy);
  }

  override async unsetStoragePolicy(path: Path): Promise<void> {
    const target = this.#writeTarget(path, 'unsetStoragePolicy');
    await target.fs.unsetStoragePolicy(target.path);
  }

  override async getStoragePolicy(path: Path): Promise<BlockStoragePolicy> {
    const target = this.#readTarget(path);
    return target.fs.getStoragePolicy(target.path);
  }

  override async getAllStoragePolicies(): Promise<readonly BlockStoragePolicy[]> {
    const policies = new Map<string, BlockStoragePolicy>();
    const filesystems = this.#targetFileSystems();
    for (const fs of filesystems) {
      try {
        for (const policy of await fs.getAllStoragePolicies()) policies.set(policy.name, policy);
      } catch (error) {
        if (!(error instanceof UnsupportedOperationException)) throw error;
      }
    }
    return [...policies.values()];
  }

  override async setErasureCodingPolicy(path: Path, name?: string): Promise<void> {
    const target = this.#writeTarget(path, 'setErasureCodingPolicy');
    await target.fs.setErasureCodingPolicy(target.path, name);
  }

  override async unsetErasureCodingPolicy(path: Path): Promise<void> {
    const target = this.#writeTarget(path, 'unsetErasureCodingPolicy');
    await target.fs.unsetErasureCodingPolicy(target.path);
  }

  override async getErasureCodingPolicy(path: Path): Promise<HdfsErasureCodingPolicy | undefined> {
    const target = this.#readTarget(path);
    return target.fs.getErasureCodingPolicy(target.path);
  }

  override async getAllErasureCodingPolicies(): Promise<readonly HdfsErasureCodingPolicy[]> {
    return this.#erasureCodingAdminTarget().getAllErasureCodingPolicies();
  }

  override async getAllErasureCodingCodecs(): Promise<Readonly<Record<string, string>>> {
    return this.#erasureCodingAdminTarget().getAllErasureCodingCodecs();
  }

  override async addErasureCodingPolicies(definitions: readonly HdfsErasureCodingPolicyDefinition[]): Promise<readonly HdfsAddErasureCodingPolicyResult[]> {
    return this.#erasureCodingAdminTarget().addErasureCodingPolicies(definitions);
  }

  override async enableErasureCodingPolicy(name: string): Promise<void> {
    await this.#erasureCodingAdminTarget().enableErasureCodingPolicy(name);
  }

  override async disableErasureCodingPolicy(name: string): Promise<void> {
    await this.#erasureCodingAdminTarget().disableErasureCodingPolicy(name);
  }

  override async removeErasureCodingPolicy(name: string): Promise<void> {
    await this.#erasureCodingAdminTarget().removeErasureCodingPolicy(name);
  }

  override async getECTopologyResultForPolicies(names: readonly string[] = []): Promise<HdfsErasureCodingTopologyResult> {
    return this.#erasureCodingAdminTarget().getECTopologyResultForPolicies(names);
  }

  #erasureCodingAdminTarget(): FileSystem {
    if (this.#regexMounts.length !== 0) {
      throw new UnsupportedOperationException('ViewFS erasure coding administration requires a fixed target filesystem');
    }
    const targets = new Map<string, Path>();
    for (const mount of this.#mounts) {
      for (const target of mount.multi?.targets ?? [mount.target]) {
        const uri = target.toUri();
        targets.set((uri.scheme ?? '').toLowerCase() + '://' + (uri.authority ?? '').toLowerCase(), target);
      }
    }
    if (targets.size !== 1) {
      throw new UnsupportedOperationException('ViewFS erasure coding administration requires one target filesystem');
    }
    return this.#childFileSystem(targets.values().next().value!, 'admin');
  }

  #targetFileSystems(): Set<FileSystem> {
    const filesystems = new Set(this.#mounts.flatMap((mount) => (mount.multi?.targets ?? [mount.target])
      .map((target, index) => this.#childFileSystem(target, mount.multi === undefined
        ? mount.source : mount.source + '#' + index))));
    for (const fs of this.#children.values()) filesystems.add(fs);
    return filesystems;
  }

  override async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    const results = await Promise.allSettled([...this.#children.values()].map((fs) => fs.close()));
    this.#children.clear();
    this.#multi.clear();
    const failure = results.find((result) => result.status === 'rejected');
    if (failure?.status === 'rejected') throw failure.reason;
  }
}

function viewTableName(authority: string | undefined, configuration: Configuration): string {
  const table = authority || configuration.get('fs.viewfs.mounttable.default.name.key', 'default')!;
  return configuration.getBoolean('fs.viewfs.ignore.port.in.mount.table.name', false)
    ? table.replace(/:\d+$/, '') : table;
}

function parseRegexTarget(value: string, configuration: Configuration): Path {
  const uri = Path.fromUri(value.trim()).toUri();
  if (uri.scheme !== undefined) return parseTarget(value);
  if (!uri.path.startsWith('/') || uri.query !== undefined || uri.fragment !== undefined) {
    throw new IllegalArgumentException('ViewFS target must be an absolute filesystem URI or path: ' + value);
  }
  const defaultUri = FileSystem.getDefaultUri(configuration);
  return parseTarget(new Path(new HadoopUri(defaultUri.scheme, uri.authority ?? defaultUri.authority, uri.path)).toString());
}

function parseTarget(value: string): Path {
  const target = Path.fromUri(value.trim());
  const uri = target.toUri();
  if (uri.scheme === undefined || (uri.path !== '' && !uri.path.startsWith('/'))
    || uri.query !== undefined || uri.fragment !== undefined) {
    throw new IllegalArgumentException('ViewFS target must be an absolute filesystem URI: ' + value);
  }
  return new Path(new HadoopUri(uri.scheme, uri.authority, uri.path || '/'));
}

function parseMultiMount(source: string, value: string, mode: 'merge' | 'nfly', settings = ''): Mount {
  const path = new Path(source);
  if (!path.isAbsoluteAndSchemeAuthorityNull() || path.isRoot() || path.toUri().path !== source) {
    throw new IllegalArgumentException('Invalid ViewFS mount point: ' + source);
  }
  const targets = value.split(',').map(parseTarget);
  const identities = targets.map((target) => {
    const uri = target.toUri();
    return (uri.scheme ?? '').toLowerCase() + '://' + (uri.authority ?? '').toLowerCase() + uri.path;
  });
  if (targets.length === 0 || new Set(identities).size !== targets.length) {
    throw new IllegalArgumentException('ViewFS targets must be distinct: ' + source);
  }
  const options: ViewFsMultiTargetOptions = mode === 'merge'
    ? { mode, targets }
    : { mode, targets, ...parseNflySettings(settings, targets.length) };
  return { source, target: targets[0]!, multi: options };
}

function parseNflySettings(settings: string, count: number): {
  minReplication: number; readMostRecent: boolean; repairOnRead: boolean;
} {
  let minReplication = 2;
  let readMostRecent = false;
  let repairOnRead = false;
  for (const setting of settings === '' ? [] : settings.split(',')) {
    const [key, value, extra] = setting.split('=');
    if (extra !== undefined || value === undefined) throw new IllegalArgumentException('Invalid Nfly setting: ' + setting);
    if (key === 'minReplication' && /^\d+$/.test(value)) minReplication = Number(value);
    else if ((key === 'readMostRecent' || key === 'repairOnRead') && /^(true|false)$/i.test(value)) {
      if (key === 'readMostRecent') readMostRecent = value.toLowerCase() === 'true';
      else repairOnRead = value.toLowerCase() === 'true';
    } else throw new IllegalArgumentException('Invalid Nfly setting: ' + setting);
  }
  if (!Number.isSafeInteger(minReplication) || minReplication < 1 || minReplication > count) {
    throw new IllegalArgumentException('Nfly minimum replication must be between 1 and the target count');
  }
  return { minReplication, readMostRecent, repairOnRead };
}

FileSystem.register('viewfs', (configuration, uri) => new ViewFileSystem(configuration, uri));
