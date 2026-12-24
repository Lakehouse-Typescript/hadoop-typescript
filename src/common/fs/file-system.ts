import { AsyncLocalStorage } from 'node:async_hooks';
import { Configuration } from '../config/configuration.js';
import { IOException } from '../io/errors.js';
import {
  HadoopIOException,
  IllegalArgumentException,
  ParentNotDirectoryException,
  UnsupportedFileSystemException,
  UnsupportedOperationException,
} from './errors.js';
import { FileStatus } from './file-status.js';
import type { FileChecksum } from './file-checksum.js';
import { FsStatus } from './fs-status.js';
import { ContentSummary } from './content-summary.js';
import { QuotaUsage } from './quota-usage.js';
import type { FileBlockLocation } from './file-block-location.js';
import type {
  HdfsAddErasureCodingPolicyResult, HdfsErasureCodingPolicy, HdfsErasureCodingPolicyDefinition,
  HdfsErasureCodingTopologyResult,
} from '../../hdfs/protocol/erasure-coding-policy.js';
import type {
  HdfsSnapshotDiffCursor, HdfsSnapshotDiffListing, HdfsSnapshotDiffReport,
} from '../../hdfs/protocol/snapshot-diff.js';
import type { HdfsDelegationToken } from '../../hdfs/protocol/delegation-token.js';
import { iterateSnapshotDiffListings } from '../../hdfs/protocol/snapshot-diff-iterator.js';
import { expandGlobPattern, GlobPattern, unescapeGlobPattern } from './glob-pattern.js';
import { FsAction, FsPermission } from './fs-permission.js';
import type { AclEntry, AclStatus } from './acl.js';
import type { BlockStoragePolicy } from './storage-policy.js';
import { defaultXAttrSetFlags } from './xattr.js';
import type { XAttr, XAttrName, XAttrSetFlag } from './xattr.js';
import { HadoopUri, Path } from './path.js';
import { FSDataInputStream, FSDataOutputStream } from './streams.js';
import { FileSystemStatistics } from './file-system-statistics.js';

export interface CreateOptions {
  overwrite?: boolean;
  createParent?: boolean;
  permission?: FsPermission;
  replication?: number;
  blockSize?: bigint;
  storagePolicy?: string;
}

export type FileSystemFactory = (configuration: Configuration, uri: HadoopUri) => FileSystem;

const fileSystemScope = new AsyncLocalStorage<Set<FileSystem>>();

export abstract class FileSystem {
  static readonly DEFAULT_FS = 'fs.defaultFS';
  static readonly IO_FILE_BUFFER_SIZE_KEY = 'io.file.buffer.size';
  static readonly IO_FILE_BUFFER_SIZE_DEFAULT = 4096;

  static readonly #factories = new Map<string, FileSystemFactory>();

  readonly #uri: HadoopUri;
  readonly #configuration: Configuration;
  readonly #statistics: FileSystemStatistics;
  #workingDirectory: Path;

  protected constructor(uri: HadoopUri, configuration = new Configuration()) {
    this.#uri = normalizeFileSystemUri(uri);
    this.#configuration = configuration;
    this.#statistics = new FileSystemStatistics(this.#uri.scheme ?? '');
    this.#workingDirectory = this.makeQualified(new Path(process.cwd()));
  }

  static register(scheme: string, factory: FileSystemFactory): void {
    if (!/^[A-Za-z][A-Za-z0-9+.-]*$/.test(scheme)) {
      throw new IllegalArgumentException(`Invalid filesystem scheme: ${scheme}`);
    }
    this.#factories.set(scheme.toLowerCase(), factory);
  }

  static getDefaultUri(configuration = new Configuration()): HadoopUri {
    const value = configuration.get(FileSystem.DEFAULT_FS, 'file:///');
    return Path.fromUri(value).toUri();
  }

  /** Closes filesystems opened by an operation when it finishes. */
  static async withFileSystemScope<T>(operation: () => Promise<T>): Promise<T> {
    const filesystems = new Set<FileSystem>();
    return fileSystemScope.run(filesystems, async () => {
      try {
        return await operation();
      } finally {
        await Promise.allSettled([...filesystems].map((filesystem) => filesystem.close()));
      }
    });
  }

  static get(configuration?: Configuration): FileSystem;
  static get(uri: string | URL | HadoopUri | Path, configuration?: Configuration): FileSystem;
  static get(
    uriOrConfiguration: string | URL | HadoopUri | Path | Configuration = new Configuration(),
    configuration?: Configuration,
  ): FileSystem {
    const conf = uriOrConfiguration instanceof Configuration
      ? uriOrConfiguration
      : configuration ?? new Configuration();
    const requestedUri = uriOrConfiguration instanceof Configuration
      ? this.getDefaultUri(conf)
      : uriOrConfiguration instanceof Path
        ? uriOrConfiguration.toUri()
        : uriOrConfiguration instanceof HadoopUri
          ? uriOrConfiguration
          : uriOrConfiguration instanceof URL
            ? new Path(uriOrConfiguration).toUri()
            : Path.fromUri(uriOrConfiguration).toUri();
    const defaultUri = this.getDefaultUri(conf);
    const usesDefault = requestedUri.scheme === undefined
      || (requestedUri.authority === undefined && sameScheme(requestedUri, defaultUri));
    const uri = usesDefault
      ? new HadoopUri(defaultUri.scheme, requestedUri.authority ?? defaultUri.authority, requestedUri.path)
      : requestedUri;
    const scheme = uri.scheme?.toLowerCase();
    if (scheme === undefined) throw new UnsupportedFileSystemException(`No filesystem scheme in URI ${uri.toString()}`);
    const factory = this.#factories.get(scheme);
    if (factory === undefined) throw new UnsupportedFileSystemException(`No filesystem implementation is registered for scheme: ${scheme}`);
    const filesystem = factory(conf, uri);
    fileSystemScope.getStore()?.add(filesystem);
    return filesystem;
  }

  getConf(): Configuration {
    return this.#configuration;
  }

  getStatistics(): FileSystemStatistics {
    return this.#statistics;
  }

  getUri(): HadoopUri {
    return this.#uri;
  }

  getScheme(): string {
    if (this.#uri.scheme === undefined) throw new HadoopIOException('Filesystem URI has no scheme');
    return this.#uri.scheme;
  }

  /** Resolves the filesystem identity and working directory when needed. */
  async initialize(): Promise<void> {}

  protected async qualifyPath(path: Path): Promise<Path> {
    if (!path.isAbsolute()) await this.initialize();
    return this.makeQualified(path);
  }

  /** Obtains a delegation token when the filesystem supports them. */
  async getDelegationToken(_renewer?: string): Promise<HdfsDelegationToken | undefined> {
    return undefined;
  }

  getWorkingDirectory(): Path {
    return this.#workingDirectory;
  }

  setWorkingDirectory(path: Path): void {
    this.#workingDirectory = this.makeQualified(path);
  }

  getHomeDirectory(): Path {
    const userName = this.#configuration.get('user.name', process.env.USER ?? process.env.USERNAME ?? 'unknown');
    return this.makeQualified(new Path(`/user/${userName}`));
  }

  makeQualified(path: Path): Path {
    this.checkPath(path);
    const absolute = path.isAbsolute() ? path : new Path(this.#workingDirectory ?? new Path('/'), path);
    return new Path(new HadoopUri(
      this.#uri.scheme,
      this.#uri.authority ?? '',
      absolute.toUri().path,
    ));
  }

  getDefaultBlockSize(_path?: Path): bigint {
    return this.#configuration.getLongBytes('fs.local.block.size', 32n * 1024n * 1024n);
  }

  getDefaultReplication(_path?: Path): number {
    return 1;
  }

  async getEnclosingRoot(path: Path): Promise<Path> {
    this.makeQualified(path);
    return this.makeQualified(new Path('/'));
  }

  async msync(): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support msync`);
  }

  async getStatus(_path?: Path): Promise<FsStatus> {
    const unlimited = 0x7fff_ffff_ffff_ffffn;
    return new FsStatus(unlimited, 0n, unlimited);
  }

  async getFileChecksum(_path: Path, _length?: number | bigint): Promise<FileChecksum | undefined> {
    return undefined;
  }

  async getTrashRoot(_path?: Path): Promise<Path> {
    await this.initialize();
    return this.makeQualified(new Path(this.getHomeDirectory(), '.Trash'));
  }

  async getTrashRoots(allUsers: boolean): Promise<readonly FileStatus[]> {
    await this.initialize();
    const roots: FileStatus[] = [];
    const home = this.getHomeDirectory();
    try {
      if (!allUsers) {
        const trash = new Path(home, '.Trash');
        if (await this.exists(trash)) roots.push(await this.getFileStatus(trash));
      } else {
        const parent = home.getParent();
        if (parent !== undefined && await this.exists(parent)) {
          for (const candidate of await this.listStatus(parent)) {
            const trash = new Path(candidate.getPath(), '.Trash');
            if (await this.exists(trash)) {
              candidate.setPath(trash);
              roots.push(candidate);
            }
          }
        }
      }
    } catch (error) {
      if (!(error instanceof IOException)) throw error;
    }
    return roots;
  }

  async exists(path: Path): Promise<boolean> {
    try {
      await this.getFileStatus(path);
      return true;
    } catch (error) {
      if (isNotFound(error)) return false;
      throw error;
    }
  }

  async isFile(path: Path): Promise<boolean> {
    try {
      return (await this.getFileStatus(path)).isFile();
    } catch (error) {
      if (isNotFound(error)) return false;
      throw error;
    }
  }

  async isDirectory(path: Path): Promise<boolean> {
    try {
      return (await this.getFileStatus(path)).isDirectory();
    } catch (error) {
      if (isNotFound(error)) return false;
      throw error;
    }
  }

  async resolvePath(path: Path): Promise<Path> {
    return (await this.getFileStatus(path)).getPath();
  }

  async getFileBlockLocations(
    path: Path,
    start: number | bigint,
    length: number | bigint,
  ): Promise<readonly FileBlockLocation[]> {
    const offset = toNonNegativeLong(start, 'Block location start');
    const requestedLength = toNonNegativeLong(length, 'Block location length');
    const status = await this.getFileStatus(path);
    if (status.isDirectory() || requestedLength === 0n || offset >= status.getLen()) return [];
    return [{ hosts: [], offset: 0n, length: status.getLen() }];
  }

  async getContentSummary(path: Path): Promise<ContentSummary> {
    const status = await this.getFileStatus(path);
    let length = 0n;
    let fileCount = 0n;
    let directoryCount = 0n;
    let spaceConsumed = 0n;
    const directories: Path[] = [];
    const visitedDirectories = new Set<string>();
    const pending = [status];

    while (pending.length > 0) {
      const current = pending.pop()!;
      if (current.isDirectory()) {
        const directoryPath = current.getPath();
        const key = (await this.resolvePath(directoryPath)).toString();
        if (visitedDirectories.has(key)) continue;
        visitedDirectories.add(key);
        directoryCount += 1n;
        directories.push(directoryPath);
      } else {
        fileCount += 1n;
        if (!current.isSymlink()) {
          const fileLength = current.getLen();
          length += fileLength;
          spaceConsumed += fileLength * BigInt(current.getReplication());
        }
      }

      while (directories.length > 0) {
        const directory = directories.pop()!;
        for (const child of await this.listStatus(directory)) pending.push(child);
      }
    }

    return new ContentSummary({ length, fileCount, directoryCount, spaceConsumed });
  }

  async getQuotaUsage(path: Path): Promise<QuotaUsage> {
    const summary = await this.getContentSummary(path);
    return new QuotaUsage({
      fileAndDirectoryCount: summary.getFileCount() + summary.getDirectoryCount(),
      quota: summary.getQuota(),
      spaceConsumed: summary.getSpaceConsumed(),
      spaceQuota: summary.getSpaceQuota(),
      storageTypeQuotaInfos: summary.getStorageTypeQuotaInfos(),
    });
  }

  async setStoragePolicy(_path: Path, _policyName: string): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support setting block storage policies`);
  }

  async unsetStoragePolicy(_path: Path): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support unsetting block storage policies`);
  }

  async satisfyStoragePolicy(_path: Path): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support satisfying block storage policies`);
  }

  async getStoragePolicy(_path: Path): Promise<BlockStoragePolicy> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support reading block storage policies`);
  }

  async getAllStoragePolicies(): Promise<readonly BlockStoragePolicy[]> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support listing block storage policies`);
  }

  async getStoragePolicies(): Promise<readonly BlockStoragePolicy[]> {
    return this.getAllStoragePolicies();
  }

  async setErasureCodingPolicy(_path: Path, _policyName?: string): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support setting erasure coding policies`);
  }

  async unsetErasureCodingPolicy(_path: Path): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support unsetting erasure coding policies`);
  }

  async getErasureCodingPolicy(_path: Path): Promise<HdfsErasureCodingPolicy | undefined> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support reading erasure coding policies`);
  }

  async getAllErasureCodingPolicies(): Promise<readonly HdfsErasureCodingPolicy[]> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support listing erasure coding policies`);
  }

  async getAllErasureCodingCodecs(): Promise<Readonly<Record<string, string>>> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support listing erasure coding codecs`);
  }

  async addErasureCodingPolicies(_definitions: readonly HdfsErasureCodingPolicyDefinition[]): Promise<readonly HdfsAddErasureCodingPolicyResult[]> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support adding erasure coding policies`);
  }

  async enableErasureCodingPolicy(_name: string): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support enabling erasure coding policies`);
  }

  async disableErasureCodingPolicy(_name: string): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support disabling erasure coding policies`);
  }

  async removeErasureCodingPolicy(_name: string): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support removing erasure coding policies`);
  }

  async getECTopologyResultForPolicies(_names: readonly string[] = []): Promise<HdfsErasureCodingTopologyResult> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support verifying erasure coding topology`);
  }

  async allowSnapshot(_path: Path): Promise<void> {
    throw new UnsupportedOperationException(this.constructor.name + ' does not support snapshots');
  }

  async disallowSnapshot(_path: Path): Promise<void> {
    throw new UnsupportedOperationException(this.constructor.name + ' does not support snapshots');
  }

  async createSnapshot(_path: Path, _snapshotName?: string): Promise<Path> {
    throw new UnsupportedOperationException(this.constructor.name + ' does not support snapshots');
  }

  async renameSnapshot(_path: Path, _oldName: string, _newName: string): Promise<void> {
    throw new UnsupportedOperationException(this.constructor.name + ' does not support snapshots');
  }

  async deleteSnapshot(_path: Path, _snapshotName: string): Promise<void> {
    throw new UnsupportedOperationException(this.constructor.name + ' does not support snapshots');
  }

  async getSnapshotDiffReport(_path: Path, _from: string, _to: string): Promise<HdfsSnapshotDiffReport> {
    throw new UnsupportedOperationException(this.constructor.name + ' does not support snapshot differences');
  }

  async getSnapshotDiffReportListing(
    _path: Path, _from: string, _to: string, _cursor?: HdfsSnapshotDiffCursor,
  ): Promise<HdfsSnapshotDiffListing> {
    throw new UnsupportedOperationException(this.constructor.name + ' does not support snapshot differences');
  }

  snapshotDiffReportListingRemoteIterator(path: Path, from: string, to: string): AsyncGenerator<HdfsSnapshotDiffListing> {
    if (from.length === 0 || to.length === 0) {
      throw new UnsupportedOperationException('Snapshot diff iteration requires two named snapshots');
    }
    return iterateSnapshotDiffListings((cursor) => this.getSnapshotDiffReportListing(path, from, to, cursor));
  }

  async globStatus(
    pathPattern: Path,
    filter: (path: Path) => boolean = () => true,
  ): Promise<FileStatus[] | null> {
    const qualified = await this.qualifyPath(pathPattern);
    const uri = qualified.toUri();
    const expanded = expandGlobPattern(uri.path);
    if (expanded[0] !== uri.path) {
      const alternatives = expanded.map((path) => new Path(new HadoopUri(uri.scheme, uri.authority, path)));
      if (alternatives.length === 1) return this.globStatus(alternatives[0]!, filter);
      const matches: FileStatus[] = [];
      for (const alternative of alternatives) matches.push(...await this.globStatus(alternative, filter) ?? []);
      return matches.sort((left, right) => left.getPath().compareTo(right.getPath()));
    }
    const segments = uri.path.split('/').filter((segment) => segment.length > 0);
    const patterns = segments.map((segment) => new GlobPattern(segment));
    const hasWildcard = patterns.some((pattern) => pattern.hasWildcard);
    const root = new Path(uri.scheme ?? null, uri.authority ?? null, '/');
    let candidates: Array<{ path: Path; status: FileStatus }> = [];
    try {
      candidates = [{ path: root, status: await this.getFileStatus(root) }];
    } catch (error) {
      if (!isNotFound(error)) throw error;
      return hasWildcard ? [] : null;
    }

    for (let index = 0; index < segments.length; index += 1) {
      const segment = segments[index]!;
      const pattern = patterns[index]!;
      const next: Array<{ path: Path; status: FileStatus }> = [];
      for (const candidate of candidates) {
        if (pattern.hasWildcard) {
          if (!candidate.status.isDirectory()) continue;
          for (const status of await this.listStatus(candidate.path)) {
            const path = status.getPath();
            if (pattern.matches(path.getName())) next.push({ path, status });
          }
        } else {
          // A wildcard may have matched files, which have no children to look up.
          if (index > 0 && patterns[index - 1]!.hasWildcard && !candidate.status.isDirectory()) continue;
          const path = new Path(candidate.path, unescapeGlobPattern(segment));
          try {
            next.push({ path, status: await this.getFileStatus(path) });
          } catch (error) {
            if (!isNotFound(error) && !(error instanceof ParentNotDirectoryException)) throw error;
          }
        }
      }
      candidates = next;
      if (candidates.length === 0) break;
    }

    if (candidates.length === 0 && !hasWildcard) return null;

    return candidates
      .filter(({ path }) => filter(path))
      .map(({ status }) => status)
      .sort((left, right) => left.getPath().compareTo(right.getPath()));
  }

  async setPermission(_path: Path, _permission: FsPermission): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support changing permissions`);
  }

  async setOwner(_path: Path, _owner?: string, _group?: string): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support changing ownership`);
  }

  async modifyAclEntries(_path: Path, _aclSpec: readonly AclEntry[]): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support modifying ACL entries`);
  }

  async removeAclEntries(_path: Path, _aclSpec: readonly AclEntry[]): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support removing ACL entries`);
  }

  async removeDefaultAcl(_path: Path): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support removing default ACLs`);
  }

  async removeAcl(_path: Path): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support removing ACLs`);
  }

  async setAcl(_path: Path, _aclSpec: readonly AclEntry[]): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support setting ACLs`);
  }

  async getAclStatus(_path: Path): Promise<AclStatus> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support reading ACL status`);
  }

  async setXAttr(
    _path: Path,
    _xAttr: XAttr,
    _flags: readonly XAttrSetFlag[] = defaultXAttrSetFlags,
  ): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support setting extended attributes`);
  }

  async getXAttrs(_path: Path, _names?: readonly XAttrName[]): Promise<readonly XAttr[]> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support reading extended attributes`);
  }

  async listXAttrs(_path: Path): Promise<readonly XAttrName[]> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support listing extended attributes`);
  }

  async removeXAttr(_path: Path, _xAttr: XAttrName): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support removing extended attributes`);
  }

  async access(_path: Path, _action: FsAction): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support checking access`);
  }

  async setTimes(_path: Path, _modificationTime: number | bigint, _accessTime: number | bigint): Promise<void> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support changing timestamps`);
  }

  async setReplication(_path: Path, _replication: number): Promise<boolean> {
    return true;
  }

  async concat(_target: Path, _sources: readonly Path[]): Promise<void> {
    throw new UnsupportedOperationException(`Not implemented by the ${this.constructor.name} FileSystem implementation`);
  }

  async truncate(_path: Path, _newLength: number | bigint): Promise<boolean> {
    throw new UnsupportedOperationException(`Not implemented by the ${this.constructor.name} FileSystem implementation`);
  }

  async getFileLinkStatus(path: Path): Promise<FileStatus> {
    return this.getFileStatus(path);
  }

  async getLinkTarget(path: Path): Promise<Path> {
    throw new UnsupportedOperationException(`Symbolic links are not supported: ${path}`);
  }

  async createSymlink(_target: Path, link: Path, _createParent = false): Promise<void> {
    throw new UnsupportedOperationException(`Symbolic links are not supported: ${link}`);
  }

  supportsSymlinks(): boolean {
    return false;
  }

  async close(): Promise<void> {}

  abstract open(path: Path): Promise<FSDataInputStream>;
  abstract create(path: Path, options?: CreateOptions): Promise<FSDataOutputStream>;
  abstract append(path: Path): Promise<FSDataOutputStream>;
  abstract rename(source: Path, destination: Path): Promise<boolean>;

  /** Atomically publish a file, returning false if the destination exists and overwrite is false. */
  async renameFile(_source: Path, _destination: Path, _overwrite = false): Promise<boolean> {
    throw new UnsupportedOperationException(this.constructor.name + ' does not support atomic file publication');
  }

  abstract delete(path: Path, recursive?: boolean): Promise<boolean>;
  abstract listStatus(path: Path): Promise<FileStatus[]>;
  abstract mkdirs(path: Path, permission?: FsPermission): Promise<boolean>;
  abstract getFileStatus(path: Path): Promise<FileStatus>;

  protected checkPath(path: Path): void {
    const input = path.toUri();
    const expectedScheme = this.#uri.scheme?.toLowerCase();
    const inputScheme = input.scheme?.toLowerCase();
    if (inputScheme !== undefined && inputScheme !== expectedScheme) {
      throw new IllegalArgumentException(`Wrong filesystem: ${path}, expected ${this.#uri.toString()}`);
    }
    const expectedAuthority = this.#uri.authority?.toLowerCase();
    let inputAuthority = input.authority?.toLowerCase();
    if (inputScheme !== undefined && inputAuthority === undefined && expectedAuthority !== undefined) {
      // "hdfs:///x" names the default filesystem when that has the same scheme.
      const defaultUri = FileSystem.getDefaultUri(this.#configuration);
      if (sameScheme(input, defaultUri)) inputAuthority = defaultUri.authority?.toLowerCase();
    }
    if ((inputScheme !== undefined && inputAuthority !== expectedAuthority)
      || (inputScheme === undefined && inputAuthority !== undefined && inputAuthority !== expectedAuthority)) {
      const localAlias = expectedScheme === 'file' && inputAuthority === 'localhost';
      if (!localAlias) throw new IllegalArgumentException(`Wrong filesystem authority in path: ${path}`);
    }
    if (input.scheme !== undefined && input.query !== undefined) {
      throw new IllegalArgumentException(`Filesystem paths must not contain a query: ${path}`);
    }
  }

  protected getUfsPermission(permission: FsPermission): FsPermission {
    return permission.applyUMask(FsPermission.getUMask(this.#configuration));
  }
}

export function isNotFound(error: unknown): boolean {
  return error instanceof Error && error.name === 'FileNotFoundException';
}

function normalizeFileSystemUri(uri: HadoopUri): HadoopUri {
  const scheme = uri.scheme?.toLowerCase();
  if (scheme === undefined) return uri;
  return new HadoopUri(scheme, uri.authority ?? (scheme === 'file' ? '' : undefined), uri.path);
}

function sameScheme(left: HadoopUri, right: HadoopUri): boolean {
  return left.scheme?.toLowerCase() === right.scheme?.toLowerCase();
}

function toNonNegativeLong(value: number | bigint, name: string): bigint {
  const result = typeof value === 'bigint'
    ? value
    : Number.isSafeInteger(value) ? BigInt(value) : undefined;
  if (result === undefined || result < 0n || result > (1n << 63n) - 1n) {
    throw new RangeError(`${name} must be a nonnegative signed 64-bit integer`);
  }
  return result;
}
