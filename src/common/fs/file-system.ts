import { Configuration } from '../config/configuration.js';
import {
  HadoopIOException,
  IllegalArgumentException,
  UnsupportedFileSystemException,
  UnsupportedOperationException,
} from './errors.js';
import { FileStatus } from './file-status.js';
import { ContentSummary } from './content-summary.js';
import { QuotaUsage } from './quota-usage.js';
import type { FileBlockLocation } from './file-block-location.js';
import { GlobPattern, unescapeGlobPattern } from './glob-pattern.js';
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
  permission?: FsPermission;
  replication?: number;
  blockSize?: bigint;
  storagePolicy?: string;
}

export type FileSystemFactory = (configuration: Configuration, uri: HadoopUri) => FileSystem;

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
    const uri = requestedUri.scheme === undefined
      ? new HadoopUri(defaultUri.scheme, requestedUri.authority ?? defaultUri.authority, requestedUri.path)
      : requestedUri;
    const scheme = uri.scheme?.toLowerCase();
    if (scheme === undefined) throw new UnsupportedFileSystemException(`No filesystem scheme in URI ${uri.toString()}`);
    const factory = this.#factories.get(scheme);
    if (factory === undefined) throw new UnsupportedFileSystemException(`No filesystem implementation is registered for scheme: ${scheme}`);
    return factory(conf, uri);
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
      this.#uri.authority,
      absolute.toUri().path,
    ));
  }

  getDefaultBlockSize(_path?: Path): bigint {
    return this.#configuration.getLongBytes('fs.local.block.size', 32n * 1024n * 1024n);
  }

  getDefaultReplication(_path?: Path): number {
    return 1;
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
        const key = directoryPath.toString();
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

  async getStoragePolicy(_path: Path): Promise<BlockStoragePolicy> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support reading block storage policies`);
  }

  async getAllStoragePolicies(): Promise<readonly BlockStoragePolicy[]> {
    throw new UnsupportedOperationException(`${this.constructor.name} does not support listing block storage policies`);
  }

  async getStoragePolicies(): Promise<readonly BlockStoragePolicy[]> {
    return this.getAllStoragePolicies();
  }

  async globStatus(
    pathPattern: Path,
    filter: (path: Path) => boolean = () => true,
  ): Promise<FileStatus[] | null> {
    const qualified = this.makeQualified(pathPattern);
    const uri = qualified.toUri();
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
          const path = new Path(candidate.path, unescapeGlobPattern(segment));
          try {
            next.push({ path, status: await this.getFileStatus(path) });
          } catch (error) {
            if (!isNotFound(error)) throw error;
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
    const expectedAuthority = normalizeAuthority(this.#uri.authority);
    const inputAuthority = normalizeAuthority(input.authority);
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

function normalizeAuthority(authority: string | undefined): string | undefined {
  if (authority === undefined || authority.length === 0) return undefined;
  return authority.toLowerCase();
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
