import { userInfo } from 'node:os';
import { HdfsConfiguration } from '../../common/config/index.js';
import { RemoteRpcException, isHadoopRpcSecurityEnabled } from '../../common/ipc/index.js';
import type { Configuration } from '../../common/config/configuration.js';
import {
  AccessControlException,
  DirectoryNotEmptyException,
  FileNotFoundException,
  HadoopIOException,
  ParentNotDirectoryException,
  UnsupportedOperationException,
} from '../../common/fs/errors.js';
import { FileStatus } from '../../common/fs/file-status.js';
import type { FileChecksum } from '../../common/fs/file-checksum.js';
import { FsStatus } from '../../common/fs/fs-status.js';
import { ContentSummary } from '../../common/fs/content-summary.js';
import { QuotaUsage } from '../../common/fs/quota-usage.js';
import { FileSystem, type CreateOptions } from '../../common/fs/file-system.js';
import type { BlockStoragePolicy } from '../../common/fs/storage-policy.js';
import type { FileBlockLocation } from '../../common/fs/file-block-location.js';
import { FsAction, FsPermission } from '../../common/fs/fs-permission.js';
import type { AclEntry, AclStatus } from '../../common/fs/acl.js';
import {
  defaultXAttrSetFlags,
  type XAttr,
  type XAttrName,
  type XAttrSetFlag,
} from '../../common/fs/xattr.js';
import { HadoopUri, Path } from '../../common/fs/path.js';
import { IOException } from '../../common/io/errors.js';
import { getHdfsDelegationToken } from './delegation-token.js';
import { FSDataInputStream, FSDataOutputStream, type FSDataInputBackend } from '../../common/fs/streams.js';
import {
  HdfsNameNodeClient,
  type HdfsServerDefaults,
  type HdfsDirectoryListing,
  type HdfsLocatedFileStatus,
  type HdfsSnapshotListingEntry,
  type HdfsSnapshottableDirectoryListingEntry,
} from './name-node-client.js';
import { SafeModeAction } from '../protocol/safe-mode.js';
import type {
  HdfsSnapshotDiffCursor, HdfsSnapshotDiffListing, HdfsSnapshotDiffReport,
} from '../protocol/snapshot-diff.js';
import { RenameOption, isRenameOption } from '../protocol/rename.js';
import type { HdfsDelegationToken } from '../protocol/delegation-token.js';
import type {
  HdfsCacheDirectiveEntry, HdfsCacheDirectiveInfo, HdfsCachePage, HdfsCachePoolEntry, HdfsCachePoolInfo,
} from '../protocol/cache-directives.js';
import type { HdfsFileEncryptionInfo } from '../protocol/file-encryption-info.js';
import { HdfsReencryptAction, type HdfsZoneReencryptionStatus } from '../protocol/reencryption.js';
import { HdfsStorageType, type HdfsLocatedBlock } from '../protocol/block-locations.js';
import type {
  HdfsAddErasureCodingPolicyResult, HdfsErasureCodingPolicy, HdfsErasureCodingPolicyDefinition,
  HdfsErasureCodingTopologyResult,
} from '../protocol/erasure-coding-policy.js';

const defaultNameNodePort = 8020;
const rawHdfsLinkStatus = Symbol('rawHdfsLinkStatus');
const allowCrossFileSystemLinks = Symbol('allowCrossFileSystemLinks');
const reservedRawPathPrefix = '/.reserved/raw';

interface NameNodeEndpoint {
  readonly host: string;
  readonly port: number;
}

export interface HdfsNameNodeConnection {
  readonly endpoints: readonly NameNodeEndpoint[];
  readonly nameserviceId: string | undefined;
}

/** Hadoop filesystem API backed by an HDFS NameNode or HA nameservice. */
export class HdfsFileSystem extends FileSystem {
  readonly #configuration: HdfsConfiguration;
  readonly #endpoints: readonly NameNodeEndpoint[];
  readonly #nameserviceId: string | undefined;
  #clientPromise: Promise<HdfsNameNodeClient> | undefined;
  #resolvedUser: string | undefined;
  #closed = false;
  readonly [allowCrossFileSystemLinks]: boolean;
  readonly #readEncryptedDataAsIs: boolean;

  constructor(
    configuration: Configuration, uri: HadoopUri,
    options: {
      readonly client?: HdfsNameNodeClient;
      readonly allowCrossFileSystemLinks?: boolean;
      readonly readEncryptedDataAsIs?: boolean;
    } = {},
  ) {
    const hdfsConfiguration = withHdfsDefaults(configuration);
    super(uri, hdfsConfiguration);
    this.#configuration = hdfsConfiguration;
    const nameNodeConnection = resolveHdfsNameNodeConnection(uri, hdfsConfiguration);
    this.#endpoints = nameNodeConnection.endpoints;
    this.#nameserviceId = nameNodeConnection.nameserviceId;
    this[allowCrossFileSystemLinks] = options.allowCrossFileSystemLinks ?? true;
    this.#readEncryptedDataAsIs = options.readEncryptedDataAsIs ?? false;
    const client = options.client;
    if (client !== undefined) {
      this.#clientPromise = Promise.resolve(client);
      this.#resolvedUser = client.getEffectiveUser();
    }
    this.setWorkingDirectory(this.getHomeDirectory());
    client?.setWorkingDirectory(this.getWorkingDirectory());
  }

  override getDefaultBlockSize(_path?: Path): bigint {
    return this.#configuration.getLongBytes('dfs.blocksize', 128n * 1024n * 1024n);
  }

  override async initialize(): Promise<void> {
    await this.getClient();
  }

  override getDefaultReplication(_path?: Path): number {
    return this.#configuration.getInt('dfs.replication', 3);
  }

  override async getEnclosingRoot(path: Path): Promise<Path> {
    this.getStatistics().incrementReadOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getEnclosingRoot(resolved.path);
    const root = await (await this.getClient()).getEnclosingRoot(resolved.path);
    return this.makeQualified(root);
  }

  override async msync(): Promise<void> {
    await (await this.getClient()).msync();
  }

  override getHomeDirectory(): Path {
    const user = this.#resolvedUser ?? this.#configuration.get('user.name', currentUserName()).split(/[\/@]/, 1)[0]!;
    const prefix = this.#configuration.getTrimmed('dfs.user.home.dir.prefix', '/user')!;
    return this.makeQualified(new Path(new Path(prefix), user));
  }

  override async getDelegationToken(renewer?: string): Promise<HdfsDelegationToken | undefined> {
    return (await this.getClient()).getDelegationToken(renewer ?? '');
  }

  async renewDelegationToken(token: HdfsDelegationToken): Promise<bigint> {
    return (await this.getClient()).renewDelegationToken(token);
  }

  async cancelDelegationToken(token: HdfsDelegationToken): Promise<void> {
    await (await this.getClient()).cancelDelegationToken(token);
  }

  override async getTrashRoot(path?: Path): Promise<Path> {
    await this.initialize();
    if (path === undefined) return super.getTrashRoot(path);
    this.getStatistics().incrementReadOps();
    const qualified = await this.qualifyPath(path);
    const user = this.getHomeDirectory().getName();
    let snapshotRoot: string | undefined;
    let zoneRoot: string | undefined;
    try {
      const client = await this.getClient();
      if ((await client.getServerDefaults()).snapshotTrashRootEnabled) {
        const source = qualified.toUri().path;
        const directories = await client.getSnapshottableDirectoryListing();
        for (const directory of directories) {
          const root = directory.status.getPath().toUri().path;
          if (source.startsWith(root === '/' ? '/' : `${root}/`)) {
            snapshotRoot = new Path(new Path(root, '.Trash'), user).toUri().path;
            break;
          }
        }
      }
    } catch (error) {
      if (!(error instanceof IOException)) throw error;
    }
    try {
      const zone = await (await this.getClient()).getEncryptionZoneForPath(qualified.getParent() ?? qualified);
      if (zone !== undefined) zoneRoot = new Path(new Path(zone.path, '.Trash'), user).toUri().path;
    } catch (error) {
      if (!(error instanceof IOException)) throw error;
    }
    const root = snapshotRoot === undefined ? zoneRoot
      : zoneRoot === undefined || snapshotRoot.length > zoneRoot.length ? snapshotRoot : zoneRoot;
    return root === undefined ? super.getTrashRoot(path) : this.makeQualified(new Path(root));
  }

  override async getTrashRoots(allUsers: boolean): Promise<readonly FileStatus[]> {
    this.getStatistics().incrementReadOps();
    const roots = new Map((await super.getTrashRoots(allUsers)).map((status) => [status.getPath().toString(), status]));
    const user = this.getHomeDirectory().getName();
    const collect = async (root: Path): Promise<void> => {
      const trash = this.makeQualified(new Path(root, '.Trash'));
      if (!await this.exists(trash)) return;
      const statuses = allUsers ? await this.listStatus(trash)
        : await this.exists(new Path(trash, user)) ? [await this.getFileStatus(new Path(trash, user))] : [];
      for (const status of statuses) roots.set(status.getPath().toString(), status);
    };
    try {
      for (const zone of await (await this.getClient()).getEncryptionZones()) await collect(new Path(zone.path));
    } catch (error) {
      if (!(error instanceof IOException)) throw error;
    }
    try {
      const client = await this.getClient();
      if ((await client.getServerDefaults()).snapshotTrashRootEnabled) {
        for (const directory of await client.getSnapshottableDirectoryListing()) await collect(directory.status.getPath());
      }
    } catch (error) {
      if (!(error instanceof IOException)) throw error;
    }
    return [...roots.values()];
  }

  override async getStatus(_path?: Path): Promise<FsStatus> {
    this.getStatistics().incrementReadOps();
    return (await this.getClient()).getStatus();
  }

  override async getFileChecksum(path: Path, length?: number | bigint): Promise<FileChecksum | undefined> {
    this.getStatistics().incrementReadOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getFileChecksum(resolved.path, length);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    return (await this.getClient()).getFileChecksum(resolved.path, length);
  }

  getServerDefaults(): Promise<HdfsServerDefaults> {
    return this.getClient().then((client) => client.getServerDefaults());
  }

  async createEncryptionZone(path: Path, keyName: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) throw new IOException(`Encryption zone path belongs to another filesystem: ${path}`);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${path}`);
    await (await this.getClient()).createEncryptionZone(resolved.path, keyName);
  }

  async reencryptEncryptionZone(path: Path, action: HdfsReencryptAction): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) throw new IOException(`Encryption zone path belongs to another filesystem: ${path}`);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${path}`);
    await (await this.getClient()).reencryptEncryptionZone(resolved.path, action);
  }

  async listReencryptionStatus(): Promise<readonly HdfsZoneReencryptionStatus[]> {
    this.getStatistics().incrementReadOps();
    return (await this.getClient()).listReencryptionStatus();
  }

  setSafeMode(action: SafeModeAction): Promise<boolean> {
    return this.getClient().then((client) => client.setSafeMode(action, true));
  }

  isInSafeMode(): Promise<boolean> {
    return this.getClient().then((client) => client.setSafeMode(SafeModeAction.SAFEMODE_GET));
  }

  saveNamespace(timeWindow: number | bigint = 0, txGap: number | bigint = 0): Promise<boolean> {
    return this.getClient().then((client) => client.saveNamespace(timeWindow, txGap));
  }

  override async allowSnapshot(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.allowSnapshot(resolved.path);
    await (await this.getClient()).allowSnapshot(resolved.path);
  }

  override async disallowSnapshot(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.disallowSnapshot(resolved.path);
    await (await this.getClient()).disallowSnapshot(resolved.path);
  }

  override async createSnapshot(path: Path, snapshotName?: string): Promise<Path> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.createSnapshot(resolved.path, snapshotName);
    return (await this.getClient()).createSnapshot(resolved.path, snapshotName);
  }

  override async renameSnapshot(path: Path, oldName: string, newName: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.renameSnapshot(resolved.path, oldName, newName);
    await (await this.getClient()).renameSnapshot(resolved.path, oldName, newName);
  }

  override async deleteSnapshot(path: Path, snapshotName: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.deleteSnapshot(resolved.path, snapshotName);
    await (await this.getClient()).deleteSnapshot(resolved.path, snapshotName);
  }

  getSnapshotListing(path: Path): Promise<readonly HdfsSnapshotListingEntry[]> {
    this.getStatistics().incrementReadOps();
    return this.getClient().then((client) => client.getSnapshotListing(this.makeQualified(path)));
  }

  override async getSnapshotDiffReport(path: Path, from: string, to: string): Promise<HdfsSnapshotDiffReport> {
    this.getStatistics().incrementLargeReadOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) {
      if (resolved.fileSystem instanceof HdfsFileSystem) return resolved.fileSystem.getSnapshotDiffReport(resolved.path, from, to);
      throw new UnsupportedOperationException('Snapshot differences require an HDFS filesystem');
    }
    if (resolved.status === undefined) throw new FileNotFoundException('HDFS path does not exist: ' + resolved.path);
    return (await this.getClient()).getSnapshotDiffReport(resolved.path, from, to);
  }

  override async getSnapshotDiffReportListing(
    path: Path, from: string, to: string, cursor?: HdfsSnapshotDiffCursor,
  ): Promise<HdfsSnapshotDiffListing> {
    this.getStatistics().incrementLargeReadOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) {
      if (resolved.fileSystem instanceof HdfsFileSystem) {
        return resolved.fileSystem.getSnapshotDiffReportListing(resolved.path, from, to, cursor);
      }
      throw new UnsupportedOperationException('Snapshot differences require an HDFS filesystem');
    }
    if (resolved.status === undefined) throw new FileNotFoundException('HDFS path does not exist: ' + resolved.path);
    return (await this.getClient()).getSnapshotDiffReportListing(resolved.path, from, to, cursor);
  }

  getSnapshottableDirectoryListing(): Promise<readonly HdfsSnapshottableDirectoryListingEntry[]> {
    this.getStatistics().incrementReadOps();
    return this.getClient().then((client) => client.getSnapshottableDirectoryListing());
  }

  async open(path: Path): Promise<FSDataInputStream> {
    this.getStatistics().incrementReadOps();
    const qualified = await this.qualifyPath(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.open(resolved.path);
    const client = await this.getClient();
    const status = resolved.status;
    if (status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    if (status.isDirectory()) throw new HadoopIOException(`HDFS path is a directory: ${qualified}`);
    const readSession = client.createReadSession(resolved.path, { readEncryptedDataAsIs: this.#readEncryptedDataAsIs, status });
    const backend: FSDataInputBackend = {
      readAt: async (buffer, position, offset, length) => {
        const data = await readSession.readAt(position, length);
        buffer.set(data, offset);
        return data.byteLength;
      },
      seekToNewSource: (position) => readSession.seekToNewSource(position),
      close: () => readSession.close(),
    };
    return new FSDataInputStream(backend, await readSession.getLength(), this.getStatistics());
  }

  /** Returns the encrypted key metadata for a readable HDFS file. */
  async getFileEncryptionInfo(path: Path): Promise<HdfsFileEncryptionInfo | undefined> {
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) {
      if (resolved.fileSystem instanceof HdfsFileSystem) return resolved.fileSystem.getFileEncryptionInfo(resolved.path);
      throw new UnsupportedOperationException(`HDFS encryption metadata requires an HDFS target: ${resolved.path}`);
    }
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    return (await (await this.getClient()).getBlockLocations(resolved.path, 0n, 0n))?.fileEncryptionInfo;
  }

  async isFileClosed(path: Path): Promise<boolean> {
    const qualified = await this.qualifyPath(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.status === undefined) {
      throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    }
    if (resolved.fileSystem !== this) {
      if (resolved.fileSystem instanceof HdfsFileSystem) {
        return resolved.fileSystem.isFileClosed(resolved.path);
      }
      throw new UnsupportedOperationException(
        `Cannot call isFileClosed on a symlink to a non-HDFS filesystem: ${qualified} -> ${resolved.path}`,
      );
    }
    return (await this.getClient()).isFileClosed(resolved.path);
  }

  async recoverLease(path: Path): Promise<boolean> {
    const qualified = await this.qualifyPath(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.status === undefined) {
      throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    }
    if (resolved.fileSystem !== this) {
      if (resolved.fileSystem instanceof HdfsFileSystem) {
        return resolved.fileSystem.recoverLease(resolved.path);
      }
      throw new UnsupportedOperationException(
        `Cannot recoverLease through a symlink to a non-HDFS filesystem: ${qualified} -> ${resolved.path}`,
      );
    }
    return (await this.getClient()).recoverLease(resolved.path);
  }

  async create(path: Path, options: CreateOptions = {}): Promise<FSDataOutputStream> {
    this.getStatistics().incrementWriteOps();
    const qualified = await this.qualifyPath(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration, true, true);
    if (resolved.fileSystem !== this) return resolved.fileSystem.create(resolved.path, options);
    const stream = await (await this.getClient()).createOutputStream(resolved.path, options);
    return new FSDataOutputStream(stream, {}, this.getStatistics());
  }

  async append(path: Path): Promise<FSDataOutputStream> {
    this.getStatistics().incrementWriteOps();
    const qualified = await this.qualifyPath(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.append(resolved.path);
    const stream = await (await this.getClient()).appendOutputStream(resolved.path);
    return new FSDataOutputStream(stream, {}, this.getStatistics());
  }

  async rename(
    source: Path,
    destination: Path,
    options?: readonly RenameOption[],
  ): Promise<boolean> {
    this.getStatistics().incrementWriteOps();
    const resolvedSource = await resolvePathThroughSymlinks(this, await this.qualifyPath(source), this.#configuration, false);
    const resolvedDestination = await resolvePathThroughSymlinks(this, await this.qualifyPath(destination), this.#configuration, false, true);
    if (!sameFileSystem(resolvedSource.fileSystem, resolvedDestination.fileSystem)) {
      throw new HadoopIOException('HDFS rename cannot cross filesystem boundaries');
    }
    for (const option of options ?? []) {
      if (!isRenameOption(option)) throw new RangeError(`Invalid HDFS rename option: ${option}`);
    }
    if (resolvedSource.fileSystem instanceof HdfsFileSystem) {
      const client = await resolvedSource.fileSystem.getClient();
      if (options !== undefined) {
        const overwrite = options.includes(RenameOption.OVERWRITE);
        const moveToTrash = options.includes(RenameOption.TO_TRASH);
        await client.rename2(resolvedSource.path, resolvedDestination.path, overwrite, moveToTrash);
        return true;
      }
      return client.rename(resolvedSource.path, resolvedDestination.path);
    }
    if (options !== undefined) throw new HadoopIOException('HDFS rename options require an HDFS source');
    return resolvedSource.fileSystem.rename(resolvedSource.path, resolvedDestination.path);
  }

  override async renameFile(source: Path, destination: Path, overwrite = false): Promise<boolean> {
    try {
      return await this.rename(source, destination, overwrite ? [RenameOption.OVERWRITE] : []);
    } catch (error) {
      if (!overwrite && error instanceof RemoteRpcException && error.remoteClassName.endsWith('FileAlreadyExistsException')) {
        return false;
      }
      throw error;
    }
  }

  async delete(path: Path, recursive = false): Promise<boolean> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.delete(resolved.path, recursive);
    try {
      return await (await this.getClient()).delete(resolved.path, recursive);
    } catch (error) {
      if (!(error instanceof RemoteRpcException) || !error.remoteClassName.endsWith('.PathIsNotEmptyDirectoryException')) throw error;
      throw new DirectoryNotEmptyException(error.remoteMessage, { cause: error });
    }
  }

  override async concat(target: Path, sources: readonly Path[]): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolvedTarget = await resolvePathThroughSymlinks(this, await this.qualifyPath(target), this.#configuration);
    const resolvedSources = await Promise.all(sources.map(async (source) => (
      resolvePathThroughSymlinks(this, await this.qualifyPath(source), this.#configuration)
    )));
    if (resolvedSources.some((source) => !sameFileSystem(source.fileSystem, resolvedTarget.fileSystem))) {
      throw new HadoopIOException('HDFS concat sources must use the target filesystem');
    }
    if (resolvedTarget.fileSystem instanceof HdfsFileSystem) {
      await (await resolvedTarget.fileSystem.getClient()).concat(
        resolvedTarget.path,
        resolvedSources.map((source) => source.path),
      );
      return;
    }
    await resolvedTarget.fileSystem.concat(resolvedTarget.path, resolvedSources.map((source) => source.path));
  }

  override async truncate(path: Path, newLength: number | bigint): Promise<boolean> {
    this.getStatistics().incrementWriteOps();
    const length = toNonNegativeBigInt(newLength, 'HDFS truncate length');
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.truncate(resolved.path, length);
    return (await this.getClient()).truncate(resolved.path, length);
  }

  async listStatus(path: Path): Promise<FileStatus[]> {
    this.getStatistics().incrementLargeReadOps();
    const qualified = await this.qualifyPath(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.listStatus(resolved.path);
    const client = await this.getClient();
    const status = resolved.status;
    if (status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    if (!status.isDirectory()) return [status];
    const statuses = await client.listStatus(resolved.path);
    if (statuses === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    for (const entry of statuses) entry.setPath(this.makeQualified(entry.getPath()));
    return statuses;
  }

  /** Returns one NameNode directory page after the supplied UTF-8 name. */
  async getDirectoryListing(path: Path, startAfter: Uint8Array = Buffer.alloc(0)): Promise<HdfsDirectoryListing> {
    this.getStatistics().incrementLargeReadOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) {
      if (resolved.fileSystem instanceof HdfsFileSystem) return resolved.fileSystem.getDirectoryListing(resolved.path, startAfter);
      throw new UnsupportedOperationException(`HDFS directory listings require an HDFS target: ${resolved.path}`);
    }
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    const listing = await (await this.getClient()).getListing(resolved.path, startAfter);
    if (listing === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    for (const entry of listing.partialListing) entry.setPath(this.makeQualified(entry.getPath()));
    return listing;
  }

  async *listLocatedStatus(path: Path): AsyncGenerator<HdfsLocatedFileStatus> {
    this.getStatistics().incrementLargeReadOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) {
      if (resolved.fileSystem instanceof HdfsFileSystem) {
        yield* resolved.fileSystem.listLocatedStatus(resolved.path);
        return;
      }
      throw new UnsupportedOperationException(`Located HDFS listings require an HDFS target: ${resolved.path}`);
    }
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    for await (const entry of (await this.getClient()).listLocatedStatus(resolved.path)) {
      entry.status.setPath(this.makeQualified(entry.status.getPath()));
      yield entry;
    }
  }

  override async getContentSummary(path: Path): Promise<ContentSummary> {
    this.getStatistics().incrementLargeReadOps();
    const qualified = await this.qualifyPath(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getContentSummary(resolved.path);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    return (await this.getClient()).getContentSummary(resolved.path);
  }

  override async getQuotaUsage(path: Path): Promise<QuotaUsage> {
    this.getStatistics().incrementLargeReadOps();
    const qualified = await this.qualifyPath(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getQuotaUsage(resolved.path);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    return (await this.getClient()).getQuotaUsage(resolved.path);
  }

  async setQuota(
    path: Path,
    namespaceQuota: number | bigint,
    spaceQuota: number | bigint,
    storageType?: HdfsStorageType,
  ): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const qualified = await this.qualifyPath(path);
    return (await this.getClient()).setQuota(
      qualified,
      namespaceQuota,
      spaceQuota,
      storageType,
    );
  }

  async addCacheDirective(info: HdfsCacheDirectiveInfo, force = false): Promise<bigint> {
    this.getStatistics().incrementWriteOps();
    return (await this.getClient()).addCacheDirective(await this.qualifyCacheDirective(info), force);
  }

  async modifyCacheDirective(info: HdfsCacheDirectiveInfo, force = false): Promise<void> {
    this.getStatistics().incrementWriteOps();
    await (await this.getClient()).modifyCacheDirective(await this.qualifyCacheDirective(info), force);
  }

  async removeCacheDirective(id: bigint): Promise<void> {
    this.getStatistics().incrementWriteOps();
    await (await this.getClient()).removeCacheDirective(id);
  }

  async listCacheDirectives(filter: HdfsCacheDirectiveInfo = {}, previous = 0n): Promise<HdfsCachePage<HdfsCacheDirectiveEntry>> {
    this.getStatistics().incrementReadOps();
    return (await this.getClient()).listCacheDirectives(await this.qualifyCacheDirective(filter), previous);
  }

  async addCachePool(info: HdfsCachePoolInfo): Promise<void> {
    this.getStatistics().incrementWriteOps();
    await (await this.getClient()).addCachePool(info);
  }

  async modifyCachePool(info: HdfsCachePoolInfo): Promise<void> {
    this.getStatistics().incrementWriteOps();
    await (await this.getClient()).modifyCachePool(info);
  }

  async removeCachePool(name: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    await (await this.getClient()).removeCachePool(name);
  }

  async listCachePools(previous = ''): Promise<HdfsCachePage<HdfsCachePoolEntry>> {
    this.getStatistics().incrementReadOps();
    return (await this.getClient()).listCachePools(previous);
  }

  private async qualifyCacheDirective(info: HdfsCacheDirectiveInfo): Promise<HdfsCacheDirectiveInfo> {
    if (info.path === undefined) return info;
    const qualified = await this.qualifyPath(new Path(info.path));
    return { ...info, path: qualified.toString() };
  }

  override async setStoragePolicy(path: Path, policyName: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.setStoragePolicy(resolved.path, policyName);
    await (await this.getClient()).setStoragePolicy(resolved.path, policyName);
  }

  override async unsetStoragePolicy(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.unsetStoragePolicy(resolved.path);
    await (await this.getClient()).unsetStoragePolicy(resolved.path);
  }

  override async satisfyStoragePolicy(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.satisfyStoragePolicy(resolved.path);
    await (await this.getClient()).satisfyStoragePolicy(resolved.path);
  }

  override async getStoragePolicy(path: Path): Promise<BlockStoragePolicy> {
    this.getStatistics().incrementReadOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getStoragePolicy(resolved.path);
    return (await this.getClient()).getStoragePolicy(resolved.path);
  }

  override async getAllStoragePolicies(): Promise<readonly BlockStoragePolicy[]> {
    this.getStatistics().incrementReadOps();
    return (await this.getClient()).getStoragePolicies();
  }

  override async setErasureCodingPolicy(path: Path, policyName?: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) {
      return resolved.fileSystem.setErasureCodingPolicy(resolved.path, policyName);
    }
    await (await this.getClient()).setErasureCodingPolicy(resolved.path, policyName);
  }

  override async unsetErasureCodingPolicy(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) {
      return resolved.fileSystem.unsetErasureCodingPolicy(resolved.path);
    }
    await (await this.getClient()).unsetErasureCodingPolicy(resolved.path);
  }

  override async getErasureCodingPolicy(path: Path): Promise<HdfsErasureCodingPolicy | undefined> {
    this.getStatistics().incrementReadOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) {
      return resolved.fileSystem.getErasureCodingPolicy(resolved.path);
    }
    return (await this.getClient()).getErasureCodingPolicy(resolved.path);
  }

  override async getAllErasureCodingPolicies(): Promise<readonly HdfsErasureCodingPolicy[]> {
    this.getStatistics().incrementReadOps();
    return (await this.getClient()).getErasureCodingPolicies();
  }

  override async getAllErasureCodingCodecs(): Promise<Readonly<Record<string, string>>> {
    this.getStatistics().incrementReadOps();
    return (await this.getClient()).getErasureCodingCodecs();
  }

  override async addErasureCodingPolicies(definitions: readonly HdfsErasureCodingPolicyDefinition[]): Promise<readonly HdfsAddErasureCodingPolicyResult[]> {
    this.getStatistics().incrementWriteOps();
    return (await this.getClient()).addErasureCodingPolicies(definitions);
  }

  override async enableErasureCodingPolicy(name: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    await (await this.getClient()).enableErasureCodingPolicy(name);
  }

  override async disableErasureCodingPolicy(name: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    await (await this.getClient()).disableErasureCodingPolicy(name);
  }

  override async removeErasureCodingPolicy(name: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    await (await this.getClient()).removeErasureCodingPolicy(name);
  }

  override async getECTopologyResultForPolicies(names: readonly string[] = []): Promise<HdfsErasureCodingTopologyResult> {
    this.getStatistics().incrementReadOps();
    return (await this.getClient()).getECTopologyResultForPolicies(names);
  }

  override async getFileBlockLocations(
    path: Path,
    start: number | bigint,
    length: number | bigint,
  ): Promise<readonly FileBlockLocation[]> {
    this.getStatistics().incrementReadOps();
    const offset = toNonNegativeBigInt(start, 'block location start');
    const requestedLength = toNonNegativeBigInt(length, 'block location length');
    const qualified = await this.qualifyPath(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    if (resolved.fileSystem !== this) {
      return resolved.fileSystem.getFileBlockLocations(resolved.path, offset, requestedLength);
    }
    if (resolved.status.isDirectory() || requestedLength === 0n || offset >= resolved.status.getLen()) return [];
    const located = await (await this.getClient()).getBlockLocations(resolved.path, offset, requestedLength);
    if (located === undefined) return [];

    const blocksByOffset = new Map<bigint, HdfsLocatedBlock>();
    for (const block of [...located.blocks, ...(located.lastBlock === undefined ? [] : [located.lastBlock])]) {
      const previous = blocksByOffset.get(block.fileOffset);
      if (previous === undefined || previous.numBytes < block.numBytes) blocksByOffset.set(block.fileOffset, block);
    }
    const end = offset + requestedLength;
    return [...blocksByOffset.values()]
      .filter((block) => block.numBytes > 0n
        && block.fileOffset < end
        && block.fileOffset + block.numBytes > offset)
      .sort((left, right) => left.fileOffset < right.fileOffset ? -1 : left.fileOffset > right.fileOffset ? 1 : 0)
      .map((block) => {
        const names = block.locations.map((location) => {
          const address = location.ipAddress.includes(':') ? `[${location.ipAddress}]` : location.ipAddress;
          return `${address}:${location.xferPort}`;
        });
        const storageTypes = block.storageTypes.map((type) => HdfsStorageType[type]);
        return {
          hosts: block.locations.map((location) => location.hostName), offset: block.fileOffset, length: block.numBytes,
          names, corrupt: block.corrupt, storageIds: block.storageIds,
          cachedHosts: block.locations.filter((_location, index) => block.cachedLocations?.[index] === true)
            .map((location) => location.hostName),
          topologyPaths: block.locations.map((location, index) => `${location.networkLocation ?? '/default-rack'}/${names[index]}`),
          ...(storageTypes.every((type): type is string => type !== undefined) ? { storageTypes } : {}),
        };
      });
  }

  async mkdirs(path: Path, permission = FsPermission.getDirDefault()): Promise<boolean> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, true, true);
    if (resolved.fileSystem !== this) return resolved.fileSystem.mkdirs(resolved.path, permission);
    return (await this.getClient()).mkdirs(resolved.path, this.getUfsPermission(permission));
  }

  override async access(path: Path, action: FsAction): Promise<void> {
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.access(resolved.path, action);
    await (await this.getClient()).access(resolved.path, action);
  }

  override async setPermission(path: Path, permission: FsPermission): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.setPermission(resolved.path, permission);
    await (await this.getClient()).setPermission(resolved.path, permission);
  }

  override async modifyAclEntries(path: Path, aclSpec: readonly AclEntry[]): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.modifyAclEntries(resolved.path, aclSpec);
    await (await this.getClient()).modifyAclEntries(resolved.path, aclSpec);
  }

  override async removeAclEntries(path: Path, aclSpec: readonly AclEntry[]): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.removeAclEntries(resolved.path, aclSpec);
    await (await this.getClient()).removeAclEntries(resolved.path, aclSpec);
  }

  override async removeDefaultAcl(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.removeDefaultAcl(resolved.path);
    await (await this.getClient()).removeDefaultAcl(resolved.path);
  }

  override async removeAcl(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.removeAcl(resolved.path);
    await (await this.getClient()).removeAcl(resolved.path);
  }

  override async setAcl(path: Path, aclSpec: readonly AclEntry[]): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.setAcl(resolved.path, aclSpec);
    await (await this.getClient()).setAcl(resolved.path, aclSpec);
  }

  override async getAclStatus(path: Path): Promise<AclStatus> {
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getAclStatus(resolved.path);
    return (await this.getClient()).getAclStatus(resolved.path);
  }

  override async setXAttr(
    path: Path,
    xAttr: XAttr,
    flags: readonly XAttrSetFlag[] = defaultXAttrSetFlags,
  ): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const qualified = await this.qualifyPath(path);
    if (isReservedRawPath(qualified)) {
      await (await this.getClient()).setXAttr(qualified, xAttr, flags);
      return;
    }
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.setXAttr(resolved.path, xAttr, flags);
    await (await this.getClient()).setXAttr(resolved.path, xAttr, flags);
  }

  override async getXAttrs(path: Path, names?: readonly XAttrName[]): Promise<readonly XAttr[]> {
    this.getStatistics().incrementReadOps();
    const qualified = await this.qualifyPath(path);
    if (isReservedRawPath(qualified)) return (await this.getClient()).getXAttrs(qualified, names);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getXAttrs(resolved.path, names);
    return (await this.getClient()).getXAttrs(resolved.path, names);
  }

  override async listXAttrs(path: Path): Promise<readonly XAttrName[]> {
    this.getStatistics().incrementReadOps();
    const qualified = await this.qualifyPath(path);
    if (isReservedRawPath(qualified)) return (await this.getClient()).listXAttrs(qualified);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.listXAttrs(resolved.path);
    return (await this.getClient()).listXAttrs(resolved.path);
  }

  override async removeXAttr(path: Path, xAttr: XAttrName): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const qualified = await this.qualifyPath(path);
    if (isReservedRawPath(qualified)) {
      await (await this.getClient()).removeXAttr(qualified, xAttr);
      return;
    }
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.removeXAttr(resolved.path, xAttr);
    await (await this.getClient()).removeXAttr(resolved.path, xAttr);
  }

  override async setReplication(path: Path, replication: number): Promise<boolean> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(
      this,
      await this.qualifyPath(path),
      this.#configuration,
    );
    if (resolved.fileSystem !== this) return resolved.fileSystem.setReplication(resolved.path, replication);
    if (resolved.status === undefined || resolved.status.isDirectory()) return false;
    return (await this.getClient()).setReplication(resolved.path, replication);
  }

  override async setOwner(path: Path, owner?: string, group?: string): Promise<void> {
    if (owner === undefined && group === undefined) {
      throw new HadoopIOException('username == null && groupname == null');
    }
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.setOwner(resolved.path, owner, group);
    await (await this.getClient()).setOwner(resolved.path, owner, group);
  }

  override async setTimes(
    path: Path,
    modificationTime: number | bigint,
    accessTime: number | bigint,
  ): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) {
      return resolved.fileSystem.setTimes(resolved.path, modificationTime, accessTime);
    }
    await (await this.getClient()).setTimes(resolved.path, modificationTime, accessTime);
  }

  override async getFileLinkStatus(path: Path): Promise<FileStatus> {
    this.getStatistics().incrementReadOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    return resolved.status;
  }

  async [rawHdfsLinkStatus](path: Path): Promise<FileStatus | undefined> {
    const qualified = await this.qualifyPath(path);
    const status = await (await this.getClient()).getFileLinkInfo(qualified);
    status?.setPath(qualified);
    return status;
  }

  override async getLinkTarget(path: Path): Promise<Path> {
    this.getStatistics().incrementReadOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getLinkTarget(resolved.path);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    if (!resolved.status.isSymlink()) throw new HadoopIOException(`Path is not a symbolic link: ${path}`);
    return (await this.getClient()).getLinkTarget(resolved.path);
  }

  override async createSymlink(target: Path, link: Path, createParent = false): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, await this.qualifyPath(link), this.#configuration, false, true);
    if (resolved.fileSystem !== this) return resolved.fileSystem.createSymlink(target, resolved.path, createParent);
    const directoryPermission = this.getUfsPermission(FsPermission.getDirDefault());
    await (await this.getClient()).createSymlink(
      target,
      resolved.path,
      directoryPermission,
      createParent,
    );
  }

  override supportsSymlinks(): boolean {
    return true;
  }

  async getFileStatus(path: Path): Promise<FileStatus> {
    this.getStatistics().incrementReadOps();
    const qualified = await this.qualifyPath(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    return resolved.status;
  }

  override async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#clientPromise !== undefined) (await this.#clientPromise).close();
  }

  private getClient(): Promise<HdfsNameNodeClient> {
    if (this.#closed) return Promise.reject(new HadoopIOException('HDFS filesystem is closed'));
    if (this.#clientPromise === undefined) {
      const configuredUser = this.#configuration.get('user.name');
      const effectiveUser = configuredUser ?? currentUserName();
      const useKerberosIdentity = configuredUser === undefined && isHadoopRpcSecurityEnabled(this.#configuration);
      const homeDirectory = this.getHomeDirectory();
      const workingDirectory = this.getWorkingDirectory();
      const firstEndpoint = this.#endpoints[0];
      if (firstEndpoint === undefined) return Promise.reject(new HadoopIOException('HDFS has no configured NameNode RPC endpoints'));
      const connecting = (async () => {
        const token = await getHdfsDelegationToken(this.#endpoints, this.#nameserviceId, this.#configuration);
        const client = await HdfsNameNodeClient.connect({
          ...firstEndpoint,
          ...(this.#nameserviceId === undefined ? {} : {
            failoverEndpoints: this.#endpoints,
            nameserviceId: this.#nameserviceId,
          }),
          configuration: this.#configuration,
          ...(token === undefined ? (useKerberosIdentity ? {} : { userInfo: { effectiveUser } }) : { token }),
          workingDirectory,
        });
        this.#resolvedUser = client.getEffectiveUser();
        if (workingDirectory.equals(homeDirectory)) {
          this.setWorkingDirectory(this.getHomeDirectory());
          client.setWorkingDirectory(this.getWorkingDirectory());
        }
        return client;
      })();
      this.#clientPromise = connecting;
      void connecting.catch(() => {
        if (this.#clientPromise === connecting) this.#clientPromise = undefined;
      });
    }
    return this.#clientPromise;
  }
}

interface ResolvedFileSystemPath {
  readonly fileSystem: FileSystem;
  readonly path: Path;
  readonly status: FileStatus | undefined;
}

function isReservedRawPath(path: Path): boolean {
  const pathName = path.toUri().path;
  return pathName === reservedRawPathPrefix || pathName.startsWith(`${reservedRawPathPrefix}/`);
}

async function resolvePathThroughSymlinks(
  fileSystem: FileSystem,
  path: Path,
  configuration: Configuration,
  followFinal = true,
  creates = false,
  visited = new Set<string>(),
  depth = 0,
): Promise<ResolvedFileSystemPath> {
  if (depth > 32) throw new HadoopIOException(`Too many symbolic links while resolving ${path}`);
  const qualified = fileSystem.makeQualified(path);
  if (fileSystem instanceof HdfsFileSystem) {
    // The NameNode looks up a path at once. Only links have to be followed here, one part of the path after the other.
    try {
      const status = await fileSystem[rawHdfsLinkStatus](qualified);
      if (status === undefined || !status.isSymlink() || !followFinal) return { fileSystem, path: qualified, status };
    } catch (error) {
      if (!(error instanceof RemoteRpcException)) throw error;
      // The request itself then fails with the exception that Hadoop has for creating something here.
      if (creates && error.remoteClassName.endsWith('.AccessControlException')) {
        return { fileSystem, path: qualified, status: undefined };
      }
      if (!/\.Unresolved(?:Path|Link)Exception$/.test(error.remoteClassName)) throw error;
    }
  }
  const uri = qualified.toUri();
  const raw = fileSystem instanceof HdfsFileSystem && isReservedRawPath(qualified);
  const relativePath = raw ? uri.path.slice(reservedRawPathPrefix.length) : uri.path;
  const components = relativePath.split('/').filter((component) => component.length > 0);
  let currentPath = fileSystem.makeQualified(new Path(raw ? reservedRawPathPrefix : '/'));
  if (components.length === 0) {
    return { fileSystem, path: currentPath, status: await getLinkStatusOrMissing(fileSystem, currentPath) };
  }

  for (let index = 0; index < components.length; index += 1) {
    currentPath = new Path(currentPath, components[index]!);
    const status = await getLinkStatusOrMissing(fileSystem, currentPath);
    if (status === undefined) {
      const remainder = components.slice(index + 1).join('/');
      return {
        fileSystem,
        path: remainder.length === 0 ? currentPath : new Path(currentPath, remainder),
        status: undefined,
      };
    }
    const isFinalComponent = index === components.length - 1;
    if (status.isSymlink() && (!isFinalComponent || followFinal)) {
      const linkKey = `${fileSystem.getUri().toString()}${currentPath.toString()}`;
      if (visited.has(linkKey)) throw new HadoopIOException(`Too many symbolic links while resolving ${path}`);
      visited.add(linkKey);

      const target = status.getSymlink();
      const targetUri = target.toUri();
      let targetFileSystem = fileSystem;
      if (targetUri.scheme !== undefined || targetUri.authority !== undefined) {
        if (fileSystem instanceof HdfsFileSystem && !fileSystem[allowCrossFileSystemLinks]) {
          const current = fileSystem.getUri();
          if ((targetUri.scheme ?? current.scheme)?.toLowerCase() !== current.scheme?.toLowerCase()
            || (targetUri.authority ?? current.authority)?.toLowerCase() !== current.authority?.toLowerCase()) {
            throw new UnsupportedOperationException(`A server-side HDFS link cannot cross filesystems: ${currentPath}`);
          }
        } else {
          const resolvedFileSystem = FileSystem.get(targetUri, configuration);
          if (!sameFileSystem(resolvedFileSystem, fileSystem)) targetFileSystem = resolvedFileSystem;
        }
      }
      if (raw && targetFileSystem !== fileSystem) {
        throw new UnsupportedOperationException(`A raw HDFS symbolic link cannot cross filesystems: ${currentPath}`);
      }

      let targetPath: Path;
      if (targetUri.scheme !== undefined || targetUri.authority !== undefined || target.isAbsolute()) {
        if (raw && targetFileSystem === fileSystem) {
          targetPath = fileSystem.makeQualified(new Path(`${reservedRawPathPrefix}${targetUri.path}`));
        } else {
          targetPath = targetFileSystem.makeQualified(new Path(targetUri.path));
        }
      } else {
        if (raw) {
          const parent = currentPath.getParent()?.toUri().path.slice(reservedRawPathPrefix.length) || '/';
          const physical = new Path(new Path(parent), target).toUri().path;
          targetPath = fileSystem.makeQualified(new Path(`${reservedRawPathPrefix}${physical}`));
        } else {
          targetPath = targetFileSystem.makeQualified(new Path(currentPath.getParent() ?? new Path('/'), target));
        }
      }
      const remainder = components.slice(index + 1).join('/');
      const rewritten = remainder.length === 0 ? targetPath : new Path(targetPath, remainder);
      return resolvePathThroughSymlinks(
        targetFileSystem,
        rewritten,
        configuration,
        followFinal,
        creates,
        visited,
        depth + 1,
      );
    }
    if (isFinalComponent) return { fileSystem, path: currentPath, status };
    if (!status.isDirectory()) throw new ParentNotDirectoryException(`Path is not a directory: ${currentPath}`);
  }
  throw new HadoopIOException(`Could not resolve ${path}`);
}

async function getLinkStatusOrMissing(fileSystem: FileSystem, path: Path): Promise<FileStatus | undefined> {
  try {
    if (fileSystem instanceof HdfsFileSystem) return await fileSystem[rawHdfsLinkStatus](path);
    return await fileSystem.getFileLinkStatus(path);
  } catch (error) {
    if (error instanceof FileNotFoundException) return undefined;
    throw error;
  }
}

function sameFileSystem(left: FileSystem, right: FileSystem): boolean {
  const leftUri = left.getUri();
  const rightUri = right.getUri();
  return leftUri.scheme?.toLowerCase() === rightUri.scheme?.toLowerCase()
    && leftUri.authority?.toLowerCase() === rightUri.authority?.toLowerCase();
}

function withHdfsDefaults(configuration: Configuration): HdfsConfiguration {
  if (configuration instanceof HdfsConfiguration) return configuration;
  const result = new HdfsConfiguration();
  const effectiveUser = configuration.get('user.name');
  if (effectiveUser !== undefined) result.set('user.name', effectiveUser, 'filesystem configuration');
  for (const entry of configuration) {
    result.set(entry.name, entry.value, entry.sources.join(', ') || 'filesystem configuration');
  }
  return result;
}

function currentUserName(): string {
  try {
    return userInfo().username;
  } catch {
    return process.env.USER ?? process.env.USERNAME ?? 'unknown';
  }
}

function toNonNegativeBigInt(value: number | bigint, name: string): bigint {
  const result = typeof value === 'bigint'
    ? value
    : Number.isSafeInteger(value) ? BigInt(value) : undefined;
  if (result === undefined || result < 0n || result > (1n << 63n) - 1n) {
    throw new RangeError(`${name} must be a nonnegative signed 64-bit integer`);
  }
  return result;
}

export function resolveHdfsNameNodeConnection(uri: HadoopUri, configuration: HdfsConfiguration): HdfsNameNodeConnection {
  const authority = uri.authority;
  const configuredNameservices = configuration.getTrimmed('dfs.nameservices')
    ?.split(',')
    .map((name) => name.trim())
    .filter((name) => name.length > 0) ?? [];
  const configuredHaNodes = authority === undefined || authority.length === 0
    ? undefined
    : configuration.getTrimmed(`dfs.ha.namenodes.${authority}`);
  const isConfiguredNameservice = authority !== undefined
    && configuredNameservices.includes(authority);

  if (configuredHaNodes !== undefined && configuredHaNodes.length > 0) {
    const nodeIds = configuredHaNodes.split(',').map((nodeId) => nodeId.trim());
    if (nodeIds.some((nodeId) => nodeId.length === 0)) {
      throw new HadoopIOException(`HDFS HA nameservice ${authority} contains an empty NameNode ID`);
    }
    if (new Set(nodeIds).size !== nodeIds.length) {
      throw new HadoopIOException(`HDFS HA nameservice ${authority} contains duplicate NameNode IDs`);
    }
    const endpoints = nodeIds.map((nodeId) => {
      const address = configuration.getTrimmed(`dfs.namenode.rpc-address.${authority}.${nodeId}`);
      if (address === undefined || address.length === 0) {
        throw new HadoopIOException(`HDFS HA NameNode ${authority}.${nodeId} has no RPC address`);
      }
      return parseNameNodeEndpoint(address, configuration);
    });
    return { endpoints, nameserviceId: authority };
  }

  const address = authority === undefined || authority.length === 0
    ? configuration.getTrimmed('dfs.namenode.rpc-address')
    : configuration.getTrimmed(`dfs.namenode.rpc-address.${authority}`) ?? authority;
  if (address === undefined || address.length === 0) {
    throw new HadoopIOException(`HDFS URI ${uri} does not identify a NameNode RPC address`);
  }
  if (isConfiguredNameservice && configuration.getTrimmed(`dfs.namenode.rpc-address.${authority}`) === undefined) {
    throw new HadoopIOException(`HDFS nameservice ${authority} has no configured NameNode RPC address`);
  }
  return { endpoints: [parseNameNodeEndpoint(address, configuration)], nameserviceId: undefined };
}

function parseNameNodeEndpoint(address: string, configuration: HdfsConfiguration): NameNodeEndpoint {
  let parsed: URL;
  try {
    parsed = new URL(`hdfs://${address}`);
  } catch (error) {
    throw new HadoopIOException(`Invalid HDFS NameNode RPC address: ${address}`, { cause: error });
  }
  if (parsed.username.length > 0 || parsed.password.length > 0 ||
      (parsed.pathname !== '' && parsed.pathname !== '/') || parsed.search.length > 0 || parsed.hash.length > 0) {
    throw new HadoopIOException(`Invalid HDFS NameNode RPC address: ${address}`);
  }
  const host = parsed.hostname.replace(/^\[|\]$/g, '');
  const port = parsed.port.length > 0 ? Number(parsed.port) : configuration.getInt('dfs.namenode.rpc-port', defaultNameNodePort);
  if (host.length === 0 || !Number.isInteger(port) || port < 1 || port > 0xffff) {
    throw new HadoopIOException(`Invalid HDFS NameNode RPC endpoint: ${address}`);
  }
  return { host, port };
}

FileSystem.register('hdfs', (configuration, uri) => new HdfsFileSystem(configuration, uri));
