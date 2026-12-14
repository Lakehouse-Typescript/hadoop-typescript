import { userInfo } from 'node:os';
import { HdfsConfiguration } from '../../common/config/index.js';
import type { Configuration } from '../../common/config/configuration.js';
import {
  FileNotFoundException,
  HadoopIOException,
  UnsupportedOperationException,
} from '../../common/fs/errors.js';
import { FileStatus } from '../../common/fs/file-status.js';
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
import { FSDataInputStream, FSDataOutputStream, type FSDataInputBackend } from '../../common/fs/streams.js';
import {
  HdfsNameNodeClient,
  type HdfsServerDefaults,
  type HdfsSnapshotListingEntry,
  type HdfsSnapshottableDirectoryListingEntry,
} from './name-node-client.js';
import { SafeModeAction } from '../protocol/safe-mode.js';
import { RenameOption, isRenameOption } from '../protocol/rename.js';
import { HdfsStorageType, type HdfsLocatedBlock } from '../protocol/block-locations.js';
import type { HdfsErasureCodingPolicy } from '../protocol/erasure-coding-policy.js';

const defaultNameNodePort = 8020;
const rawHdfsLinkStatus = Symbol('rawHdfsLinkStatus');
const reservedRawPathPrefix = '/.reserved/raw';

interface NameNodeEndpoint {
  readonly host: string;
  readonly port: number;
}

/** Hadoop filesystem API backed by a directly addressed HDFS NameNode. */
export class HdfsFileSystem extends FileSystem {
  readonly #configuration: HdfsConfiguration;
  readonly #endpoint: NameNodeEndpoint;
  #clientPromise: Promise<HdfsNameNodeClient> | undefined;
  #closed = false;

  constructor(configuration: Configuration, uri: HadoopUri) {
    const hdfsConfiguration = withHdfsDefaults(configuration);
    super(uri, hdfsConfiguration);
    this.#configuration = hdfsConfiguration;
    this.#endpoint = resolveNameNodeEndpoint(uri, hdfsConfiguration);
    const effectiveUser = hdfsConfiguration.get('user.name', currentUserName());
    this.setWorkingDirectory(new Path(`/user/${effectiveUser.split(/[\/@]/, 1)[0]}`));
  }

  override getDefaultBlockSize(_path?: Path): bigint {
    return this.#configuration.getLongBytes('dfs.blocksize', 128n * 1024n * 1024n);
  }

  override getDefaultReplication(_path?: Path): number {
    return this.#configuration.getInt('dfs.replication', 3);
  }

  getServerDefaults(): Promise<HdfsServerDefaults> {
    return this.getClient().then((client) => client.getServerDefaults());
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

  allowSnapshot(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    return this.getClient().then((client) => client.allowSnapshot(this.makeQualified(path)));
  }

  disallowSnapshot(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    return this.getClient().then((client) => client.disallowSnapshot(this.makeQualified(path)));
  }

  createSnapshot(path: Path, snapshotName?: string): Promise<Path> {
    this.getStatistics().incrementWriteOps();
    return this.getClient().then((client) => client.createSnapshot(this.makeQualified(path), snapshotName));
  }

  renameSnapshot(path: Path, oldName: string, newName: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    return this.getClient().then((client) => client.renameSnapshot(this.makeQualified(path), oldName, newName));
  }

  deleteSnapshot(path: Path, snapshotName: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    return this.getClient().then((client) => client.deleteSnapshot(this.makeQualified(path), snapshotName));
  }

  getSnapshotListing(path: Path): Promise<readonly HdfsSnapshotListingEntry[]> {
    this.getStatistics().incrementReadOps();
    return this.getClient().then((client) => client.getSnapshotListing(this.makeQualified(path)));
  }

  getSnapshottableDirectoryListing(): Promise<readonly HdfsSnapshottableDirectoryListingEntry[]> {
    this.getStatistics().incrementReadOps();
    return this.getClient().then((client) => client.getSnapshottableDirectoryListing());
  }

  async open(path: Path): Promise<FSDataInputStream> {
    this.getStatistics().incrementReadOps();
    const qualified = this.makeQualified(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.open(resolved.path);
    const client = await this.getClient();
    const status = resolved.status;
    if (status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    if (status.isDirectory()) throw new HadoopIOException(`HDFS path is a directory: ${qualified}`);
    const readSession = client.createReadSession(resolved.path);
    const backend: FSDataInputBackend = {
      readAt: async (buffer, position, offset, length) => {
        const data = await readSession.readAt(position, length);
        buffer.set(data, offset);
        return data.byteLength;
      },
      seekToNewSource: (position) => readSession.seekToNewSource(position),
      close: async () => {},
    };
    return new FSDataInputStream(backend, status.getLen(), this.getStatistics());
  }

  async isFileClosed(path: Path): Promise<boolean> {
    const qualified = this.makeQualified(path);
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
    const qualified = this.makeQualified(path);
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
    const qualified = this.makeQualified(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.create(resolved.path, options);
    const stream = await (await this.getClient()).createOutputStream(resolved.path, options);
    return new FSDataOutputStream(stream, {}, this.getStatistics());
  }

  async append(path: Path): Promise<FSDataOutputStream> {
    this.getStatistics().incrementWriteOps();
    const qualified = this.makeQualified(path);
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
    const resolvedSource = await resolvePathThroughSymlinks(this, this.makeQualified(source), this.#configuration, false);
    const resolvedDestination = await resolvePathThroughSymlinks(this, this.makeQualified(destination), this.#configuration, false);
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

  async delete(path: Path, recursive = false): Promise<boolean> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.delete(resolved.path, recursive);
    return (await this.getClient()).delete(resolved.path, recursive);
  }

  override async concat(target: Path, sources: readonly Path[]): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolvedTarget = await resolvePathThroughSymlinks(this, this.makeQualified(target), this.#configuration);
    const resolvedSources = await Promise.all(sources.map((source) => (
      resolvePathThroughSymlinks(this, this.makeQualified(source), this.#configuration)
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
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.truncate(resolved.path, length);
    return (await this.getClient()).truncate(resolved.path, length);
  }

  async listStatus(path: Path): Promise<FileStatus[]> {
    this.getStatistics().incrementLargeReadOps();
    const qualified = this.makeQualified(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.listStatus(resolved.path);
    const client = await this.getClient();
    const status = resolved.status;
    if (status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    if (!status.isDirectory()) return [status];
    const statuses = await client.listStatus(resolved.path);
    if (statuses === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    return statuses;
  }

  override async getContentSummary(path: Path): Promise<ContentSummary> {
    this.getStatistics().incrementLargeReadOps();
    const qualified = this.makeQualified(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getContentSummary(resolved.path);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    return (await this.getClient()).getContentSummary(resolved.path);
  }

  override async getQuotaUsage(path: Path): Promise<QuotaUsage> {
    this.getStatistics().incrementLargeReadOps();
    const qualified = this.makeQualified(path);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getQuotaUsage(resolved.path);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    return (await this.getClient()).getQuotaUsage(resolved.path);
  }

  setQuota(
    path: Path,
    namespaceQuota: number | bigint,
    spaceQuota: number | bigint,
    storageType?: HdfsStorageType,
  ): Promise<void> {
    this.getStatistics().incrementWriteOps();
    return this.getClient().then((client) => client.setQuota(
      this.makeQualified(path),
      namespaceQuota,
      spaceQuota,
      storageType,
    ));
  }

  override async setStoragePolicy(path: Path, policyName: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.setStoragePolicy(resolved.path, policyName);
    await (await this.getClient()).setStoragePolicy(resolved.path, policyName);
  }

  override async unsetStoragePolicy(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.unsetStoragePolicy(resolved.path);
    await (await this.getClient()).unsetStoragePolicy(resolved.path);
  }

  override async getStoragePolicy(path: Path): Promise<BlockStoragePolicy> {
    this.getStatistics().incrementReadOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getStoragePolicy(resolved.path);
    return (await this.getClient()).getStoragePolicy(resolved.path);
  }

  override async getAllStoragePolicies(): Promise<readonly BlockStoragePolicy[]> {
    this.getStatistics().incrementReadOps();
    return (await this.getClient()).getStoragePolicies();
  }

  async setErasureCodingPolicy(path: Path, policyName: string): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) {
      if (resolved.fileSystem instanceof HdfsFileSystem) {
        return resolved.fileSystem.setErasureCodingPolicy(resolved.path, policyName);
      }
      throw new UnsupportedOperationException('Erasure coding policies require an HDFS path');
    }
    await (await this.getClient()).setErasureCodingPolicy(resolved.path, policyName);
  }

  async unsetErasureCodingPolicy(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) {
      if (resolved.fileSystem instanceof HdfsFileSystem) return resolved.fileSystem.unsetErasureCodingPolicy(resolved.path);
      throw new UnsupportedOperationException('Erasure coding policies require an HDFS path');
    }
    await (await this.getClient()).unsetErasureCodingPolicy(resolved.path);
  }

  async getErasureCodingPolicy(path: Path): Promise<HdfsErasureCodingPolicy | undefined> {
    this.getStatistics().incrementReadOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration);
    if (resolved.fileSystem !== this) {
      if (resolved.fileSystem instanceof HdfsFileSystem) return resolved.fileSystem.getErasureCodingPolicy(resolved.path);
      throw new UnsupportedOperationException('Erasure coding policies require an HDFS path');
    }
    return (await this.getClient()).getErasureCodingPolicy(resolved.path);
  }

  async getAllErasureCodingPolicies(): Promise<readonly HdfsErasureCodingPolicy[]> {
    this.getStatistics().incrementReadOps();
    return (await this.getClient()).getErasureCodingPolicies();
  }

  override async getFileBlockLocations(
    path: Path,
    start: number | bigint,
    length: number | bigint,
  ): Promise<readonly FileBlockLocation[]> {
    this.getStatistics().incrementReadOps();
    const offset = toNonNegativeBigInt(start, 'block location start');
    const requestedLength = toNonNegativeBigInt(length, 'block location length');
    const qualified = this.makeQualified(path);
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
      .map((block) => ({
        hosts: block.locations.map((location) => location.hostName),
        offset: block.fileOffset,
        length: block.numBytes,
      }));
  }

  async mkdirs(path: Path, permission = FsPermission.getDirDefault()): Promise<boolean> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.mkdirs(resolved.path, permission);
    return (await this.getClient()).mkdirs(resolved.path, this.getUfsPermission(permission));
  }

  override async access(path: Path, action: FsAction): Promise<void> {
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.access(resolved.path, action);
    await (await this.getClient()).access(resolved.path, action);
  }

  override async setPermission(path: Path, permission: FsPermission): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.setPermission(resolved.path, permission);
    await (await this.getClient()).setPermission(resolved.path, permission);
  }

  override async modifyAclEntries(path: Path, aclSpec: readonly AclEntry[]): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.modifyAclEntries(resolved.path, aclSpec);
    await (await this.getClient()).modifyAclEntries(resolved.path, aclSpec);
  }

  override async removeAclEntries(path: Path, aclSpec: readonly AclEntry[]): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.removeAclEntries(resolved.path, aclSpec);
    await (await this.getClient()).removeAclEntries(resolved.path, aclSpec);
  }

  override async removeDefaultAcl(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.removeDefaultAcl(resolved.path);
    await (await this.getClient()).removeDefaultAcl(resolved.path);
  }

  override async removeAcl(path: Path): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.removeAcl(resolved.path);
    await (await this.getClient()).removeAcl(resolved.path);
  }

  override async setAcl(path: Path, aclSpec: readonly AclEntry[]): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.setAcl(resolved.path, aclSpec);
    await (await this.getClient()).setAcl(resolved.path, aclSpec);
  }

  override async getAclStatus(path: Path): Promise<AclStatus> {
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getAclStatus(resolved.path);
    return (await this.getClient()).getAclStatus(resolved.path);
  }

  override async setXAttr(
    path: Path,
    xAttr: XAttr,
    flags: readonly XAttrSetFlag[] = defaultXAttrSetFlags,
  ): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const qualified = this.makeQualified(path);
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
    const qualified = this.makeQualified(path);
    if (isReservedRawPath(qualified)) return (await this.getClient()).getXAttrs(qualified, names);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getXAttrs(resolved.path, names);
    return (await this.getClient()).getXAttrs(resolved.path, names);
  }

  override async listXAttrs(path: Path): Promise<readonly XAttrName[]> {
    this.getStatistics().incrementReadOps();
    const qualified = this.makeQualified(path);
    if (isReservedRawPath(qualified)) return (await this.getClient()).listXAttrs(qualified);
    const resolved = await resolvePathThroughSymlinks(this, qualified, this.#configuration);
    if (resolved.fileSystem !== this) return resolved.fileSystem.listXAttrs(resolved.path);
    return (await this.getClient()).listXAttrs(resolved.path);
  }

  override async removeXAttr(path: Path, xAttr: XAttrName): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const qualified = this.makeQualified(path);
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
      this.makeQualified(path),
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
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.setOwner(resolved.path, owner, group);
    await (await this.getClient()).setOwner(resolved.path, owner, group);
  }

  override async setTimes(
    path: Path,
    modificationTime: number | bigint,
    accessTime: number | bigint,
  ): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) {
      return resolved.fileSystem.setTimes(resolved.path, modificationTime, accessTime);
    }
    await (await this.getClient()).setTimes(resolved.path, modificationTime, accessTime);
  }

  override async getFileLinkStatus(path: Path): Promise<FileStatus> {
    this.getStatistics().incrementReadOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    return resolved.status;
  }

  async [rawHdfsLinkStatus](path: Path): Promise<FileStatus | undefined> {
    return (await this.getClient()).getFileLinkInfo(this.makeQualified(path));
  }

  override async getLinkTarget(path: Path): Promise<Path> {
    this.getStatistics().incrementReadOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(path), this.#configuration, false);
    if (resolved.fileSystem !== this) return resolved.fileSystem.getLinkTarget(resolved.path);
    if (resolved.status === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${resolved.path}`);
    if (!resolved.status.isSymlink()) throw new HadoopIOException(`Path is not a symbolic link: ${path}`);
    return (await this.getClient()).getLinkTarget(resolved.path);
  }

  override async createSymlink(target: Path, link: Path, createParent = false): Promise<void> {
    this.getStatistics().incrementWriteOps();
    const resolved = await resolvePathThroughSymlinks(this, this.makeQualified(link), this.#configuration, false);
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
    const qualified = this.makeQualified(path);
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
      const effectiveUser = this.#configuration.get('user.name', currentUserName());
      this.#clientPromise = HdfsNameNodeClient.connect({
        ...this.#endpoint,
        configuration: this.#configuration,
        userInfo: { effectiveUser },
        workingDirectory: this.getWorkingDirectory(),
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
  visited = new Set<string>(),
  depth = 0,
): Promise<ResolvedFileSystemPath> {
  if (depth > 32) throw new HadoopIOException(`Too many symbolic links while resolving ${path}`);
  const qualified = fileSystem.makeQualified(path);
  const uri = qualified.toUri();
  const components = uri.path.split('/').filter((component) => component.length > 0);
  let currentPath = fileSystem.makeQualified(new Path('/'));
  let status = await getLinkStatusOrMissing(fileSystem, currentPath);
  if (status === undefined) return { fileSystem, path: qualified, status: undefined };
  if (components.length === 0) return { fileSystem, path: currentPath, status };

  for (let index = 0; index < components.length; index += 1) {
    currentPath = new Path(currentPath, components[index]!);
    status = await getLinkStatusOrMissing(fileSystem, currentPath);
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
        const resolvedFileSystem = FileSystem.get(targetUri, configuration);
        if (!sameFileSystem(resolvedFileSystem, fileSystem)) targetFileSystem = resolvedFileSystem;
      }

      let targetPath: Path;
      if (targetUri.scheme !== undefined || targetUri.authority !== undefined || target.isAbsolute()) {
        targetPath = targetFileSystem.makeQualified(new Path(targetUri.path));
      } else {
        targetPath = targetFileSystem.makeQualified(new Path(currentPath.getParent() ?? new Path('/'), target));
      }
      const remainder = components.slice(index + 1).join('/');
      const rewritten = remainder.length === 0 ? targetPath : new Path(targetPath, remainder);
      return resolvePathThroughSymlinks(
        targetFileSystem,
        rewritten,
        configuration,
        followFinal,
        visited,
        depth + 1,
      );
    }
    if (!isFinalComponent && !status.isDirectory()) {
      throw new HadoopIOException(`Path is not a directory: ${currentPath}`);
    }
    if (isFinalComponent) return { fileSystem, path: currentPath, status };
  }
  return { fileSystem, path: currentPath, status };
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

function resolveNameNodeEndpoint(uri: HadoopUri, configuration: HdfsConfiguration): NameNodeEndpoint {
  const authority = uri.authority;
  if (authority !== undefined && configuration.getTrimmed(`dfs.ha.namenodes.${authority}`) !== undefined) {
    throw new HadoopIOException(`HDFS HA nameservice ${authority} requires failover support`);
  }
  const address = authority === undefined || authority.length === 0
    ? configuration.getTrimmed('dfs.namenode.rpc-address')
    : configuration.getTrimmed(`dfs.namenode.rpc-address.${authority}`) ?? authority;
  if (address === undefined || address.length === 0) {
    throw new HadoopIOException(`HDFS URI ${uri} does not identify a NameNode RPC address`);
  }

  let parsed: URL;
  try {
    parsed = new URL(`hdfs://${address}`);
  } catch (error) {
    throw new HadoopIOException(`Invalid HDFS NameNode RPC address: ${address}`, { cause: error });
  }
  if (parsed.username.length > 0 || parsed.password.length > 0 || parsed.pathname !== '/' || parsed.search.length > 0) {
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
