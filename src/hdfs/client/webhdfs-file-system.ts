import { PassThrough, Readable } from 'node:stream';
import { once } from 'node:events';
import { userInfo } from 'node:os';
import { AccessControlException, DirectoryNotEmptyException, FileAlreadyExistsException, FileNotFoundException, HadoopIOException, ParentNotDirectoryException, QuotaExceededException, SafeModeException, UnsupportedOperationException } from '../../common/fs/errors.js';
import { FileStatus } from '../../common/fs/file-status.js';
import { FileChecksum } from '../../common/fs/file-checksum.js';
import { FsStatus } from '../../common/fs/fs-status.js';
import { ContentSummary } from '../../common/fs/content-summary.js';
import type { StorageTypeQuotaInfo } from '../../common/fs/content-summary.js';
import { QuotaUsage } from '../../common/fs/quota-usage.js';
import type { BlockStoragePolicy } from '../../common/fs/storage-policy.js';
import type { FileBlockLocation } from '../../common/fs/file-block-location.js';
import { FsAction, FsPermission } from '../../common/fs/fs-permission.js';
import { formatAclEntry, parseAclEntry, validateAclEntries, type AclEntry, type AclStatus } from '../../common/fs/acl.js';
import { FileSystem, type CreateOptions } from '../../common/fs/file-system.js';
import { FSDataInputStream, FSDataOutputStream, type FSDataOutputBackend } from '../../common/fs/streams.js';
import { type HdfsSyncFlag, hdfsSyncFlags } from '../protocol/sync-flag.js';
import {
  defaultXAttrSetFlags,
  XAttrNamespace,
  XAttrSetFlag,
  validateXAttr,
  validateXAttrName,
  validateXAttrSetFlags,
  type XAttr,
  type XAttrName,
  type XAttrSetFlag as XAttrSetFlagType,
} from '../../common/fs/xattr.js';
import { HdfsConfiguration } from '../../common/config/index.js';
import type { Configuration } from '../../common/config/configuration.js';
import {
  createHadoopUserNameMapper, getHadoopKerberosHttpAuthenticator, HadoopKerberosHttpAuthenticationException,
  type HadoopKerberosHttpAuthenticator,
} from '../../common/security/index.js';
import { HadoopUri, Path } from '../../common/fs/path.js';
import { ChecksumType, EOFException, IOException } from '../../common/io/index.js';
import { HdfsStorageType } from '../protocol/block-locations.js';
import {
  decodeHdfsFileEncryptionInfo, sameHdfsFileEncryptionInfo, type HdfsFileEncryptionInfo,
} from '../protocol/file-encryption-info.js';
import { decodeHdfsBase64, decryptHdfsDataEncryptionKey, transformHdfsCtrRange } from './hdfs-crypto.js';
import { HDFS_QUOTA_DONT_SET } from '../protocol/quota-constants.js';
import {
  HdfsErasureCodingPolicyState,
  validateHdfsErasureCodingPolicy,
  type HdfsErasureCodingPolicy,
} from '../protocol/erasure-coding-policy.js';
import { RenameOption, isRenameOption } from '../protocol/rename.js';
import type { HdfsBlockStoragePolicy } from '../protocol/storage-policy.js';
import type {
  HdfsSnapshotDiffCursor, HdfsSnapshotDiffEntry, HdfsSnapshotDiffListing,
  HdfsSnapshotDiffListingEntry, HdfsSnapshotDiffReport, HdfsSnapshotDiffType,
} from '../protocol/snapshot-diff.js';
import { collectSnapshotDiffReport } from './snapshot-diff-client.js';
import { getWebHdfsDelegationToken, getWebHdfsTokenService } from './delegation-token.js';
import {
  decodeHdfsDelegationTokenUrl, encodeHdfsDelegationTokenUrl, type HdfsDelegationToken,
} from '../protocol/delegation-token.js';
import type {
  HdfsServerDefaults,
  HdfsSnapshotListingEntry,
  HdfsSnapshottableDirectoryListingEntry,
} from './name-node-client.js';

interface WebHdfsEndpoint {
  readonly baseUrl: string;
}

type WebHdfsParameterValue = string | readonly string[];
type WebHdfsParameters = Readonly<Record<string, WebHdfsParameterValue>>;

interface WebHdfsFileStatusValue {
  readonly accessTime?: number;
  readonly blockSize?: number;
  readonly fileId?: number;
  readonly group?: string;
  readonly length?: number;
  readonly modificationTime?: number;
  readonly owner?: string;
  readonly aclBit?: boolean;
  readonly pathSuffix?: string;
  readonly permission?: string;
  readonly replication?: number;
  readonly snapshotEnabled?: boolean;
  readonly symlink?: string;
  readonly type?: string;
  readonly encBit?: boolean;
  readonly ecBit?: boolean;
}

interface RemoteExceptionValue {
  readonly exception?: string;
  readonly javaClassName?: string;
  readonly message?: string;
}

interface WebHdfsReadRange {
  readonly bytes: Buffer;
  readonly fileEncryptionInfo?: HdfsFileEncryptionInfo;
}

class WebHdfsRemoteException extends HadoopIOException {
  constructor(readonly remoteClassName: string, message: string) {
    super(`${remoteClassName}: ${message}`);
  }
}

/** HDFS filesystem client that uses the WebHDFS REST protocol. */
export class WebHdfsFileSystem extends FileSystem {
  readonly #configuration: HdfsConfiguration;
  readonly #transportScheme: 'http' | 'https';
  readonly #endpoints: readonly WebHdfsEndpoint[];
  #effectiveUser: string;
  readonly #configuredUser: string | undefined;
  readonly #httpAuthenticator: HadoopKerberosHttpAuthenticator | undefined;
  readonly #readTimeoutMs: number;
  readonly #connectTimeoutMs: number;
  readonly #isHa: boolean;
  readonly #retryEnabled: boolean;
  readonly #maximumFailovers: number;
  readonly #maximumRetries: number;
  readonly #retrySleepBaseMs: number;
  readonly #retrySleepMaxMs: number;
  readonly #retryPolicySpec: readonly RetryPolicyEntry[];
  #currentEndpointIndex = 0;
  #failoverGeneration = 0;
  #closed = false;
  #keyProviderUriPromise: Promise<string | undefined> | undefined;
  #initializationPromise: Promise<void> | undefined;

  get #scheme(): 'webhdfs' | 'swebhdfs' {
    return this.#transportScheme === 'https' ? 'swebhdfs' : 'webhdfs';
  }

  get #tokenNameservice(): string | undefined {
    return this.#isHa ? this.getUri().authority : undefined;
  }

  constructor(configuration: Configuration, uri: HadoopUri) {
    const hdfsConfiguration = withHdfsDefaults(configuration);
    super(uri, hdfsConfiguration);
    this.#configuration = hdfsConfiguration;
    if (uri.scheme === 'swebhdfs') this.#transportScheme = 'https';
    else if (uri.scheme === 'webhdfs') this.#transportScheme = 'http';
    else throw new HadoopIOException(`Unsupported WebHDFS filesystem scheme: ${uri.scheme}`);
    const authentication = hdfsConfiguration.getTrimmed('hadoop.security.authentication', 'simple')!.toLowerCase();
    if (authentication !== 'simple' && authentication !== 'kerberos') {
      throw new IOException(`WebHDFS authentication mode is not supported: ${authentication}`);
    }
    this.#httpAuthenticator = authentication === 'kerberos' ? getHadoopKerberosHttpAuthenticator(hdfsConfiguration) : undefined;
    this.#configuredUser = hdfsConfiguration.get('user.name');
    const endpointConfiguration = resolveWebHdfsEndpoints(uri, hdfsConfiguration, this.#transportScheme);
    this.#endpoints = endpointConfiguration.endpoints;
    this.#isHa = endpointConfiguration.isHa;
    this.#effectiveUser = hdfsConfiguration.get('user.name', currentUserName()).split(/[\/@]/, 1)[0]!;
    this.#connectTimeoutMs = getTimeoutMs(hdfsConfiguration, 'dfs.webhdfs.socket.connect-timeout');
    this.#readTimeoutMs = getTimeoutMs(hdfsConfiguration, 'dfs.webhdfs.socket.read-timeout');
    this.#retryEnabled = this.#isHa || hdfsConfiguration.getBoolean('dfs.http.client.retry.policy.enabled', false);
    this.#maximumFailovers = hdfsConfiguration.getInt('dfs.http.client.failover.max.attempts', 15);
    this.#maximumRetries = hdfsConfiguration.getInt('dfs.http.client.retry.max.attempts', 10);
    this.#retrySleepBaseMs = hdfsConfiguration.getInt('dfs.http.client.failover.sleep.base.millis', 500);
    this.#retrySleepMaxMs = hdfsConfiguration.getInt('dfs.http.client.failover.sleep.max.millis', 15_000);
    const defaultRetryPolicySpec = '10000,6,60000,10';
    this.#retryPolicySpec = !this.#isHa && this.#retryEnabled
      ? parseRetryPolicySpec(hdfsConfiguration.getTrimmed('dfs.http.client.retry.policy.spec', defaultRetryPolicySpec)!)
        ?? parseRetryPolicySpec(defaultRetryPolicySpec)!
      : [];
    validateRetrySettings({
      maximumFailovers: this.#maximumFailovers,
      maximumRetries: this.#maximumRetries,
      retrySleepBaseMs: this.#retrySleepBaseMs,
      retrySleepMaxMs: this.#retrySleepMaxMs,
      connectTimeoutMs: this.#connectTimeoutMs,
      readTimeoutMs: this.#readTimeoutMs,
    });
    this.setWorkingDirectory(this.getHomeDirectory());
  }

  override getDefaultBlockSize(_path?: Path): bigint {
    return this.#configuration.getLongBytes('dfs.blocksize', 128n * 1024n * 1024n);
  }

  override initialize(): Promise<void> {
    this.ensureOpen();
    if (this.#initializationPromise === undefined) {
      const initializing = (async () => {
        const token = await getWebHdfsDelegationToken(
          this.#endpoints, this.#scheme, this.#tokenNameservice, this.#configuration,
        );
        if (token !== undefined) {
          const realm = token.owner.match(/@([^@/]+)$/)?.[1];
          this.#setEffectiveUser(createHadoopUserNameMapper(this.#configuration, true, realm)(token.owner));
        } else if (this.#httpAuthenticator !== undefined && this.#configuredUser === undefined) {
          const response = await this.#requestNameNode(new Path('/'), 'GETHOMEDIRECTORY', 'GET');
          await discardResponse(response);
        }
      })();
      this.#initializationPromise = initializing;
      void initializing.catch(() => {
        if (this.#initializationPromise === initializing) this.#initializationPromise = undefined;
      });
    }
    return this.#initializationPromise;
  }

  override async getStatus(path?: Path): Promise<FsStatus> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const response = await this.#requestNameNode(path === undefined ? new Path('/') : await this.qualifyPath(path), 'GETSTATUS', 'GET');
    const json = await readJsonResponse(response);
    const status = requireRecord(json.FsStatus, 'GETSTATUS response is missing FsStatus');
    return new FsStatus(
      numberToBigInt(status.capacity ?? '9223372036854775807', 'capacity'),
      numberToBigInt(status.used ?? 0, 'used'),
      numberToBigInt(status.remaining ?? '9223372036854775807', 'remaining'),
    );
  }

  override async getDelegationToken(renewer?: string): Promise<HdfsDelegationToken | undefined> {
    const response = await this.#requestNameNode(new Path('/'), 'GETDELEGATIONTOKEN', 'GET',
      renewer === undefined ? {} : { renewer });
    const json = await readJsonResponse(response);
    if (json.Token === undefined || json.Token === null) return undefined;
    const value = requireRecord(json.Token, 'GETDELEGATIONTOKEN response is missing Token');
    if (typeof value.urlString !== 'string') throw new IOException('GETDELEGATIONTOKEN response is missing urlString');
    const token = decodeHdfsDelegationTokenUrl(value.urlString);
    const endpoint = this.#endpoints[0];
    if (endpoint === undefined) throw new IOException('WebHDFS has no NameNode HTTP endpoints');
    const service = await getWebHdfsTokenService(endpoint, this.#scheme, this.#tokenNameservice, this.#configuration);
    return { ...token, service };
  }

  async renewDelegationToken(token: HdfsDelegationToken): Promise<bigint> {
    const response = await this.#requestNameNode(new Path('/'), 'RENEWDELEGATIONTOKEN', 'PUT', {
      token: encodeHdfsDelegationTokenUrl(token),
    });
    return numberToBigInt((await readJsonResponse(response)).long, 'delegation token expiry');
  }

  async cancelDelegationToken(token: HdfsDelegationToken): Promise<void> {
    const response = await this.#requestNameNode(new Path('/'), 'CANCELDELEGATIONTOKEN', 'PUT', {
      token: encodeHdfsDelegationTokenUrl(token),
    });
    await discardResponse(response);
  }

  override async getFileChecksum(path: Path, length?: number | bigint): Promise<FileChecksum | undefined> {
    this.ensureOpen();
    if (length !== undefined) return super.getFileChecksum(path, length);
    this.getStatistics().incrementReadOps();
    let response = await this.#requestNameNode(await this.qualifyPath(path), 'GETFILECHECKSUM', 'GET');
    const location = response.headers.get('location');
    if (location !== null) {
      const target = new URL(location);
      if (target.protocol !== `${this.#transportScheme}:`) {
        throw new IOException(`WebHDFS GETFILECHECKSUM redirect changed transport scheme to ${target.protocol}`);
      }
      response = await this.#fetch(target, { method: 'GET', redirect: 'manual' });
      if (response.status >= 400) throw await decodeWebHdfsError(response);
      if (response.status >= 300) throw new IOException(`Unexpected WebHDFS DataNode redirect: ${response.status}`);
    }
    const json = await readJsonResponse(response);
    const checksum = requireRecord(json.FileChecksum, 'GETFILECHECKSUM response is missing FileChecksum');
    if (typeof checksum.algorithm !== 'string' || typeof checksum.bytes !== 'string'
      || !/^(?:[0-9a-fA-F]{2})*$/.test(checksum.bytes)) {
      throw new IOException('GETFILECHECKSUM response has an invalid algorithm or checksum');
    }
    const bytes = Buffer.from(checksum.bytes, 'hex');
    if (numberToBigInt(checksum.length, 'checksum length') !== BigInt(bytes.byteLength)) {
      throw new IOException('GETFILECHECKSUM response has an invalid checksum length');
    }
    return new FileChecksum(checksum.algorithm, bytes);
  }

  override async getTrashRoot(path?: Path): Promise<Path> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    try {
      const response = await this.#requestNameNode(path === undefined ? new Path('/') : await this.qualifyPath(path), 'GETTRASHROOT', 'GET');
      const json = await readJsonResponse(response);
      if (typeof json.Path !== 'string' || json.Path.length === 0) throw new IOException('GETTRASHROOT response is missing Path');
      return this.makeQualified(new Path(json.Path));
    } catch (error) {
      if (!(error instanceof IOException)) throw error;
      return super.getTrashRoot(path);
    }
  }

  override async getTrashRoots(allUsers: boolean): Promise<readonly FileStatus[]> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    try {
      const response = await this.#requestNameNode(new Path('/'), 'GETTRASHROOTS', 'GET', { allusers: String(allUsers) });
      const json = await readJsonResponse(response);
      if (json.Paths === null || json.Paths === undefined) return [];
      if (!Array.isArray(json.Paths)) throw new IOException('GETTRASHROOTS response has invalid Paths');
      return json.Paths.map((value) => decodeTrashRootStatus(value, this));
    } catch (error) {
      if (!(error instanceof IOException)) throw error;
      return super.getTrashRoots(allUsers);
    }
  }

  override getDefaultReplication(_path?: Path): number {
    return this.#configuration.getInt('dfs.replication', 3);
  }

  getServerDefaults(): Promise<HdfsServerDefaults> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    return this.#loadServerDefaults();
  }

  override async allowSnapshot(path: Path): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'ALLOWSNAPSHOT', 'PUT');
    await discardResponse(response);
  }

  override async disallowSnapshot(path: Path): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'DISALLOWSNAPSHOT', 'PUT');
    await discardResponse(response);
  }

  override async createSnapshot(path: Path, snapshotName?: string): Promise<Path> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'CREATESNAPSHOT', 'PUT', {
      ...(snapshotName === undefined ? {} : { snapshotname: snapshotName }),
    });
    const json = await readJsonResponse(response);
    if (typeof json.Path !== 'string') throw new IOException('CREATESNAPSHOT response is missing Path');
    return new Path(json.Path);
  }

  override async renameSnapshot(path: Path, oldName: string, newName: string): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'RENAMESNAPSHOT', 'PUT', {
      oldsnapshotname: oldName,
      snapshotname: newName,
    });
    await discardResponse(response);
  }

  override async deleteSnapshot(path: Path, snapshotName: string): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'DELETESNAPSHOT', 'DELETE', {
      snapshotname: snapshotName,
    });
    await discardResponse(response);
  }

  async getSnapshotListing(path: Path): Promise<readonly HdfsSnapshotListingEntry[]> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'GETSNAPSHOTLIST', 'GET');
    return decodeWebHdfsSnapshotListing(await readJsonResponse(response), this.getUri());
  }

  override async getSnapshotDiffReport(path: Path, from: string, to: string): Promise<HdfsSnapshotDiffReport> {
    this.ensureOpen();
    this.getStatistics().incrementLargeReadOps();
    const root = await this.qualifyPath(path);
    const withoutListing = async (): Promise<HdfsSnapshotDiffReport> => {
      const response = await this.#requestNameNode(root, 'GETSNAPSHOTDIFF', 'GET', {
        oldsnapshotname: from, snapshotname: to,
      });
      return decodeWebHdfsSnapshotDiffReport(await readJsonResponse(response));
    };
    return collectSnapshotDiffReport(root.toUri().path, from, to, withoutListing,
      (cursor) => this.getSnapshotDiffReportListing(root, from, to, cursor),
      (error) => error instanceof UnsupportedOperationException);
  }

  override async getSnapshotDiffReportListing(
    path: Path, from: string, to: string,
    cursor: HdfsSnapshotDiffCursor = { startPath: Buffer.alloc(0), index: -1 },
  ): Promise<HdfsSnapshotDiffListing> {
    this.ensureOpen();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'GETSNAPSHOTDIFFLISTING', 'GET', {
      oldsnapshotname: from, snapshotname: to,
      snapshotdiffstartpath: cursor.startPath.toString('utf8'), snapshotdiffindex: String(cursor.index),
    });
    return decodeWebHdfsSnapshotDiffListing(await readJsonResponse(response));
  }

  async getSnapshottableDirectoryListing(): Promise<readonly HdfsSnapshottableDirectoryListingEntry[]> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const response = await this.#requestNameNode(new Path('/'), 'GETSNAPSHOTTABLEDIRECTORYLIST', 'GET');
    return decodeWebHdfsSnapshottableDirectoryListing(await readJsonResponse(response), this.getUri());
  }

  override getHomeDirectory(): Path {
    const prefix = this.#configuration.getTrimmed('dfs.user.home.dir.prefix', '/user')!;
    return this.makeQualified(new Path(new Path(prefix), this.#effectiveUser));
  }

  override async open(path: Path): Promise<FSDataInputStream> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const qualifiedPath = await this.qualifyPath(path);
    const status = await this.#getFileStatus(qualifiedPath, 'GETFILESTATUS');
    if (status.isDirectory()) throw new HadoopIOException(`Cannot open a directory: ${qualifiedPath}`);
    const bufferSize = Math.max(1, this.#configuration.getInt('io.file.buffer.size', FileSystem.IO_FILE_BUFFER_SIZE_DEFAULT));
    let cacheStart = -1n;
    let cache: Uint8Array = new Uint8Array(0);
    let fileEncryptionInfo: HdfsFileEncryptionInfo | undefined;
    let encryptionMode: 'plaintext' | 'ciphertext' | undefined;
    let dataEncryptionKeyPromise: Promise<Buffer> | undefined;
    const backend = {
      readAt: async (buffer: Uint8Array, position: bigint, offset: number, length: number): Promise<number> => {
        const remaining = status.getLen() - position;
        if (remaining <= 0n) return 0;
        const requestedEnd = position + BigInt(length);
        const cacheEnd = cacheStart + BigInt(cache.byteLength);
        let rangeStart = cacheStart;
        let range = cache;
        if (position < cacheStart || requestedEnd > cacheEnd) {
          const desiredLength = Math.max(length, bufferSize);
          const leadingBytes = Number(position % 16n);
          rangeStart = position - BigInt(leadingBytes);
          const availableLength = remaining + BigInt(leadingBytes);
          const requestedLength = BigInt(desiredLength + leadingBytes);
          const rangeLength = Number(availableLength < requestedLength ? availableLength : requestedLength);
          const readRange = await this.#readRange(qualifiedPath, rangeStart, rangeLength);
          range = readRange.bytes;
          const mode = readRange.fileEncryptionInfo === undefined ? 'plaintext' : 'ciphertext';
          if ((encryptionMode !== undefined && encryptionMode !== mode)
            || (fileEncryptionInfo !== undefined && readRange.fileEncryptionInfo !== undefined
              && !sameHdfsFileEncryptionInfo(fileEncryptionInfo, readRange.fileEncryptionInfo))) {
            throw new IOException(`WebHDFS encryption metadata changed while reading ${qualifiedPath}`);
          }
          encryptionMode = mode;
          fileEncryptionInfo ??= readRange.fileEncryptionInfo;
          if (fileEncryptionInfo !== undefined) {
            dataEncryptionKeyPromise ??= this.#decryptDataEncryptionKey(fileEncryptionInfo).catch((error: unknown) => {
              dataEncryptionKeyPromise = undefined;
              throw error;
            });
            range = transformHdfsCtrRange(range, rangeStart, fileEncryptionInfo, await dataEncryptionKeyPromise);
          }
          cacheStart = rangeStart;
          cache = range;
        }
        const rangeOffset = Number(position - rangeStart);
        const bytesRead = Math.min(length, range.byteLength - rangeOffset);
        if (bytesRead <= 0) return 0;
        buffer.set(range.subarray(rangeOffset, rangeOffset + bytesRead), offset);
        return bytesRead;
      },
      close: async () => {
        if (dataEncryptionKeyPromise !== undefined) {
          void dataEncryptionKeyPromise.then((key) => key.fill(0), () => undefined);
        }
      },
    };
    return new FSDataInputStream(backend, status.getLen(), this.getStatistics());
  }

  override async create(path: Path, options: CreateOptions = {}): Promise<FSDataOutputStream> {
    this.ensureOpen();
    if (options.storagePolicy !== undefined) {
      throw new UnsupportedOperationException('WebHDFS does not support setting a storage policy during file creation; set the policy on the parent directory first');
    }
    this.getStatistics().incrementWriteOps();
    const qualifiedPath = await this.qualifyPath(path);
    const permission = this.getUfsPermission(options.permission ?? FsPermission.getFileDefault());
    const unmaskedPermission = permission.getUnmasked();
    const params: Record<string, string> = {
      overwrite: String(options.overwrite ?? true),
      ...(options.createParent === undefined ? {} : { createparent: String(options.createParent) }),
      permission: formatPermission(permission),
      ...(unmaskedPermission === undefined ? {} : { unmaskedpermission: formatPermission(unmaskedPermission) }),
      replication: String(options.replication ?? this.getDefaultReplication(qualifiedPath)),
      blocksize: String(options.blockSize ?? this.getDefaultBlockSize(qualifiedPath)),
      buffersize: String(this.#configuration.getInt('io.file.buffer.size', FileSystem.IO_FILE_BUFFER_SIZE_DEFAULT)),
    };
    const target = await this.#getDataNodeRedirect(qualifiedPath, 'CREATE', 'PUT', params);
    return new FSDataOutputStream(
      new WebHdfsOutputBackend(target, 'PUT', this.#readTimeoutMs, 'CREATE', this.#csrfHeader('PUT'),
        this.#httpAuthenticator, this.#configuredUser),
      {},
      this.getStatistics(),
    );
  }

  override async append(path: Path): Promise<FSDataOutputStream> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const qualifiedPath = await this.qualifyPath(path);
    const target = await this.#getDataNodeRedirect(qualifiedPath, 'APPEND', 'POST', {
      buffersize: String(this.#configuration.getInt('io.file.buffer.size', FileSystem.IO_FILE_BUFFER_SIZE_DEFAULT)),
    });
    return new FSDataOutputStream(
      new WebHdfsOutputBackend(target, 'POST', this.#readTimeoutMs, 'APPEND', this.#csrfHeader('POST'),
        this.#httpAuthenticator, this.#configuredUser),
      {},
      this.getStatistics(),
    );
  }

  override async rename(
    source: Path,
    destination: Path,
    options?: readonly RenameOption[],
  ): Promise<boolean> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    for (const option of options ?? []) {
      if (!isRenameOption(option)) throw new RangeError(`Invalid HDFS rename option: ${option}`);
    }
    const qualifiedSource = await this.qualifyPath(source);
    const qualifiedDestination = await this.qualifyPath(destination);
    if (options !== undefined) {
      const selected = options.length === 0 ? [RenameOption.NONE] : [...new Set(options)];
      const response = await this.#requestNameNode(qualifiedSource, 'RENAME', 'PUT', {
        destination: qualifiedDestination.toUri().path,
        renameoptions: selected.join(','),
      });
      await discardResponse(response);
      return true;
    }
    return this.#requestBoolean(qualifiedSource, 'RENAME', 'PUT', {
      destination: qualifiedDestination.toUri().path,
    });
  }

  override async renameFile(source: Path, destination: Path, overwrite = false): Promise<boolean> {
    try {
      return await this.rename(source, destination, overwrite ? [RenameOption.OVERWRITE] : []);
    } catch (error) {
      if (!overwrite && error instanceof FileAlreadyExistsException) return false;
      throw error;
    }
  }

  override async delete(path: Path, recursive = false): Promise<boolean> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    return this.#requestBoolean(await this.qualifyPath(path), 'DELETE', 'DELETE', { recursive: String(recursive) });
  }

  override async listStatus(path: Path): Promise<FileStatus[]> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const qualifiedPath = await this.qualifyPath(path);
    const response = await this.#requestNameNode(qualifiedPath, 'LISTSTATUS', 'GET');
    const json = await readJsonResponse(response);
    const envelope = requireRecord(json.FileStatuses, 'LISTSTATUS response is missing FileStatuses');
    const values = envelope.FileStatus;
    const statuses = Array.isArray(values) ? values : values === undefined ? [] : [values];
    return statuses.map((value) => {
      const fileStatus = decodeFileStatus(value, qualifiedPath, this.getUri());
      if (fileStatus.getPath().getName().length === 0) return fileStatus;
      const childPath = new Path(qualifiedPath, fileStatus.getPath().getName());
      fileStatus.setPath(childPath);
      return fileStatus;
    });
  }

  override async mkdirs(path: Path, permission = FsPermission.getDirDefault()): Promise<boolean> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    return this.#requestBoolean(await this.qualifyPath(path), 'MKDIRS', 'PUT', {
      permission: formatPermission(this.getUfsPermission(permission)),
    });
  }

  override async getFileStatus(path: Path): Promise<FileStatus> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    return this.#getFileStatus(await this.qualifyPath(path), 'GETFILESTATUS');
  }

  override async getFileLinkStatus(path: Path): Promise<FileStatus> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    return this.#getFileStatus(await this.qualifyPath(path), 'GETFILELINKSTATUS');
  }

  override async getLinkTarget(path: Path): Promise<Path> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const qualifiedPath = await this.qualifyPath(path);
    const response = await this.#requestNameNode(qualifiedPath, 'GETLINKTARGET', 'GET');
    const json = await readJsonResponse(response);
    const target = json.Path;
    if (typeof target !== 'string') throw new IOException('GETLINKTARGET response is missing Path');
    return new Path(target);
  }

  override supportsSymlinks(): boolean {
    return true;
  }

  override async createSymlink(target: Path, link: Path, createParent = false): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const qualifiedTarget = (await this.qualifyPath(target)).toUri().path;
    const response = await this.#requestNameNode(await this.qualifyPath(link), 'CREATESYMLINK', 'PUT', {
      destination: qualifiedTarget,
      createparent: String(createParent),
    });
    await discardResponse(response);
  }

  override async getContentSummary(path: Path): Promise<ContentSummary> {
    this.ensureOpen();
    this.getStatistics().incrementLargeReadOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'GETCONTENTSUMMARY', 'GET');
    const json = await readJsonResponse(response);
    const summary = requireRecord(json.ContentSummary, 'GETCONTENTSUMMARY response is missing ContentSummary');
    return new ContentSummary({
      length: numberToBigInt(summary.length, 'length'),
      fileCount: numberToBigInt(summary.fileCount, 'fileCount'),
      directoryCount: numberToBigInt(summary.directoryCount, 'directoryCount'),
      quota: numberToBigInt(summary.quota ?? -1, 'quota'),
      spaceConsumed: numberToBigInt(summary.spaceConsumed, 'spaceConsumed'),
      spaceQuota: numberToBigInt(summary.spaceQuota ?? -1, 'spaceQuota'),
      storageTypeQuotaInfos: decodeStorageTypeQuotaInfos(summary.typeQuota),
      ...(typeof summary.ecPolicy === 'string' ? { erasureCodingPolicy: summary.ecPolicy } : {}),
    });
  }

  override async getQuotaUsage(path: Path): Promise<QuotaUsage> {
    this.ensureOpen();
    this.getStatistics().incrementLargeReadOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'GETQUOTAUSAGE', 'GET');
    const json = await readJsonResponse(response);
    const usage = requireRecord(json.QuotaUsage, 'GETQUOTAUSAGE response is missing QuotaUsage');
    return new QuotaUsage({
      fileAndDirectoryCount: numberToBigInt(usage.fileAndDirectoryCount, 'fileAndDirectoryCount'),
      quota: numberToBigInt(usage.quota ?? -1, 'quota'),
      spaceConsumed: numberToBigInt(usage.spaceConsumed, 'spaceConsumed'),
      spaceQuota: numberToBigInt(usage.spaceQuota ?? -1, 'spaceQuota'),
      storageTypeQuotaInfos: decodeStorageTypeQuotaInfos(usage.typeQuota),
    });
  }

  async setQuota(
    path: Path,
    namespaceQuota: number | bigint,
    spaceQuota: number | bigint,
    storageType?: HdfsStorageType,
  ): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const normalizedNamespaceQuota = normalizeQuota(namespaceQuota, 'namespace quota');
    const normalizedSpaceQuota = normalizeQuota(spaceQuota, 'space quota');
    const qualified = await this.qualifyPath(path);
    if (storageType !== undefined) {
      const response = await this.#requestNameNode(qualified, 'SETQUOTABYSTORAGETYPE', 'PUT', {
        storagetype: hdfsStorageTypeName(storageType),
        storagespacequota: normalizedSpaceQuota.toString(),
      });
      return discardResponse(response);
    }
    const response = await this.#requestNameNode(qualified, 'SETQUOTA', 'PUT', {
      namespacequota: normalizedNamespaceQuota.toString(),
      storagespacequota: normalizedSpaceQuota.toString(),
    });
    return discardResponse(response);
  }

  override async setStoragePolicy(path: Path, policyName: string): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'SETSTORAGEPOLICY', 'PUT', {
      storagepolicy: policyName,
    });
    await discardResponse(response);
  }

  override async unsetStoragePolicy(path: Path): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'UNSETSTORAGEPOLICY', 'POST');
    await discardResponse(response);
  }

  override async satisfyStoragePolicy(path: Path): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'SATISFYSTORAGEPOLICY', 'PUT');
    await discardResponse(response);
  }

  override async getStoragePolicy(path: Path): Promise<BlockStoragePolicy> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'GETSTORAGEPOLICY', 'GET');
    const json = await readJsonResponse(response);
    return decodeWebHdfsStoragePolicy(json.BlockStoragePolicy);
  }

  override async getAllStoragePolicies(): Promise<readonly BlockStoragePolicy[]> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const response = await this.#requestNameNode(new Path('/'), 'GETALLSTORAGEPOLICY', 'GET');
    const json = await readJsonResponse(response);
    const policies = requireRecord(json.BlockStoragePolicies, 'GETALLSTORAGEPOLICY response is missing BlockStoragePolicies');
    if (!Array.isArray(policies.BlockStoragePolicy)) {
      throw new IOException('GETALLSTORAGEPOLICY response is missing BlockStoragePolicy entries');
    }
    return policies.BlockStoragePolicy.map(decodeWebHdfsStoragePolicy);
  }

  override async setErasureCodingPolicy(path: Path, policyName?: string): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'SETECPOLICY', 'PUT',
      policyName === undefined ? {} : { ecpolicy: policyName });
    await discardResponse(response);
  }

  override async unsetErasureCodingPolicy(path: Path): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'UNSETECPOLICY', 'POST');
    await discardResponse(response);
  }

  override async getErasureCodingPolicy(path: Path): Promise<HdfsErasureCodingPolicy | undefined> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'GETECPOLICY', 'GET');
    const value = await readJsonResponseValue(response);
    if (value === null) return undefined;
    const json = requireRecord(value, 'GETECPOLICY response must contain an object');
    const policy = Object.hasOwn(json, 'ECPolicy') ? json.ECPolicy : json;
    if (policy === null || policy === undefined) return undefined;
    return decodeWebHdfsErasureCodingPolicy(policy);
  }

  override async getAllErasureCodingPolicies(): Promise<readonly HdfsErasureCodingPolicy[]> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const response = await this.#requestNameNode(new Path('/'), 'GETECPOLICIES', 'GET');
    const json = await readJsonResponse(response);
    const policies = requireRecord(json.ErasureCodingPolicies, 'GETECPOLICIES response is missing ErasureCodingPolicies');
    if (!Array.isArray(policies.ErasureCodingPolicyInfo)) {
      throw new IOException('GETECPOLICIES response is missing ErasureCodingPolicyInfo');
    }
    return policies.ErasureCodingPolicyInfo.map((value) => {
      const info = requireRecord(value, 'GETECPOLICIES contains an invalid policy entry');
      return decodeWebHdfsErasureCodingPolicy(info.policy, info.state);
    });
  }

  override async getAllErasureCodingCodecs(): Promise<Readonly<Record<string, string>>> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const response = await this.#requestNameNode(new Path('/'), 'GETECCODECS', 'GET');
    const json = await readJsonResponse(response);
    const codecs = requireRecord(json.ErasureCodingCodecs, 'GETECCODECS response is missing ErasureCodingCodecs');
    const result = Object.create(null) as Record<string, string>;
    for (const [name, value] of Object.entries(codecs)) {
      if (typeof value !== 'string') throw new IOException(`GETECCODECS codec ${name} must be a string`);
      result[name] = value;
    }
    return Object.freeze(result);
  }

  async enableECPolicy(policyName: string): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(new Path('/'), 'ENABLEECPOLICY', 'PUT', {
      ecpolicy: policyName,
    });
    await discardResponse(response);
  }

  async disableECPolicy(policyName: string): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(new Path('/'), 'DISABLEECPOLICY', 'PUT', {
      ecpolicy: policyName,
    });
    await discardResponse(response);
  }

  override async enableErasureCodingPolicy(name: string): Promise<void> {
    await this.enableECPolicy(name);
  }

  override async disableErasureCodingPolicy(name: string): Promise<void> {
    await this.disableECPolicy(name);
  }

  override async getFileBlockLocations(
    path: Path,
    start: number | bigint,
    length: number | bigint,
  ): Promise<readonly FileBlockLocation[]> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'GETFILEBLOCKLOCATIONS', 'GET', {
      offset: String(start),
      length: String(length),
    });
    const json = await readJsonResponse(response);
    const envelope = requireRecord(json.BlockLocations, 'GETFILEBLOCKLOCATIONS response is missing BlockLocations');
    const values = envelope.BlockLocation;
    const locations = Array.isArray(values) ? values : values === undefined ? [] : [values];
    return locations.map((value) => {
      const entry = requireRecord(value, 'GETFILEBLOCKLOCATIONS contains an invalid block location');
      const strings = (name: string): readonly string[] | undefined => {
        const values = entry[name];
        if (values === undefined || values === null) return undefined;
        if (!Array.isArray(values) || values.some((item) => typeof item !== 'string')) {
          throw new IOException(`GETFILEBLOCKLOCATIONS contains invalid ${name}`);
        }
        return values as string[];
      };
      const hosts = strings('hosts') ?? [];
      const names = strings('names');
      const cachedHosts = strings('cachedHosts');
      const topologyPaths = strings('topologyPaths');
      const storageIds = strings('storageIds');
      const storageTypes = strings('storageTypes');
      return {
        hosts,
        offset: numberToBigInt(entry.offset, 'block offset'),
        length: numberToBigInt(entry.length, 'block length'),
        ...(names === undefined ? {} : { names }), ...(cachedHosts === undefined ? {} : { cachedHosts }),
        ...(topologyPaths === undefined ? {} : { topologyPaths }), ...(storageIds === undefined ? {} : { storageIds }),
        ...(storageTypes === undefined ? {} : { storageTypes }),
        ...(typeof entry.corrupt === 'boolean' ? { corrupt: entry.corrupt } : {}),
      };
    });
  }

  override async setPermission(path: Path, permission: FsPermission): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'SETPERMISSION', 'PUT', {
      permission: formatPermission(permission),
    });
    await discardResponse(response);
  }

  override async setOwner(path: Path, owner?: string, group?: string): Promise<void> {
    this.ensureOpen();
    if (owner === undefined && group === undefined) throw new HadoopIOException('username == null && groupname == null');
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'SETOWNER', 'PUT', {
      ...(owner === undefined ? {} : { owner }),
      ...(group === undefined ? {} : { group }),
    });
    await discardResponse(response);
  }

  override async setTimes(path: Path, modificationTime: number | bigint, accessTime: number | bigint): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'SETTIMES', 'PUT', {
      modificationtime: String(modificationTime),
      accesstime: String(accessTime),
    });
    await discardResponse(response);
  }

  override async access(path: Path, action: FsAction): Promise<void> {
    this.ensureOpen();
    if (!Number.isInteger(action) || action < FsAction.NONE || action > FsAction.ALL) {
      throw new RangeError(`Invalid HDFS access action: ${action}`);
    }
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'CHECKACCESS', 'GET', {
      fsaction: fsActionToString(action),
    });
    await discardResponse(response);
  }

  override async modifyAclEntries(path: Path, aclSpec: readonly AclEntry[]): Promise<void> {
    await this.#writeAclOperation(path, 'MODIFYACLENTRIES', aclSpec, false, true);
  }

  override async removeAclEntries(path: Path, aclSpec: readonly AclEntry[]): Promise<void> {
    await this.#writeAclOperation(path, 'REMOVEACLENTRIES', aclSpec, false, false);
  }

  override async removeDefaultAcl(path: Path): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'REMOVEDEFAULTACL', 'PUT');
    await discardResponse(response);
  }

  override async removeAcl(path: Path): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'REMOVEACL', 'PUT');
    await discardResponse(response);
  }

  override async setAcl(path: Path, aclSpec: readonly AclEntry[]): Promise<void> {
    await this.#writeAclOperation(path, 'SETACL', aclSpec, true, true);
  }

  override async getAclStatus(path: Path): Promise<AclStatus> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'GETACLSTATUS', 'GET');
    const json = await readJsonResponse(response);
    const status = requireRecord(json.AclStatus, 'GETACLSTATUS response is missing AclStatus');
    if (typeof status.owner !== 'string' || typeof status.group !== 'string'
      || typeof status.stickyBit !== 'boolean' || !Array.isArray(status.entries)) {
      throw new IOException('WebHDFS AclStatus is missing a required field');
    }
    let entries: AclEntry[];
    let permission: number | undefined;
    try {
      entries = status.entries.map((entry) => {
        if (typeof entry !== 'string') throw new IOException('WebHDFS AclStatus contains an invalid entry');
        return parseAclEntry(entry);
      });
      if (status.permission !== undefined) {
        if (typeof status.permission !== 'string') throw new IOException('WebHDFS AclStatus permission is invalid');
        permission = new FsPermission(status.permission).toShort();
      }
    } catch (error) {
      if (error instanceof IOException) throw error;
      throw new IOException('WebHDFS AclStatus contains invalid ACL metadata', { cause: error });
    }
    return {
      owner: status.owner,
      group: status.group,
      stickyBit: status.stickyBit,
      entries,
      ...(permission === undefined ? {} : { permission }),
    };
  }

  override async setXAttr(
    path: Path,
    xAttr: XAttr,
    flags: readonly XAttrSetFlagType[] = defaultXAttrSetFlags,
  ): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const validated = validateXAttr(xAttr);
    const flagNames = validateXAttrSetFlags(flags).map(formatXAttrSetFlag);
    const params: Record<string, string> = {
      'xattr.name': formatXAttrName(validated),
      flag: flagNames.join(','),
      ...(validated.value === undefined ? {} : { 'xattr.value': `0x${validated.value.toString('hex')}` }),
    };
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'SETXATTR', 'PUT', params);
    await discardResponse(response);
  }

  override async getXAttrs(path: Path, names?: readonly XAttrName[]): Promise<readonly XAttr[]> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const params: WebHdfsParameters = {
      encoding: 'hex',
      ...(names === undefined || names.length === 0 ? {} : {
        'xattr.name': names.map(formatXAttrName),
      }),
    };
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'GETXATTRS', 'GET', params);
    const json = await readJsonResponse(response);
    if (!Array.isArray(json.XAttrs)) throw new IOException('GETXATTRS response is missing XAttrs');
    return json.XAttrs.map(decodeWebHdfsXAttr);
  }

  override async listXAttrs(path: Path): Promise<readonly XAttrName[]> {
    this.ensureOpen();
    this.getStatistics().incrementReadOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'LISTXATTRS', 'GET');
    const json = await readJsonResponse(response);
    if (typeof json.XAttrNames !== 'string') throw new IOException('LISTXATTRS response is missing XAttrNames');
    let names: unknown;
    try {
      names = JSON.parse(json.XAttrNames) as unknown;
    } catch (error) {
      throw new IOException('LISTXATTRS response contains invalid XAttrNames JSON', { cause: error });
    }
    if (!Array.isArray(names)) throw new IOException('LISTXATTRS response XAttrNames must be an array');
    return names.map((name) => {
      if (typeof name !== 'string') throw new IOException('LISTXATTRS response contains an invalid XAttr name');
      return parseWebHdfsXAttrName(name);
    });
  }

  override async removeXAttr(path: Path, xAttr: XAttrName): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'REMOVEXATTR', 'PUT', {
      'xattr.name': formatXAttrName(xAttr),
    });
    await discardResponse(response);
  }

  override async setReplication(path: Path, replication: number): Promise<boolean> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    return this.#requestBoolean(await this.qualifyPath(path), 'SETREPLICATION', 'PUT', { replication: String(replication) });
  }

  override async concat(target: Path, sources: readonly Path[]): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const qualifiedSources = await Promise.all(sources.map(async (source) => (await this.qualifyPath(source)).toUri().path));
    const response = await this.#requestNameNode(await this.qualifyPath(target), 'CONCAT', 'POST', { sources: qualifiedSources.join(',') });
    await discardResponse(response);
  }

  override async truncate(path: Path, newLength: number | bigint): Promise<boolean> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const response = await this.#requestNameNode(await this.qualifyPath(path), 'TRUNCATE', 'POST', {
      newlength: String(newLength),
    });
    const json = await readJsonResponse(response);
    return booleanField(json, 'TRUNCATE');
  }

  override async close(): Promise<void> {
    this.#closed = true;
  }

  async #getFileStatus(path: Path, operation: string): Promise<FileStatus> {
    const response = await this.#requestNameNode(path, operation, 'GET');
    const json = await readJsonResponse(response);
    return decodeFileStatus(json.FileStatus, path, this.getUri());
  }

  async #requestBoolean(
    path: Path,
    operation: string,
    method: string,
    params: Readonly<Record<string, string>> = {},
  ): Promise<boolean> {
    const response = await this.#requestNameNode(path, operation, method, params);
    return booleanField(await readJsonResponse(response), operation);
  }

  async #getKeyProviderUri(): Promise<string> {
    this.#keyProviderUriPromise ??= this.#discoverKeyProviderUri().catch((error: unknown) => {
      this.#keyProviderUriPromise = undefined;
      throw error;
    });
    const keyProviderUri = await this.#keyProviderUriPromise;
    if (keyProviderUri === undefined) {
      throw new IOException('Encrypted WebHDFS files require hadoop.security.key.provider.path or a NameNode KMS URI');
    }
    return keyProviderUri;
  }

  async #discoverKeyProviderUri(): Promise<string | undefined> {
    const configuredUri = this.#configuration.getTrimmed('hadoop.security.key.provider.path');
    if (this.#configuration.getBoolean('dfs.client.ignore.namenode.default.kms.uri', false)) {
      return configuredUri;
    }
    const defaults = await this.#loadServerDefaults();
    const serverUri = defaults.keyProviderUri?.trim() ?? '';
    return serverUri.length > 0 ? serverUri : configuredUri;
  }

  async #loadServerDefaults(): Promise<HdfsServerDefaults> {
    const response = await this.#requestNameNode(new Path('/'), 'GETSERVERDEFAULTS', 'GET');
    return decodeWebHdfsServerDefaults(await readJsonResponse(response));
  }

  async #decryptDataEncryptionKey(info: HdfsFileEncryptionInfo): Promise<Buffer> {
    return decryptHdfsDataEncryptionKey(info, await this.#getKeyProviderUri(), this.#configuration, this.#effectiveUser);
  }

  async #writeAclOperation(
    path: Path,
    operation: 'MODIFYACLENTRIES' | 'REMOVEACLENTRIES' | 'SETACL',
    aclSpec: readonly AclEntry[],
    requireBaseEntries: boolean,
    requirePermissions: boolean,
  ): Promise<void> {
    this.ensureOpen();
    this.getStatistics().incrementWriteOps();
    const validated = validateAclEntries(aclSpec, requireBaseEntries, requirePermissions);
    const response = await this.#requestNameNode(await this.qualifyPath(path), operation, 'PUT', {
      aclspec: validated.map(formatAclEntry).join(','),
    });
    await discardResponse(response);
  }

  async #requestNameNode(
    path: Path,
    operation: string,
    method: string,
    params: WebHdfsParameters = {},
  ): Promise<Response> {
    this.ensureOpen();
    const requireAuthentication = operation === 'GETDELEGATIONTOKEN' || operation === 'RENEWDELEGATIONTOKEN'
      || operation === 'CANCELDELEGATIONTOKEN' || operation === 'GETFILECHECKSUM';
    const token = requireAuthentication ? undefined : await getWebHdfsDelegationToken(
      this.#endpoints, this.#scheme, this.#tokenNameservice, this.#configuration,
    );
    if (token !== undefined) {
      const realm = token.owner.match(/@([^@/]+)$/)?.[1];
      this.#setEffectiveUser(createHadoopUserNameMapper(this.#configuration, true, realm)(token.owner));
    }
    let retries = 0;
    let failovers = 0;
    while (true) {
      const endpointIndex = this.#currentEndpointIndex;
      const generation = this.#failoverGeneration;
      const endpoint = this.#endpoints[endpointIndex];
      if (endpoint === undefined) throw new IOException('WebHDFS has no NameNode HTTP endpoints');
      const url = createWebHdfsUrl(endpoint, path, operation, params,
        this.#httpAuthenticator === undefined && token === undefined ? this.#effectiveUser : undefined);
      if (token !== undefined) url.searchParams.set('delegation', token.encoded);
      let response: Response;
      try {
        response = await this.#fetch(url, { method, redirect: 'manual' });
      } catch (error) {
        if (error instanceof HadoopKerberosHttpAuthenticationException) throw error;
        const disposition = this.#isHa ? 'failover' : 'retry';
        if (!this.#retryEnabled || !this.#canRetry(retries, failovers, disposition)) {
          throw asWebHdfsIOException(error, `WebHDFS ${operation} request failed`);
        }
        retries += 1;
        if (disposition === 'failover') {
          failovers += 1;
          await delay(calculateRetryDelay(this.#retrySleepBaseMs, failovers - 1, this.#retrySleepMaxMs));
          this.#performFailover(endpointIndex, generation);
        } else {
          await delay(this.#retryDelay(retries - 1) ?? 0);
        }
        continue;
      }

      if (response.status < 400) return response;
      const error = await decodeWebHdfsError(response);
      const disposition = getHttpRetryDisposition(error, this.#isHa);
      if (disposition === undefined
        || (disposition === 'failover' && !this.#isHa)
        || !this.#canRetry(retries, failovers, disposition)) throw error;
      retries += 1;
      if (disposition === 'failover') {
        failovers += 1;
        await delay(calculateRetryDelay(this.#retrySleepBaseMs, failovers - 1, this.#retrySleepMaxMs));
        this.#performFailover(endpointIndex, generation);
      } else {
        await delay(this.#retryDelay(retries - 1) ?? 0);
      }
    }
  }

  async #getDataNodeRedirect(
    path: Path,
    operation: string,
    method: string,
    params: Readonly<Record<string, string>>,
  ): Promise<URL> {
    const response = await this.#requestNameNode(path, operation, method, params);
    let location = response.headers.get('location');
    if (location === null && response.status === 200) {
      const json = await readJsonResponse(response);
      location = typeof json.Location === 'string' ? json.Location : null;
    }
    if (location === null) {
      throw new IOException(`WebHDFS ${operation} response did not include a DataNode redirect`);
    }
    const target = new URL(location);
    if (target.protocol !== `${this.#transportScheme}:`) {
      throw new IOException(`WebHDFS ${operation} redirect changed transport scheme to ${target.protocol}`);
    }
    return target;
  }

  async #readRange(path: Path, offset: bigint, length: number): Promise<WebHdfsReadRange> {
    const excludedDataNodes: string[] = [];
    let retries = 0;
    let failovers = 0;
    while (true) {
      const response = await this.#requestNameNode(path, 'OPEN', 'GET', {
        buffersize: String(Math.max(1, this.#configuration.getInt('io.file.buffer.size', FileSystem.IO_FILE_BUFFER_SIZE_DEFAULT))),
        offset: String(offset),
        length: String(length),
        ...(excludedDataNodes.length === 0 ? {} : { excludeDatanodes: excludedDataNodes.join(',') }),
      });
      const fileEncryptionInfo = await readEncryptionHeader(response);
      const endpointIndex = this.#currentEndpointIndex;
      const generation = this.#failoverGeneration;
      const location = response.headers.get('location');
      const target = location === null ? undefined : new URL(location);
      if (target !== undefined && target.protocol !== `${this.#transportScheme}:`) {
        throw new IOException(`WebHDFS OPEN redirect changed transport scheme to ${target.protocol}`);
      }
      try {
        const dataResponse = target === undefined ? response : await this.#fetch(target, { method: 'GET', redirect: 'manual' });
        if (dataResponse.status >= 400) throw await decodeWebHdfsError(dataResponse);
        if (dataResponse.status >= 300 && dataResponse.status < 400) {
          await discardResponse(dataResponse);
          throw new IOException(`Unexpected WebHDFS DataNode redirect: ${dataResponse.status}`);
        }
        const dataNodeEncryption = target === undefined ? undefined : await readEncryptionHeader(dataResponse);
        if (fileEncryptionInfo !== undefined && dataNodeEncryption !== undefined
          && !sameHdfsFileEncryptionInfo(fileEncryptionInfo, dataNodeEncryption)) {
          await discardResponse(dataResponse);
          throw new IOException(`WebHDFS returned inconsistent encryption metadata for ${path}`);
        }
        const encryption = dataNodeEncryption ?? fileEncryptionInfo;
        return {
          bytes: await readRangeBody(dataResponse, length),
          ...(encryption === undefined ? {} : { fileEncryptionInfo: encryption }),
        };
      } catch (error) {
        if (error instanceof AccessControlException || error instanceof HadoopKerberosHttpAuthenticationException) throw error;
        let disposition = getHttpRetryDisposition(asWebHdfsIOException(error, 'WebHDFS DataNode read failed'), this.#isHa);
        if (disposition === undefined) {
          if (error instanceof FileNotFoundException || error instanceof WebHdfsRemoteException) throw error;
          disposition = this.#isHa ? 'failover' : 'retry';
        }
        if ((disposition === 'failover' && !this.#isHa)
          || !this.#canRetry(retries, failovers, disposition)) throw error;
        retries += 1;
        if (target !== undefined) excludedDataNodes.push(target.host);
        if (disposition === 'failover') {
          failovers += 1;
          await delay(calculateRetryDelay(this.#retrySleepBaseMs, failovers - 1, this.#retrySleepMaxMs));
          this.#performFailover(endpointIndex, generation);
        } else {
          await delay(this.#retryDelay(retries - 1) ?? 0);
        }
      }
    }
  }

  async #fetch(url: URL, options: RequestInit): Promise<Response> {
    const method = (options.method ?? 'GET').toUpperCase();
    const headers = new Headers(options.headers);
    headers.set('X-Hadoop-Accept-EZ', 'true');
    const csrf = this.#csrfHeader(method);
    if (csrf !== undefined) headers.set(csrf.name, csrf.value);
    const body = options.body ?? ((method === 'PUT' || method === 'POST') ? new Uint8Array(0) : undefined);
    const controller = new AbortController();
    let connectTimer: NodeJS.Timeout | undefined;
    if (this.#connectTimeoutMs > 0) {
      connectTimer = setTimeout(() => {
        controller.abort(new IOException(`WebHDFS connection timed out after ${this.#connectTimeoutMs} ms`));
      }, this.#connectTimeoutMs);
    }
    let response: Response;
    try {
      const request: RequestInit = {
        ...options,
        headers,
        ...(body === undefined ? {} : { body }),
        signal: controller.signal,
      };
      response = await fetchWebHdfs(url, request, this.#httpAuthenticator, this.#configuredUser);
      if (this.#httpAuthenticator !== undefined && this.#configuredUser === undefined && !url.searchParams.has('delegation')) {
        const user = this.#httpAuthenticator.getUser(url);
        if (user !== undefined) this.#setEffectiveUser(user);
      }
    } catch (error) {
      if (connectTimer !== undefined) clearTimeout(connectTimer);
      if (error instanceof HadoopKerberosHttpAuthenticationException) throw error;
      throw asWebHdfsIOException(error, `Could not connect to WebHDFS endpoint ${url.host}`);
    }
    if (connectTimer !== undefined) clearTimeout(connectTimer);
    if (response.status >= 300 && response.status < 400 && response.headers.has('location')) {
      await response.body?.cancel();
      return new Response(null, { status: response.status, statusText: response.statusText, headers: response.headers });
    }
    return addReadTimeout(response, controller, this.#readTimeoutMs, url.host);
  }

  #setEffectiveUser(user: string): void {
    if (user === this.#effectiveUser) return;
    const home = this.getHomeDirectory();
    const useHome = this.getWorkingDirectory().equals(home);
    this.#effectiveUser = user;
    if (useHome) this.setWorkingDirectory(this.getHomeDirectory());
  }

  #csrfHeader(method: string): { name: string; value: string } | undefined {
    if (!this.#configuration.getBoolean('dfs.webhdfs.rest-csrf.enabled', false)) return undefined;
    const ignored = (this.#configuration.getTrimmed('dfs.webhdfs.rest-csrf.methods-to-ignore') ?? 'GET,OPTIONS,HEAD,TRACE')
      .split(',')
      .map((item) => item.trim().toUpperCase());
    if (ignored.includes(method)) return undefined;
    return {
      name: this.#configuration.getTrimmed('dfs.webhdfs.rest-csrf.custom-header', 'X-XSRF-HEADER'),
      value: '""',
    };
  }

  #canRetry(retries: number, failovers: number, disposition: 'retry' | 'failover'): boolean {
    if (!this.#retryEnabled) return false;
    if (!this.#isHa) return this.#retryDelay(retries) !== undefined;
    return retries - failovers <= this.#maximumRetries
      && (disposition !== 'failover' || failovers < this.#maximumFailovers);
  }

  #retryDelay(retry: number): number | undefined {
    if (this.#isHa) return calculateRetryDelay(this.#retrySleepBaseMs, retry, this.#retrySleepMaxMs);
    let remaining = retry;
    for (const entry of this.#retryPolicySpec) {
      if (remaining < entry.retries) {
        return Math.round(entry.sleepMs * (Math.random() + 0.5));
      }
      remaining -= entry.retries;
    }
    return undefined;
  }

  #performFailover(failedEndpointIndex: number, expectedGeneration: number): void {
    if (!this.#isHa || this.#failoverGeneration !== expectedGeneration || this.#currentEndpointIndex !== failedEndpointIndex) return;
    this.#currentEndpointIndex = (failedEndpointIndex + 1) % this.#endpoints.length;
    this.#failoverGeneration += 1;
  }

  ensureOpen(): void {
    if (this.#closed) throw new HadoopIOException('WebHDFS filesystem is closed');
  }
}

class WebHdfsOutputBackend implements FSDataOutputBackend {
  readonly #stream = new PassThrough({ highWaterMark: 64 * 1024 });
  readonly #response: Promise<void>;
  readonly #abortController = new AbortController();
  readonly #timeoutMs: number;
  #timer: NodeJS.Timeout | undefined;
  #position = 0n;
  #closed = false;
  #failure: HadoopIOException | undefined;

  constructor(
    url: URL,
    method: 'PUT' | 'POST',
    timeoutMs: number,
    operation: string,
    csrfHeader?: { readonly name: string; readonly value: string },
    authenticator?: HadoopKerberosHttpAuthenticator,
    effectiveUser?: string,
  ) {
    this.#timeoutMs = timeoutMs;
    const body = Readable.toWeb(this.#stream) as ReadableStream<Uint8Array>;
    this.#response = fetchWebHdfs(url, {
      method,
      body,
      redirect: 'manual',
      signal: this.#abortController.signal,
      headers: {
        'Content-Type': 'application/octet-stream',
        ...(csrfHeader === undefined ? {} : { [csrfHeader.name]: csrfHeader.value }),
      },
      duplex: 'half',
    } as RequestInit & { duplex: 'half' }, authenticator, effectiveUser)
      .then(async (response) => {
        if (response.status >= 400) throw await decodeWebHdfsError(response);
        if (response.status < 200 || response.status >= 300) {
          throw new IOException(`WebHDFS ${operation} DataNode request returned HTTP ${response.status}`);
        }
        await response.arrayBuffer();
      })
      .catch((error: unknown) => {
        const ioError = asWebHdfsIOException(error, `WebHDFS ${operation} write failed`);
        this.#failure = ioError;
        this.#stream.destroy(ioError);
        throw ioError;
      });
    void this.#response.catch(() => {});
    this.#stream.on('error', () => {});
  }

  getPos(): bigint {
    return this.#position;
  }

  async write(data: Uint8Array | string, offset = 0, length?: number): Promise<void> {
    if (this.#closed) throw new IOException('WebHDFS output stream is closed');
    this.throwIfFailed();
    const bytes = typeof data === 'string' ? Buffer.from(data, 'utf8') : data;
    const count = length ?? bytes.byteLength - offset;
    if (!Number.isInteger(offset) || !Number.isInteger(count) || offset < 0 || count < 0 || offset + count > bytes.byteLength) {
      throw new RangeError('Invalid WebHDFS write buffer range');
    }
    if (count === 0) return;
    if (!this.#stream.write(Buffer.from(bytes.subarray(offset, offset + count)))) {
      // The limit is for a stalled server. The caller may take any time between two writes.
      this.#armTimeout();
      try { await once(this.#stream, 'drain'); } finally { this.#clearTimeout(); }
    }
    this.throwIfFailed();
    this.#position += BigInt(count);
  }

  async flush(): Promise<void> {
    if (this.#closed) throw new IOException('WebHDFS output stream is closed');
    this.throwIfFailed();
  }

  async hflush(): Promise<void> {
    await this.flush();
  }

  async hsync(flags: Iterable<HdfsSyncFlag> = []): Promise<void> {
    if (hdfsSyncFlags(flags).size > 0) {
      throw new UnsupportedOperationException('WebHDFS output streams do not support HDFS sync flags');
    }
    await this.flush();
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#armTimeout();
    this.#stream.end();
    try {
      await this.#response;
    } finally {
      this.#clearTimeout();
    }
  }

  async abort(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#clearTimeout();
    this.#abortController.abort(new IOException('WebHDFS output stream was aborted'));
    this.#stream.destroy();
    await this.#response.catch(() => {});
  }

  #armTimeout(): void {
    this.#clearTimeout();
    if (this.#timeoutMs > 0) {
      this.#timer = setTimeout(() => {
        this.#abortController.abort(new IOException(`WebHDFS DataNode request timed out after ${this.#timeoutMs} ms`));
      }, this.#timeoutMs);
    }
  }

  #clearTimeout(): void {
    if (this.#timer !== undefined) clearTimeout(this.#timer);
    this.#timer = undefined;
  }

  private throwIfFailed(): void {
    if (this.#failure !== undefined) throw this.#failure;
  }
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

function resolveWebHdfsEndpoints(
  uri: HadoopUri,
  configuration: HdfsConfiguration,
  protocol: 'http' | 'https',
): { endpoints: readonly WebHdfsEndpoint[]; isHa: boolean } {
  const authority = uri.authority;
  const addressKey = protocol === 'http' ? 'dfs.namenode.http-address' : 'dfs.namenode.https-address';
  const defaultPort = configuration.getInt(protocol === 'http' ? 'dfs.namenode.http-port' : 'dfs.namenode.https-port', protocol === 'http' ? 9870 : 9871);
  const rawHaNodes = authority === undefined ? undefined : configuration.getTrimmed(`dfs.ha.namenodes.${authority}`);
  const nameservices = (configuration.getTrimmed('dfs.nameservices') ?? '')
    .split(',')
    .map((nameservice) => nameservice.trim())
    .filter((nameservice) => nameservice.length > 0);
  const isNameservice = authority !== undefined && nameservices.includes(authority);

  if (rawHaNodes !== undefined && rawHaNodes.length > 0) {
    const nodeIds = rawHaNodes.split(',').map((nodeId) => nodeId.trim());
    if (nodeIds.length === 0 || nodeIds.some((nodeId) => nodeId.length === 0) || new Set(nodeIds).size !== nodeIds.length) {
      throw new HadoopIOException(`HDFS HA nameservice ${authority} has invalid NameNode IDs`);
    }
    const endpoints = nodeIds.map((nodeId) => {
      const address = configuration.getTrimmed(`${addressKey}.${authority}.${nodeId}`);
      if (address === undefined || address.length === 0) {
        throw new HadoopIOException(`HDFS HA NameNode ${authority}.${nodeId} has no ${protocol.toUpperCase()} address`);
      }
      return parseWebHdfsEndpoint(address, protocol, defaultPort);
    });
    return { endpoints, isHa: true };
  }

  const configuredAddress = authority === undefined || authority.length === 0
    ? configuration.getTrimmed(addressKey)
    : configuration.getTrimmed(`${addressKey}.${authority}`);
  const address = configuredAddress ?? (authority === undefined || authority.length === 0 ? undefined : authority);
  if (address === undefined || address.length === 0) {
    throw new HadoopIOException(`WebHDFS URI ${uri} does not identify a NameNode HTTP address`);
  }
  if (isNameservice && configuredAddress === undefined) {
    throw new HadoopIOException(`HDFS nameservice ${authority} has no configured ${protocol.toUpperCase()} address`);
  }
  return { endpoints: [parseWebHdfsEndpoint(address, protocol, defaultPort)], isHa: false };
}

function parseWebHdfsEndpoint(address: string, protocol: 'http' | 'https', defaultPort: number): WebHdfsEndpoint {
  let parsed: URL;
  try {
    parsed = new URL(`${protocol}://${address}`);
  } catch (error) {
    throw new HadoopIOException(`Invalid WebHDFS NameNode address: ${address}`, { cause: error });
  }
  if (parsed.username.length > 0 || parsed.password.length > 0 || parsed.pathname !== '/' || parsed.search.length > 0) {
    throw new HadoopIOException(`Invalid WebHDFS NameNode address: ${address}`);
  }
  const port = parsed.port.length === 0 ? defaultPort : Number(parsed.port);
  if (parsed.hostname.length === 0 || !Number.isInteger(port) || port < 1 || port > 0xffff) {
    throw new HadoopIOException(`Invalid WebHDFS NameNode endpoint: ${address}`);
  }
  parsed.port = String(port);
  return { baseUrl: parsed.origin };
}

function addReadTimeout(response: Response, controller: AbortController, timeoutMs: number, host: string): Response {
  if (timeoutMs === 0 || response.body === null) return response;
  const reader = response.body.getReader();
  let timer: NodeJS.Timeout | undefined;
  let canceled = false;
  const body = new ReadableStream<Uint8Array>({
    async pull(streamController) {
      timer = setTimeout(() => {
        const error = new IOException(`WebHDFS read from ${host} timed out after ${timeoutMs} ms`);
        controller.abort(error);
        // A custom transport can return a body that ignores the request signal.
        void reader.cancel(error).catch(() => {});
      }, timeoutMs);
      try {
        const result = await reader.read();
        if (canceled) return;
        controller.signal.throwIfAborted();
        if (!result.done) return streamController.enqueue(result.value);
        streamController.close();
      } catch (error) {
        if (canceled) return;
        streamController.error(controller.signal.aborted ? controller.signal.reason : error);
      } finally {
        clearTimeout(timer);
      }
      reader.releaseLock();
    },
    cancel(reason) {
      canceled = true;
      clearTimeout(timer);
      const cleanup = reader.cancel(reason);
      reader.releaseLock();
      return cleanup;
    },
  }, { highWaterMark: 0 });
  return new Response(body, {
    status: response.status,
    statusText: response.statusText,
    headers: response.headers,
  });
}

function fetchWebHdfs(
  url: URL, options: RequestInit, authenticator?: HadoopKerberosHttpAuthenticator, effectiveUser?: string,
): Promise<Response> {
  return authenticator === undefined || url.searchParams.has('delegation')
    ? fetch(url, options)
    : authenticator.fetch(url, options, effectiveUser, 'doas');
}

function createWebHdfsUrl(
  endpoint: WebHdfsEndpoint,
  path: Path,
  operation: string,
  params: WebHdfsParameters,
  user: string | undefined,
): URL {
  const url = new URL(endpoint.baseUrl);
  url.pathname = `/webhdfs/v1${path.toUri().getRawPath()}`;
  url.search = '';
  url.searchParams.set('op', operation);
  for (const [name, value] of Object.entries(params)) {
    if (Array.isArray(value)) {
      for (const entry of value) url.searchParams.append(name, entry);
    } else {
      url.searchParams.set(name, value as string);
    }
  }
  if (user !== undefined) url.searchParams.set('user.name', user);
  return url;
}

function decodeTrashRootStatus(value: unknown, fileSystem: FileSystem): FileStatus {
  const status = requireRecord(value, 'GETTRASHROOTS contains an invalid FileStatus');
  if (typeof status.path !== 'string' || status.path.length === 0) {
    throw new IOException('GETTRASHROOTS FileStatus is missing path');
  }
  const directory = status.isdir === true;
  return new FileStatus({
    path: fileSystem.makeQualified(new Path(status.path)),
    length: numberToBigInt(status.length ?? 0, 'length'),
    directory,
    replication: Number(numberToBigInt(status.block_replication ?? 0, 'block_replication')),
    blockSize: numberToBigInt(status.blocksize ?? 256, 'blocksize'),
    modificationTime: numberToBigInt(status.modification_time ?? 0, 'modification_time'),
    accessTime: numberToBigInt(status.access_time ?? 0, 'access_time'),
    ...(typeof status.permission === 'string' ? { permission: new FsPermission(status.permission) } : {}),
    owner: typeof status.owner === 'string' ? status.owner : '',
    group: typeof status.group === 'string' ? status.group : '',
    ...(typeof status.symlink === 'string' ? { symlink: new Path(status.symlink) } : {}),
  });
}

function decodeFileStatus(value: unknown, path: Path, uri: HadoopUri): FileStatus {
  const status = requireRecord(value, 'WebHDFS FileStatus is invalid') as WebHdfsFileStatusValue;
  const type = typeof status.type === 'string' ? status.type.toUpperCase() : 'FILE';
  const pathSuffix = typeof status.pathSuffix === 'string' ? status.pathSuffix : '';
  const resultPath = pathSuffix.length === 0 ? path : new Path(path, pathSuffix);
  let symlink: Path | undefined;
  if (type === 'SYMLINK') {
    if (typeof status.symlink !== 'string') throw new IOException('WebHDFS symlink status is missing symlink target');
    symlink = new Path(status.symlink);
  }
  return new FileStatus({
    path: new Path(uri.scheme ?? 'webhdfs', uri.authority ?? '', resultPath.toUri().path),
    length: numberToBigInt(status.length ?? 0, 'length'),
    fileId: numberToBigInt(status.fileId ?? 0, 'fileId'),
    directory: type === 'DIRECTORY',
    replication: status.replication ?? (type === 'DIRECTORY' ? 0 : 1),
    blockSize: numberToBigInt(status.blockSize ?? 0, 'blockSize'),
    modificationTime: numberToBigInt(status.modificationTime ?? 0, 'modificationTime'),
    accessTime: numberToBigInt(status.accessTime ?? 0, 'accessTime'),
    permission: typeof status.permission === 'string'
      ? new FsPermission(status.permission)
      : type === 'DIRECTORY' ? FsPermission.getDirDefault() : FsPermission.getFileDefault(),
    owner: status.owner ?? '',
    group: status.group ?? '',
    ...(symlink === undefined ? {} : { symlink }),
    hasAcl: status.aclBit ?? false,
    encrypted: status.encBit ?? false,
    erasureCoded: status.ecBit ?? false,
    snapshotEnabled: status.snapshotEnabled ?? false,
  });
}

function decodeWebHdfsSnapshotListing(
  json: Record<string, unknown>,
  uri: HadoopUri,
): HdfsSnapshotListingEntry[] {
  if (!Array.isArray(json.SnapshotList)) throw new IOException('GETSNAPSHOTLIST response is missing SnapshotList');
  return json.SnapshotList.map((value) => {
    const entry = requireRecord(value, 'GETSNAPSHOTLIST contains an invalid entry');
    if (typeof entry.fullPath !== 'string') throw new IOException('GETSNAPSHOTLIST entry is missing fullPath');
    if (typeof entry.deletionStatus !== 'string') throw new IOException('GETSNAPSHOTLIST entry is missing deletionStatus');
    const deletionStatus = entry.deletionStatus.toUpperCase();
    if (deletionStatus !== 'ACTIVE' && deletionStatus !== 'DELETED') {
      throw new IOException(`GETSNAPSHOTLIST entry has an unknown deletionStatus: ${entry.deletionStatus}`);
    }
    const parentPath = decodeWebHdfsSnapshotParentPath(entry.fullPath);
    const snapshotDirectory = new Path(parentPath, '.snapshot');
    return {
      status: decodeFileStatus(entry.dirStatus, snapshotDirectory, uri),
      snapshotId: decodeWebHdfsNonNegativeInteger(entry.snapshotID, 'snapshotID'),
      parentPath,
      isDeleted: deletionStatus === 'DELETED',
    };
  });
}

function decodeWebHdfsSnapshotDiffReport(json: Record<string, unknown>): HdfsSnapshotDiffReport {
  const report = requireRecord(json.SnapshotDiffReport, 'GETSNAPSHOTDIFF response is missing SnapshotDiffReport');
  if (typeof report.snapshotRoot !== 'string' || typeof report.fromSnapshot !== 'string'
    || typeof report.toSnapshot !== 'string' || !Array.isArray(report.diffList)) {
    throw new IOException('GETSNAPSHOTDIFF response is missing report fields');
  }
  const entries = report.diffList.map((value): HdfsSnapshotDiffEntry => {
    const entry = requireRecord(value, 'GETSNAPSHOTDIFF contains an invalid entry');
    const types: readonly HdfsSnapshotDiffType[] = ['CREATE', 'MODIFY', 'DELETE', 'RENAME'];
    const type = types.find((candidate) => candidate === entry.type);
    if (type === undefined || typeof entry.sourcePath !== 'string'
      || (type === 'RENAME' && typeof entry.targetPath !== 'string')) {
      throw new IOException('GETSNAPSHOTDIFF contains an invalid diff entry');
    }
    return {
      type, sourcePath: Buffer.from(entry.sourcePath, 'utf8'),
      ...(typeof entry.targetPath === 'string' ? { targetPath: Buffer.from(entry.targetPath, 'utf8') } : {}),
    };
  });
  return { snapshotRoot: report.snapshotRoot, fromSnapshot: report.fromSnapshot, toSnapshot: report.toSnapshot, entries };
}

function decodeWebHdfsSnapshotDiffListing(json: Record<string, unknown>): HdfsSnapshotDiffListing {
  const report = requireRecord(json.SnapshotDiffReportListing, 'GETSNAPSHOTDIFFLISTING response is missing its listing');
  if (typeof report.lastPath !== 'string' || typeof report.isFromEarlier !== 'boolean'
    || !Array.isArray(report.modifyList) || !Array.isArray(report.createList) || !Array.isArray(report.deleteList)) {
    throw new IOException('GETSNAPSHOTDIFFLISTING response is missing listing fields');
  }
  const index = numberToSafeInteger(report.lastIndex, 'lastIndex');
  if (index < -1 || index > 0x7fffffff) throw new IOException('Invalid WebHDFS snapshot diff cursor');
  const decodeEntry = (value: unknown): HdfsSnapshotDiffListingEntry => {
    const entry = requireRecord(value, 'GETSNAPSHOTDIFFLISTING contains an invalid entry');
    if (typeof entry.sourcePath !== 'string' || typeof entry.isReference !== 'boolean') {
      throw new IOException('GETSNAPSHOTDIFFLISTING contains an invalid diff entry');
    }
    const dirId = numberToBigInt(entry.dirId, 'dirId');
    const fileId = numberToBigInt(entry.fileId, 'fileId');
    if (dirId < 0n || fileId < 0n || dirId > 0xffffffffffffffffn || fileId > 0xffffffffffffffffn) {
      throw new IOException('Invalid WebHDFS snapshot diff inode ID');
    }
    return {
      dirId, fileId, isReference: entry.isReference, sourcePath: Buffer.from(entry.sourcePath, 'utf8'),
      ...(typeof entry.targetPath === 'string' ? { targetPath: Buffer.from(entry.targetPath, 'utf8') } : {}),
    };
  };
  return {
    modified: report.modifyList.map(decodeEntry), created: report.createList.map(decodeEntry),
    deleted: report.deleteList.map(decodeEntry), isFromEarlier: report.isFromEarlier,
    cursor: { startPath: Buffer.from(report.lastPath, 'utf8'), index },
  };
}

function decodeWebHdfsSnapshottableDirectoryListing(
  json: Record<string, unknown>,
  uri: HadoopUri,
): HdfsSnapshottableDirectoryListingEntry[] {
  if (!Array.isArray(json.SnapshottableDirectoryList)) {
    throw new IOException('GETSNAPSHOTTABLEDIRECTORYLIST response is missing SnapshottableDirectoryList');
  }
  return json.SnapshottableDirectoryList.map((value) => {
    const entry = requireRecord(value, 'GETSNAPSHOTTABLEDIRECTORYLIST contains an invalid entry');
    if (typeof entry.parentFullPath !== 'string') {
      throw new IOException('GETSNAPSHOTTABLEDIRECTORYLIST entry is missing parentFullPath');
    }
    const parentPath = new Path(entry.parentFullPath || '/');
    return {
      status: decodeFileStatus(entry.dirStatus, parentPath, uri),
      snapshotQuota: decodeWebHdfsNonNegativeInteger(entry.snapshotQuota, 'snapshotQuota'),
      snapshotNumber: decodeWebHdfsNonNegativeInteger(entry.snapshotNumber, 'snapshotNumber'),
      parentPath,
    };
  });
}

function decodeWebHdfsSnapshotParentPath(fullPath: string): Path {
  const snapshotDirectoryIndex = fullPath.indexOf('.snapshot');
  const parentPath = snapshotDirectoryIndex < 0
    ? fullPath
    : fullPath.slice(0, Math.max(0, snapshotDirectoryIndex - 1));
  return new Path(parentPath.length === 0 ? '/' : parentPath);
}

function decodeWebHdfsNonNegativeInteger(value: unknown, name: string): number {
  const integer = numberToBigInt(value, name);
  if (integer < 0n || integer > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new IOException(`WebHDFS ${name} is outside the supported non-negative safe integer range`);
  }
  return Number(integer);
}

function decodeWebHdfsServerDefaults(json: Record<string, unknown>): HdfsServerDefaults {
  const defaults = requireRecord(json.FsServerDefaults ?? json.ServerDefaults, 'GETSERVERDEFAULTS response is missing FsServerDefaults');
  const blockSize = numberToBigInt(defaults.blockSize, 'blockSize');
  const bytesPerChecksum = numberToSafeInteger(defaults.bytesPerChecksum, 'bytesPerChecksum');
  const writePacketSize = numberToSafeInteger(defaults.writePacketSize, 'writePacketSize');
  const replication = numberToSafeInteger(defaults.replication, 'replication');
  const fileBufferSize = numberToSafeInteger(defaults.fileBufferSize, 'fileBufferSize');
  if (blockSize <= 0n || bytesPerChecksum <= 0 || writePacketSize <= 0 || replication <= 0 || fileBufferSize <= 0) {
    throw new IOException('GETSERVERDEFAULTS response contains a zero or negative required setting');
  }
  const checksumValue = numberToSafeInteger(defaults.checksumType, 'checksumType');
  let checksumType: ChecksumType;
  switch (checksumValue) {
    case ChecksumType.NULL:
    case ChecksumType.CRC32:
    case ChecksumType.CRC32C:
      checksumType = checksumValue;
      break;
    default:
      throw new IOException(`GETSERVERDEFAULTS response contains an unknown checksum type: ${checksumValue}`);
  }
  const keyProviderUri = defaults.keyProviderUri;
  if (keyProviderUri !== undefined && typeof keyProviderUri !== 'string') {
    throw new IOException('GETSERVERDEFAULTS keyProviderUri must be a string');
  }
  return {
    blockSize,
    bytesPerChecksum,
    writePacketSize,
    replication,
    fileBufferSize,
    encryptDataTransfer: decodeWebHdfsBoolean(defaults.encryptDataTransfer, 'encryptDataTransfer'),
    trashInterval: numberToBigInt(defaults.trashInterval ?? 0, 'trashInterval'),
    checksumType,
    ...(keyProviderUri === undefined ? {} : { keyProviderUri }),
    policyId: numberToSafeInteger(defaults.policyId ?? defaults.defaultStoragePolicyId ?? 0, 'policyId'),
    snapshotTrashRootEnabled: defaults.snapshotTrashRootEnabled === undefined
      ? false
      : decodeWebHdfsBoolean(defaults.snapshotTrashRootEnabled, 'snapshotTrashRootEnabled'),
  };
}

function decodeWebHdfsBoolean(value: unknown, name: string): boolean {
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string') {
    if (value.toLowerCase() === 'true') return true;
    if (value.toLowerCase() === 'false') return false;
  }
  throw new IOException(`GETSERVERDEFAULTS ${name} is not a boolean`);
}

function numberToSafeInteger(value: unknown, name: string): number {
  if (typeof value === 'number' && Number.isSafeInteger(value)) return value;
  if (typeof value === 'string' && /^-?\d+$/.test(value)) {
    const number = Number(value);
    if (Number.isSafeInteger(number)) return number;
  }
  throw new IOException(`GETSERVERDEFAULTS ${name} is not a safe integer`);
}

async function readEncryptionHeader(response: Response): Promise<HdfsFileEncryptionInfo | undefined> {
  const header = response.headers.get('x-hadoop-feinfo');
  if (header === null) return undefined;
  try {
    return decodeHdfsFileEncryptionInfo(decodeHdfsBase64(header, 'X-Hadoop-feInfo'));
  } catch (error) {
    await discardResponse(response);
    throw error;
  }
}

async function readJsonResponse(response: Response): Promise<Record<string, unknown>> {
  return requireRecord(await readJsonResponseValue(response), 'WebHDFS response must contain a JSON object');
}

async function readJsonResponseValue(response: Response): Promise<unknown> {
  if (response.status >= 400) throw await decodeWebHdfsError(response);
  const body = await response.text();
  if (body.length === 0) return {};
  try {
    return parseWebHdfsJson(body);
  } catch (error) {
    throw new IOException(`WebHDFS returned invalid JSON: ${body.slice(0, 200)}`, { cause: error });
  }
}

async function discardResponse(response: Response): Promise<void> {
  await response.body?.cancel().catch(() => {});
}

/** A short OPEN body is a failed transfer, even when it ends on a valid HTTP chunk boundary. */
async function readRangeBody(response: Response, length: number): Promise<Buffer> {
  const bytes = Buffer.allocUnsafe(length);
  let offset = 0;
  if (response.body !== null) {
    const reader = response.body.getReader();
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        if (value.byteLength > length - offset) {
          void reader.cancel().catch(() => {});
          throw new IOException(`WebHDFS OPEN response exceeded the requested ${length} bytes`);
        }
        bytes.set(value, offset);
        offset += value.byteLength;
      }
    } finally { reader.releaseLock(); }
  }
  if (offset < length) throw new EOFException(`WebHDFS OPEN returned ${offset} of ${length} requested bytes`);
  return bytes;
}

async function decodeWebHdfsError(response: Response): Promise<HadoopIOException> {
  const body = await response.text().catch(() => '');
  let remote: RemoteExceptionValue | undefined;
  try {
    const parsed = parseWebHdfsJson(body) as Record<string, unknown>;
    if (parsed.RemoteException !== null && typeof parsed.RemoteException === 'object') {
      remote = parsed.RemoteException as RemoteExceptionValue;
    }
  } catch {
    remote = undefined;
  }
  const className = remote?.exception ?? remote?.javaClassName;
  const message = remote?.message ?? (body || `HTTP ${response.status} ${response.statusText}`);
  if (className === undefined) {
    if (response.status === 401 || response.status === 403) return new AccessControlException(message);
    if (response.status === 404) return new FileNotFoundException(message);
    return new HadoopIOException(`WebHDFS request failed with HTTP ${response.status}: ${message}`);
  }
  const name = className.split('.').at(-1);
  switch (name) {
    case 'AccessControlException': return new AccessControlException(message);
    case 'FileAlreadyExistsException': return new FileAlreadyExistsException(message);
    case 'FileNotFoundException': return new FileNotFoundException(message);
    case 'DirectoryNotEmptyException':
    case 'PathIsNotEmptyDirectoryException': return new DirectoryNotEmptyException(message);
    case 'ParentNotDirectoryException': return new ParentNotDirectoryException(message);
    case 'NSQuotaExceededException':
    case 'DSQuotaExceededException':
    case 'QuotaByStorageTypeExceededException':
    case 'QuotaExceededException': return new QuotaExceededException(message);
    case 'SafeModeException': return new SafeModeException(message);
    case 'UnsupportedOperationException': return new UnsupportedOperationException(message);
    default: return new WebHdfsRemoteException(className, message);
  }
}

function parseWebHdfsJson(body: string): unknown {
  return JSON.parse(preserveUnsafeIntegerTokens(body)) as unknown;
}

function preserveUnsafeIntegerTokens(body: string): string {
  let result = '';
  let inString = false;
  let escaped = false;
  for (let index = 0; index < body.length;) {
    const character = body[index]!;
    if (inString) {
      result += character;
      if (escaped) escaped = false;
      else if (character === '\\') escaped = true;
      else if (character === '"') inString = false;
      index += 1;
      continue;
    }
    if (character === '"') {
      inString = true;
      result += character;
      index += 1;
      continue;
    }
    if (character === '-' || (character >= '0' && character <= '9')) {
      const match = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/.exec(body.slice(index));
      if (match !== null) {
        const token = match[0];
        if (!/[.eE]/.test(token)) {
          const integer = BigInt(token);
          if (integer > BigInt(Number.MAX_SAFE_INTEGER) || integer < BigInt(Number.MIN_SAFE_INTEGER)) {
            result += JSON.stringify(token);
            index += token.length;
            continue;
          }
        }
        result += token;
        index += token.length;
        continue;
      }
    }
    result += character;
    index += 1;
  }
  return result;
}

function getHttpRetryDisposition(error: HadoopIOException, isHa: boolean): 'retry' | 'failover' | undefined {
  if (!isHa && error instanceof SafeModeException) return 'retry';
  if (!(error instanceof WebHdfsRemoteException)) return undefined;
  const name = error.remoteClassName.split('.').at(-1);
  if (name === 'StandbyException' || name === 'ObserverRetryOnActiveException') return 'failover';
  if (name === 'RetriableException') return 'retry';
  return undefined;
}

function booleanField(json: Record<string, unknown>, operation: string): boolean {
  if (typeof json.boolean !== 'boolean') throw new IOException(`WebHDFS ${operation} response is missing boolean`);
  return json.boolean;
}

function requireRecord(value: unknown, message: string): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) throw new IOException(message);
  return value as Record<string, unknown>;
}

function numberToBigInt(value: unknown, name: string): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'string' && /^-?\d+$/.test(value)) return BigInt(value);
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  throw new IOException(`WebHDFS ${name} is not a safe integer`);
}

function formatPermission(permission: FsPermission): string {
  return permission.toShort().toString(8).padStart(3, '0');
}

function decodeStorageTypeQuotaInfos(value: unknown): StorageTypeQuotaInfo[] {
  if (value === undefined || value === null) return [];
  const quotas = requireRecord(value, 'WebHDFS typeQuota must be an object');
  return Object.entries(quotas).map(([name, value]) => {
    const type = hdfsStorageTypeValue(name);
    const quota = requireRecord(value, `WebHDFS ${name} quota is invalid`);
    return {
      type,
      quota: numberToBigInt(quota.quota ?? -1, `${name} quota`),
      consumed: numberToBigInt(quota.consumed, `${name} consumed`),
    };
  });
}

function decodeWebHdfsStoragePolicy(value: unknown): HdfsBlockStoragePolicy {
  const policy = requireRecord(value, 'WebHDFS BlockStoragePolicy is invalid');
  const id = numberToBigInt(policy.id, 'storage policy ID');
  if (id < 0n || id > 0xffn || typeof policy.name !== 'string') {
    throw new IOException('WebHDFS BlockStoragePolicy has an invalid ID or name');
  }
  return {
    id: Number(id),
    name: policy.name,
    storageTypes: decodeStorageTypeNames(policy.storageTypes, 'storageTypes'),
    creationFallbacks: decodeStorageTypeNames(policy.creationFallbacks, 'creationFallbacks'),
    replicationFallbacks: decodeStorageTypeNames(policy.replicationFallbacks, 'replicationFallbacks'),
  };
}

function decodeWebHdfsErasureCodingPolicy(value: unknown, stateValue?: unknown): HdfsErasureCodingPolicy {
  const policy = requireRecord(value, 'WebHDFS erasure coding policy is invalid');
  const schema = policy.schema === undefined
    ? policy
    : requireRecord(policy.schema, 'WebHDFS erasure coding policy is missing schema');
  if (typeof policy.name !== 'string' || typeof schema.codecName !== 'string') {
    throw new IOException('WebHDFS erasure coding policy is missing name or codecName');
  }
  const rawOptions = schema.extraOptions ?? policy.extraOptions;
  let options: Record<string, string> | undefined;
  if (rawOptions !== undefined && rawOptions !== null) {
    const valueOptions = requireRecord(rawOptions, 'WebHDFS erasure coding policy extraOptions is invalid');
    options = Object.create(null) as Record<string, string>;
    for (const [key, optionValue] of Object.entries(valueOptions)) {
      if (typeof optionValue !== 'string') {
        throw new IOException(`WebHDFS erasure coding policy option ${key} must be a string`);
      }
      options[key] = optionValue;
    }
  }
  const rawState = stateValue ?? policy.state;
  let state = HdfsErasureCodingPolicyState.ENABLED;
  if (rawState !== undefined) {
    if (typeof rawState !== 'string') throw new IOException('WebHDFS erasure coding policy state is invalid');
    switch (rawState.toUpperCase()) {
      case 'DISABLED': state = HdfsErasureCodingPolicyState.DISABLED; break;
      case 'ENABLED': state = HdfsErasureCodingPolicyState.ENABLED; break;
      case 'REMOVED': state = HdfsErasureCodingPolicyState.REMOVED; break;
      default: throw new IOException(`WebHDFS erasure coding policy has an unknown state: ${rawState}`);
    }
  }
  const decoded: HdfsErasureCodingPolicy = {
    name: policy.name,
    schema: {
      codecName: schema.codecName,
      dataUnits: decodeWebHdfsNonNegativeInteger(schema.numDataUnits, 'numDataUnits'),
      parityUnits: decodeWebHdfsNonNegativeInteger(schema.numParityUnits, 'numParityUnits'),
      ...(options === undefined || Object.keys(options).length === 0 ? {} : { options }),
    },
    cellSize: decodeWebHdfsNonNegativeInteger(policy.cellSize, 'cellSize'),
    id: decodeWebHdfsNonNegativeInteger(policy.id, 'erasure coding policy ID'),
    state,
  };
  try {
    return validateHdfsErasureCodingPolicy(decoded);
  } catch (error) {
    throw new IOException('WebHDFS erasure coding policy is invalid', { cause: error });
  }
}

function decodeStorageTypeNames(value: unknown, name: string): HdfsStorageType[] {
  if (!Array.isArray(value)) throw new IOException(`WebHDFS BlockStoragePolicy is missing ${name}`);
  return value.map((entry) => {
    if (typeof entry !== 'string') throw new IOException(`WebHDFS BlockStoragePolicy has an invalid ${name} entry`);
    return hdfsStorageTypeValue(entry);
  });
}

function hdfsStorageTypeName(value: HdfsStorageType): string {
  const name = HdfsStorageType[value];
  if (typeof name !== 'string') throw new RangeError(`Invalid HDFS storage type: ${value}`);
  return name;
}

function hdfsStorageTypeValue(name: string): HdfsStorageType {
  const entry = Object.entries(HdfsStorageType).find(([key, value]) => key === name && typeof value === 'number');
  if (entry === undefined) throw new IOException(`Unsupported HDFS storage type: ${name}`);
  return entry[1] as HdfsStorageType;
}

function normalizeQuota(value: number | bigint, name: string): bigint {
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new RangeError(`${name} must be a safe integer or bigint: ${value}`);
  }
  const quota = typeof value === 'bigint' ? value : BigInt(value);
  if (quota < -1n || quota > HDFS_QUOTA_DONT_SET) {
    throw new RangeError(`${name} is outside the supported HDFS quota range: ${quota}`);
  }
  return quota;
}

function formatXAttrName(xAttr: XAttrName): string {
  const validated = validateXAttrName(xAttr);
  return `${validated.namespace}.${validated.name}`;
}

function parseWebHdfsXAttrName(value: string): XAttrName {
  const separator = value.indexOf('.');
  if (separator <= 0 || separator === value.length - 1) throw new IOException(`Invalid WebHDFS XAttr name: ${value}`);
  const namespace = value.slice(0, separator);
  if (!Object.values(XAttrNamespace).includes(namespace as XAttrNamespace)) {
    throw new IOException(`Invalid WebHDFS XAttr namespace: ${namespace}`);
  }
  try {
    return validateXAttrName({ namespace: namespace as XAttrNamespace, name: value.slice(separator + 1) });
  } catch (error) {
    throw new IOException(`Invalid WebHDFS XAttr name: ${value}`, { cause: error });
  }
}

function decodeWebHdfsXAttr(value: unknown): XAttr {
  const entry = requireRecord(value, 'GETXATTRS contains an invalid XAttr');
  if (typeof entry.name !== 'string') throw new IOException('GETXATTRS contains an XAttr without a name');
  const name = parseWebHdfsXAttrName(entry.name);
  if (entry.value === undefined || entry.value === null) return { ...name, value: Buffer.alloc(0) };
  if (typeof entry.value !== 'string' || !/^0x(?:[\da-f]{2})*$/i.test(entry.value)) {
    throw new IOException(`GETXATTRS contains an invalid hexadecimal value for ${entry.name}`);
  }
  return { ...name, value: Buffer.from(entry.value.slice(2), 'hex') };
}

function formatXAttrSetFlag(flag: XAttrSetFlagType): string {
  return flag === XAttrSetFlag.CREATE ? 'CREATE' : 'REPLACE';
}

function fsActionToString(action: FsAction): string {
  const value = action & FsAction.ALL;
  return `${(value & FsAction.READ) === 0 ? '-' : 'r'}${(value & FsAction.WRITE) === 0 ? '-' : 'w'}${(value & FsAction.EXECUTE) === 0 ? '-' : 'x'}`;
}

function getTimeoutMs(configuration: Configuration, name: string): number {
  const timeoutMs = Number(configuration.getTimeDuration(name, 60_000n, 'ms'));
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0) {
    throw new RangeError(`Invalid WebHDFS timeout ${name}: ${configuration.get(name)}`);
  }
  return timeoutMs;
}

function validateRetrySettings(settings: Readonly<Record<string, number>>): void {
  for (const [name, value] of Object.entries(settings)) {
    if (!Number.isSafeInteger(value) || value < 0) throw new RangeError(`Invalid WebHDFS setting ${name}: ${value}`);
  }
}

interface RetryPolicyEntry {
  readonly sleepMs: number;
  readonly retries: number;
}

function parseRetryPolicySpec(value: string): readonly RetryPolicyEntry[] | undefined {
  const fields = value.split(',').map((field) => field.trim());
  if (fields.length === 0 || fields.length % 2 !== 0) {
    return undefined;
  }
  const entries: RetryPolicyEntry[] = [];
  for (let index = 0; index < fields.length; index += 2) {
    const sleepMs = Number(fields[index]);
    const retries = Number(fields[index + 1]);
    if (!Number.isSafeInteger(sleepMs) || sleepMs <= 0 || !Number.isSafeInteger(retries) || retries <= 0) {
      return undefined;
    }
    entries.push({ sleepMs, retries });
  }
  return entries;
}

function calculateRetryDelay(baseMs: number, retry: number, maxMs: number): number {
  if (retry === 0 || baseMs === 0 || maxMs === 0) return 0;
  let boundedBase = Math.min(baseMs, maxMs);
  for (let count = 0; count < retry && boundedBase < maxMs; count += 1) boundedBase = Math.min(boundedBase * 2, maxMs);
  return Math.floor(boundedBase * (Math.random() + 0.5));
}

function asWebHdfsIOException(error: unknown, message: string): HadoopIOException {
  if (error instanceof HadoopIOException) return error;
  return new HadoopIOException(message, { cause: error });
}

function delay(delayMs: number): Promise<void> {
  if (delayMs <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, delayMs));
}

function currentUserName(): string {
  try {
    return userInfo().username;
  } catch {
    return process.env.USER ?? process.env.USERNAME ?? 'unknown';
  }
}

FileSystem.register('webhdfs', (configuration, uri) => new WebHdfsFileSystem(configuration, uri));
FileSystem.register('swebhdfs', (configuration, uri) => new WebHdfsFileSystem(configuration, uri));
