import { randomInt, randomUUID } from 'node:crypto';
import { mkdir, open, readFile, readdir, rename, rm, stat } from 'node:fs/promises';
import { dirname, posix, resolve } from 'node:path';
import { performance } from 'node:perf_hooks';
import { IOException } from '../../common/io/index.js';
import { HdfsConfiguration } from '../../common/config/subsystems.js';
import type { Configuration } from '../../common/config/configuration.js';
import { CompressionCodecFactory } from '../../common/io/compression-codec-factory.js';
import { DefaultCodec } from '../../common/io/compression-codec.js';
import type { CompressionCodec } from '../../common/io/compression-codec.js';
import {
  AccessControlException,
  DirectoryNotEmptyException,
  FileAlreadyExistsException,
  FileNotFoundException,
  IllegalArgumentException,
  ParentNotDirectoryException,
  QuotaExceededException,
  SafeModeException,
  UnsupportedOperationException,
} from '../../common/fs/errors.js';
import { ContentSummary } from '../../common/fs/content-summary.js';
import { QuotaUsage } from '../../common/fs/quota-usage.js';
import {
  AclEntryScope,
  AclEntryType,
  aclPermissionsToMode,
  createMinimalAcl,
  isMinimalAcl,
  modifyAclEntries as mergeAclEntries,
  removeAclEntries as filterAclEntries,
  removeDefaultAclEntries,
  removeExtendedAcl,
  replaceAclEntries,
  validateAclEntries,
  type AclEntry,
  type AclStatus,
} from '../../common/fs/acl.js';
import {
  validateXAttr,
  validateXAttrName,
  validateXAttrSetFlags,
  XAttrNamespace,
  XAttrSetFlag,
  xAttrKey,
  type XAttr,
  type XAttrName,
  type XAttrSetFlag as XAttrSetFlagType,
} from '../../common/fs/xattr.js';
import {
  createHdfsEditLogHeader,
  deriveHdfsNamespaceEdits,
  encodeHdfsEditLogOperation,
  encodeHdfsEditLogSegmentStart,
  readHdfsEditLog,
  type HdfsEditLogRecord,
  type HdfsEditSnapshot,
  type HdfsNamespaceEdit,
} from './editlog.js';

const editLogCheckpointRecordLimit = 1000;
const maximumConcatSources = 1_048_576;
const maximumSnapshotsPerDirectory = 65_536;
const maximumSnapshottableDirectories = 65_536;
const defaultMaximumXAttrsPerInode = 32;
const defaultMaximumXAttrSize = 16_384n;
const maximumXAttrSizeHardLimit = 32_768n;
const initialStripedBlockId = 0x8000_0000_0000_0000n;
const stripedBlockTypeMask = 0x8000_0000_0000_0000n;
const blockGroupIndexMask = 0xfn;
const maximumUInt64 = 0xffff_ffff_ffff_ffffn;
const unreadableBySuperuserXAttr: XAttrName = {
  namespace: XAttrNamespace.SECURITY,
  name: 'hdfs.unreadable.by.superuser',
};
const encryptionZoneXAttr: XAttrName = {
  namespace: XAttrNamespace.SYSTEM,
  name: 'hdfs.encryption.zone',
};
const storagePolicyXAttr: XAttrName = {
  namespace: XAttrNamespace.SYSTEM,
  name: HDFS_STORAGE_POLICY_XATTR_NAME,
};
const erasureCodingPolicyXAttr: XAttrName = {
  namespace: XAttrNamespace.SYSTEM,
  name: HDFS_ERASURE_CODING_POLICY_XATTR_NAME,
};
import { FsAction, FsPermission, isFsAction } from '../../common/fs/fs-permission.js';
import { Path } from '../../common/fs/path.js';
import { HdfsStorageType } from '../protocol/block-locations.js';
import {
  HDFS_BLOCK_STORAGE_POLICIES,
  HDFS_DEFAULT_STORAGE_POLICY_ID,
  HDFS_STORAGE_POLICY_XATTR_NAME,
  getHdfsBlockStoragePolicy,
  getHdfsBlockStoragePolicyByName,
  type HdfsBlockStoragePolicy,
} from '../protocol/storage-policy.js';
import { HDFS_QUOTA_DONT_SET, HDFS_QUOTA_RESET } from '../protocol/quota-constants.js';
import {
  decodeHdfsErasureCodingPolicyXAttrValue,
  encodeHdfsErasureCodingPolicyXAttrValue,
  getHdfsErasureCodingPolicyById,
  getHdfsErasureCodingPolicyByName,
  HDFS_ERASURE_CODING_POLICY_XATTR_NAME,
  HDFS_SYSTEM_ERASURE_CODING_POLICIES,
  HdfsErasureCodingPolicyState,
  validateHdfsErasureCodingPolicy,
  type HdfsErasureCodingPolicy,
} from '../protocol/erasure-coding-policy.js';
import {
  formatHdfsFsImageFileName,
  formatHdfsFsImageMd5,
  parseHdfsFsImage,
  serializeHdfsFsImage,
  type HdfsFsImageSnapshot,
} from './fsimage.js';

export interface HdfsNamespaceBlock {
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly fileOffset: bigint;
  readonly numBytes: bigint;
  readonly complete: boolean;
  readonly erasureCodingPolicyId?: number;
}

export interface HdfsNamespaceBlockRecovery {
  readonly block: HdfsNamespaceBlock;
  readonly recoveryId: bigint;
  readonly truncateLength?: bigint;
  readonly truncateBlock?: HdfsNamespaceBlock;
}

export interface HdfsNamespaceTruncateRecovery {
  readonly blockId: bigint;
  readonly sourceGenerationStamp: bigint;
  readonly sourceLength: bigint;
  readonly recoveryId: bigint;
  readonly truncateLength: bigint;
  readonly targetLength: bigint;
}

export interface HdfsNamespaceTruncateResult {
  readonly result: boolean;
  readonly entry: HdfsNamespaceEntry;
  readonly removedBlocks: readonly HdfsNamespaceBlock[];
}

export interface HdfsNamespaceBlockSynchronizationResult {
  readonly result: boolean;
  readonly block?: HdfsNamespaceBlock;
  readonly copyOnTruncate?: boolean;
}

export interface HdfsNamespaceBlockReplicationRequirement {
  readonly block: HdfsNamespaceBlock;
  readonly replication: number;
  readonly storagePolicyId: number;
}

export interface HdfsNamespaceErasureCodingBlockRecoveryRequirement {
  readonly block: HdfsNamespaceBlock;
  readonly erasureCodingPolicyId: number;
  readonly storagePolicyId: number;
}

export interface HdfsNamespaceEntry {
  readonly path: string;
  readonly fileId: bigint;
  readonly directory: boolean;
  readonly symlink?: string;
  readonly permission: number;
  readonly owner: string;
  readonly group: string;
  readonly storagePolicyId?: number;
  readonly erasureCodingPolicyId?: number;
  readonly aclEntries?: readonly AclEntry[];
  readonly xAttrs?: readonly XAttr[];
  modificationTime: bigint;
  readonly accessTime: bigint;
  readonly replication: number;
  readonly blockSize: bigint;
  readonly length: bigint;
  readonly underConstruction: boolean;
  readonly truncateRecovery?: HdfsNamespaceTruncateRecovery;
  readonly snapshotEnabled?: boolean;
  readonly clientName?: string;
  readonly blocks: readonly HdfsNamespaceBlock[];
  readonly namespaceQuota?: bigint;
  readonly spaceQuota?: bigint;
  readonly storageTypeQuotas?: readonly { readonly type: number; readonly quota: bigint }[];
}

export interface HdfsNamespaceSymlinkResolution {
  readonly path: string;
  readonly target: string;
  readonly remainingPath: string;
}

export interface HdfsNamespacePathLookup {
  readonly entry?: HdfsNamespaceEntry;
  readonly symlink?: HdfsNamespaceSymlinkResolution;
}

export interface HdfsNamespaceLeaseRecoveryResult {
  readonly result: boolean;
  readonly symlink?: HdfsNamespaceSymlinkResolution;
}

export interface HdfsNamespaceUser {
  readonly name: string;
  readonly groups: readonly string[];
  readonly isSuperuser: boolean;
  readonly permissionsEnabled: boolean;
}

export interface HdfsNamespaceOptions {
  readonly configuration?: Configuration;
  readonly compressionCodecs?: readonly CompressionCodec[];
  readonly filesystemOwner?: string;
  readonly superuserGroup?: string;
  readonly aclsEnabled?: boolean;
  readonly posixAclInheritanceEnabled?: boolean;
  readonly xattrsEnabled?: boolean;
  readonly maximumXAttrsPerInode?: number;
  readonly maximumXAttrSize?: number | bigint;
}

interface MutableNamespaceEntry {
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

interface MutableNamespaceBlock {
  blockId: bigint;
  generationStamp: bigint;
  fileOffset: bigint;
  numBytes: bigint;
  complete: boolean;
}

interface MutableHdfsNamespaceSnapshot {
  readonly id: number;
  readonly rootFileId: bigint;
  readonly rootPath: string;
  name: string;
  modificationTime: bigint;
  readonly entries: MutableNamespaceEntry[];
}

interface ResolvedHdfsSnapshotPath {
  readonly kind: 'missing' | 'snapshotDirectory' | 'snapshotEntry';
  readonly currentRootPath: string;
  readonly virtualPath: string;
  readonly root?: MutableNamespaceEntry;
  readonly snapshot?: MutableHdfsNamespaceSnapshot;
  readonly internalPath?: string;
  readonly relativeComponents?: readonly string[];
  readonly entry?: MutableNamespaceEntry;
}

export interface HdfsNamespaceSnapshotStatus {
  readonly id: number;
  readonly name: string;
  readonly modificationTime: bigint;
  readonly entry: HdfsNamespaceEntry;
  readonly parentPath: string;
}

export interface HdfsNamespaceSnapshottableDirectoryStatus {
  readonly entry: HdfsNamespaceEntry;
  readonly snapshotQuota: number;
  readonly snapshotNumber: number;
  readonly parentPath: string;
}

interface PersistedNamespaceSnapshot {
  readonly formatVersion: 1;
  readonly namespaceId: number;
  readonly transactionId: string;
  readonly nextFileId: string;
  readonly nextBlockId: string;
  readonly lastAllocatedStripedBlockId?: string;
  readonly nextGenerationStamp: string;
  readonly entries: readonly PersistedNamespaceEntry[];
  readonly snapshotCounter?: number;
  readonly snapshottableDirectories?: readonly string[];
  readonly snapshots?: readonly PersistedHdfsNamespaceSnapshot[];
  readonly erasureCodingPolicies?: readonly HdfsErasureCodingPolicy[];
}

interface PersistedHdfsNamespaceSnapshot {
  readonly id: number;
  readonly rootFileId: string;
  readonly rootPath: string;
  readonly name: string;
  readonly modificationTime: string;
  readonly entries: readonly PersistedNamespaceEntry[];
}

interface ParsedNamespaceSnapshot {
  readonly namespaceId?: number;
  readonly transactionId: bigint;
  readonly nextFileId: bigint;
  readonly nextBlockId: bigint;
  readonly lastAllocatedStripedBlockId: bigint;
  readonly nextGenerationStamp: bigint;
  readonly entries: MutableNamespaceEntry[];
  readonly erasureCodingPolicies: HdfsErasureCodingPolicy[];
  readonly snapshotCounter: number;
  readonly snapshottableDirectories: string[];
  readonly snapshots: {
    readonly id: number;
    readonly rootFileId: string;
    readonly rootPath: string;
    readonly name: string;
    readonly modificationTime: bigint;
    readonly entries: MutableNamespaceEntry[];
  }[];
}

interface PersistedNamespaceEntry {
  readonly path: string;
  readonly fileId: string;
  readonly directory: boolean;
  readonly symlink?: string;
  readonly permission: number;
  readonly owner: string;
  readonly group: string;
  readonly storagePolicyId?: number;
  readonly erasureCodingPolicyId?: number;
  readonly aclEntries?: readonly AclEntry[];
  readonly xAttrs?: readonly {
    readonly namespace: XAttrNamespace;
    readonly name: string;
    readonly value?: string;
  }[];
  readonly modificationTime: string;
  readonly accessTime: string;
  readonly replication: number;
  readonly blockSize: string;
  readonly length: string;
  readonly underConstruction: boolean;
  readonly clientName?: string;
  readonly clientMachine?: string;
  readonly clientNewBlock?: boolean;
  readonly truncateRecovery?: {
    readonly blockId: string;
    readonly sourceGenerationStamp: string;
    readonly sourceLength: string;
    readonly recoveryId: string;
    readonly truncateLength: string;
    readonly targetLength: string;
  };
  readonly blocks: readonly {
    readonly blockId: string;
    readonly generationStamp: string;
    readonly fileOffset: string;
    readonly numBytes: string;
    readonly complete: boolean;
  }[];
  readonly namespaceQuota?: string;
  readonly spaceQuota?: string;
  readonly storageTypeQuotas?: readonly { readonly type: number; readonly quota: string }[];
}

export interface HdfsNamespaceCreateOptions {
  readonly createParent: boolean;
  readonly overwrite: boolean;
  readonly permission: number;
  readonly unmaskedPermission?: number;
  readonly replication: number;
  readonly blockSize: bigint;
  readonly owner: string;
  readonly group: string;
  readonly clientName: string;
  readonly clientMachine?: string;
  readonly storagePolicy?: string;
  readonly erasureCodingPolicy?: string;
}

export interface HdfsNamespaceCreateResult {
  readonly entry: HdfsNamespaceEntry;
  readonly overwritten?: HdfsNamespaceEntry;
}

export interface HdfsNamespaceMkdirsOptions {
  readonly createParent: boolean;
  readonly permission: number;
  readonly unmaskedPermission?: number;
  readonly owner: string;
  readonly group: string;
}

export interface HdfsNamespaceSymlinkOptions {
  readonly createParent: boolean;
  readonly permission: number;
  readonly owner: string;
  readonly group: string;
}

/** Durable namespace metadata for a single NameNode. */
export class HdfsNamespace {
  readonly #configuration: Configuration;
  readonly #compressionCodecFactory: CompressionCodecFactory;
  readonly #snapshotPath: string;
  readonly #editLogDirectory: string;
  readonly #filesystemOwner: string;
  readonly #superuserGroup: string;
  readonly #aclsEnabled: boolean;
  readonly #posixAclInheritanceEnabled: boolean;
  readonly #xattrsEnabled: boolean;
  readonly #maximumXAttrsPerInode: number;
  readonly #maximumXAttrSize: bigint;
  readonly #allowOwnerSetQuota: boolean;
  readonly #quotaByStorageTypeEnabled: boolean;
  readonly #storagePolicyEnabled: boolean;
  readonly #storagePolicySuperuserOnly: boolean;
  readonly #defaultStoragePolicyId: number;
  readonly #defaultErasureCodingPolicyName: string;
  #erasureCodingPolicies: HdfsErasureCodingPolicy[] = [...HDFS_SYSTEM_ERASURE_CODING_POLICIES];
  readonly #entries = new Map<string, MutableNamespaceEntry>();
  readonly #leaseRenewals = new Map<string, number>();
  readonly #snapshottableDirectories = new Set<bigint>();
  readonly #snapshots = new Map<bigint, Map<string, MutableHdfsNamespaceSnapshot>>();
  #namespaceId = randomInt(1, 0x8000_0000);
  #nextFileId = 16386n;
  #nextBlockId = 0x4000_0001n;
  #lastAllocatedStripedBlockId = initialStripedBlockId;
  #nextGenerationStamp = 1001n;
  #nextSnapshotId = 0;
  #transactionId = 0n;
  #queue: Promise<void> = Promise.resolve();
  #initialized = false;
  #initializePromise: Promise<void> | undefined;
  #activeEditLogPath: string | undefined;
  #editLogRecordCount = 0;
  #lastCheckpointAtMs: number | undefined;
  #lastCheckpointTransactionId: bigint | undefined;
  #persistenceFailure: unknown;
  #inSafeMode = false;

  constructor(directory: string, options: HdfsNamespaceOptions = {}) {
    if (directory.length === 0) throw new RangeError('HDFS NameNode namespace directory must not be empty');
    this.#configuration = options.configuration ?? new HdfsConfiguration();
    this.#compressionCodecFactory = new CompressionCodecFactory(
      this.#configuration,
      options.compressionCodecs ?? [],
    );
    this.#filesystemOwner = options.filesystemOwner ?? 'root';
    this.#superuserGroup = options.superuserGroup ?? 'supergroup';
    this.#aclsEnabled = options.aclsEnabled ?? true;
    this.#posixAclInheritanceEnabled = options.posixAclInheritanceEnabled ?? true;
    this.#xattrsEnabled = options.xattrsEnabled
      ?? this.#configuration.getBoolean('dfs.namenode.xattrs.enabled', true);
    this.#maximumXAttrsPerInode = options.maximumXAttrsPerInode
      ?? this.#configuration.getInt('dfs.namenode.fs-limits.max-xattrs-per-inode', defaultMaximumXAttrsPerInode);
    this.#maximumXAttrSize = BigInt(options.maximumXAttrSize
      ?? this.#configuration.getLongBytes('dfs.namenode.fs-limits.max-xattr-size', defaultMaximumXAttrSize));
    this.#allowOwnerSetQuota = this.#configuration.getBoolean('dfs.permissions.allow.owner.set.quota', false);
    this.#quotaByStorageTypeEnabled = this.#configuration.getBoolean('dfs.quota.by.storagetype.enabled', true);
    this.#storagePolicyEnabled = this.#configuration.getBoolean('dfs.storage.policy.enabled', true);
    this.#storagePolicySuperuserOnly = this.#configuration.getBoolean(
      'dfs.storage.policy.permissions.superuser-only',
      false,
    );
    const configuredStoragePolicy = this.#configuration.getTrimmed('dfs.storage.default.policy', 'HOT').toUpperCase();
    const defaultStoragePolicy = getHdfsBlockStoragePolicyByName(configuredStoragePolicy);
    if (defaultStoragePolicy === undefined) {
      throw new IOException(`Unsupported default HDFS storage policy: ${configuredStoragePolicy}`);
    }
    this.#defaultStoragePolicyId = defaultStoragePolicy.id;
    this.#defaultErasureCodingPolicyName = this.#configuration.getTrimmed(
      'dfs.namenode.ec.system.default.policy',
      'RS-6-3-1024k',
    );
    if (!Number.isSafeInteger(this.#maximumXAttrsPerInode) || this.#maximumXAttrsPerInode < 0) {
      throw new RangeError(`Invalid maximum HDFS XAttrs per inode: ${this.#maximumXAttrsPerInode}`);
    }
    if (this.#maximumXAttrSize < 1n || this.#maximumXAttrSize > maximumXAttrSizeHardLimit) {
      throw new RangeError(`Invalid maximum HDFS XAttr size: ${this.#maximumXAttrSize}`);
    }
    this.#snapshotPath = resolve(directory, 'namespace.snapshot.json');
    this.#editLogDirectory = resolve(dirname(this.#snapshotPath));
  }

  initialize(): Promise<void> {
    if (this.#initialized) return Promise.resolve();
    if (this.#initializePromise !== undefined) return this.#initializePromise;
    this.#initializePromise = this.loadSnapshot().catch((error: unknown) => {
      this.#initializePromise = undefined;
      throw error;
    });
    return this.#initializePromise;
  }

  setInSafeMode(inSafeMode: boolean): void {
    this.#inSafeMode = inSafeMode;
  }

  saveNamespace(timeWindow: bigint, txGap: bigint): Promise<boolean> {
    if (timeWindow < 0n || timeWindow > 0xffff_ffff_ffff_ffffn) {
      throw new RangeError(`Invalid HDFS checkpoint time window: ${timeWindow}`);
    }
    if (txGap < 0n || txGap > 0xffff_ffff_ffff_ffffn) {
      throw new RangeError(`Invalid HDFS checkpoint transaction gap: ${txGap}`);
    }
    return this.runExclusive(async () => {
      if (!this.#inSafeMode) {
        throw new IOException('Safe mode should be turned ON in order to create namespace image.');
      }
      if (this.#lastCheckpointAtMs !== undefined
        && this.#lastCheckpointTransactionId !== undefined
        && (timeWindow > 0n || txGap > 0n)) {
        const checkpointAgeMs = BigInt(Date.now() - this.#lastCheckpointAtMs);
        if (checkpointAgeMs <= timeWindow * 1000n
          && this.#lastCheckpointTransactionId >= this.#transactionId - txGap) {
          return false;
        }
      }
      try {
        await this.persistSnapshot();
      } catch (error) {
        this.#persistenceFailure = error;
        throw error;
      }
      return true;
    });
  }

  getNamespaceId(): number {
    if (!this.#initialized) throw new IOException('HDFS namespace is not initialized');
    return this.#namespaceId;
  }

  allowSnapshot(path: string, user: HdfsNamespaceUser): Promise<void> {
    const snapshotRoot = normalizeNamespacePath(path);
    return this.mutate(() => {
      if (!user.isSuperuser) throw new IOException(`Only a superuser can allow snapshots on ${snapshotRoot}`);
      const root = this.#entries.get(snapshotRoot);
      if (root === undefined || !root.directory) throw new IOException(`Snapshot root is not a directory: ${snapshotRoot}`);
      if (this.#snapshottableDirectories.has(root.fileId)) return;
      for (const fileId of this.#snapshottableDirectories) {
        const existing = [...this.#entries.values()].find((entry) => entry.fileId === fileId);
        if (existing !== undefined && (isPathWithin(snapshotRoot, existing.path) || isPathWithin(existing.path, snapshotRoot))) {
          throw new IOException(`Nested snapshottable directories are not allowed: ${snapshotRoot} and ${existing.path}`);
        }
      }
      if (this.#snapshottableDirectories.size >= maximumSnapshottableDirectories) {
        throw new IOException('The maximum number of snapshottable directories has been reached');
      }
      this.#snapshottableDirectories.add(root.fileId);
    }, () => [{ kind: 'allowSnapshot', snapshotRoot }]);
  }

  disallowSnapshot(path: string, user: HdfsNamespaceUser): Promise<void> {
    const snapshotRoot = normalizeNamespacePath(path);
    return this.mutate(() => {
      if (!user.isSuperuser) throw new IOException(`Only a superuser can disallow snapshots on ${snapshotRoot}`);
      const root = this.#entries.get(snapshotRoot);
      if (root === undefined || !root.directory) throw new IOException(`Snapshot root is not a directory: ${snapshotRoot}`);
      if (!this.#snapshottableDirectories.has(root.fileId)) return;
      if ((this.#snapshots.get(root.fileId)?.size ?? 0) > 0) {
        throw new IOException(`Directory has snapshots and cannot be made non-snapshottable: ${snapshotRoot}`);
      }
      this.#snapshottableDirectories.delete(root.fileId);
      this.#snapshots.delete(root.fileId);
    }, () => [{ kind: 'disallowSnapshot', snapshotRoot }]);
  }

  createSnapshot(path: string, snapshotName: string | undefined, user: HdfsNamespaceUser): Promise<string> {
    const snapshotRoot = normalizeNamespacePath(path);
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const root = this.#entries.get(snapshotRoot);
      if (root === undefined || !root.directory) throw new IOException(`Snapshot root is not a directory: ${snapshotRoot}`);
      checkTraverse(this.#entries, snapshotRoot, user);
      if (user.permissionsEnabled && !user.isSuperuser && root.owner !== user.name) {
        throw new IOException(`Permission denied: ${snapshotRoot}`);
      }
      if (!this.#snapshottableDirectories.has(root.fileId)) {
        throw new IOException(`Directory is not snapshottable: ${snapshotRoot}`);
      }
      const modificationTime = BigInt(Date.now());
      const name = snapshotName === undefined || snapshotName.length === 0
        ? defaultSnapshotName(modificationTime)
        : snapshotName;
      validateSnapshotName(name, snapshotRoot);
      let snapshots = this.#snapshots.get(root.fileId);
      if (snapshots === undefined) {
        snapshots = new Map();
        this.#snapshots.set(root.fileId, snapshots);
      }
      if (snapshots.has(name)) throw new IOException(`Snapshot ${name} already exists for ${snapshotRoot}`);
      if (snapshots.size >= maximumSnapshotsPerDirectory) {
        throw new IOException(`The maximum number of snapshots has been reached for ${snapshotRoot}`);
      }
      if (this.#nextSnapshotId >= 0x7fff_ffff) throw new IOException('HDFS snapshot ID space is exhausted');
      const capturedEntries = [...this.#entries.values()]
        .filter((entry) => entry.path === snapshotRoot || entry.path.startsWith(`${snapshotRoot === '/' ? '' : snapshotRoot}/`))
        .map(copySnapshotEntry);
      const capturedRoot = capturedEntries.find((entry) => entry.fileId === root.fileId)!;
      capturedRoot.modificationTime = modificationTime;
      root.modificationTime = modificationTime;
      snapshots.set(name, {
        id: this.#nextSnapshotId++,
        rootFileId: root.fileId,
        rootPath: snapshotRoot,
        name,
        modificationTime,
        entries: capturedEntries,
      });
      edit = { kind: 'createSnapshot', snapshotRoot, snapshotName: name, modificationTime };
      return snapshotVirtualPath(snapshotRoot, name);
    }, () => edit === undefined ? [] : [edit]);
  }

  renameSnapshot(path: string, oldName: string, newName: string, user: HdfsNamespaceUser): Promise<void> {
    const snapshotRoot = normalizeNamespacePath(path);
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const root = this.requireSnapshottableDirectory(snapshotRoot);
      checkTraverse(this.#entries, snapshotRoot, user);
      if (user.permissionsEnabled && !user.isSuperuser && root.owner !== user.name) {
        throw new IOException(`Permission denied: ${snapshotRoot}`);
      }
      validateSnapshotName(newName, snapshotRoot);
      const snapshots = this.#snapshots.get(root.fileId);
      const snapshot = snapshots?.get(oldName);
      if (snapshot === undefined) throw new IOException(`Snapshot ${oldName} does not exist for ${snapshotRoot}`);
      if (oldName !== newName && snapshots!.has(newName)) {
        throw new IOException(`Snapshot ${newName} already exists for ${snapshotRoot}`);
      }
      const modificationTime = BigInt(Date.now());
      if (oldName !== newName) {
        snapshots!.delete(oldName);
        snapshot.name = newName;
        snapshot.modificationTime = modificationTime;
        const snapshotRootEntry = snapshot.entries.find((entry) => entry.fileId === root.fileId);
        if (snapshotRootEntry !== undefined) snapshotRootEntry.modificationTime = modificationTime;
        snapshots!.set(newName, snapshot);
      }
      edit = { kind: 'renameSnapshot', snapshotRoot, oldName, newName, modificationTime };
    }, () => edit === undefined ? [] : [edit]);
  }

  deleteSnapshot(path: string, snapshotName: string, user: HdfsNamespaceUser): Promise<readonly HdfsNamespaceBlock[]> {
    const snapshotRoot = normalizeNamespacePath(path);
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const root = this.requireSnapshottableDirectory(snapshotRoot);
      checkTraverse(this.#entries, snapshotRoot, user);
      if (user.permissionsEnabled && !user.isSuperuser && root.owner !== user.name) {
        throw new IOException(`Permission denied: ${snapshotRoot}`);
      }
      const snapshots = this.#snapshots.get(root.fileId);
      const snapshot = snapshots?.get(snapshotName);
      if (snapshots === undefined || snapshot === undefined) {
        throw new IOException(`Snapshot ${snapshotName} does not exist for ${snapshotRoot}`);
      }
      snapshots.delete(snapshotName);
      if (snapshots.size === 0) this.#snapshots.delete(root.fileId);
      edit = { kind: 'deleteSnapshot', snapshotRoot, snapshotName, modificationTime: BigInt(Date.now()) };
      const blocks = new Map<bigint, HdfsNamespaceBlock>();
      for (const entry of snapshot.entries) {
        for (const block of entry.blocks) blocks.set(block.blockId, { ...block });
      }
      return [...blocks.values()];
    }, () => edit === undefined ? [] : [edit]);
  }

  getSnapshotListing(path: string, user: HdfsNamespaceUser): Promise<readonly HdfsNamespaceSnapshotStatus[]> {
    return this.runExclusive(() => {
      const snapshotRoot = normalizeNamespacePath(path);
      const root = this.requireSnapshottableDirectory(snapshotRoot);
      checkTraverse(this.#entries, snapshotRoot, user);
      checkRead(root, user);
      return [...(this.#snapshots.get(root.fileId)?.values() ?? [])]
        .sort((left, right) => Buffer.compare(Buffer.from(left.name), Buffer.from(right.name)))
        .map((snapshot) => ({
          id: snapshot.id,
          name: snapshot.name,
          modificationTime: snapshot.modificationTime,
          entry: {
            ...toPublicEntry(snapshot.entries.find((entry) => entry.fileId === root.fileId)!),
            path: `/${snapshot.name}`,
            modificationTime: snapshot.modificationTime,
          },
          parentPath: snapshotRoot,
        }));
    });
  }

  getSnapshottableDirectories(user: HdfsNamespaceUser): Promise<readonly HdfsNamespaceSnapshottableDirectoryStatus[]> {
    return this.runExclusive(() => [...this.#snapshottableDirectories]
      .flatMap((fileId) => {
        const entry = [...this.#entries.values()].find((candidate) => candidate.fileId === fileId);
        if (entry === undefined || (!user.isSuperuser && entry.owner !== user.name)) return [];
        return [{
          entry: toPublicEntry(entry),
          snapshotQuota: maximumSnapshotsPerDirectory,
          snapshotNumber: this.#snapshots.get(fileId)?.size ?? 0,
          parentPath: parentOf(entry.path),
        }];
      })
      .sort((left, right) => Buffer.compare(Buffer.from(left.entry.path), Buffer.from(right.entry.path))));
  }

  private requireSnapshottableDirectory(path: string): MutableNamespaceEntry {
    const root = this.#entries.get(path);
    if (root === undefined || !root.directory) throw new IOException(`Snapshot root is not a directory: ${path}`);
    if (!this.#snapshottableDirectories.has(root.fileId)) throw new IOException(`Directory is not snapshottable: ${path}`);
    return root;
  }

  private resolveSnapshotPath(path: string): ResolvedHdfsSnapshotPath | undefined {
    const components = path.split('/').filter((component) => component.length > 0);
    const markerIndex = components.indexOf('.snapshot');
    if (markerIndex < 0) return undefined;
    const currentRootPath = markerIndex === 0 ? '/' : `/${components.slice(0, markerIndex).join('/')}`;
    const root = this.#entries.get(currentRootPath);
    if (root === undefined || !root.directory || !this.#snapshottableDirectories.has(root.fileId)) {
      return { kind: 'missing', currentRootPath, virtualPath: path };
    }
    const snapshotComponents = components.slice(markerIndex + 1);
    if (snapshotComponents.length === 0) {
      return { kind: 'snapshotDirectory', currentRootPath, virtualPath: path, root };
    }
    const snapshot = this.#snapshots.get(root.fileId)?.get(snapshotComponents[0]!);
    if (snapshot === undefined) return { kind: 'missing', currentRootPath, virtualPath: path, root };
    const relativeComponents = snapshotComponents.slice(1);
    const internalPath = relativeComponents.length === 0
      ? snapshot.rootPath
      : joinNamespacePath(snapshot.rootPath, relativeComponents.join('/'));
    const entry = snapshot.entries.find((candidate) => candidate.path === internalPath);
    if (entry === undefined) return { kind: 'missing', currentRootPath, virtualPath: path, root, snapshot, internalPath, relativeComponents };
    return { kind: 'snapshotEntry', currentRootPath, virtualPath: path, root, snapshot, internalPath, relativeComponents, entry };
  }

  private checkSnapshotPathTraverse(
    resolved: ResolvedHdfsSnapshotPath,
    user: HdfsNamespaceUser,
    includeFinalSnapshotComponent = false,
  ): void {
    if (resolved.root === undefined) return;
    checkTraverse(this.#entries, resolved.currentRootPath, user);
    if (resolved.snapshot === undefined || resolved.internalPath === undefined) return;
    const historicalEntries = new Map(resolved.snapshot.entries.map((entry) => [entry.path, entry] as const));
    checkTraverse(historicalEntries, resolved.internalPath, user, includeFinalSnapshotComponent);
  }

  private getSnapshotPathEntry(resolved: ResolvedHdfsSnapshotPath): HdfsNamespaceEntry | undefined {
    if (resolved.kind === 'snapshotDirectory') {
      return {
        ...toPublicEntry(resolved.root!),
        path: resolved.virtualPath,
        underConstruction: false,
        length: 0n,
        replication: 0,
        blockSize: 0n,
        blocks: [],
      };
    }
    if (resolved.kind !== 'snapshotEntry' || resolved.entry === undefined) return undefined;
    return { ...toPublicEntry(resolved.entry), path: resolved.virtualPath };
  }

  private removeSnapshottableDirectories(entries: readonly MutableNamespaceEntry[]): void {
    const directoryIds = new Set(entries.filter((entry) => entry.directory).map((entry) => entry.fileId));
    for (const fileId of directoryIds) {
      if ((this.#snapshots.get(fileId)?.size ?? 0) > 0) {
        const directory = entries.find((entry) => entry.fileId === fileId)!;
        throw new IOException(`The snapshottable directory ${directory.path} cannot be deleted while it has snapshots`);
      }
    }
    for (const fileId of directoryIds) {
      this.#snapshottableDirectories.delete(fileId);
      this.#snapshots.delete(fileId);
    }
  }

  get(path: string, user: HdfsNamespaceUser): Promise<HdfsNamespaceEntry | undefined> {
    return this.runExclusive(() => {
      const normalized = normalizeNamespacePath(path);
      const snapshotPath = this.resolveSnapshotPath(normalized);
      if (snapshotPath !== undefined) {
        this.checkSnapshotPathTraverse(snapshotPath, user);
        return this.getSnapshotPathEntry(snapshotPath);
      }
      checkTraverse(this.#entries, normalized, user, false);
      const entry = this.#entries.get(normalized);
      if (entry === undefined) return undefined;
      return toPublicEntry(entry, this.#snapshottableDirectories.has(entry.fileId));
    });
  }

  getContentSummary(path: string, user: HdfsNamespaceUser): Promise<ContentSummary> {
    return this.runExclusive(() => this.getContentSummaryUnlocked(normalizeNamespacePath(path), user));
  }

  getQuotaUsage(path: string, user: HdfsNamespaceUser): Promise<QuotaUsage> {
    return this.runExclusive(() => {
      const summary = this.getContentSummaryUnlocked(normalizeNamespacePath(path), user);
      return new QuotaUsage({
        fileAndDirectoryCount: summary.getFileCount() + summary.getDirectoryCount(),
        quota: summary.getQuota(),
        spaceConsumed: summary.getSpaceConsumed(),
        spaceQuota: summary.getSpaceQuota(),
        storageTypeQuotaInfos: summary.getStorageTypeQuotaInfos(),
      });
    });
  }

  setQuota(
    path: string,
    namespaceQuota: number | bigint,
    spaceQuota: number | bigint,
    user: HdfsNamespaceUser,
    storageType?: number,
  ): Promise<void> {
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      checkTraverse(this.#entries, normalized, user, false);
      const directory = this.#entries.get(normalized);
      if (directory === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${normalized}`);
      if (!directory.directory) throw new IOException(`Path is not a directory: ${normalized}`);
      const parent = this.#entries.get(parentOf(normalized));
      if (user.permissionsEnabled && !user.isSuperuser
        && (!this.#allowOwnerSetQuota || parent?.owner !== user.name)) {
        throw new AccessControlException(this.#allowOwnerSetQuota
          ? `Access denied for user ${user.name}; superuser or owner of parent folder is required`
          : `Access denied for user ${user.name}; superuser privilege is required`);
      }

      const requestedNamespaceQuota = normalizeQuotaInput(namespaceQuota, 'namespace quota');
      const requestedSpaceQuota = normalizeQuotaInput(spaceQuota, storageType === undefined ? 'space quota' : 'storage type quota');
      if (storageType !== undefined) {
        if (!this.#quotaByStorageTypeEnabled) {
          throw new UnsupportedOperationException('Storage type quotas are disabled by dfs.quota.by.storagetype.enabled');
        }
        if (!isQuotaStorageType(storageType)) {
          throw new IOException(`Storage type does not support quotas: ${storageType}`);
        }
        if (requestedNamespaceQuota !== HDFS_QUOTA_DONT_SET) {
          throw new IOException('Storage type quota requests must leave the namespace quota unchanged');
        }
        const currentQuota = directory.storageTypeQuotas?.get(storageType) ?? -1n;
        const nextQuota = requestedSpaceQuota === HDFS_QUOTA_DONT_SET ? currentQuota : requestedSpaceQuota;
        const quotas = new Map(directory.storageTypeQuotas ?? []);
        if (nextQuota === HDFS_QUOTA_RESET) quotas.delete(storageType);
        else quotas.set(storageType, nextQuota);
        if (!sameQuotaMap(directory.storageTypeQuotas, quotas)) {
          directory.storageTypeQuotas = quotas;
          edit = { kind: 'setQuotaByStorageType', path: normalized, storageType, quota: nextQuota };
        }
        return;
      }

      const nextNamespaceQuota = requestedNamespaceQuota === HDFS_QUOTA_DONT_SET
        ? directory.namespaceQuota ?? -1n
        : normalized === '/' && requestedNamespaceQuota === HDFS_QUOTA_RESET
          ? directory.namespaceQuota ?? -1n
          : requestedNamespaceQuota;
      const nextSpaceQuota = requestedSpaceQuota === HDFS_QUOTA_DONT_SET
        ? directory.spaceQuota ?? -1n
        : requestedSpaceQuota;
      if ((directory.namespaceQuota ?? -1n) !== nextNamespaceQuota
        || (directory.spaceQuota ?? -1n) !== nextSpaceQuota) {
        directory.namespaceQuota = nextNamespaceQuota;
        directory.spaceQuota = nextSpaceQuota;
        edit = { kind: 'setQuota', path: normalized, namespaceQuota: nextNamespaceQuota, spaceQuota: nextSpaceQuota };
      }
    }, () => edit === undefined ? [] : [edit]);
  }

  setStoragePolicy(path: string, policyId: number, user: HdfsNamespaceUser): Promise<void> {
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      if (!this.#storagePolicyEnabled) {
        throw new UnsupportedOperationException('HDFS storage policies are disabled by dfs.storage.policy.enabled');
      }
      if (this.#storagePolicySuperuserOnly && !user.isSuperuser) {
        throw new AccessControlException('Only a superuser can change HDFS storage policies');
      }
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      checkTraverse(this.#entries, normalized, user, false);
      const entry = this.#entries.get(normalized);
      if (entry === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${normalized}`);
      if (!entry.directory && entry.symlink !== undefined) {
        throw new FileNotFoundException(`HDFS storage policies can only be set on files and directories: ${normalized}`);
      }
      checkWrite(entry, user);
      if (policyId !== 0 && getHdfsBlockStoragePolicy(policyId) === undefined) {
        throw new IllegalArgumentException(`Unknown HDFS storage policy ID: ${policyId}`);
      }
      const previousPolicyId = entry.storagePolicyId ?? 0;
      if (!entry.directory && policyId !== 0 && getHdfsBlockStoragePolicy(policyId)?.name === 'LAZY_PERSIST') {
        throw new IllegalArgumentException('LAZY_PERSIST cannot be set on a file after it has been created');
      }
      if (!entry.directory && previousPolicyId === 15) {
        throw new IllegalArgumentException('The existing LAZY_PERSIST storage policy cannot be changed after file creation');
      }
      if (previousPolicyId === policyId) return;
      setEntryStoragePolicyId(entry, policyId);
      edit = { kind: 'setStoragePolicy', path: normalized, policyId };
    }, () => edit === undefined ? [] : [edit]);
  }

  setErasureCodingPolicy(path: string, policyName: string, user: HdfsNamespaceUser): Promise<void> {
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      checkTraverse(this.#entries, normalized, user, false);
      const entry = this.#entries.get(normalized);
      if (entry === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${normalized}`);
      if (!entry.directory) {
        throw new IOException(`Erasure coding policies can only be set on directories: ${normalized}`);
      }
      checkWrite(entry, user);
      const policy = getHdfsErasureCodingPolicyByName(policyName, this.#erasureCodingPolicies);
      if (policy === undefined || !this.isErasureCodingPolicyEnabled(policy)) {
        throw new IllegalArgumentException(`Erasure coding policy is not enabled: ${policyName}`);
      }
      const currentName = getErasureCodingPolicyNameFromXAttrs(entry.xAttrs);
      if (currentName === policy.name) return;
      const xAttr = validateXAttr({
        ...erasureCodingPolicyXAttr,
        value: encodeHdfsErasureCodingPolicyXAttrValue(policy.name),
      });
      this.validateXAttrSize(xAttr);
      entry.xAttrs = [xAttr, ...(entry.xAttrs ?? []).filter((value) => (
        xAttrKey(value) !== xAttrKey(erasureCodingPolicyXAttr)
      ))];
      edit = { kind: 'setXAttr', path: normalized, xAttrs: [xAttr] };
    }, () => edit === undefined ? [] : [edit]);
  }

  getErasureCodingPolicies(): readonly HdfsErasureCodingPolicy[] {
    return this.#erasureCodingPolicies.map((policy) => (
      policy.state === HdfsErasureCodingPolicyState.DISABLED
        && policy.name === this.#defaultErasureCodingPolicyName
        ? { ...policy, state: HdfsErasureCodingPolicyState.ENABLED }
        : policy
    ));
  }

  unsetErasureCodingPolicy(path: string, user: HdfsNamespaceUser): Promise<void> {
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      checkTraverse(this.#entries, normalized, user, false);
      const entry = this.#entries.get(normalized);
      if (entry === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${normalized}`);
      if (!entry.directory) {
        throw new IOException(`Erasure coding policies can only be unset on directories: ${normalized}`);
      }
      checkWrite(entry, user);
      const existing = entry.xAttrs?.find((value) => xAttrKey(value) === xAttrKey(erasureCodingPolicyXAttr));
      if (existing === undefined) {
        throw new IOException(`No erasure coding policy is explicitly set on ${normalized}`);
      }
      entry.xAttrs = (entry.xAttrs ?? []).filter((value) => (
        xAttrKey(value) !== xAttrKey(erasureCodingPolicyXAttr)
      ));
      if (entry.xAttrs.length === 0) delete entry.xAttrs;
      edit = { kind: 'removeXAttr', path: normalized, xAttrs: [erasureCodingPolicyXAttr] };
    }, () => edit === undefined ? [] : [edit]);
  }

  getErasureCodingPolicy(path: string, user: HdfsNamespaceUser): Promise<HdfsErasureCodingPolicy | undefined> {
    return this.runExclusive(() => {
      const normalized = normalizeNamespacePath(path);
      const snapshotPath = this.resolveSnapshotPath(normalized);
      let entry: MutableNamespaceEntry | undefined;
      let values: Iterable<MutableNamespaceEntry>;
      if (snapshotPath !== undefined) {
        this.checkSnapshotPathTraverse(snapshotPath, user);
        if (snapshotPath.kind === 'missing' || snapshotPath.kind === 'snapshotDirectory') {
          throw new FileNotFoundException(`HDFS path does not exist: ${normalized}`);
        }
        entry = snapshotPath.entry;
        values = snapshotPath.snapshot?.entries ?? [];
      } else {
        checkTraverse(this.#entries, normalized, user, false);
        entry = this.#entries.get(normalized);
        values = this.#entries.values();
      }
      if (entry === undefined || entry.symlink !== undefined) {
        throw new FileNotFoundException(`HDFS path does not exist: ${normalized}`);
      }
      checkRead(entry, user);
      const entries = new Map([...values].map((candidate) => [candidate.path, candidate] as const));
      const policyId = getEffectiveErasureCodingPolicyIdFromEntries(entries, entry.path, this.#erasureCodingPolicies);
      const policy = policyId === undefined
        ? undefined
        : getHdfsErasureCodingPolicyById(policyId, this.#erasureCodingPolicies);
      return policy === undefined ? undefined : this.getRuntimeErasureCodingPolicy(policy);
    });
  }

  getStoragePolicy(path: string, user: HdfsNamespaceUser): Promise<HdfsBlockStoragePolicy> {
    return this.runExclusive(() => {
      const normalized = normalizeNamespacePath(path);
      const snapshotPath = this.resolveSnapshotPath(normalized);
      let entry: MutableNamespaceEntry | undefined;
      let entries: Iterable<MutableNamespaceEntry>;
      if (snapshotPath !== undefined) {
        this.checkSnapshotPathTraverse(snapshotPath, user);
        if (snapshotPath.kind === 'missing' || snapshotPath.kind === 'snapshotDirectory') {
          throw new FileNotFoundException(`HDFS path does not exist: ${normalized}`);
        }
        entry = snapshotPath.entry;
        entries = snapshotPath.snapshot?.entries ?? [];
      } else {
        checkTraverse(this.#entries, normalized, user, false);
        entry = this.#entries.get(normalized);
        entries = this.#entries.values();
      }
      if (entry === undefined || (!entry.directory && entry.symlink !== undefined)) {
        throw new FileNotFoundException(`HDFS path does not exist: ${normalized}`);
      }
      checkRead(entry, user);
      const entriesByPath = new Map([...entries].map((candidate) => [candidate.path, candidate] as const));
      let current: MutableNamespaceEntry | undefined = entry;
      while (current !== undefined) {
        const policyId = current.storagePolicyId ?? 0;
        if (policyId !== 0) {
          const policy = getHdfsBlockStoragePolicy(policyId);
          if (policy === undefined) throw new IOException(`Unknown HDFS storage policy ID ${policyId} on ${current.path}`);
          return policy;
        }
        if (current.path === '/') break;
        current = entriesByPath.get(parentOf(current.path));
      }
      const defaultPolicy = getHdfsBlockStoragePolicy(this.#defaultStoragePolicyId);
      if (defaultPolicy === undefined) throw new IOException(`Unknown default HDFS storage policy ID: ${this.#defaultStoragePolicyId}`);
      return defaultPolicy;
    });
  }

  getStoragePolicyForBlockAllocation(path: string, user: HdfsNamespaceUser): Promise<HdfsBlockStoragePolicy> {
    return this.runExclusive(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      checkTraverse(this.#entries, normalized, user, false);
      const entry = this.#entries.get(normalized);
      if (entry === undefined || !isRegularFile(entry)) {
        throw new FileNotFoundException(`HDFS regular file does not exist: ${normalized}`);
      }
      checkWrite(entry, user);
      const policyId = this.getEffectiveStoragePolicyId(normalized);
      const policy = getHdfsBlockStoragePolicy(policyId);
      if (policy === undefined) throw new IOException(`Unknown HDFS storage policy ID ${policyId} on ${normalized}`);
      return policy;
    });
  }

  getStoragePolicies(): readonly HdfsBlockStoragePolicy[] {
    return HDFS_BLOCK_STORAGE_POLICIES;
  }

  private getEffectiveStoragePolicyId(path: string): number {
    let entry = this.#entries.get(path);
    while (entry !== undefined) {
      const policyId = entry.storagePolicyId ?? 0;
      if (policyId !== 0) return policyId;
      if (entry.path === '/') break;
      entry = this.#entries.get(parentOf(entry.path));
    }
    return this.#defaultStoragePolicyId;
  }

  private getContentSummaryUnlocked(path: string, user?: HdfsNamespaceUser): ContentSummary {
    const resolvedSnapshot = this.resolveSnapshotPath(path);
    if (resolvedSnapshot !== undefined) {
      if (user !== undefined) this.checkSnapshotPathTraverse(resolvedSnapshot, user);
      if (resolvedSnapshot.kind === 'missing') {
        throw new FileNotFoundException(`HDFS path does not exist: ${path}`);
      }
      if (resolvedSnapshot.kind === 'snapshotDirectory') {
        const snapshots = [...(this.#snapshots.get(resolvedSnapshot.root!.fileId)?.values() ?? [])];
        const entries = snapshots.flatMap((snapshot) => snapshot.entries);
        if (user !== undefined) {
          const subAccess = this.#configuration.getBoolean('dfs.permissions.ContentSummary.subAccess', false);
          checkReadExecute(resolvedSnapshot.root!, user);
          for (const snapshot of snapshots) {
            const snapshotRoot = snapshot.entries.find((entry) => entry.fileId === snapshot.rootFileId);
            checkContentSummaryDirectoryAccess(snapshot.entries, snapshotRoot, user, subAccess);
          }
        }
        return calculateContentSummary(entries, [], [], undefined, this.#quotaByStorageTypeEnabled);
      }
      if (resolvedSnapshot.entry === undefined || resolvedSnapshot.internalPath === undefined
        || resolvedSnapshot.snapshot === undefined) {
        throw new FileNotFoundException(`HDFS path does not exist: ${path}`);
      }
      const entries = resolvedSnapshot.snapshot.entries.filter((entry) => (
        isPathWithin(resolvedSnapshot.internalPath!, entry.path)
      ));
      if (user !== undefined) {
        checkContentSummaryDirectoryAccess(
          entries,
          resolvedSnapshot.entry,
          user,
          this.#configuration.getBoolean('dfs.permissions.ContentSummary.subAccess', false),
        );
      }
      return calculateContentSummary(
        entries,
        [{ id: resolvedSnapshot.snapshot.id, entries }],
        [],
        resolvedSnapshot.entry,
        this.#quotaByStorageTypeEnabled,
      );
    }

    if (user !== undefined) checkTraverse(this.#entries, path, user, false);
    const root = this.#entries.get(path);
    if (root === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${path}`);
    const currentEntries = [...this.#entries.values()].filter((entry) => isPathWithin(path, entry.path));
    const subAccess = this.#configuration.getBoolean('dfs.permissions.ContentSummary.subAccess', false);
    if (user !== undefined) checkContentSummaryDirectoryAccess(currentEntries, root, user, subAccess);

    const snapshotViews: Array<{ id: number; entries: readonly MutableNamespaceEntry[] }> = [];
    for (const fileId of this.#snapshottableDirectories) {
      const snapshotRoot = [...this.#entries.values()].find((entry) => entry.fileId === fileId);
      if (snapshotRoot === undefined || !snapshotRoot.directory
        || (!isPathWithin(snapshotRoot.path, path) && !isPathWithin(path, snapshotRoot.path))) {
        continue;
      }
      const targetWithinSnapshotRoot = isPathWithin(snapshotRoot.path, path);
      const currentTarget = this.#entries.get(path);
      for (const snapshot of this.#snapshots.get(fileId)?.values() ?? []) {
        const snapshotRootEntry = snapshot.entries.find((entry) => entry.fileId === snapshot.rootFileId);
        if (snapshotRootEntry === undefined) continue;
        let historicalRoot: MutableNamespaceEntry | undefined;
        if (targetWithinSnapshotRoot) {
          if (currentTarget === undefined) continue;
          const relativePath = path === snapshotRoot.path
            ? ''
            : path.slice(snapshotRoot.path.length).replace(/^\/+/, '');
          const previousPath = relativePath.length === 0
            ? snapshot.rootPath
            : joinNamespacePath(snapshot.rootPath, relativePath);
          historicalRoot = snapshot.entries.find((entry) => entry.fileId === currentTarget.fileId)
            ?? snapshot.entries.find((entry) => entry.path === previousPath);
        } else {
          historicalRoot = snapshotRootEntry;
        }
        if (historicalRoot === undefined) continue;
        const entries = snapshot.entries.filter((entry) => isPathWithin(historicalRoot!.path, entry.path));
        if (user !== undefined) checkContentSummaryDirectoryAccess(entries, historicalRoot, user, subAccess);
        snapshotViews.push({ id: snapshot.id, entries });
      }
    }

    const currentIds = new Set(currentEntries.map((entry) => entry.fileId));
    const historicalOnly = new Map<bigint, { readonly id: number; readonly entry: MutableNamespaceEntry }>();
    for (const snapshot of snapshotViews) {
      for (const entry of snapshot.entries) {
        if (currentIds.has(entry.fileId)) continue;
        const previous = historicalOnly.get(entry.fileId);
        if (previous === undefined || snapshot.id > previous.id) {
          historicalOnly.set(entry.fileId, { id: snapshot.id, entry });
        }
      }
    }
    return calculateContentSummary(
      currentEntries,
      snapshotViews,
      [...historicalOnly.values()].map(({ entry }) => entry),
      root,
      this.#quotaByStorageTypeEnabled,
    );
  }

  getEntryWithSymlinkResolution(
    path: string,
    user: HdfsNamespaceUser,
    allowFinalSymlink = false,
    throwOnParentNotDirectory = false,
  ): Promise<HdfsNamespacePathLookup> {
    return this.runExclusive(() => this.getEntryWithSymlinkResolutionUnlocked(
      path,
      user,
      allowFinalSymlink,
      throwOnParentNotDirectory,
    ));
  }

  renewLease(clientName: string): Promise<void> {
    return this.runExclusive(() => {
      const hasOpenFiles = [...this.#entries.values()].some((entry) => (
        entry.underConstruction && entry.clientName === clientName
      ));
      if (hasOpenFiles) this.#leaseRenewals.set(clientName, performance.now());
      else this.#leaseRenewals.delete(clientName);
    });
  }

  truncate(
    path: string,
    newLength: bigint,
    clientName: string,
    clientMachine: string,
    user: HdfsNamespaceUser,
  ): Promise<HdfsNamespaceTruncateResult> {
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      if (newLength < 0n || newLength > 0x7fff_ffff_ffff_ffffn) {
        throw new RangeError(`Invalid HDFS truncate length: ${newLength}`);
      }
      if (clientName.length === 0) throw new IOException('HDFS truncate requires a client name');
      const entry = this.#entries.get(normalized);
      if (entry === undefined) throw new FileNotFoundException(`File does not exist: ${normalized}`);
      if (!isRegularFile(entry)) throw new IOException(`HDFS path is not a regular file: ${normalized}`);
      checkTraverse(this.#entries, normalized, user, false);
      checkWrite(entry, user);
      if (entry.erasureCodingPolicyId !== undefined) {
        throw new UnsupportedOperationException(
          `Striped block truncation is required for erasure-coded HDFS file ${normalized}`,
        );
      }
      if (entry.truncateRecovery !== undefined) {
        if (entry.length === newLength) {
          return { result: false, entry: toPublicEntry(entry), removedBlocks: [] };
        }
        throw new IOException(`HDFS file is already being truncated: ${normalized}`);
      }
      if (entry.underConstruction) throw new IOException(`HDFS file is under construction: ${normalized}`);
      if (newLength > entry.length) {
        throw new IOException(`Cannot truncate ${normalized} to a larger file size: ${entry.length} -> ${newLength}`);
      }
      if (newLength === entry.length) return { result: true, entry: toPublicEntry(entry), removedBlocks: [] };

      const timestamp = BigInt(Date.now());
      const currentBlocks = entry.blocks;
      const removedBlocks: HdfsNamespaceBlock[] = [];
      const sourceIndex = currentBlocks.findIndex((block) => (
        newLength > block.fileOffset && newLength < block.fileOffset + block.numBytes
      ));
      if (sourceIndex < 0) {
        const retainedBlocks = currentBlocks.filter((block) => block.fileOffset + block.numBytes <= newLength);
        const retainedIds = new Set(retainedBlocks.map((block) => block.blockId));
        for (const block of currentBlocks) if (!retainedIds.has(block.blockId)) removedBlocks.push({ ...block });
        entry.blocks = retainedBlocks;
        entry.length = newLength;
        entry.modificationTime = timestamp;
        edit = {
          kind: 'truncate', path: normalized, clientName, clientMachine, newLength, timestamp,
        };
        return { result: true, entry: toPublicEntry(entry), removedBlocks };
      }

      const sourceBlock = currentBlocks[sourceIndex]!;
      const truncateLength = newLength - sourceBlock.fileOffset;
      const snapshotRetainsSource = this.blockIsReferencedBySnapshot(sourceBlock.blockId);
      const recoveryId = this.reserveGenerationStamp(sourceBlock.generationStamp);
      const targetBlockId = snapshotRetainsSource ? this.reserveBlockId() : sourceBlock.blockId;
      const targetBlock: MutableNamespaceBlock = {
        blockId: targetBlockId,
        generationStamp: targetBlockId === sourceBlock.blockId ? sourceBlock.generationStamp : recoveryId,
        fileOffset: sourceBlock.fileOffset,
        numBytes: truncateLength,
        complete: false,
      };
      for (const block of currentBlocks.slice(sourceIndex + 1)) removedBlocks.push({ ...block });
      entry.blocks = [...currentBlocks.slice(0, sourceIndex), targetBlock];
      entry.length = newLength;
      entry.modificationTime = timestamp;
      entry.underConstruction = true;
      entry.clientName = clientName;
      entry.clientMachine = clientMachine;
      delete entry.clientNewBlock;
      entry.truncateRecovery = {
        blockId: sourceBlock.blockId,
        sourceGenerationStamp: sourceBlock.generationStamp,
        sourceLength: sourceBlock.numBytes,
        recoveryId,
        truncateLength,
        targetLength: newLength,
      };
      this.rememberLease(clientName);
      edit = {
        kind: 'truncate',
        path: normalized,
        clientName,
        clientMachine,
        newLength,
        timestamp,
        truncateBlock: {
          blockId: targetBlock.blockId,
          generationStamp: recoveryId,
          numBytes: truncateLength,
        },
      };
      return { result: false, entry: toPublicEntry(entry), removedBlocks };
    }, () => edit === undefined ? [] : [edit]);
  }

  recoverLease(
    path: string,
    user: HdfsNamespaceUser,
    finalizedBlock?: {
      readonly blockId: bigint;
      readonly generationStamp: bigint;
      readonly numBytes: bigint;
      readonly replicaCount: number;
    },
    minimumReplication = 1,
    recoveryClientName?: string,
  ): Promise<HdfsNamespaceLeaseRecoveryResult> {
    return this.mutate(() => {
      if (!Number.isSafeInteger(minimumReplication) || minimumReplication < 1) {
        throw new RangeError(`Invalid HDFS minimum replication: ${minimumReplication}`);
      }
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      const lookup = this.getEntryWithSymlinkResolutionUnlocked(path, user, false, true);
      if (lookup.symlink !== undefined) return { result: false, symlink: lookup.symlink };
      const entry = this.#entries.get(normalized);
      if (entry === undefined) throw new FileNotFoundException(`File does not exist: ${normalized}`);
      if (!isRegularFile(entry)) throw new FileNotFoundException(`Path is not a file: ${normalized}`);
      if (!entry.underConstruction) return { result: true };
      if (user.permissionsEnabled) checkWrite(entry, user);
      if (entry.truncateRecovery !== undefined) return { result: false };
      const leaseHolder = entry.clientName;
      if (leaseHolder === undefined || !this.#leaseRenewals.has(leaseHolder)) {
        throw new IOException(`The file is under construction but no lease exists: ${normalized}`);
      }

      const incompleteBlocks = entry.blocks.filter((block) => !block.complete);
      const lastBlock = entry.blocks.at(-1);
      if (finalizedBlock !== undefined
        && incompleteBlocks.length === 1
        && incompleteBlocks[0] === lastBlock
        && lastBlock !== undefined
        && lastBlock.blockId === finalizedBlock.blockId
        && lastBlock.generationStamp === finalizedBlock.generationStamp
        && finalizedBlock.replicaCount >= minimumReplication) {
        this.commitBlockLength(entry, lastBlock, finalizedBlock.numBytes);
      }
      if (entry.blocks.some((block) => !block.complete)) {
        if (recoveryClientName !== undefined) {
          if (recoveryClientName.length === 0) throw new IOException('HDFS recoverLease requires a recovery client name');
          if (recoveryClientName !== leaseHolder) {
            entry.clientName = recoveryClientName;
            this.removeLeaseIfUnused(leaseHolder);
            this.rememberLease(recoveryClientName);
          }
        }
        return { result: false };
      }

      entry.underConstruction = false;
      delete entry.clientName;
      delete entry.clientMachine;
      delete entry.clientNewBlock;
      this.removeLeaseIfUnused(leaseHolder);
      entry.modificationTime = BigInt(Date.now());
      return { result: true };
    });
  }

  beginBlockRecovery(path: string): Promise<HdfsNamespaceBlockRecovery | undefined> {
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      const entry = this.#entries.get(normalized);
      if (entry === undefined || !isRegularFile(entry) || !entry.underConstruction) return undefined;
      const block = entry.blocks.at(-1);
      if (block === undefined || block.complete
        || entry.blocks.slice(0, -1).some((candidate) => !candidate.complete)) return undefined;
      if (entry.truncateRecovery !== undefined) {
        const recovery = entry.truncateRecovery;
        if (recovery.truncateLength !== block.numBytes
          || recovery.targetLength !== entry.length
          || recovery.blockId === 0n) return undefined;
        return {
          block: {
            blockId: recovery.blockId,
            generationStamp: recovery.sourceGenerationStamp,
            fileOffset: block.fileOffset,
            numBytes: recovery.sourceLength,
            complete: true,
          },
          recoveryId: recovery.recoveryId,
          truncateLength: recovery.truncateLength,
          truncateBlock: {
            blockId: block.blockId,
            generationStamp: recovery.recoveryId,
            fileOffset: block.fileOffset,
            numBytes: recovery.truncateLength,
            complete: false,
          },
        };
      }
      if (this.#nextGenerationStamp >= 0xffff_ffff_ffff_ffffn) {
        throw new IOException('HDFS block recovery generation stamp space is exhausted');
      }
      if (this.#nextGenerationStamp <= block.generationStamp) {
        if (block.generationStamp >= 0xffff_ffff_ffff_fffen) {
          throw new IOException('HDFS block recovery generation stamp space is exhausted');
        }
        this.#nextGenerationStamp = block.generationStamp + 1n;
      }
      const recoveryId = this.#nextGenerationStamp++;
      return {
        block: { ...block },
        recoveryId,
      };
    }, () => undefined);
  }

  commitBlockSynchronization(
    blockId: bigint,
    generationStamp: bigint,
    newGenerationStamp: bigint,
    newLength: bigint,
    closeFile: boolean,
    deleteBlock: boolean,
  ): Promise<HdfsNamespaceBlockSynchronizationResult> {
    let closeEdit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      if (newGenerationStamp <= generationStamp || newGenerationStamp > 0xffff_ffff_ffff_ffffn) {
        throw new IOException(`Invalid HDFS block recovery generation stamp: ${newGenerationStamp}`);
      }
      const truncateEntry = [...this.#entries.values()].find((candidate) => (
        candidate.truncateRecovery?.blockId === blockId
      ));
      if (truncateEntry !== undefined) {
        const recovery = truncateEntry.truncateRecovery!;
        const target = truncateEntry.blocks.at(-1);
        if (generationStamp !== recovery.sourceGenerationStamp
          || newGenerationStamp !== recovery.recoveryId
          || !truncateEntry.underConstruction
          || target === undefined
          || target.complete
          || target.numBytes !== recovery.truncateLength
          || target.fileOffset + target.numBytes !== recovery.targetLength) {
          throw new IOException(`HDFS truncate block ${blockId} is not the current block under recovery`);
        }
        if (!closeFile) throw new IOException(`HDFS truncate recovery for block ${blockId} must close the file`);
        if (deleteBlock) {
          truncateEntry.blocks.pop();
          truncateEntry.length = target.fileOffset;
        } else {
          if (newLength !== recovery.truncateLength) {
            throw new IOException(`Recovered HDFS truncate block has length ${newLength}; expected ${recovery.truncateLength}`);
          }
          target.generationStamp = newGenerationStamp;
          target.numBytes = newLength;
          target.complete = true;
          truncateEntry.length = target.fileOffset + newLength;
        }
        this.finalizeSnapshotTruncateEntries(truncateEntry.fileId, recovery, truncateEntry.blocks);
        const leaseHolder = truncateEntry.clientName;
        truncateEntry.underConstruction = false;
        delete truncateEntry.clientName;
        delete truncateEntry.clientMachine;
        delete truncateEntry.clientNewBlock;
        delete truncateEntry.truncateRecovery;
        if (leaseHolder !== undefined) this.removeLeaseIfUnused(leaseHolder);
        truncateEntry.modificationTime = BigInt(Date.now());
        closeEdit = this.createCloseEdit(truncateEntry);
        return {
          result: true,
          ...(deleteBlock ? {} : { block: { ...target } }),
          copyOnTruncate: target.blockId !== recovery.blockId,
        };
      }
      if (closeFile && !deleteBlock) {
        const completedCopy = [...this.#entries.values()].find((candidate) => {
          if (!isRegularFile(candidate) || candidate.underConstruction) return false;
          if (!candidate.blocks.some((target) => target.blockId !== blockId && target.complete
            && target.generationStamp === newGenerationStamp && target.numBytes === newLength)) return false;
          return this.snapshotReferencesBlock(candidate.fileId, blockId, generationStamp);
        });
        const target = completedCopy?.blocks.find((block) => block.blockId !== blockId && block.complete
          && block.generationStamp === newGenerationStamp && block.numBytes === newLength);
        if (completedCopy !== undefined && target !== undefined) {
          return { result: true, block: { ...target }, copyOnTruncate: true };
        }
      }
      const entry = [...this.#entries.values()].find((candidate) => (
        candidate.blocks.some((block) => block.blockId === blockId)
      ));
      if (entry === undefined || !isRegularFile(entry)) return { result: false };
      const blockIndex = entry.blocks.findIndex((block) => block.blockId === blockId);
      const block = entry.blocks[blockIndex];
      if (block === undefined) return { result: false };
      if (block.generationStamp === newGenerationStamp
        && block.numBytes === newLength
        && !deleteBlock
        && ((closeFile && !entry.underConstruction && block.complete)
          || (!closeFile && entry.underConstruction && !block.complete))) {
        return { result: true, block: { ...block }, copyOnTruncate: false };
      }
      if (!entry.underConstruction || blockIndex !== entry.blocks.length - 1
        || block.complete || block.generationStamp !== generationStamp) {
        throw new IOException(`HDFS block ${blockId} is not the current block under recovery`);
      }
      if (newLength < 0n || newLength > entry.blockSize) {
        throw new IOException(`Invalid recovered HDFS block length: ${newLength}`);
      }
      const leaseHolder = entry.clientName;
      if (deleteBlock) {
        entry.blocks.pop();
        entry.length = entry.blocks.reduce((length, candidate) => length + candidate.numBytes, 0n);
      } else {
        block.generationStamp = newGenerationStamp;
        if (closeFile) this.commitBlockLength(entry, block, newLength);
        else block.numBytes = newLength;
      }
      if (closeFile) {
        entry.underConstruction = false;
        delete entry.clientName;
        delete entry.clientMachine;
        delete entry.clientNewBlock;
        if (leaseHolder !== undefined) this.removeLeaseIfUnused(leaseHolder);
        entry.modificationTime = BigInt(Date.now());
        closeEdit = this.createCloseEdit(entry);
      }
      return {
        result: true,
        ...(deleteBlock ? {} : { block: { ...block } }),
        copyOnTruncate: false,
      };
    }, () => closeEdit === undefined ? [] : [closeEdit]);
  }

  checkAccess(path: string, action: FsAction, user: HdfsNamespaceUser): Promise<void> {
    return this.runExclusive(() => {
      if (!isFsAction(action)) throw new RangeError(`Invalid HDFS access action: ${action}`);
      let currentPath = normalizeNamespacePath(path);
      const visitedPaths = new Set<string>();
      for (let depth = 0; depth < 40; depth += 1) {
        if (visitedPaths.has(currentPath)) {
          throw new IOException(`Too many symbolic links while resolving ${path}`);
        }
        visitedPaths.add(currentPath);
        const lookup = this.getEntryWithSymlinkResolutionUnlocked(currentPath, user, false, true);
        if (lookup.symlink !== undefined) {
          currentPath = resolveNamespaceSymlinkPath(lookup.symlink);
          continue;
        }
        const entry = lookup.entry;
        if (entry === undefined) throw new FileNotFoundException(`Path not found: ${currentPath}`);
        if ((permissionBits(entry, user) & action) !== action) {
          const actionName = FsAction[action];
          const inodeType = entry.directory ? 'd' : '-';
          const aclMarker = entry.aclEntries === undefined ? '' : '+';
          throw new AccessControlException(
            `Permission denied: user=${user.name}, access=${actionName}, inode="${entry.path}":${entry.owner}:${entry.group}:${inodeType}${new FsPermission(entry.permission)}${aclMarker}`,
          );
        }
        return;
      }
      throw new IOException(`Too many symbolic links while resolving ${path}`);
    });
  }

  private getEntryWithSymlinkResolutionUnlocked(
    path: string,
    user: HdfsNamespaceUser,
    allowFinalSymlink = false,
    throwOnParentNotDirectory = false,
  ): HdfsNamespacePathLookup {
    const normalized = normalizeNamespacePath(path);
    const snapshotPath = this.resolveSnapshotPath(normalized);
    if (snapshotPath !== undefined) {
      this.checkSnapshotPathTraverse(snapshotPath, user);
      if (snapshotPath.kind === 'snapshotDirectory') {
        return { entry: this.getSnapshotPathEntry(snapshotPath)! };
      }
      if (snapshotPath.kind !== 'snapshotEntry' || snapshotPath.snapshot === undefined) return {};
      const snapshotEntries = new Map(snapshotPath.snapshot.entries.map((entry) => [entry.path, entry] as const));
      let current = snapshotPath.snapshot.rootPath;
      const relativeComponents = snapshotPath.relativeComponents ?? [];
      for (let index = 0; index < relativeComponents.length; index += 1) {
        current = joinNamespacePath(current, relativeComponents[index]!);
        const entry = snapshotEntries.get(current);
        if (entry === undefined) return {};
        const isFinalComponent = index === relativeComponents.length - 1;
        const virtualLinkPath = snapshotVirtualPath(
          snapshotPath.currentRootPath,
          snapshotPath.snapshot.name,
          relativeComponents.slice(0, index + 1),
        );
        if (entry.symlink !== undefined) {
          if (isFinalComponent && allowFinalSymlink) {
            return { entry: { ...toPublicEntry(entry), path: virtualLinkPath } };
          }
          return {
            symlink: {
              path: virtualLinkPath,
              target: entry.symlink,
              remainingPath: relativeComponents.slice(index + 1).join('/'),
            },
          };
        }
        if (!isFinalComponent && !entry.directory) {
          if (throwOnParentNotDirectory) throw new ParentNotDirectoryException(`Path is not a directory: ${current}`);
          return {};
        }
      }
      const entry = snapshotEntries.get(snapshotPath.internalPath!);
      return entry === undefined
        ? {}
        : { entry: { ...toPublicEntry(entry), path: normalized } };
    }
    checkTraverse(this.#entries, normalized, user, false);
    const components = normalized.split('/').filter((component) => component.length > 0);
    let current = '';
    for (let index = 0; index < components.length; index += 1) {
      current += `/${components[index]}`;
      const entry = this.#entries.get(current);
      if (entry === undefined) return {};
      const isFinalComponent = index === components.length - 1;
      if (entry.symlink !== undefined) {
        if (isFinalComponent && allowFinalSymlink) {
          return { entry: toPublicEntry(entry, this.#snapshottableDirectories.has(entry.fileId)) };
        }
        return {
          symlink: {
            path: current,
            target: entry.symlink,
            remainingPath: components.slice(index + 1).join('/'),
          },
        };
      }
      if (!isFinalComponent && !entry.directory) {
        if (throwOnParentNotDirectory) throw new ParentNotDirectoryException(`Path is not a directory: ${current}`);
        return {};
      }
    }
    const entry = this.#entries.get(normalized);
    return entry === undefined
      ? {}
      : { entry: toPublicEntry(entry, this.#snapshottableDirectories.has(entry.fileId)) };
  }

  createFile(
    path: string,
    options: HdfsNamespaceCreateOptions,
    user: HdfsNamespaceUser,
  ): Promise<HdfsNamespaceCreateResult> {
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      if (normalized === '/') throw new IOException('Cannot create a file at the HDFS root');
      if (options.clientName.length === 0) throw new IOException('HDFS create requires a client name');
      const requestedStoragePolicyName = options.storagePolicy?.trim();
      const requestedStoragePolicy = requestedStoragePolicyName === undefined || requestedStoragePolicyName.length === 0
        ? undefined
        : getHdfsBlockStoragePolicyByName(requestedStoragePolicyName);
      if (requestedStoragePolicyName !== undefined && requestedStoragePolicyName.length > 0
        && requestedStoragePolicy === undefined) {
        throw new IllegalArgumentException(`Cannot find a block policy with the name ${requestedStoragePolicyName}`);
      }
      const requestedErasureCodingPolicyName = options.erasureCodingPolicy?.trim();
      const requestedErasureCodingPolicy = requestedErasureCodingPolicyName === undefined
        || requestedErasureCodingPolicyName.length === 0
        ? undefined
        : getHdfsErasureCodingPolicyByName(requestedErasureCodingPolicyName, this.#erasureCodingPolicies);
      if (requestedErasureCodingPolicyName !== undefined && requestedErasureCodingPolicyName.length > 0
        && (requestedErasureCodingPolicy === undefined || !this.isErasureCodingPolicyEnabled(requestedErasureCodingPolicy))) {
        throw new IllegalArgumentException(`Erasure coding policy is not enabled: ${requestedErasureCodingPolicyName}`);
      }
      if (!Number.isInteger(options.replication) || options.replication < 1 || options.replication > 0x7fff) {
        throw new RangeError(`Invalid HDFS replication factor: ${options.replication}`);
      }
      if (options.blockSize <= 0n) throw new RangeError(`Invalid HDFS block size: ${options.blockSize}`);
      const parentPath = parentOf(normalized);
      this.ensureParent(parentPath, options.createParent, options.permission, options.owner, options.group, user, true);
      checkWriteExecute(this.#entries.get(parentPath)!, user);
      const existing = this.#entries.get(normalized);
      if (existing !== undefined) {
        if (existing.directory || existing.symlink !== undefined) throw new IOException(`HDFS path is not a regular file: ${normalized}`);
        if (!options.overwrite) throw new IOException(`HDFS path already exists: ${normalized}`);
        if (existing.underConstruction) throw new IOException(`HDFS file is already being written: ${normalized}`);
        this.#entries.delete(normalized);
      }
      const overwritten = existing === undefined ? undefined : toPublicEntry(existing);
      const now = BigInt(Date.now());
      const parent = this.#entries.get(parentPath)!;
      const maskedPermission = new FsPermission(options.permission).toShort();
      const inheritUnmaskedPermission = this.#posixAclInheritanceEnabled && options.unmaskedPermission !== undefined;
      const inheritedStoragePolicy = getHdfsBlockStoragePolicy(this.getEffectiveStoragePolicyId(parentPath));
      if (inheritedStoragePolicy === undefined) {
        throw new IOException(`Unknown inherited HDFS storage policy on ${parentPath}`);
      }
      const storagePolicyId = requestedStoragePolicy?.id
        ?? (inheritedStoragePolicy.name === 'LAZY_PERSIST' ? inheritedStoragePolicy.id : undefined);
      const erasureCodingPolicyId = requestedErasureCodingPolicy?.id
        ?? getEffectiveErasureCodingPolicyIdFromEntries(
          this.#entries,
          parentPath,
          this.#erasureCodingPolicies,
        );
      const entry: MutableNamespaceEntry = {
        path: normalized,
        fileId: this.#nextFileId++,
        directory: false,
        permission: inheritUnmaskedPermission
          ? new FsPermission(options.unmaskedPermission!).toShort()
          : maskedPermission,
        owner: options.owner,
        group: options.group,
        ...(storagePolicyId === undefined ? {} : { storagePolicyId }),
        ...(erasureCodingPolicyId === undefined ? {} : { erasureCodingPolicyId }),
        modificationTime: now,
        accessTime: now,
        replication: options.replication,
        blockSize: options.blockSize,
        length: 0n,
        underConstruction: true,
        clientName: options.clientName,
        clientMachine: options.clientMachine ?? '',
        blocks: [],
      };
      const inheritedAcl = applyDefaultAcl(parent, entry);
      if (inheritUnmaskedPermission && !inheritedAcl) entry.permission = maskedPermission;
      this.#entries.set(normalized, entry);
      this.rememberLease(options.clientName);
      updateDirectoryModificationTime(parent, now);
      return {
        entry: toPublicEntry(entry),
        ...(overwritten === undefined ? {} : { overwritten }),
      };
    });
  }

  createSymlink(path: string, target: string, options: HdfsNamespaceSymlinkOptions, user: HdfsNamespaceUser): Promise<void> {
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      if (normalized === '/') throw new IOException('Cannot create a symbolic link at the HDFS root');
      if (target.length === 0 || target.includes('\0')) throw new IOException(`Invalid symbolic link target: ${target}`);
      if (target === '/.reserved' || target.startsWith('/.reserved/')) {
        throw new IOException(`Invalid symbolic link target: ${target}`);
      }
      if (normalized === '/.reserved' || normalized.startsWith('/.reserved/')) {
        throw new IOException(`Invalid symbolic link path: ${normalized}`);
      }
      if (this.#entries.has(normalized)) throw new IOException(`HDFS path already exists: ${normalized}`);
      const parentPath = parentOf(normalized);
      this.ensureParent(parentPath, options.createParent, options.permission, options.owner, options.group, user, true);
      const parent = this.#entries.get(parentPath);
      if (parent === undefined || !parent.directory) throw new IOException(`HDFS parent directory does not exist: ${parentPath}`);
      checkWriteExecute(parent, user);
      const timestamp = BigInt(Date.now());
      this.#entries.set(normalized, {
        path: normalized,
        fileId: this.#nextFileId++,
        directory: false,
        symlink: target,
        permission: 0o777,
        owner: options.owner,
        group: options.group,
        modificationTime: timestamp,
        accessTime: timestamp,
        replication: 0,
        blockSize: 0n,
        length: 0n,
        underConstruction: false,
        blocks: [],
      });
      updateDirectoryModificationTime(parent, timestamp);
    });
  }

  getLinkTarget(path: string, user: HdfsNamespaceUser): Promise<string> {
    return this.runExclusive(() => {
      const normalized = normalizeNamespacePath(path);
      const snapshotPath = this.resolveSnapshotPath(normalized);
      if (snapshotPath !== undefined) {
        this.checkSnapshotPathTraverse(snapshotPath, user);
        const entry = snapshotPath.entry;
        if (entry === undefined) throw new IOException(`HDFS path does not exist: ${normalized}`);
        if (entry.symlink === undefined) throw new IOException(`Path is not a symbolic link: ${normalized}`);
        return entry.symlink;
      }
      checkTraverse(this.#entries, normalized, user, false);
      const entry = this.#entries.get(normalized);
      if (entry === undefined) throw new IOException(`HDFS path does not exist: ${normalized}`);
      if (entry.symlink === undefined) throw new IOException(`Path is not a symbolic link: ${normalized}`);
      return entry.symlink;
    });
  }

  append(
    path: string,
    clientName: string,
    user: HdfsNamespaceUser,
    clientMachine = '',
    newBlock = false,
  ): Promise<HdfsNamespaceEntry> {
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      const entry = this.#entries.get(normalized);
      if (entry === undefined) throw new IOException(`HDFS path does not exist: ${normalized}`);
      if (!isRegularFile(entry)) throw new IOException(`HDFS path is not a regular file: ${normalized}`);
      if (entry.underConstruction) throw new IOException(`HDFS file is already being written: ${normalized}`);
      checkTraverse(this.#entries, normalized, user, false);
      checkWrite(entry, user);
      entry.underConstruction = true;
      entry.clientName = clientName;
      entry.clientMachine = clientMachine;
      entry.clientNewBlock = newBlock;
      this.rememberLease(clientName);
      return toPublicEntry(entry);
    });
  }

  addBlock(
    path: string,
    clientName: string,
    previous: { readonly blockId: bigint; readonly generationStamp: bigint; readonly numBytes: bigint } | undefined,
    user: HdfsNamespaceUser,
    fileId = 0n,
  ): Promise<{ readonly entry: HdfsNamespaceEntry; readonly block: HdfsNamespaceBlock }> {
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      const entry = this.requireWritableFile(normalized, clientName, fileId);
      if (entry.truncateRecovery !== undefined) {
        throw new IOException(`HDFS file is being truncated: ${normalized}`);
      }
      checkTraverse(this.#entries, normalized, user, false);
      checkWrite(entry, user);
      const lastBlock = entry.blocks.at(-1);
      if (lastBlock !== undefined) {
        if (previous === undefined
          || previous.blockId !== lastBlock.blockId
          || previous.generationStamp !== lastBlock.generationStamp) {
          throw new IOException(`HDFS previous block does not match the last block for ${normalized}`);
        }
        if (lastBlock.complete) {
          if (previous.numBytes !== lastBlock.numBytes) {
            throw new IOException(`HDFS previous block length ${previous.numBytes} does not match ${lastBlock.numBytes}`);
          }
        } else {
          this.commitBlockLength(entry, lastBlock, previous.numBytes);
        }
      } else if (previous !== undefined) {
        throw new IOException(`HDFS file ${normalized} does not have a previous block`);
      }
      const block: MutableNamespaceBlock = {
        blockId: entry.erasureCodingPolicyId === undefined
          ? this.reserveBlockId()
          : this.reserveStripedBlockGroupId(),
        generationStamp: this.#nextGenerationStamp++,
        fileOffset: entry.length,
        numBytes: 0n,
        complete: false,
      };
      entry.blocks.push(block);
      return { entry: toPublicEntry(entry), block: { ...block } };
    });
  }

  abandonBlock(
    path: string,
    clientName: string,
    blockId: bigint,
    generationStamp: bigint,
    user: HdfsNamespaceUser,
    fileId = 0n,
  ): Promise<boolean> {
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      const entry = this.requireWritableFile(normalized, clientName, fileId);
      if (entry.truncateRecovery !== undefined) {
        throw new IOException(`HDFS file is being truncated: ${normalized}`);
      }
      checkTraverse(this.#entries, normalized, user, false);
      checkWrite(entry, user);
      const last = entry.blocks.at(-1);
      if (last === undefined || last.complete || last.blockId !== blockId || last.generationStamp !== generationStamp) {
        return false;
      }
      entry.blocks.pop();
      return true;
    });
  }

  complete(
    path: string,
    clientName: string,
    lastBlock: { readonly blockId: bigint; readonly generationStamp: bigint; readonly numBytes: bigint } | undefined,
    user: HdfsNamespaceUser,
    fileId = 0n,
  ): Promise<{ readonly result: boolean; readonly entry: HdfsNamespaceEntry }> {
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      const current = this.#entries.get(normalized);
      if (current?.truncateRecovery !== undefined) {
        return { result: false, entry: toPublicEntry(current) };
      }
      const entry = this.requireWritableFile(normalized, clientName, fileId);
      checkTraverse(this.#entries, normalized, user, false);
      checkWrite(entry, user);
      const pending = entry.blocks.at(-1);
      if (pending !== undefined && !pending.complete) {
        if (lastBlock === undefined
          || lastBlock.blockId !== pending.blockId
          || lastBlock.generationStamp !== pending.generationStamp) {
          return { result: false, entry: toPublicEntry(entry) };
        }
        if (lastBlock.numBytes > this.getMaximumLogicalBlockLength(entry)) {
          throw new IOException('HDFS block length exceeds the configured block group size');
        }
        this.commitBlockLength(entry, pending, lastBlock.numBytes);
      } else if (lastBlock !== undefined) {
        if (pending === undefined
          || pending.blockId !== lastBlock.blockId
          || pending.generationStamp !== lastBlock.generationStamp
          || pending.numBytes !== lastBlock.numBytes) {
          return { result: false, entry: toPublicEntry(entry) };
        }
      }
      const leaseHolder = entry.clientName;
      entry.underConstruction = false;
      delete entry.clientName;
      delete entry.clientMachine;
      delete entry.clientNewBlock;
      if (leaseHolder !== undefined) this.removeLeaseIfUnused(leaseHolder);
      entry.modificationTime = BigInt(Date.now());
      return { result: true, entry: toPublicEntry(entry) };
    });
  }

  mkdirs(path: string, options: HdfsNamespaceMkdirsOptions, user: HdfsNamespaceUser): Promise<boolean> {
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      const existing = this.#entries.get(normalized);
      checkTraverse(this.#entries, normalized, user, false);
      if (existing !== undefined) return existing.directory;
      let parent = parentOf(normalized);
      if (!this.#entries.has(parent) && !options.createParent) return false;
      this.ensureParent(parent, options.createParent, options.permission | 0o300, options.owner, options.group, user);
      if (!this.#entries.get(parent)?.directory) return false;
      const parentEntry = this.#entries.get(parent)!;
      checkWriteExecute(parentEntry, user);
      const timestamp = BigInt(Date.now());
      const maskedPermission = new FsPermission(options.permission).toShort();
      const inheritUnmaskedPermission = this.#posixAclInheritanceEnabled && options.unmaskedPermission !== undefined;
      const entry: MutableNamespaceEntry = {
        path: normalized,
        fileId: this.#nextFileId++,
        directory: true,
        permission: inheritUnmaskedPermission
          ? new FsPermission(options.unmaskedPermission!).toShort()
          : maskedPermission,
        owner: options.owner,
        group: options.group,
        modificationTime: timestamp,
        accessTime: timestamp,
        replication: 0,
        blockSize: 0n,
        length: 0n,
        underConstruction: false,
        blocks: [],
      };
      const inheritedAcl = applyDefaultAcl(parentEntry, entry);
      if (inheritUnmaskedPermission && !inheritedAcl) entry.permission = maskedPermission;
      this.#entries.set(normalized, entry);
      updateDirectoryModificationTime(parentEntry, timestamp);
      return true;
    });
  }

  setPermission(path: string, permission: number, user: HdfsNamespaceUser): Promise<void> {
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      const entry = this.#entries.get(normalized);
      if (entry === undefined) throw new IOException(`HDFS path does not exist: ${normalized}`);
      checkTraverse(this.#entries, normalized, user, false);
      if (entry.owner !== user.name && !user.isSuperuser) throw new IOException(`Permission denied: ${normalized}`);
      entry.permission = new FsPermission(permission).toShort();
      if (entry.aclEntries !== undefined) updateAclEntriesFromMode(entry);
    });
  }

  getAclStatus(path: string, user: HdfsNamespaceUser): Promise<AclStatus> {
    return this.runExclusive(() => {
      this.assertAclsEnabled();
      const normalized = normalizeNamespacePath(path);
      const snapshotPath = this.resolveSnapshotPath(normalized);
      if (snapshotPath !== undefined) this.checkSnapshotPathTraverse(snapshotPath, user);
      const entry = snapshotPath === undefined ? this.#entries.get(normalized) : snapshotPath.entry ?? snapshotPath.root;
      if (entry === undefined) throw new IOException(`HDFS path does not exist: ${normalized}`);
      if (snapshotPath === undefined) checkTraverse(this.#entries, normalized, user, false);
      const logicalAcl = getLogicalAcl(entry);
      const access = logicalAcl.filter((aclEntry) => aclEntry.scope === AclEntryScope.ACCESS);
      const featureEntries = isMinimalAcl(access)
        ? logicalAcl.filter((aclEntry) => aclEntry.scope === AclEntryScope.DEFAULT)
        : [...access.slice(1, -2), ...logicalAcl.filter((aclEntry) => aclEntry.scope === AclEntryScope.DEFAULT)];
      return {
        owner: entry.owner,
        group: entry.group,
        stickyBit: (entry.permission & 0o1000) !== 0,
        entries: featureEntries,
        permission: entry.permission,
      };
    });
  }

  setAcl(path: string, aclSpec: readonly AclEntry[], user: HdfsNamespaceUser): Promise<void> {
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const { entry, normalized } = this.requireAclTarget(path, user);
      const next = aclSpec.length === 0 ? removeExtendedAcl(getLogicalAcl(entry)) : replaceAclEntries(getLogicalAcl(entry), aclSpec);
      this.storeAclEntries(entry, next);
      edit = { kind: 'setAcl', path: normalized, entries: aclSpec.length === 0 ? [] : next };
    }, () => edit === undefined ? [] : [edit]);
  }

  setXAttr(
    path: string,
    xAttr: XAttr,
    flags: readonly XAttrSetFlagType[],
    user: HdfsNamespaceUser,
  ): Promise<void> {
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      this.assertXAttrsEnabled();
      const normalizedPath = resolveXAttrPath(path);
      assertWritableNamespacePath(normalizedPath.path);
      const attr = validateXAttr(xAttr);
      const setFlags = validateXAttrSetFlags(flags);
      this.checkXAttrApiPermission(attr, user, normalizedPath.raw);
      const entry = this.#entries.get(normalizedPath.path);
      if (entry === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${normalizedPath.path}`);
      checkTraverse(this.#entries, normalizedPath.path, user, false);
      checkXAttrChangeAccess(entry, attr, user);
      const current = entry.xAttrs ?? [];
      const key = xAttrKey(attr);
      const exists = current.some((value) => xAttrKey(value) === key);
      if (exists && !setFlags.includes(XAttrSetFlag.REPLACE)) {
        throw new IOException(`XAttr already exists: ${attr.namespace}.${attr.name}`);
      }
      if (!exists && !setFlags.includes(XAttrSetFlag.CREATE)) {
        throw new IOException(`XAttr does not exist: ${attr.namespace}.${attr.name}`);
      }
      this.validateXAttrSize(attr);
      const next = [attr, ...current.filter((value) => xAttrKey(value) !== key)];
      const userVisibleCount = next.filter((value) => (
        value.namespace === XAttrNamespace.USER || value.namespace === XAttrNamespace.TRUSTED
      )).length;
      if (userVisibleCount > this.#maximumXAttrsPerInode) {
        throw new IOException(`Cannot add additional XAttr to inode, would exceed limit of ${this.#maximumXAttrsPerInode}`);
      }
      if (attr.namespace === XAttrNamespace.SECURITY
        && xAttrKey(attr) === xAttrKey(unreadableBySuperuserXAttr) && attr.value !== undefined) {
        throw new AccessControlException("The xattr 'security.hdfs.unreadable.by.superuser' cannot have a value");
      }
      if (attr.namespace === XAttrNamespace.SECURITY
        && xAttrKey(attr) === xAttrKey(unreadableBySuperuserXAttr) && !isRegularFile(entry)) {
        throw new IOException("Can only set 'security.hdfs.unreadable.by.superuser' on a file");
      }
      if (entry.directory && key === xAttrKey(storagePolicyXAttr)) {
        if (attr.value === undefined || attr.value.length !== 1) {
          throw new IllegalArgumentException('HDFS storage policy XAttr must contain exactly one policy ID byte');
        }
        const policyId = attr.value[0]!;
        if (policyId !== 0 && getHdfsBlockStoragePolicy(policyId) === undefined) {
          throw new IllegalArgumentException(`Unknown HDFS storage policy ID: ${policyId}`);
        }
        setEntryStoragePolicyId(entry, policyId);
        edit = { kind: 'setStoragePolicy', path: normalizedPath.normalized, policyId };
        return;
      }
      entry.xAttrs = next.map((value) => validateXAttr(value));
      edit = { kind: 'setXAttr', path: normalizedPath.normalized, xAttrs: [attr] };
    }, () => edit === undefined ? [] : [edit]);
  }

  getXAttrs(path: string, names: readonly XAttrName[] | undefined, user: HdfsNamespaceUser): Promise<readonly XAttr[]> {
    return this.runExclusive(() => {
      this.assertXAttrsEnabled();
      const normalizedPath = resolveXAttrPath(path);
      const requested = names?.map((name) => validateXAttrName(name)) ?? [];
      if (requested.length > 0) {
        for (const name of requested) this.checkXAttrApiPermission(name, user, normalizedPath.raw);
      }
      const snapshotPath = this.resolveSnapshotPath(normalizedPath.path);
      if (snapshotPath !== undefined) this.checkSnapshotPathTraverse(snapshotPath, user);
      const entry = snapshotPath === undefined
        ? this.#entries.get(normalizedPath.path)
        : snapshotPath.entry ?? snapshotPath.root;
      if (entry === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${normalizedPath.path}`);
      if (snapshotPath === undefined) checkTraverse(this.#entries, normalizedPath.path, user, false);
      if (user.permissionsEnabled) checkRead(entry, user);
      const visible = (entry.xAttrs ?? []).filter((attr) => isXAttrVisible(attr, user, normalizedPath.raw));
      if (requested.length === 0) return visible.map((attr) => validateXAttr(attr));
      return requested.map((name) => {
        const found = visible.find((attr) => xAttrKey(attr) === xAttrKey(name));
        if (found === undefined) throw new IOException(`XAttr not found: ${name.namespace}.${name.name}`);
        return validateXAttr(found);
      });
    });
  }

  async listXAttrs(path: string, user: HdfsNamespaceUser): Promise<readonly XAttrName[]> {
    return (await this.getXAttrs(path, undefined, user)).map(({ namespace, name }) => ({ namespace, name }));
  }

  removeXAttr(path: string, name: XAttrName, user: HdfsNamespaceUser): Promise<void> {
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      this.assertXAttrsEnabled();
      const normalizedPath = resolveXAttrPath(path);
      assertWritableNamespacePath(normalizedPath.path);
      const attrName = validateXAttrName(name);
      this.checkXAttrApiPermission(attrName, user, normalizedPath.raw);
      const entry = this.#entries.get(normalizedPath.path);
      if (entry === undefined) throw new FileNotFoundException(`HDFS path does not exist: ${normalizedPath.path}`);
      checkTraverse(this.#entries, normalizedPath.path, user, false);
      checkXAttrChangeAccess(entry, attrName, user);
      const key = xAttrKey(attrName);
      if (key === xAttrKey(encryptionZoneXAttr)) {
        throw new AccessControlException('The encryption zone XAttr cannot be removed');
      }
      if (key === xAttrKey(unreadableBySuperuserXAttr)) {
        throw new AccessControlException("The xattr 'security.hdfs.unreadable.by.superuser' cannot be removed");
      }
      const current = entry.xAttrs ?? [];
      const removed = current.find((attr) => xAttrKey(attr) === key);
      if (removed === undefined) throw new IOException(`No matching attributes found for remove operation: ${attrName.namespace}.${attrName.name}`);
      if (entry.directory && key === xAttrKey(storagePolicyXAttr)) {
        setEntryStoragePolicyId(entry, 0);
        edit = { kind: 'setStoragePolicy', path: normalizedPath.normalized, policyId: 0 };
        return;
      }
      entry.xAttrs = current.filter((attr) => xAttrKey(attr) !== key).map((attr) => validateXAttr(attr));
      if (entry.xAttrs.length === 0) delete entry.xAttrs;
      edit = { kind: 'removeXAttr', path: normalizedPath.normalized, xAttrs: [attrName] };
    }, () => edit === undefined ? [] : [edit]);
  }

  modifyAclEntries(path: string, aclSpec: readonly AclEntry[], user: HdfsNamespaceUser): Promise<void> {
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const { entry, normalized } = this.requireAclTarget(path, user);
      const next = mergeAclEntries(getLogicalAcl(entry), aclSpec);
      this.storeAclEntries(entry, next);
      edit = { kind: 'setAcl', path: normalized, entries: next };
    }, () => edit === undefined ? [] : [edit]);
  }

  removeAclEntries(path: string, aclSpec: readonly AclEntry[], user: HdfsNamespaceUser): Promise<void> {
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const { entry, normalized } = this.requireAclTarget(path, user);
      const next = filterAclEntries(getLogicalAcl(entry), aclSpec);
      this.storeAclEntries(entry, next);
      edit = { kind: 'setAcl', path: normalized, entries: next };
    }, () => edit === undefined ? [] : [edit]);
  }

  removeDefaultAcl(path: string, user: HdfsNamespaceUser): Promise<void> {
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const { entry, normalized } = this.requireAclTarget(path, user);
      const next = removeDefaultAclEntries(getLogicalAcl(entry));
      this.storeAclEntries(entry, next);
      edit = { kind: 'setAcl', path: normalized, entries: next };
    }, () => edit === undefined ? [] : [edit]);
  }

  removeAcl(path: string, user: HdfsNamespaceUser): Promise<void> {
    let edit: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const { entry, normalized } = this.requireAclTarget(path, user);
      const next = removeExtendedAcl(getLogicalAcl(entry));
      this.storeAclEntries(entry, next);
      edit = { kind: 'setAcl', path: normalized, entries: [] };
    }, () => edit === undefined ? [] : [edit]);
  }

  setOwner(
    path: string,
    owner: string | undefined,
    group: string | undefined,
    user: HdfsNamespaceUser,
  ): Promise<void> {
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      const entry = this.#entries.get(normalized);
      if (entry === undefined) throw new IOException(`HDFS path does not exist: ${normalized}`);
      checkTraverse(this.#entries, normalized, user, false);
      const superuser = user.isSuperuser;
      if (!superuser && entry.owner !== user.name) throw new IOException(`Permission denied: ${normalized}`);
      if (owner !== undefined && owner.length === 0) throw new IOException('HDFS owner name must not be empty');
      if (group !== undefined && group.length === 0) throw new IOException('HDFS group name must not be empty');
      if (!superuser && owner !== undefined && owner !== user.name) {
        throw new IOException(`User ${user.name} is not a super user and cannot change the owner of ${normalized}`);
      }
      if (!superuser && group !== undefined && !user.groups.includes(group)) {
        throw new IOException(`User ${user.name} does not belong to group ${group}`);
      }
      if (owner !== undefined) entry.owner = owner;
      if (group !== undefined) entry.group = group;
    });
  }

  setReplication(
    path: string,
    replication: number,
    user: HdfsNamespaceUser,
    minimumReplication: number,
    maximumReplication: number,
  ): Promise<{ readonly result: boolean; readonly symlink?: HdfsNamespaceSymlinkResolution }> {
    let editLogOperation: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      if (!Number.isInteger(minimumReplication) || minimumReplication < 1 || minimumReplication > 0x7fff
        || !Number.isInteger(maximumReplication) || maximumReplication < minimumReplication || maximumReplication > 0x7fff) {
        throw new IOException('HDFS replication limits are invalid');
      }
      if (!Number.isInteger(replication) || replication < minimumReplication || replication > maximumReplication) {
        const reason = replication < minimumReplication
          ? ` is less than the required minimum of ${minimumReplication}`
          : ` exceeds maximum of ${maximumReplication}`;
        throw new IOException(`Requested replication factor of ${replication}${reason} for ${normalized}`);
      }
      checkTraverse(this.#entries, normalized, user, false);
      const components = normalized.split('/').filter((component) => component.length > 0);
      let current = '';
      for (let index = 0; index < components.length; index += 1) {
        current += `/${components[index]}`;
        const currentEntry = this.#entries.get(current);
        if (currentEntry === undefined) return { result: false };
        if (currentEntry.symlink !== undefined) {
          return {
            result: false,
            symlink: {
              path: current,
              target: currentEntry.symlink,
              remainingPath: components.slice(index + 1).join('/'),
            },
          };
        }
        if (index < components.length - 1 && !currentEntry.directory) return { result: false };
      }
      const entry = this.#entries.get(normalized);
      if (entry === undefined || !isRegularFile(entry)) return { result: false };
      checkWrite(entry, user);
      entry.replication = replication;
      editLogOperation = { kind: 'setReplication', path: normalized, replication };
      return { result: true };
    }, () => editLogOperation === undefined ? [] : [editLogOperation]);
  }

  setTimes(
    path: string,
    modificationTime: bigint,
    accessTime: bigint,
    user: HdfsNamespaceUser,
  ): Promise<void> {
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      const entry = this.#entries.get(normalized);
      if (entry === undefined) throw new IOException(`HDFS path does not exist: ${normalized}`);
      checkTraverse(this.#entries, normalized, user, false);
      checkWrite(entry, user);
      if (modificationTime >= 0n) entry.modificationTime = modificationTime;
      if (accessTime >= 0n) entry.accessTime = accessTime;
    });
  }

  concat(target: string, sources: readonly string[], user: HdfsNamespaceUser): Promise<void> {
    let editLogOperation: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const targetPath = normalizeNamespacePath(target);
      assertWritableNamespacePath(targetPath);
      if (sources.length === 0 || sources.length > maximumConcatSources) {
        throw new IOException(`Invalid HDFS concat source count: ${sources.length}`);
      }
      const normalizedSources = sources.map(normalizeNamespacePath);
      for (const sourcePath of normalizedSources) assertWritableNamespacePath(sourcePath);
      const targetEntry = this.#entries.get(targetPath);
      if (targetEntry === undefined || !isRegularFile(targetEntry)) {
        throw new IOException(`HDFS concat target is not a file: ${targetPath}`);
      }
      checkTraverse(this.#entries, targetPath, user, false);
      checkWrite(targetEntry, user);
      if (targetEntry.underConstruction) throw new IOException(`HDFS concat target is under construction: ${targetPath}`);

      const targetParentPath = parentOf(targetPath);
      const parent = this.#entries.get(targetParentPath);
      if (parent === undefined || !parent.directory) {
        throw new IOException(`HDFS concat target parent is missing: ${targetParentPath}`);
      }
      for (const sourcePath of normalizedSources) {
        const source = this.#entries.get(sourcePath);
        if (source === undefined || !isRegularFile(source)) {
          throw new IOException(`HDFS concat source is not a file: ${sourcePath}`);
        }
        const sourceParent = this.#entries.get(parentOf(sourcePath));
        if (sourceParent === undefined || !sourceParent.directory) {
          throw new IOException(`HDFS concat source parent is missing: ${parentOf(sourcePath)}`);
        }
        checkTraverse(this.#entries, sourcePath, user, false);
        checkRead(source, user);
        checkStickyBit(sourceParent, source, user);
        checkWriteExecute(sourceParent, user);
      }

      const timestamp = BigInt(Date.now());
      this.concatenateFiles(targetPath, normalizedSources, timestamp);
      editLogOperation = { kind: 'concat', target: targetPath, sources: normalizedSources, timestamp };
    }, () => editLogOperation === undefined ? undefined : [editLogOperation]);
  }

  rename(source: string, destination: string, user: HdfsNamespaceUser): Promise<boolean> {
    return this.renameNamespaceEntry(source, destination, user, false, false, false, false)
      .then((result) => result.moved);
  }

  renameWithOptions(
    source: string,
    destination: string,
    user: HdfsNamespaceUser,
    overwrite: boolean,
    moveToTrash = false,
  ): Promise<readonly HdfsNamespaceBlock[]> {
    return this.renameNamespaceEntry(source, destination, user, overwrite, moveToTrash, true, true)
      .then((result) => result.removedBlocks);
  }

  private renameNamespaceEntry(
    source: string,
    destination: string,
    user: HdfsNamespaceUser,
    overwrite: boolean,
    moveToTrash: boolean,
    strict: boolean,
    rename2: boolean,
  ): Promise<{ readonly moved: boolean; readonly removedBlocks: readonly HdfsNamespaceBlock[] }> {
    let editLogOperation: HdfsNamespaceEdit | undefined;
    return this.mutate(() => {
      const sourcePath = normalizeNamespacePath(source);
      let destinationPath = normalizeNamespacePath(destination);
      const failed = (error: Error) => {
        if (strict) throw error;
        return { moved: false, removedBlocks: [] };
      };
      assertWritableNamespacePath(sourcePath);
      assertWritableNamespacePath(destinationPath);
      if (sourcePath === '/') return failed(new IOException('Cannot rename the HDFS root directory'));
      if (destinationPath === '/') return failed(new IOException('Cannot rename a path to the HDFS root directory'));
      const entry = this.#entries.get(sourcePath);
      if (entry === undefined) return failed(new FileNotFoundException(`HDFS rename source does not exist: ${sourcePath}`));
      const affected = [...this.#entries.values()].filter((candidate) => (
        candidate.path === sourcePath || candidate.path.startsWith(`${sourcePath}/`)
      ));
      if (affected.some((candidate) => candidate.underConstruction)) {
        throw new IOException(`Cannot rename HDFS path while it contains a file being written: ${sourcePath}`);
      }
      const destinationEntry = this.#entries.get(destinationPath);
      if (destinationEntry?.directory) destinationPath = joinNamespacePath(destinationPath, basename(sourcePath));
      if (destinationPath === sourcePath) {
        if (strict) return failed(new FileAlreadyExistsException(`HDFS rename source and destination are the same: ${sourcePath}`));
        return { moved: true, removedBlocks: [] };
      }
      if (destinationPath.startsWith(`${sourcePath}/`)) {
        return failed(new IOException(`Cannot move a directory under itself: ${sourcePath} -> ${destinationPath}`));
      }
      const destinationParent = parentOf(destinationPath);
      const destinationParentEntry = this.#entries.get(destinationParent);
      if (destinationParentEntry === undefined) {
        return failed(new FileNotFoundException(`HDFS rename destination parent does not exist: ${destinationParent}`));
      }
      if (!destinationParentEntry.directory) {
        return failed(new ParentNotDirectoryException(`HDFS rename destination parent is not a directory: ${destinationParent}`));
      }
      const sourceParentEntry = this.#entries.get(parentOf(sourcePath));
      if (sourceParentEntry === undefined || !sourceParentEntry.directory) {
        throw new IOException(`HDFS rename source parent is missing: ${parentOf(sourcePath)}`);
      }
      checkTraverse(this.#entries, parentOf(sourcePath), user);
      checkStickyBit(sourceParentEntry, entry, user);
      checkTraverse(this.#entries, destinationParent, user);
      checkWriteExecute(sourceParentEntry, user);
      checkWriteExecute(destinationParentEntry, user);
      if (moveToTrash && entry.directory) {
        checkTrashRenameAccess(affected, user);
      }
      const currentDestination = this.#entries.get(destinationPath);
      if (currentDestination !== undefined) {
        if (strict && currentDestination.directory !== entry.directory) {
          return failed(new IOException(`HDFS rename source and destination must both be directories or both be files: ${sourcePath} -> ${destinationPath}`));
        }
        if (!overwrite) {
          return failed(new FileAlreadyExistsException(`HDFS rename destination already exists: ${destinationPath}`));
        }
        if (currentDestination.directory && [...this.#entries.values()].some((candidate) => candidate.path.startsWith(`${destinationPath}/`))) {
          return failed(new DirectoryNotEmptyException(`HDFS rename destination directory is not empty: ${destinationPath}`));
        }
        checkStickyBit(destinationParentEntry, currentDestination, user);
      }
      const removedDestinationEntries = currentDestination === undefined
        ? []
        : [...this.#entries.values()].filter((candidate) => (
          candidate.path === destinationPath || candidate.path.startsWith(`${destinationPath}/`)
        ));
      for (const removed of removedDestinationEntries) {
        if (removed.directory && (this.#snapshots.get(removed.fileId)?.size ?? 0) > 0) {
          throw new IOException(`The snapshottable directory ${removed.path} cannot be overwritten while it has snapshots`);
        }
      }
      this.removeSnapshottableDirectories(removedDestinationEntries);
      for (const removed of removedDestinationEntries) this.#entries.delete(removed.path);
      const removedBlocks = new Map<bigint, HdfsNamespaceBlock>();
      for (const removed of removedDestinationEntries) {
        for (const block of removed.blocks) {
          removedBlocks.set(block.blockId, { ...block });
        }
      }
      const timestamp = BigInt(Date.now());
      for (const candidate of affected) this.#entries.delete(candidate.path);
      for (const candidate of affected) {
        candidate.path = `${destinationPath}${candidate.path.slice(sourcePath.length)}`;
        this.#entries.set(candidate.path, candidate);
      }
      updateDirectoryModificationTime(sourceParentEntry, timestamp);
      updateDirectoryModificationTime(destinationParentEntry, timestamp);
      editLogOperation = rename2
        ? { kind: 'rename2', source: sourcePath, destination: destinationPath, timestamp, overwrite, moveToTrash }
        : { kind: 'rename', source: sourcePath, destination: destinationPath, timestamp };
      return { moved: true, removedBlocks: [...removedBlocks.values()] };
    }, () => editLogOperation === undefined ? [] : [editLogOperation]);
  }

  delete(path: string, recursive: boolean, user: HdfsNamespaceUser): Promise<{
    readonly result: boolean;
    readonly removed: readonly HdfsNamespaceEntry[];
  }> {
    return this.mutate(() => {
      const normalized = normalizeNamespacePath(path);
      assertWritableNamespacePath(normalized);
      if (normalized === '/') return { result: false, removed: [] };
      const entry = this.#entries.get(normalized);
      if (entry === undefined) return { result: false, removed: [] };
      const parent = this.#entries.get(parentOf(normalized))!;
      checkTraverse(this.#entries, parentOf(normalized), user);
      checkStickyBit(parent, entry, user);
      checkWriteExecute(parent, user);
      const descendants = [...this.#entries.values()].filter((candidate) => candidate.path.startsWith(`${normalized}/`));
      if (entry.directory && descendants.length > 0 && !recursive) return { result: false, removed: [] };
      if ([entry, ...descendants].some((candidate) => candidate.underConstruction)) {
        throw new IOException(`Cannot delete HDFS path while it contains a file being written: ${normalized}`);
      }
      this.removeSnapshottableDirectories([entry, ...descendants]);
      updateDirectoryModificationTime(parent, BigInt(Date.now()));
      const removed = [entry, ...descendants].map((candidate) => toPublicEntry(candidate));
      for (const candidate of [entry, ...descendants]) this.#entries.delete(candidate.path);
      return { result: true, removed };
    });
  }

  listChildren(path: string, startAfter: Uint8Array, maximumEntries: number, user: HdfsNamespaceUser): Promise<{
    readonly entries: readonly HdfsNamespaceEntry[];
    readonly remainingEntries: number;
  } | undefined> {
    return this.runExclusive(() => {
      const normalized = normalizeNamespacePath(path);
      const snapshotPath = this.resolveSnapshotPath(normalized);
      if (snapshotPath !== undefined) {
        this.checkSnapshotPathTraverse(snapshotPath, user);
        let children: HdfsNamespaceEntry[];
        if (snapshotPath.kind === 'snapshotDirectory') {
          checkReadExecute(snapshotPath.root!, user);
          children = [...(this.#snapshots.get(snapshotPath.root!.fileId)?.values() ?? [])]
            .sort((left, right) => Buffer.compare(Buffer.from(left.name), Buffer.from(right.name)))
            .map((snapshot) => {
              const rootEntry = snapshot.entries.find((entry) => entry.fileId === snapshot.rootFileId)!;
              return {
                ...toPublicEntry(rootEntry),
                path: joinNamespacePath(normalized, snapshot.name),
                modificationTime: snapshot.modificationTime,
              };
            });
        } else if (snapshotPath.kind === 'snapshotEntry' && snapshotPath.snapshot !== undefined
          && snapshotPath.internalPath !== undefined && snapshotPath.entry !== undefined) {
          if (!snapshotPath.entry.directory) throw new IOException(`HDFS path is not a directory: ${normalized}`);
          checkReadExecute(snapshotPath.entry, user);
          children = snapshotPath.snapshot.entries
            .filter((entry) => parentOf(entry.path) === snapshotPath.internalPath)
            .map((entry) => ({ ...toPublicEntry(entry), path: joinNamespacePath(normalized, basename(entry.path)) }));
        } else {
          return undefined;
        }
        children = children
          .sort((left, right) => Buffer.compare(Buffer.from(basename(left.path)), Buffer.from(basename(right.path))))
          .filter((entry) => Buffer.compare(Buffer.from(basename(entry.path)), Buffer.from(startAfter)) > 0);
        return {
          entries: children.slice(0, maximumEntries),
          remainingEntries: Math.max(0, children.length - maximumEntries),
        };
      }
      checkTraverse(this.#entries, normalized, user, false);
      const parent = this.#entries.get(normalized);
      if (parent === undefined) return undefined;
      if (!parent.directory) throw new IOException(`HDFS path is not a directory: ${normalized}`);
      checkReadExecute(parent, user);
      const children = [...this.#entries.values()]
        .filter((entry) => parentOf(entry.path) === normalized)
        .sort((left, right) => Buffer.compare(Buffer.from(basename(left.path)), Buffer.from(basename(right.path))))
        .filter((entry) => Buffer.compare(Buffer.from(basename(entry.path)), Buffer.from(startAfter)) > 0);
      return {
        entries: children.slice(0, maximumEntries).map((entry) => (
          toPublicEntry(entry, this.#snapshottableDirectories.has(entry.fileId))
        )),
        remainingEntries: Math.max(0, children.length - maximumEntries),
      };
    });
  }

  getBlockLocations(path: string, offset: bigint, length: bigint, user: HdfsNamespaceUser): Promise<{
    readonly entry: HdfsNamespaceEntry;
    readonly blocks: readonly HdfsNamespaceBlock[];
  }> {
    return this.runExclusive(() => {
      const normalized = normalizeNamespacePath(path);
      const snapshotPath = this.resolveSnapshotPath(normalized);
      if (snapshotPath !== undefined) this.checkSnapshotPathTraverse(snapshotPath, user);
      const mutableEntry = snapshotPath === undefined ? this.#entries.get(normalized) : snapshotPath.entry;
      const accessEntry = mutableEntry ?? snapshotPath?.entry;
      const entry = snapshotPath === undefined
        ? mutableEntry === undefined ? undefined : toPublicEntry(mutableEntry)
        : this.getSnapshotPathEntry(snapshotPath);
      if (entry === undefined) throw new IOException(`HDFS path does not exist: ${normalized}`);
      if (accessEntry === undefined || !isRegularFile(accessEntry)) throw new IOException(`HDFS path is not a regular file: ${normalized}`);
      if (snapshotPath === undefined) checkTraverse(this.#entries, normalized, user, false);
      checkRead(accessEntry, user);
      if (offset < 0n || length < 0n) throw new RangeError('HDFS block location offset and length must not be negative');
      const end = offset + length;
      const truncateRecovery = mutableEntry?.truncateRecovery;
      const visibleBlocks = truncateRecovery === undefined
        ? entry.blocks
        : entry.blocks.map((block, index) => index === entry.blocks.length - 1
          ? {
            ...block,
            blockId: truncateRecovery.blockId,
            generationStamp: truncateRecovery.sourceGenerationStamp,
            numBytes: truncateRecovery.truncateLength,
          }
          : block);
      const blocks = visibleBlocks.filter((block) => (
        block.complete && block.numBytes > 0n
        && block.fileOffset < end
        && block.fileOffset + block.numBytes > offset
      )).map((block) => ({ ...block }));
      return {
        entry: truncateRecovery === undefined
          ? entry
          : { ...entry, blocks: visibleBlocks.map((block) => ({ ...block })) },
        blocks,
      };
    });
  }

  getAllBlocks(): Promise<readonly HdfsNamespaceBlock[]> {
    return this.runExclusive(() => {
      const blocks = new Map<bigint, HdfsNamespaceBlock>();
      const collectEntryBlocks = (entry: MutableNamespaceEntry, onlyMissing = false): void => {
        for (const block of entry.blocks) {
          if (onlyMissing && blocks.has(block.blockId)) continue;
          blocks.set(block.blockId, {
            ...block,
            ...(entry.erasureCodingPolicyId === undefined
              ? {} : { erasureCodingPolicyId: entry.erasureCodingPolicyId }),
          });
        }
      };
      const collectTruncateSource = (entry: MutableNamespaceEntry): void => {
        const recovery = entry.truncateRecovery;
        const target = entry.blocks.at(-1);
        if (recovery === undefined || target === undefined) return;
        blocks.set(recovery.blockId, {
          blockId: recovery.blockId,
          generationStamp: recovery.sourceGenerationStamp,
          fileOffset: target.fileOffset,
          numBytes: recovery.sourceLength,
          complete: true,
        });
      };
      for (const entry of this.#entries.values()) {
        collectEntryBlocks(entry);
        collectTruncateSource(entry);
      }
      for (const snapshots of this.#snapshots.values()) {
        for (const snapshot of snapshots.values()) {
          for (const entry of snapshot.entries) {
            collectEntryBlocks(entry, true);
            collectTruncateSource(entry);
          }
        }
      }
      return [...blocks.values()];
    });
  }

  getBlockReplicationRequirements(): Promise<readonly HdfsNamespaceBlockReplicationRequirement[]> {
    return this.runExclusive(() => {
      const requirements = new Map<bigint, HdfsNamespaceBlockReplicationRequirement>();
      const collect = (entry: MutableNamespaceEntry, entries: ReadonlyMap<string, MutableNamespaceEntry>): void => {
        if (!isRegularFile(entry) || entry.replication === 0 || entry.erasureCodingPolicyId !== undefined) return;
        const storagePolicyId = getEffectiveStoragePolicyIdFromEntries(entries, entry.path, this.#defaultStoragePolicyId);
        for (const block of entry.blocks) {
          if (!block.complete || block.numBytes === 0n) continue;
          const previous = requirements.get(block.blockId);
          if (previous === undefined) {
            requirements.set(block.blockId, { block: { ...block }, replication: entry.replication, storagePolicyId });
          } else if (entry.replication > previous.replication) {
            requirements.set(block.blockId, { block: previous.block, replication: entry.replication, storagePolicyId });
          }
        }
      };
      const collectTruncateSource = (entry: MutableNamespaceEntry, entries: ReadonlyMap<string, MutableNamespaceEntry>): void => {
        const recovery = entry.truncateRecovery;
        const target = entry.blocks.at(-1);
        if (recovery === undefined || target === undefined || !isRegularFile(entry) || entry.replication === 0) return;
        const storagePolicyId = getEffectiveStoragePolicyIdFromEntries(entries, entry.path, this.#defaultStoragePolicyId);
        requirements.set(recovery.blockId, {
          block: {
            blockId: recovery.blockId,
            generationStamp: recovery.sourceGenerationStamp,
            fileOffset: target.fileOffset,
            numBytes: recovery.sourceLength,
            complete: true,
          },
          replication: entry.replication,
          storagePolicyId,
        });
      };
      for (const entry of this.#entries.values()) collect(entry, this.#entries);
      for (const entry of this.#entries.values()) collectTruncateSource(entry, this.#entries);
      for (const snapshots of this.#snapshots.values()) {
        for (const snapshot of snapshots.values()) {
          const snapshotEntries = new Map(snapshot.entries.map((entry) => [entry.path, entry] as const));
          for (const entry of snapshot.entries) {
            collect(entry, snapshotEntries);
            collectTruncateSource(entry, snapshotEntries);
          }
        }
      }
      return [...requirements.values()];
    });
  }

  getErasureCodingBlockRecoveryRequirements(): Promise<readonly HdfsNamespaceErasureCodingBlockRecoveryRequirement[]> {
    return this.runExclusive(() => {
      const requirements = new Map<bigint, HdfsNamespaceErasureCodingBlockRecoveryRequirement>();
      const collect = (entry: MutableNamespaceEntry, entries: ReadonlyMap<string, MutableNamespaceEntry>): void => {
        if (!isRegularFile(entry) || entry.erasureCodingPolicyId === undefined) return;
        const storagePolicyId = getEffectiveStoragePolicyIdFromEntries(entries, entry.path, this.#defaultStoragePolicyId);
        for (const block of entry.blocks) {
          if (!block.complete || block.numBytes === 0n || requirements.has(block.blockId)) continue;
          requirements.set(block.blockId, {
            block: { ...block, erasureCodingPolicyId: entry.erasureCodingPolicyId },
            erasureCodingPolicyId: entry.erasureCodingPolicyId,
            storagePolicyId,
          });
        }
      };
      for (const entry of this.#entries.values()) collect(entry, this.#entries);
      for (const snapshots of this.#snapshots.values()) {
        for (const snapshot of snapshots.values()) {
          const snapshotEntries = new Map(snapshot.entries.map((entry) => [entry.path, entry] as const));
          for (const entry of snapshot.entries) collect(entry, snapshotEntries);
        }
      }
      return [...requirements.values()];
    });
  }

  hasBlockReference(blockId: bigint): Promise<boolean> {
    return this.runExclusive(() => {
      const blockGroupId = blockId & ~blockGroupIndexMask;
      const containsBlock = (entry: MutableNamespaceEntry): boolean => entry.blocks.some((block) => (
        block.blockId === blockId
        || (entry.erasureCodingPolicyId !== undefined && block.blockId === blockGroupId)
      ))
        || entry.truncateRecovery?.blockId === blockId;
      if ([...this.#entries.values()].some(containsBlock)) return true;
      for (const snapshots of this.#snapshots.values()) {
        for (const snapshot of snapshots.values()) {
          if (snapshot.entries.some(containsBlock)) return true;
        }
      }
      return false;
    });
  }

  getTruncationRecoveries(): Promise<readonly { readonly path: string; readonly entry: HdfsNamespaceEntry }[]> {
    return this.runExclusive(() => [...this.#entries.values()]
      .filter((entry) => entry.truncateRecovery !== undefined)
      .map((entry) => ({ path: entry.path, entry: toPublicEntry(entry) })));
  }

  private ensureParent(
    parentPath: string,
    createParent: boolean,
    permission: number,
    owner: string,
    group: string,
    user: HdfsNamespaceUser,
    inheritPermissionFromParent = false,
  ): void {
    const missing: string[] = [];
    let current = parentPath;
    while (!this.#entries.has(current)) {
      missing.push(current);
      if (!createParent) throw new IOException(`HDFS parent directory does not exist: ${current}`);
      current = parentOf(current);
    }
    if (!this.#entries.get(current)!.directory) throw new IOException(`HDFS parent path is not a directory: ${current}`);
    const ancestorPermission = inheritPermissionFromParent
      ? (this.#entries.get(current)!.permission & 0o777) | 0o300
      : permission;
    checkTraverse(this.#entries, parentPath, user);
    checkWriteExecute(this.#entries.get(current)!, user);
    for (const path of missing.reverse()) {
      const parent = this.#entries.get(parentOf(path));
      if (parent === undefined || !parent.directory) throw new IOException(`HDFS parent directory does not exist: ${parentOf(path)}`);
      const now = BigInt(Date.now());
      const created: MutableNamespaceEntry = {
        path,
        fileId: this.#nextFileId++,
        directory: true,
        permission: new FsPermission(ancestorPermission).toShort(),
        owner,
        group,
        modificationTime: now,
        accessTime: now,
        replication: 0,
        blockSize: 0n,
        length: 0n,
        underConstruction: false,
        blocks: [],
      };
      applyDefaultAcl(parent, created);
      this.#entries.set(path, created);
      updateDirectoryModificationTime(parent, now);
    }
  }

  private assertAclsEnabled(): void {
    if (!this.#aclsEnabled) {
      throw new IOException('The ACL operation has been rejected because dfs.namenode.acls.enabled is false');
    }
  }

  private assertXAttrsEnabled(): void {
    if (!this.#xattrsEnabled) {
      throw new IOException('The XAttr operation has been rejected because dfs.namenode.xattrs.enabled is false');
    }
  }

  private isErasureCodingPolicyEnabled(policy: HdfsErasureCodingPolicy): boolean {
    return policy.state === HdfsErasureCodingPolicyState.ENABLED
      || (policy.state === HdfsErasureCodingPolicyState.DISABLED
        && this.#defaultErasureCodingPolicyName.length > 0
        && policy.name === this.#defaultErasureCodingPolicyName);
  }

  private getRuntimeErasureCodingPolicy(policy: HdfsErasureCodingPolicy): HdfsErasureCodingPolicy {
    return policy.state === HdfsErasureCodingPolicyState.DISABLED
      && policy.name === this.#defaultErasureCodingPolicyName
      ? { ...policy, state: HdfsErasureCodingPolicyState.ENABLED }
      : policy;
  }

  private validateXAttrSize(xAttr: XAttr): void {
    const size = BigInt(Buffer.byteLength(xAttr.name, 'utf8') + (xAttr.value?.byteLength ?? 0));
    if (size > this.#maximumXAttrSize) {
      throw new IOException(`The XAttr is too big: maximum combined name and value size is ${this.#maximumXAttrSize}, received ${size}`);
    }
  }

  private checkXAttrApiPermission(xAttr: XAttrName, user: HdfsNamespaceUser, rawPath: boolean): void {
    if (xAttr.namespace === XAttrNamespace.USER) return;
    if (xAttr.namespace === XAttrNamespace.TRUSTED && user.isSuperuser) return;
    if (xAttr.namespace === XAttrNamespace.RAW && rawPath) return;
    if (xAttrKey(xAttr) === xAttrKey(unreadableBySuperuserXAttr)) return;
    throw new AccessControlException(`User ${user.name} does not have permission for XAttr ${xAttr.namespace}.${xAttr.name}`);
  }

  private requireAclTarget(path: string, user: HdfsNamespaceUser): { entry: MutableNamespaceEntry; normalized: string } {
    this.assertAclsEnabled();
    const normalized = normalizeNamespacePath(path);
    assertWritableNamespacePath(normalized);
    const entry = this.#entries.get(normalized);
    if (entry === undefined) throw new IOException(`HDFS path does not exist: ${normalized}`);
    checkTraverse(this.#entries, normalized, user, false);
    if (user.permissionsEnabled && !user.isSuperuser && entry.owner !== user.name) {
      throw new IOException(`Permission denied: ${normalized}`);
    }
    return { entry, normalized };
  }

  private storeAclEntries(entry: MutableNamespaceEntry, aclEntries: readonly AclEntry[]): void {
    const canonical = validateAclEntries(aclEntries);
    if (!entry.directory && canonical.some((aclEntry) => aclEntry.scope === AclEntryScope.DEFAULT)) {
      throw new IOException('Invalid ACL: only directories may have a default ACL');
    }
    entry.permission = aclPermissionsToMode(canonical, entry.permission);
    const access = canonical.filter((aclEntry) => aclEntry.scope === AclEntryScope.ACCESS);
    const defaults = canonical.some((aclEntry) => aclEntry.scope === AclEntryScope.DEFAULT);
    if (isMinimalAcl(access) && !defaults) delete entry.aclEntries;
    else entry.aclEntries = canonical;
  }

  private requireWritableFile(path: string, clientName: string, fileId: bigint): MutableNamespaceEntry {
    const entry = this.#entries.get(path);
    if (entry === undefined) throw new IOException(`HDFS path does not exist: ${path}`);
    if (!isRegularFile(entry)) throw new IOException(`HDFS path is not a regular file: ${path}`);
    if (!entry.underConstruction || entry.clientName !== clientName) {
      throw new IOException(`HDFS file is not leased by client ${clientName}: ${path}`);
    }
    if (fileId !== 0n && fileId !== entry.fileId) {
      throw new IOException(`HDFS file ID ${fileId} does not match ${entry.fileId} for ${path}`);
    }
    return entry;
  }

  private concatenateFiles(targetPath: string, sourcePaths: readonly string[], timestamp: bigint): void {
    const target = this.#entries.get(targetPath);
    if (target === undefined || !isRegularFile(target) || target.underConstruction) {
      throw new IOException(`HDFS concat target is unavailable: ${targetPath}`);
    }
    const parentPath = parentOf(targetPath);
    const parent = this.#entries.get(parentPath);
    if (parent === undefined || !parent.directory) {
      throw new IOException(`HDFS concat target parent is missing: ${parentPath}`);
    }
    if (sourcePaths.length === 0 || sourcePaths.length > maximumConcatSources) {
      throw new IOException(`Invalid HDFS concat source count: ${sourcePaths.length}`);
    }

    const seen = new Set<string>();
    const sources: MutableNamespaceEntry[] = [];
    for (const sourcePath of sourcePaths) {
      if (sourcePath === targetPath || seen.has(sourcePath)) {
        throw new IOException(`HDFS concat source paths must be unique and differ from the target: ${sourcePath}`);
      }
      seen.add(sourcePath);
      if (parentOf(sourcePath) !== parentPath) {
        throw new IOException(`HDFS concat source is not in the target directory: ${sourcePath}`);
      }
      const source = this.#entries.get(sourcePath);
      if (source === undefined || !isRegularFile(source) || source.underConstruction || source.blocks.length === 0) {
        throw new IOException(`HDFS concat source is empty, unavailable, or under construction: ${sourcePath}`);
      }
      if (source.blockSize > target.blockSize) {
        throw new IOException(`HDFS concat source block size exceeds the target block size: ${sourcePath}`);
      }
      if (source.blocks.some((block) => !block.complete)) {
        throw new IOException(`HDFS concat source contains an incomplete block: ${sourcePath}`);
      }
      sources.push(source);
    }
    if (target.blocks.some((block) => !block.complete)) {
      throw new IOException(`HDFS concat target contains an incomplete block: ${targetPath}`);
    }

    let length = target.length;
    const blocks = target.blocks.map((block) => ({ ...block }));
    for (const source of sources) {
      for (const block of source.blocks) {
        blocks.push({ ...block, fileOffset: length });
        length += block.numBytes;
      }
    }
    target.blocks = blocks;
    target.length = length;
    target.modificationTime = timestamp;
    for (const source of sources) this.#entries.delete(source.path);
    updateDirectoryModificationTime(parent, timestamp);
  }

  private commitBlockLength(entry: MutableNamespaceEntry, block: MutableNamespaceBlock, numBytes: bigint): void {
    if (numBytes < 0n || numBytes > this.getMaximumLogicalBlockLength(entry)) {
      throw new IOException(`Invalid HDFS block or block group length: ${numBytes}`);
    }
    if (block.fileOffset !== entry.length) throw new IOException('HDFS block offset does not match the file length');
    block.numBytes = numBytes;
    block.complete = true;
    entry.length += numBytes;
  }

  private createCloseEdit(entry: MutableNamespaceEntry): HdfsNamespaceEdit {
    return {
      kind: 'close',
      path: entry.path,
      replication: entry.replication,
      modificationTime: entry.modificationTime,
      accessTime: entry.accessTime,
      blockSize: entry.blockSize,
      blocks: entry.blocks.map((block) => ({
        blockId: block.blockId,
        generationStamp: block.generationStamp,
        numBytes: block.numBytes,
      })),
      owner: entry.owner,
      group: entry.group,
      permission: entry.permission,
    };
  }

  private finalizeSnapshotTruncateEntries(
    fileId: bigint,
    recovery: HdfsNamespaceTruncateRecovery,
    completedBlocks: readonly MutableNamespaceBlock[],
  ): void {
    for (const snapshots of this.#snapshots.values()) {
      for (const snapshot of snapshots.values()) {
        const entry = snapshot.entries.find((candidate) => candidate.fileId === fileId
          && candidate.truncateRecovery?.blockId === recovery.blockId
          && candidate.truncateRecovery.sourceGenerationStamp === recovery.sourceGenerationStamp
          && candidate.truncateRecovery.recoveryId === recovery.recoveryId);
        if (entry === undefined) continue;
        entry.blocks = completedBlocks.map((block) => ({ ...block }));
        entry.length = entry.blocks.reduce((length, block) => length + block.numBytes, 0n);
        entry.underConstruction = false;
        delete entry.clientName;
        delete entry.clientMachine;
        delete entry.clientNewBlock;
        delete entry.truncateRecovery;
      }
    }
  }

  private blockIsReferencedBySnapshot(blockId: bigint): boolean {
    for (const snapshots of this.#snapshots.values()) {
      for (const snapshot of snapshots.values()) {
        if (snapshot.entries.some((entry) => entry.blocks.some((block) => block.blockId === blockId))) return true;
      }
    }
    return false;
  }

  private snapshotReferencesBlock(fileId: bigint, blockId: bigint, generationStamp: bigint): boolean {
    for (const snapshots of this.#snapshots.values()) {
      for (const snapshot of snapshots.values()) {
        if (snapshot.entries.some((entry) => entry.fileId === fileId
          && entry.blocks.some((block) => block.blockId === blockId && block.generationStamp === generationStamp))) {
          return true;
        }
      }
    }
    return false;
  }

  private reserveGenerationStamp(after: bigint): bigint {
    if (this.#nextGenerationStamp <= after) {
      if (after >= 0xffff_ffff_ffff_fffen) {
        throw new IOException('HDFS block recovery generation stamp space is exhausted');
      }
      this.#nextGenerationStamp = after + 1n;
    }
    if (this.#nextGenerationStamp >= 0xffff_ffff_ffff_ffffn) {
      throw new IOException('HDFS block recovery generation stamp space is exhausted');
    }
    return this.#nextGenerationStamp++;
  }

  private reserveBlockId(): bigint {
    if (this.#nextBlockId >= stripedBlockTypeMask) {
      throw new IOException('HDFS contiguous block ID space is exhausted');
    }
    return this.#nextBlockId++;
  }

  private reserveStripedBlockGroupId(): bigint {
    if (this.#lastAllocatedStripedBlockId > maximumUInt64 - 31n) {
      throw new IOException('HDFS striped block group ID space is exhausted');
    }
    this.#lastAllocatedStripedBlockId += 16n;
    return this.#lastAllocatedStripedBlockId;
  }

  private getMaximumLogicalBlockLength(entry: MutableNamespaceEntry): bigint {
    if (entry.erasureCodingPolicyId === undefined) return entry.blockSize;
    const policy = getHdfsErasureCodingPolicyById(entry.erasureCodingPolicyId, this.#erasureCodingPolicies);
    if (policy === undefined) {
      throw new IOException(`HDFS file has an unknown erasure coding policy ID: ${entry.erasureCodingPolicyId}`);
    }
    return entry.blockSize * BigInt(policy.schema.dataUnits);
  }

  private observeAllocatedBlockId(blockId: bigint, striped = isStripedBlockGroupId(blockId)): void {
    if (striped) {
      if (!isStripedBlockGroupId(blockId)) {
        throw new IOException(`Invalid HDFS striped block group ID: ${blockId}`);
      }
      this.#lastAllocatedStripedBlockId = maxBigInt(this.#lastAllocatedStripedBlockId, blockId);
    } else if (blockId < stripedBlockTypeMask) {
      this.#nextBlockId = maxBigInt(this.#nextBlockId, incrementUnsigned(blockId, 'block ID'));
    }
  }

  private mutate<T>(
    operation: () => T | Promise<T>,
    editLogOperations?: () => readonly HdfsNamespaceEdit[] | undefined,
  ): Promise<T> {
    if (this.#inSafeMode) return Promise.reject(new SafeModeException('NameNode is in safe mode.'));
    return this.runExclusive(async () => {
      if (this.#inSafeMode) throw new SafeModeException('NameNode is in safe mode.');
      const previousQuotaUsage = this.captureQuotaUsage();
      const value = await operation();
      this.verifyQuotaUsage(previousQuotaUsage);
      return value;
    }, true, editLogOperations);
  }

  private captureQuotaUsage(): Map<bigint, { namespace: bigint; space: bigint; types: Map<number, bigint> }> {
    const usage = new Map<bigint, { namespace: bigint; space: bigint; types: Map<number, bigint> }>();
    for (const entry of this.#entries.values()) {
      if (!entry.directory || !hasQuota(entry)) continue;
      const summary = this.getContentSummaryUnlocked(entry.path);
      usage.set(entry.fileId, quotaMetrics(summary));
    }
    return usage;
  }

  private verifyQuotaUsage(
    previousUsage: ReadonlyMap<bigint, { namespace: bigint; space: bigint; types: Map<number, bigint> }>,
  ): void {
    for (const entry of this.#entries.values()) {
      if (!entry.directory || !hasQuota(entry)) continue;
      const previous = previousUsage.get(entry.fileId);
      if (previous === undefined) continue;
      const summary = this.getContentSummaryUnlocked(entry.path);
      const current = quotaMetrics(summary);
      const namespaceQuota = entry.namespaceQuota ?? -1n;
      const spaceQuota = entry.spaceQuota ?? -1n;
      if (namespaceQuota >= 0n && current.namespace > namespaceQuota && current.namespace > previous.namespace) {
        throw new QuotaExceededException(
          `Namespace quota ${namespaceQuota} is exceeded for ${entry.path}: ${current.namespace}`,
        );
      }
      if (spaceQuota >= 0n && current.space > spaceQuota && current.space > previous.space) {
        throw new QuotaExceededException(
          `Space quota ${spaceQuota} is exceeded for ${entry.path}: ${current.space}`,
        );
      }
      for (const [type, quota] of entry.storageTypeQuotas ?? []) {
        const consumed = current.types.get(type) ?? 0n;
        const previousConsumed = previous.types.get(type) ?? 0n;
        if (quota >= 0n && consumed > quota && consumed > previousConsumed) {
          throw new QuotaExceededException(
            `Storage type quota ${quota} is exceeded for ${entry.path} (type ${type}): ${consumed}`,
          );
        }
      }
    }
  }

  private runExclusive<T>(
    operation: () => T | Promise<T>,
    persist = false,
    editLogOperations?: () => readonly HdfsNamespaceEdit[] | undefined,
  ): Promise<T> {
    const result = this.#queue.then(async () => {
      await this.initialize();
      if (this.#persistenceFailure !== undefined) {
        throw new IOException('HDFS namespace persistence is unavailable after an earlier write failure', {
          cause: this.#persistenceFailure,
        });
      }
      const previous = persist ? this.serializeSnapshot() : undefined;
      const previousEditSnapshot = persist ? createEditSnapshot(this.#entries.values()) : undefined;
      let committing = false;
      try {
        const value = await operation();
        if (persist) {
          const edits = editLogOperations?.() ?? deriveHdfsNamespaceEdits(
            previousEditSnapshot!,
            createEditSnapshot(this.#entries.values()),
          );
          if (edits === undefined) {
            this.advanceTransactionId();
            committing = true;
            await this.persistSnapshot();
          } else if (edits.length > 0) {
            committing = true;
            await this.persistEditLogOperations(edits);
            if (this.#editLogRecordCount >= editLogCheckpointRecordLimit) await this.persistSnapshot();
          }
        }
        return value;
      } catch (error) {
        if (committing) this.#persistenceFailure = error;
        if (previous !== undefined) this.restoreSnapshot(previous);
        throw error;
      }
    });
    this.#queue = result.then(() => undefined, () => undefined);
    return result;
  }

  private async loadSnapshot(): Promise<void> {
    this.#entries.clear();
    this.#snapshottableDirectories.clear();
    this.#snapshots.clear();
    this.#nextSnapshotId = 0;
    this.#namespaceId = randomInt(1, 0x8000_0000);
    this.#nextFileId = 16386n;
    this.#nextBlockId = 0x4000_0001n;
    this.#lastAllocatedStripedBlockId = initialStripedBlockId;
    this.#nextGenerationStamp = 1001n;
    this.#transactionId = 0n;
    this.#activeEditLogPath = undefined;
    this.#editLogRecordCount = 0;
    this.#lastCheckpointAtMs = undefined;
    this.#lastCheckpointTransactionId = undefined;
    await mkdir(dirname(this.#snapshotPath), { recursive: true });
    let data: string | undefined;
    try {
      data = await readFile(this.#snapshotPath, 'utf8');
    } catch (error) {
      if (!isNotFoundError(error)) throw new IOException(`Could not read HDFS namespace snapshot ${this.#snapshotPath}`, { cause: error });
    }
    let parsedJson: unknown | undefined;
    let jsonFailure: unknown;
    if (data !== undefined) {
      try {
        parsedJson = JSON.parse(data) as unknown;
      } catch (error) {
        jsonFailure = error;
      }
    }
    let imageCheckpoint: HdfsFsImageSnapshot | undefined;
    let imageFailure: unknown;
    try {
      imageCheckpoint = await this.loadCommittedFsImage();
    } catch (error) {
      imageFailure = error;
    }

    let jsonTransactionId: bigint | undefined;
    let parsedJsonSnapshot: ParsedNamespaceSnapshot | undefined;
    let jsonSnapshotFailure: unknown;
    if (parsedJson !== undefined) {
      try {
        parsedJsonSnapshot = parseSnapshot(parsedJson);
        jsonTransactionId = parsedJsonSnapshot.transactionId;
      } catch (error) {
        jsonSnapshotFailure = error;
      }
    }
    let restored = false;
    let checkpointRequired = imageCheckpoint === undefined;
    if (imageCheckpoint !== undefined && (jsonTransactionId === undefined
      || imageCheckpoint.metadata.transactionId >= jsonTransactionId)) {
      try {
        this.restoreSnapshot(snapshotFromFsImage(imageCheckpoint));
        if (parsedJsonSnapshot !== undefined) {
          const root = this.#entries.get('/');
          const fileIdOffset = root?.fileId === 1n ? 16384n : 0n;
          this.restoreSnapshotHistory(parsedJsonSnapshot, fileIdOffset);
        }
        restored = true;
      } catch (error) {
        imageFailure = error;
        checkpointRequired = true;
      }
    }
    if (!restored && parsedJson !== undefined && jsonTransactionId !== undefined) {
      try {
        this.restoreSnapshot(parsedJson);
        restored = true;
        checkpointRequired = checkpointRequired || imageCheckpoint === undefined
          || jsonTransactionId > imageCheckpoint.metadata.transactionId;
      } catch (error) {
        jsonSnapshotFailure = error;
      }
    }
    if (!restored && data !== undefined) {
      if (jsonFailure !== undefined || jsonSnapshotFailure !== undefined) {
        throw new IOException(`HDFS namespace snapshot is not valid: ${this.#snapshotPath}`, {
          cause: jsonFailure ?? jsonSnapshotFailure,
        });
      }
      if (imageFailure !== undefined) {
        throw new IOException(`Could not restore HDFS namespace state from ${this.#snapshotPath}`, { cause: imageFailure });
      }
      throw new IOException(`HDFS namespace snapshot is invalid: ${this.#snapshotPath}`);
    }
    if (!restored && imageFailure !== undefined) {
      throw new IOException('Could not restore the committed HDFS FSImage checkpoint', { cause: imageFailure });
    }
    if (!restored) {
      const now = BigInt(Date.now());
      this.#entries.set('/', {
        path: '/',
        fileId: 16385n,
        directory: true,
        permission: 0o755,
        owner: this.#filesystemOwner,
        group: this.#superuserGroup,
        modificationTime: now,
        accessTime: now,
        replication: 0,
        blockSize: 0n,
        length: 0n,
        underConstruction: false,
        blocks: [],
      });
      restored = true;
    }
    const transactionIdBeforeReplay = this.#transactionId;
    await this.replayEditLogs();
    const replayAdvanced = this.#transactionId > transactionIdBeforeReplay;
    const openFileRecovery = this.recoverOpenFiles();
    if (openFileRecovery && !replayAdvanced && imageCheckpoint?.metadata.transactionId === this.#transactionId) {
      this.advanceTransactionId();
    }
    if (checkpointRequired || replayAdvanced || openFileRecovery) await this.persistSnapshot();
    else await this.pruneEditLogs();
    this.#initialized = true;
  }

  private async loadCommittedFsImage(): Promise<HdfsFsImageSnapshot | undefined> {
    const directory = resolve(dirname(this.#snapshotPath), 'fsimage-checkpoints');
    let marker: string;
    try {
      marker = await readFile(resolve(directory, 'CURRENT'), 'utf8');
    } catch (error) {
      if (isNotFoundError(error)) return undefined;
      throw new IOException(`Could not read HDFS FSImage checkpoint marker in ${directory}`, { cause: error });
    }
    const transactionText = marker.trim();
    if (!/^(0|[1-9][0-9]*)$/.test(transactionText)) {
      throw new IOException(`Invalid HDFS FSImage checkpoint marker in ${directory}`);
    }
    const transactionId = parseUnsignedInteger(transactionText, 'FSImage checkpoint transaction ID');
    const imageFileName = formatHdfsFsImageFileName(transactionId);
    let imageBytes: Buffer;
    let md5Text: string;
    let imagePath: string;
    try {
      imagePath = resolve(directory, imageFileName);
      imageBytes = await readFile(imagePath);
      md5Text = await readFile(resolve(directory, `${imageFileName}.md5`), 'utf8');
    } catch (error) {
      throw new IOException(`Could not read committed HDFS FSImage ${imageFileName}`, { cause: error });
    }
    if (md5Text.trim() !== formatHdfsFsImageMd5(imageBytes, imageFileName).trim()) {
      throw new IOException(`HDFS FSImage checksum does not match for ${imageFileName}`);
    }
    const image = parseHdfsFsImage(imageBytes, this.#compressionCodecFactory);
    if (image.metadata.transactionId !== transactionId) {
      throw new IOException(`HDFS FSImage transaction ID does not match its checkpoint marker: ${imageFileName}`);
    }
    const metadata = await stat(imagePath);
    this.#lastCheckpointAtMs = Math.floor(metadata.mtimeMs);
    this.#lastCheckpointTransactionId = transactionId;
    return image;
  }

  private async persistEditLogOperations(operations: readonly HdfsNamespaceEdit[]): Promise<void> {
    await mkdir(this.#editLogDirectory, { recursive: true });
    const startsSegment = this.#activeEditLogPath === undefined;
    let transactionId = this.#transactionId;
    const records: Buffer[] = [];
    let startPath = this.#activeEditLogPath;
    if (startsSegment) {
      transactionId = this.nextTransactionId(transactionId);
      const startTransactionId = transactionId;
      startPath = resolve(this.#editLogDirectory, `edits_inprogress_${this.formatTransactionId(startTransactionId)}`);
      records.push(createHdfsEditLogHeader(), encodeHdfsEditLogSegmentStart(startTransactionId));
    }
    for (const operation of operations) {
      transactionId = this.nextTransactionId(transactionId);
      records.push(encodeHdfsEditLogOperation(transactionId, operation));
    }
    const data = Buffer.concat(records);
    const file = await open(startPath!, startsSegment ? 'wx' : 'a', 0o600).catch((error: unknown) => {
      this.#persistenceFailure = error;
      throw new IOException(`Could not open HDFS edit log ${startPath}`, { cause: error });
    });
    try {
      await file.writeFile(data);
      await file.sync();
    } catch (error) {
      this.#persistenceFailure = error;
      throw new IOException(`Could not append HDFS edit log ${startPath}`, { cause: error });
    } finally {
      await file.close();
    }
    if (startsSegment) await syncDirectory(this.#editLogDirectory);
    this.#transactionId = transactionId;
    this.#activeEditLogPath = startPath;
    this.#editLogRecordCount += operations.length + (startsSegment ? 1 : 0);
  }

  private async replayEditLogs(): Promise<void> {
    let names: string[];
    try {
      names = await readdir(this.#editLogDirectory);
    } catch (error) {
      if (isNotFoundError(error)) return;
      throw new IOException(`Could not list HDFS edit logs in ${this.#editLogDirectory}`, { cause: error });
    }
    const files = names.flatMap((name) => {
      const inProgress = /^edits_inprogress_(\d+)$/.exec(name);
      if (inProgress !== null) return [{ name, start: BigInt(inProgress[1]!), inProgress: true }];
      const finalized = /^edits_(\d+)-(\d+)$/.exec(name);
      return finalized === null
        ? []
        : [{ name, start: BigInt(finalized[1]!), inProgress: false }];
    }).sort((left, right) => left.start < right.start ? -1 : left.start > right.start ? 1 : left.name.localeCompare(right.name));

    for (const logFile of files) {
      const path = resolve(this.#editLogDirectory, logFile.name);
      let data: Buffer;
      try {
        data = await readFile(path);
      } catch (error) {
        throw new IOException(`Could not read HDFS edit log ${path}`, { cause: error });
      }
      let parsed: ReturnType<typeof readHdfsEditLog>;
      try {
        parsed = readHdfsEditLog(data);
      } catch (error) {
        throw new IOException(`Could not parse HDFS edit log ${path}`, { cause: error });
      }
      if (parsed.incompleteTail) {
        if (!logFile.inProgress) throw new IOException(`Finalized HDFS edit log has an incomplete record: ${path}`);
        const handle = await open(path, 'r+');
        try {
          await handle.truncate(parsed.validLength);
          await handle.sync();
        } finally {
          await handle.close();
        }
      }
      for (const record of parsed.records) {
        if (record.transactionId <= this.#transactionId) continue;
        if (record.transactionId !== this.nextTransactionId(this.#transactionId)) {
          throw new IOException(`HDFS edit log transaction gap: expected ${this.#transactionId + 1n}, received ${record.transactionId}`);
        }
        this.applyEditLogRecord(record);
        this.#transactionId = record.transactionId;
        this.#editLogRecordCount += 1;
      }
    }
  }

  private applyEditLogRecord(record: HdfsEditLogRecord): void {
    const operation = record.operation;
    if (operation === undefined) {
      if (record.kind === 'startLogSegment' || record.kind === 'endLogSegment') return;
      throw new IOException(`Unsupported HDFS edit log opcode ${record.opcode} at transaction ${record.transactionId}`);
    }
    switch (operation.kind) {
      case 'mkdir': {
        const path = normalizeNamespacePath(operation.path);
        if (this.#entries.has(path)) throw new IOException(`HDFS edit log MKDIR path already exists: ${path}`);
        const parent = this.#entries.get(parentOf(path));
        if (parent === undefined || !parent.directory) throw new IOException(`HDFS edit log MKDIR parent is missing: ${parentOf(path)}`);
        const entry: MutableNamespaceEntry = {
          path,
          fileId: operation.inodeId,
          directory: true,
          permission: operation.permission,
          owner: operation.owner,
          group: operation.group,
          modificationTime: operation.timestamp,
          accessTime: operation.timestamp,
          replication: 0,
          blockSize: 0n,
          length: 0n,
          underConstruction: false,
          blocks: [],
        };
        if (operation.aclEntries !== undefined) this.storeAclEntries(entry, operation.aclEntries);
        if (operation.xAttrs !== undefined) entry.xAttrs = operation.xAttrs.map((xAttr) => validateXAttr(xAttr));
        this.#entries.set(path, entry);
        updateDirectoryModificationTime(parent, operation.timestamp);
        this.#nextFileId = maxBigInt(this.#nextFileId, incrementUnsigned(operation.inodeId, 'edit log inode ID'));
        return;
      }
      case 'symlink': {
        const path = normalizeNamespacePath(operation.path);
        const parent = this.#entries.get(parentOf(path));
        if (path === '/' || operation.target.length === 0 || operation.target.includes('\0')
          || operation.target === '/.reserved' || operation.target.startsWith('/.reserved/')
          || path === '/.reserved' || path.startsWith('/.reserved/') || this.#entries.has(path)
          || parent === undefined || !parent.directory) {
          throw new IOException(`HDFS edit log SYMLINK entry is unavailable: ${path}`);
        }
        this.#entries.set(path, {
          path,
          fileId: operation.inodeId,
          directory: false,
          symlink: operation.target,
          permission: operation.permission,
          owner: operation.owner,
          group: operation.group,
          modificationTime: operation.modificationTime,
          accessTime: operation.accessTime,
          replication: 0,
          blockSize: 0n,
          length: 0n,
          underConstruction: false,
          blocks: [],
        });
        updateDirectoryModificationTime(parent, operation.modificationTime);
        this.#nextFileId = maxBigInt(this.#nextFileId, incrementUnsigned(operation.inodeId, 'edit log inode ID'));
        return;
      }
      case 'delete': {
        const path = normalizeNamespacePath(operation.path);
        const removed = [...this.#entries.values()].filter((entry) => entry.path === path || entry.path.startsWith(`${path}/`));
        if (path === '/' || removed.length === 0) throw new IOException(`HDFS edit log DELETE path does not exist: ${path}`);
        const parent = this.#entries.get(parentOf(path));
        if (parent === undefined || !parent.directory) throw new IOException(`HDFS edit log DELETE parent is missing: ${parentOf(path)}`);
        this.removeSnapshottableDirectories(removed);
        updateDirectoryModificationTime(parent, operation.timestamp);
        for (const entry of removed) this.#entries.delete(entry.path);
        return;
      }
      case 'rename':
      case 'rename2': {
        const source = normalizeNamespacePath(operation.source);
        const destination = normalizeNamespacePath(operation.destination);
        const moved = [...this.#entries.values()].filter((entry) => entry.path === source || entry.path.startsWith(`${source}/`));
        if (moved.length === 0 || destination === source || destination.startsWith(`${source}/`)) {
          throw new IOException(`HDFS edit log RENAME has an invalid source or destination: ${source} -> ${destination}`);
        }
        const parent = this.#entries.get(parentOf(destination));
        if (parent === undefined || !parent.directory) {
          throw new IOException(`HDFS edit log RENAME destination parent is unavailable: ${parentOf(destination)}`);
        }
        const destinationEntry = this.#entries.get(destination);
        if (destinationEntry !== undefined) {
          if (operation.kind !== 'rename2' || !operation.overwrite) {
            throw new IOException(`HDFS edit log RENAME destination is unavailable: ${destination}`);
          }
          if (destinationEntry.directory !== moved[0]!.directory) {
            throw new IOException(`HDFS edit log RENAME source and destination have different types: ${source} -> ${destination}`);
          }
          const overwritten = [...this.#entries.values()].filter((entry) => (
            entry.path === destination || entry.path.startsWith(`${destination}/`)
          ));
          if (destinationEntry.directory && overwritten.length > 1) {
            throw new IOException(`HDFS edit log RENAME destination directory is not empty: ${destination}`);
          }
          for (const entry of overwritten) {
            if (entry.directory && (this.#snapshots.get(entry.fileId)?.size ?? 0) > 0) {
              throw new IOException(`HDFS edit log RENAME destination has snapshots: ${entry.path}`);
            }
          }
          this.removeSnapshottableDirectories(overwritten);
          for (const entry of overwritten) this.#entries.delete(entry.path);
        }
        const sourceParent = this.#entries.get(parentOf(source));
        if (sourceParent === undefined || !sourceParent.directory) {
          throw new IOException(`HDFS edit log RENAME source parent is missing: ${parentOf(source)}`);
        }
        for (const entry of moved) this.#entries.delete(entry.path);
        for (const entry of moved) {
          entry.path = `${destination}${entry.path.slice(source.length)}`;
          this.#entries.set(entry.path, entry);
        }
        updateDirectoryModificationTime(sourceParent, operation.timestamp);
        updateDirectoryModificationTime(parent, operation.timestamp);
        return;
      }
      case 'concat': {
        const target = normalizeNamespacePath(operation.target);
        const sources = operation.sources.map(normalizeNamespacePath);
        this.concatenateFiles(target, sources, operation.timestamp);
        return;
      }
      case 'setPermission': {
        const entry = this.#entries.get(normalizeNamespacePath(operation.path));
        if (entry === undefined) throw new IOException(`HDFS edit log SET_PERMISSIONS path does not exist: ${operation.path}`);
        entry.permission = operation.permission;
        return;
      }
      case 'setOwner': {
        const entry = this.#entries.get(normalizeNamespacePath(operation.path));
        if (entry === undefined) throw new IOException(`HDFS edit log SET_OWNER path does not exist: ${operation.path}`);
        if (operation.owner !== '') entry.owner = operation.owner;
        if (operation.group !== '') entry.group = operation.group;
        return;
      }
      case 'setReplication': {
        const entry = this.#entries.get(normalizeNamespacePath(operation.path));
        if (entry !== undefined && isRegularFile(entry)) entry.replication = operation.replication;
        return;
      }
      case 'setTimes': {
        const entry = this.#entries.get(normalizeNamespacePath(operation.path));
        if (entry === undefined) throw new IOException(`HDFS edit log TIMES path does not exist: ${operation.path}`);
        entry.modificationTime = operation.modificationTime;
        entry.accessTime = operation.accessTime;
        return;
      }
      case 'setQuota': {
        const entry = this.#entries.get(normalizeNamespacePath(operation.path));
        if (entry === undefined || !entry.directory) {
          throw new IOException(`HDFS edit log SET_QUOTA path is not a directory: ${operation.path}`);
        }
        entry.namespaceQuota = operation.namespaceQuota;
        entry.spaceQuota = operation.spaceQuota;
        return;
      }
      case 'setQuotaByStorageType': {
        const entry = this.#entries.get(normalizeNamespacePath(operation.path));
        if (entry === undefined || !entry.directory || !isQuotaStorageType(operation.storageType)) {
          throw new IOException(`HDFS edit log SET_QUOTA_BY_STORAGETYPE path or type is invalid: ${operation.path}`);
        }
        const quotas = new Map(entry.storageTypeQuotas ?? []);
        if (operation.quota === -1n) quotas.delete(operation.storageType);
        else quotas.set(operation.storageType, operation.quota);
        if (quotas.size === 0) delete entry.storageTypeQuotas;
        else entry.storageTypeQuotas = quotas;
        return;
      }
      case 'setStoragePolicy': {
        const entry = this.#entries.get(normalizeNamespacePath(operation.path));
        if (entry === undefined || (!entry.directory && entry.symlink !== undefined)
          || (operation.policyId !== 0 && getHdfsBlockStoragePolicy(operation.policyId) === undefined)) {
          throw new IOException(`HDFS edit log SET_STORAGE_POLICY path or policy is invalid: ${operation.path}`);
        }
        setEntryStoragePolicyId(entry, operation.policyId);
        return;
      }
      case 'setAcl': {
        const entry = this.#entries.get(normalizeNamespacePath(operation.path));
        if (entry === undefined) throw new IOException(`HDFS edit log SET_ACL path does not exist: ${operation.path}`);
        this.storeAclEntries(entry, operation.entries.length === 0
          ? removeExtendedAcl(getLogicalAcl(entry))
          : operation.entries);
        return;
      }
      case 'setXAttr': {
        const path = resolveXAttrPath(operation.path).path;
        const entry = this.#entries.get(path);
        if (entry === undefined) throw new IOException(`HDFS edit log SET_XATTR path does not exist: ${operation.path}`);
        let current = entry.xAttrs ?? [];
        for (const value of operation.xAttrs) {
          const xAttr = validateXAttr(value);
          const key = xAttrKey(xAttr);
          current = [xAttr, ...current.filter((item) => xAttrKey(item) !== key)];
        }
        entry.xAttrs = current;
        return;
      }
      case 'removeXAttr': {
        const path = resolveXAttrPath(operation.path).path;
        const entry = this.#entries.get(path);
        if (entry === undefined) throw new IOException(`HDFS edit log REMOVE_XATTR path does not exist: ${operation.path}`);
        const current = entry.xAttrs ?? [];
        for (const name of operation.xAttrs) {
          const key = xAttrKey(validateXAttrName(name));
          if (!current.some((xAttr) => xAttrKey(xAttr) === key)) {
            throw new IOException(`HDFS edit log REMOVE_XATTR attribute does not exist: ${name.namespace}.${name.name}`);
          }
          entry.xAttrs = (entry.xAttrs ?? []).filter((xAttr) => xAttrKey(xAttr) !== key);
        }
        if (entry.xAttrs?.length === 0) delete entry.xAttrs;
        return;
      }
      case 'truncate': {
        const path = normalizeNamespacePath(operation.path);
        const entry = this.#entries.get(path);
        if (entry === undefined || !isRegularFile(entry) || entry.underConstruction) {
          throw new IOException(`HDFS edit log TRUNCATE file is unavailable: ${path}`);
        }
        if (operation.newLength < 0n || operation.newLength > entry.length) {
          throw new IOException(`HDFS edit log TRUNCATE has an invalid length for ${path}: ${operation.newLength}`);
        }
        const sourceIndex = entry.blocks.findIndex((block) => (
          operation.newLength > block.fileOffset
          && operation.newLength < block.fileOffset + block.numBytes
        ));
        if (sourceIndex < 0) {
          if (operation.truncateBlock !== undefined) {
            throw new IOException(`HDFS edit log TRUNCATE has a recovery block at a block boundary: ${path}`);
          }
          entry.blocks = entry.blocks.filter((block) => block.fileOffset + block.numBytes <= operation.newLength);
          entry.length = operation.newLength;
          entry.modificationTime = operation.timestamp;
          return;
        }
        const source = entry.blocks[sourceIndex]!;
        const truncateLength = operation.newLength - source.fileOffset;
        const truncateBlock = operation.truncateBlock;
        if (truncateBlock === undefined || truncateBlock.numBytes !== truncateLength
          || truncateBlock.generationStamp <= source.generationStamp
          || truncateBlock.blockId === 0n) {
          throw new IOException(`HDFS edit log TRUNCATE is missing a valid recovery block: ${path}`);
        }
        const target: MutableNamespaceBlock = {
          blockId: truncateBlock.blockId,
          generationStamp: truncateBlock.blockId === source.blockId
            ? source.generationStamp
            : truncateBlock.generationStamp,
          fileOffset: source.fileOffset,
          numBytes: truncateLength,
          complete: false,
        };
        entry.blocks = [...entry.blocks.slice(0, sourceIndex), target];
        entry.length = operation.newLength;
        entry.modificationTime = operation.timestamp;
        entry.underConstruction = true;
        entry.clientName = operation.clientName;
        entry.clientMachine = operation.clientMachine;
        delete entry.clientNewBlock;
        entry.truncateRecovery = {
          blockId: source.blockId,
          sourceGenerationStamp: source.generationStamp,
          sourceLength: source.numBytes,
          recoveryId: truncateBlock.generationStamp,
          truncateLength,
          targetLength: operation.newLength,
        };
        this.observeAllocatedBlockId(truncateBlock.blockId, entry.erasureCodingPolicyId !== undefined);
        this.#nextGenerationStamp = maxBigInt(
          this.#nextGenerationStamp,
          incrementUnsigned(truncateBlock.generationStamp, 'edit log truncate generation stamp'),
        );
        return;
      }
      case 'allowSnapshot': {
        const snapshotRoot = normalizeNamespacePath(operation.snapshotRoot);
        const root = this.#entries.get(snapshotRoot);
        if (root === undefined || !root.directory) {
          throw new IOException(`HDFS edit log ALLOW_SNAPSHOT root is unavailable: ${snapshotRoot}`);
        }
        if (!this.#snapshottableDirectories.has(root.fileId)) {
          for (const fileId of this.#snapshottableDirectories) {
            const existing = [...this.#entries.values()].find((entry) => entry.fileId === fileId);
            if (existing !== undefined && (isPathWithin(snapshotRoot, existing.path) || isPathWithin(existing.path, snapshotRoot))) {
              throw new IOException(`HDFS edit log ALLOW_SNAPSHOT has nested roots: ${snapshotRoot} and ${existing.path}`);
            }
          }
          if (this.#snapshottableDirectories.size >= maximumSnapshottableDirectories) {
            throw new IOException('HDFS edit log ALLOW_SNAPSHOT exceeds the directory limit');
          }
        }
        this.#snapshottableDirectories.add(root.fileId);
        return;
      }
      case 'disallowSnapshot': {
        const snapshotRoot = normalizeNamespacePath(operation.snapshotRoot);
        const root = this.#entries.get(snapshotRoot);
        if (root === undefined || !root.directory || (this.#snapshots.get(root.fileId)?.size ?? 0) > 0) {
          throw new IOException(`HDFS edit log DISALLOW_SNAPSHOT root is unavailable: ${snapshotRoot}`);
        }
        this.#snapshottableDirectories.delete(root.fileId);
        return;
      }
      case 'createSnapshot': {
        const snapshotRoot = normalizeNamespacePath(operation.snapshotRoot);
        const root = this.#entries.get(snapshotRoot);
        if (root === undefined || !root.directory || !this.#snapshottableDirectories.has(root.fileId)) {
          throw new IOException(`HDFS edit log CREATE_SNAPSHOT root is unavailable: ${snapshotRoot}`);
        }
        validateSnapshotName(operation.snapshotName, snapshotRoot);
        let snapshots = this.#snapshots.get(root.fileId);
        if (snapshots === undefined) {
          snapshots = new Map();
          this.#snapshots.set(root.fileId, snapshots);
        }
        if (snapshots.has(operation.snapshotName) || this.#nextSnapshotId >= 0x7fff_ffff) {
          throw new IOException(`HDFS edit log CREATE_SNAPSHOT name is unavailable: ${operation.snapshotName}`);
        }
        if (snapshots.size >= maximumSnapshotsPerDirectory) {
          throw new IOException(`HDFS edit log CREATE_SNAPSHOT exceeds the per-directory limit: ${snapshotRoot}`);
        }
        const capturedEntries = [...this.#entries.values()]
          .filter((entry) => entry.path === snapshotRoot || entry.path.startsWith(`${snapshotRoot === '/' ? '' : snapshotRoot}/`))
          .map(copySnapshotEntry);
        const capturedRoot = capturedEntries.find((entry) => entry.fileId === root.fileId)!;
        capturedRoot.modificationTime = operation.modificationTime;
        root.modificationTime = operation.modificationTime;
        snapshots.set(operation.snapshotName, {
          id: this.#nextSnapshotId++,
          rootFileId: root.fileId,
          rootPath: snapshotRoot,
          name: operation.snapshotName,
          modificationTime: operation.modificationTime,
          entries: capturedEntries,
        });
        return;
      }
      case 'deleteSnapshot': {
        const snapshotRoot = normalizeNamespacePath(operation.snapshotRoot);
        const root = this.#entries.get(snapshotRoot);
        const snapshots = root === undefined ? undefined : this.#snapshots.get(root.fileId);
        if (root === undefined || snapshots === undefined || !snapshots.delete(operation.snapshotName)) {
          throw new IOException(`HDFS edit log DELETE_SNAPSHOT entry is unavailable: ${snapshotRoot}/${operation.snapshotName}`);
        }
        if (snapshots.size === 0) this.#snapshots.delete(root.fileId);
        return;
      }
      case 'renameSnapshot': {
        const snapshotRoot = normalizeNamespacePath(operation.snapshotRoot);
        const root = this.#entries.get(snapshotRoot);
        const snapshots = root === undefined ? undefined : this.#snapshots.get(root.fileId);
        const snapshot = snapshots?.get(operation.oldName);
        if (root === undefined || snapshots === undefined || snapshot === undefined
          || (operation.oldName !== operation.newName && snapshots.has(operation.newName))) {
          throw new IOException(`HDFS edit log RENAME_SNAPSHOT entry is unavailable: ${snapshotRoot}/${operation.oldName}`);
        }
        validateSnapshotName(operation.newName, snapshotRoot);
        snapshots.delete(operation.oldName);
        snapshot.name = operation.newName;
        snapshot.modificationTime = operation.modificationTime;
        const snapshotRootEntry = snapshot.entries.find((entry) => entry.fileId === root.fileId);
        if (snapshotRootEntry !== undefined) snapshotRootEntry.modificationTime = operation.modificationTime;
        snapshots.set(operation.newName, snapshot);
        return;
      }
      case 'add': {
        const path = normalizeNamespacePath(operation.path);
        const parent = this.#entries.get(parentOf(path));
        if (path === '/' || parent === undefined || !parent.directory) {
          throw new IOException(`HDFS edit log ADD parent is missing: ${parentOf(path)}`);
        }
        const existing = this.#entries.get(path);
        if (existing !== undefined) {
          if (!operation.overwrite || !isRegularFile(existing)) {
            throw new IOException(`HDFS edit log ADD path already exists: ${path}`);
          }
          this.#entries.delete(path);
        }
        if (operation.replication < 1 || operation.replication > 0x7fff || operation.blockSize <= 0n) {
          throw new IOException(`HDFS edit log ADD has invalid file settings: ${path}`);
        }
        let offset = 0n;
        const blocks = operation.blocks.map((block, index) => {
          const complete = index < operation.blocks.length - 1;
          const result = {
            blockId: block.blockId,
            generationStamp: block.generationStamp,
            fileOffset: offset,
            numBytes: block.numBytes,
            complete,
          };
          offset += block.numBytes;
          this.observeAllocatedBlockId(block.blockId, operation.erasureCodingPolicyId !== undefined);
          this.#nextGenerationStamp = maxBigInt(this.#nextGenerationStamp, incrementUnsigned(block.generationStamp, 'edit log generation stamp'));
          return result;
        });
        const entry: MutableNamespaceEntry = {
          path,
          fileId: operation.inodeId,
          directory: false,
          permission: operation.permission,
          owner: operation.owner,
          group: operation.group,
          ...(operation.storagePolicyId === undefined ? {} : { storagePolicyId: operation.storagePolicyId }),
          ...(operation.erasureCodingPolicyId === undefined
            ? {} : { erasureCodingPolicyId: operation.erasureCodingPolicyId }),
          modificationTime: operation.modificationTime,
          accessTime: operation.accessTime,
          replication: operation.replication,
          blockSize: operation.blockSize,
          length: offset,
          underConstruction: true,
          clientName: operation.clientName,
          clientMachine: operation.clientMachine,
          blocks,
        };
        if (operation.aclEntries !== undefined) this.storeAclEntries(entry, operation.aclEntries);
        if (operation.xAttrs !== undefined) entry.xAttrs = operation.xAttrs.map((xAttr) => validateXAttr(xAttr));
        this.#entries.set(path, entry);
        updateDirectoryModificationTime(parent, operation.modificationTime);
        this.#nextFileId = maxBigInt(this.#nextFileId, incrementUnsigned(operation.inodeId, 'edit log inode ID'));
        return;
      }
      case 'close': {
        const path = normalizeNamespacePath(operation.path);
        const entry = this.#entries.get(path);
        if (entry === undefined || !isRegularFile(entry) || !entry.underConstruction) {
          throw new IOException(`HDFS edit log CLOSE file is unavailable: ${path}`);
        }
        const truncateRecovery = entry.truncateRecovery;
        let offset = 0n;
        entry.blocks = operation.blocks.map((block) => {
          const result = {
            blockId: block.blockId,
            generationStamp: block.generationStamp,
            fileOffset: offset,
            numBytes: block.numBytes,
            complete: true,
          };
          offset += block.numBytes;
          this.observeAllocatedBlockId(block.blockId, entry.erasureCodingPolicyId !== undefined);
          this.#nextGenerationStamp = maxBigInt(this.#nextGenerationStamp, incrementUnsigned(block.generationStamp, 'edit log generation stamp'));
          return result;
        });
        entry.length = offset;
        entry.replication = operation.replication;
        entry.blockSize = operation.blockSize;
        entry.permission = operation.permission;
        entry.owner = operation.owner;
        entry.group = operation.group;
        entry.modificationTime = operation.modificationTime;
        entry.accessTime = operation.accessTime;
        entry.underConstruction = false;
        if (truncateRecovery !== undefined) {
          this.finalizeSnapshotTruncateEntries(entry.fileId, truncateRecovery, entry.blocks);
        }
        delete entry.clientName;
        delete entry.clientMachine;
        delete entry.clientNewBlock;
        delete entry.truncateRecovery;
        return;
      }
      case 'append': {
        const path = normalizeNamespacePath(operation.path);
        const entry = this.#entries.get(path);
        if (entry === undefined || !isRegularFile(entry)) throw new IOException(`HDFS edit log APPEND path does not exist: ${path}`);
        if (!entry.underConstruction) {
          entry.underConstruction = true;
          entry.clientName = operation.clientName;
          entry.clientMachine = operation.clientMachine;
          entry.clientNewBlock = operation.newBlock;
        }
        return;
      }
      case 'allocateBlockId': {
        this.observeAllocatedBlockId(operation.blockId);
        return;
      }
      case 'setGenerationStampV2': {
        this.#nextGenerationStamp = maxBigInt(
          this.#nextGenerationStamp,
          incrementUnsigned(operation.generationStamp, 'edit log generation stamp'),
        );
        return;
      }
      case 'addBlock': {
        const path = normalizeNamespacePath(operation.path);
        const entry = this.#entries.get(path);
        if (entry === undefined || !isRegularFile(entry) || !entry.underConstruction) {
          throw new IOException(`HDFS edit log ADD_BLOCK file is unavailable: ${path}`);
        }
        const previous = entry.blocks.at(-1);
        if (operation.penultimateBlock === undefined) {
          if (previous !== undefined) throw new IOException(`HDFS edit log ADD_BLOCK expected an empty file: ${path}`);
        } else {
          if (previous === undefined
            || previous.blockId !== operation.penultimateBlock.blockId
            || previous.generationStamp !== operation.penultimateBlock.generationStamp) {
            throw new IOException(`HDFS edit log ADD_BLOCK previous block does not match: ${path}`);
          }
          previous.numBytes = operation.penultimateBlock.numBytes;
          previous.complete = true;
          entry.length = entry.blocks.reduce((length, block) => length + block.numBytes, 0n);
        }
        const lastBlock = operation.lastBlock;
        entry.blocks.push({
          blockId: lastBlock.blockId,
          generationStamp: lastBlock.generationStamp,
          fileOffset: entry.length,
          numBytes: lastBlock.numBytes,
          complete: false,
        });
        this.observeAllocatedBlockId(lastBlock.blockId, entry.erasureCodingPolicyId !== undefined);
        this.#nextGenerationStamp = maxBigInt(this.#nextGenerationStamp, incrementUnsigned(lastBlock.generationStamp, 'edit log generation stamp'));
        return;
      }
      case 'updateBlocks': {
        const path = normalizeNamespacePath(operation.path);
        const entry = this.#entries.get(path);
        if (entry === undefined || !isRegularFile(entry)) throw new IOException(`HDFS edit log UPDATE_BLOCKS path does not exist: ${path}`);
        if (operation.blocks.length < entry.blocks.length
          && (!entry.underConstruction || entry.blocks.length - operation.blocks.length !== 1)) {
          throw new IOException(`HDFS edit log UPDATE_BLOCKS cannot remove these blocks: ${path}`);
        }
        const isGenerationStampUpdate = operation.blocks.length === entry.blocks.length;
        let offset = 0n;
        const blocks = operation.blocks.map((block, index) => {
          const oldBlock = entry.blocks[index];
          if (oldBlock !== undefined && (oldBlock.blockId !== block.blockId
            || (oldBlock.generationStamp !== block.generationStamp
              && !(isGenerationStampUpdate && index === operation.blocks.length - 1)))) {
            throw new IOException(`HDFS edit log UPDATE_BLOCKS block does not match: ${path} block ${index}`);
          }
          const result = {
            blockId: block.blockId,
            generationStamp: block.generationStamp,
            fileOffset: offset,
            numBytes: block.numBytes,
            complete: oldBlock === undefined
              ? false
              : index < operation.blocks.length - 1 || oldBlock.complete,
          };
          offset += block.numBytes;
          this.observeAllocatedBlockId(block.blockId, entry.erasureCodingPolicyId !== undefined);
          this.#nextGenerationStamp = maxBigInt(this.#nextGenerationStamp, incrementUnsigned(block.generationStamp, 'edit log generation stamp'));
          return result;
        });
        entry.blocks = blocks;
        entry.length = offset;
        return;
      }
    }
  }

  private advanceTransactionId(): void {
    this.#transactionId = this.nextTransactionId(this.#transactionId);
  }

  private nextTransactionId(transactionId: bigint): bigint {
    if (transactionId >= 0x7fff_ffff_ffff_ffffn) throw new IOException('HDFS namespace transaction ID space is exhausted');
    return transactionId + 1n;
  }

  private recoverOpenFiles(): boolean {
    this.#leaseRenewals.clear();
    let recovered = false;
    for (const entry of this.#entries.values()) {
      if (!entry.underConstruction) continue;
      if (entry.truncateRecovery !== undefined) continue;
      recovered = true;
      entry.blocks = entry.blocks.filter((block) => block.complete);
      entry.length = entry.blocks.reduce((sum, block) => sum + block.numBytes, 0n);
      entry.underConstruction = false;
      delete entry.clientName;
      delete entry.clientMachine;
      delete entry.clientNewBlock;
    }
    return recovered;
  }

  private rememberLease(clientName: string): void {
    this.#leaseRenewals.set(clientName, performance.now());
  }

  private removeLeaseIfUnused(clientName: string): void {
    const hasOpenFiles = [...this.#entries.values()].some((entry) => (
      entry.underConstruction && entry.clientName === clientName
    ));
    if (!hasOpenFiles) this.#leaseRenewals.delete(clientName);
  }

  private serializeSnapshot(): PersistedNamespaceSnapshot {
    const snapshots = [...this.#snapshots.values()]
      .flatMap((directorySnapshots) => [...directorySnapshots.values()])
      .sort((left, right) => left.id - right.id);
    return {
      formatVersion: 1,
      namespaceId: this.#namespaceId,
      transactionId: this.#transactionId.toString(),
      nextFileId: this.#nextFileId.toString(),
      nextBlockId: this.#nextBlockId.toString(),
      lastAllocatedStripedBlockId: this.#lastAllocatedStripedBlockId.toString(),
      nextGenerationStamp: this.#nextGenerationStamp.toString(),
      erasureCodingPolicies: this.#erasureCodingPolicies.map((policy) => ({
        ...policy,
        schema: { ...policy.schema, ...(policy.schema.options === undefined ? {} : { options: { ...policy.schema.options } }) },
      })),
      snapshotCounter: this.#nextSnapshotId,
      snapshottableDirectories: [...this.#snapshottableDirectories]
        .map((fileId) => fileId.toString())
        .sort(compareDecimalStrings),
      snapshots: snapshots.map((snapshot) => ({
        id: snapshot.id,
        rootFileId: snapshot.rootFileId.toString(),
        rootPath: snapshot.rootPath,
        name: snapshot.name,
        modificationTime: snapshot.modificationTime.toString(),
        entries: snapshot.entries.map(serializeNamespaceEntry),
      })),
      entries: [...this.#entries.values()].map(serializeNamespaceEntry),
    };
  }

  private restoreSnapshot(value: unknown): void {
    const snapshot = parseSnapshot(value);
    this.#erasureCodingPolicies = snapshot.erasureCodingPolicies;
    const entries = new Map<string, MutableNamespaceEntry>();
    for (const stored of snapshot.entries) {
      const normalized = normalizeNamespacePath(stored.path);
      if (normalized !== stored.path || entries.has(normalized)) {
        throw new IOException(`Invalid or duplicate path in HDFS namespace snapshot: ${stored.path}`);
      }
      entries.set(normalized, {
        ...stored,
        blocks: stored.blocks.map((block) => ({ ...block })),
      });
    }
    const root = entries.get('/');
    if (root === undefined || !root.directory) throw new IOException('HDFS namespace snapshot is missing the root directory');
    for (const entry of entries.values()) {
      if (entry.path !== '/' && !entries.get(parentOf(entry.path))?.directory) {
        throw new IOException(`HDFS namespace snapshot has no parent directory for ${entry.path}`);
      }
      if (entry.directory && entry.blocks.length > 0) throw new IOException(`HDFS directory has blocks: ${entry.path}`);
      if (entry.symlink !== undefined && (entry.directory || entry.symlink.length === 0 || entry.symlink.includes('\0')
        || entry.underConstruction || entry.clientName !== undefined || entry.clientMachine !== undefined
        || entry.clientNewBlock !== undefined || entry.blocks.length > 0 || entry.length !== 0n
        || entry.replication !== 0 || entry.blockSize !== 0n)) {
        throw new IOException(`HDFS symbolic link entry is invalid: ${entry.path}`);
      }
    }
    const fileIdOffset = root.fileId === 1n ? 16384n : 0n;
    if (root.fileId !== 1n && root.fileId !== 16385n) {
      throw new IOException(`HDFS namespace snapshot has an unsupported root inode ID: ${root.fileId}`);
    }
    const inodeIds = new Set<bigint>();
    const blockIds = new Set<bigint>();
    let largestFileId = 0n;
    let largestBlockId = 0n;
    let largestStripedBlockId = initialStripedBlockId;
    let largestGenerationStamp = 0n;
    for (const entry of entries.values()) {
      if (inodeIds.has(entry.fileId)) throw new IOException(`HDFS namespace snapshot has duplicate inode ID: ${entry.fileId}`);
      inodeIds.add(entry.fileId);
      largestFileId = maxBigInt(largestFileId, entry.fileId + fileIdOffset);
      for (const block of entry.blocks) {
        if (blockIds.has(block.blockId)) throw new IOException(`HDFS namespace snapshot has duplicate block ID: ${block.blockId}`);
        blockIds.add(block.blockId);
        if (entry.erasureCodingPolicyId !== undefined) {
          if (!isStripedBlockGroupId(block.blockId)) {
            throw new IOException(`Erasure-coded HDFS file has an invalid block group ID: ${block.blockId}`);
          }
          largestStripedBlockId = maxBigInt(largestStripedBlockId, block.blockId);
        } else if (block.blockId < stripedBlockTypeMask) {
          largestBlockId = maxBigInt(largestBlockId, block.blockId);
        }
        largestGenerationStamp = maxBigInt(largestGenerationStamp, block.generationStamp);
      }
    }
    for (const snapshotEntry of snapshot.snapshots.flatMap((savedSnapshot) => savedSnapshot.entries)) {
      for (const block of snapshotEntry.blocks) {
        if (snapshotEntry.erasureCodingPolicyId === undefined) continue;
        if (!isStripedBlockGroupId(block.blockId)) {
          throw new IOException(`Erasure-coded HDFS snapshot file has an invalid block group ID: ${block.blockId}`);
        }
        largestStripedBlockId = maxBigInt(largestStripedBlockId, block.blockId);
      }
    }
    this.#entries.clear();
    if (fileIdOffset > 0n) {
      for (const entry of entries.values()) entry.fileId += fileIdOffset;
    }
    for (const [path, entry] of entries) this.#entries.set(path, entry);
    if (snapshot.namespaceId !== undefined) this.#namespaceId = snapshot.namespaceId;
    this.#transactionId = snapshot.transactionId;
    this.#nextFileId = maxBigInt(16386n, snapshot.nextFileId + fileIdOffset, incrementUnsigned(largestFileId, 'largest inode ID'));
    this.#nextBlockId = maxBigInt(
      0x4000_0001n,
      snapshot.nextBlockId < stripedBlockTypeMask ? snapshot.nextBlockId : 0x4000_0001n,
      incrementUnsigned(largestBlockId, 'largest block ID'),
    );
    this.#lastAllocatedStripedBlockId = maxBigInt(
      initialStripedBlockId,
      snapshot.lastAllocatedStripedBlockId,
      largestStripedBlockId,
    );
    this.#nextGenerationStamp = maxBigInt(1001n, snapshot.nextGenerationStamp, incrementUnsigned(largestGenerationStamp, 'largest generation stamp'));
    this.restoreSnapshotHistory(snapshot, fileIdOffset);
  }

  private restoreSnapshotHistory(snapshot: ParsedNamespaceSnapshot, fileIdOffset: bigint): void {
    const entriesById = new Map([...this.#entries.values()].map((entry) => [entry.fileId, entry] as const));
    for (const savedEntry of snapshot.entries) {
      if (savedEntry.truncateRecovery === undefined) continue;
      const entry = entriesById.get(savedEntry.fileId + fileIdOffset);
      if (entry === undefined || !isRegularFile(entry)) {
        throw new IOException(`HDFS truncate recovery metadata references a missing file inode: ${savedEntry.fileId}`);
      }
      const target = savedEntry.blocks.at(-1);
      if (target === undefined) throw new IOException(`HDFS truncate recovery metadata has no target block: ${savedEntry.path}`);
      entry.blocks = savedEntry.blocks.map((block) => ({ ...block }));
      entry.length = savedEntry.length;
      entry.modificationTime = savedEntry.modificationTime;
      entry.underConstruction = true;
      if (savedEntry.clientName === undefined) delete entry.clientName;
      else entry.clientName = savedEntry.clientName;
      if (savedEntry.clientMachine === undefined) delete entry.clientMachine;
      else entry.clientMachine = savedEntry.clientMachine;
      entry.truncateRecovery = { ...savedEntry.truncateRecovery };
      this.observeAllocatedBlockId(target.blockId, entry.erasureCodingPolicyId !== undefined);
      this.#nextGenerationStamp = maxBigInt(
        this.#nextGenerationStamp,
        incrementUnsigned(savedEntry.truncateRecovery.recoveryId, 'truncate recovery generation stamp'),
      );
    }
    const snapshottableDirectories = new Set<bigint>();
    const directoriesById = new Map<bigint, MutableNamespaceEntry>();
    for (const entry of this.#entries.values()) {
      if (entry.directory) directoriesById.set(entry.fileId, entry);
    }
    for (const storedFileId of snapshot.snapshottableDirectories) {
      const fileId = parseUnsignedInteger(storedFileId, 'snapshottable directory inode ID') + fileIdOffset;
      const entry = directoriesById.get(fileId);
      if (entry === undefined) throw new IOException(`HDFS snapshot metadata references a missing directory inode: ${fileId}`);
      if (snapshottableDirectories.has(fileId)) throw new IOException(`Duplicate snapshottable directory inode ID: ${fileId}`);
      snapshottableDirectories.add(fileId);
    }

    const snapshotsByDirectory = new Map<bigint, Map<string, MutableHdfsNamespaceSnapshot>>();
    const snapshotIds = new Set<number>();
    for (const stored of snapshot.snapshots) {
      const rootFileId = parseUnsignedInteger(stored.rootFileId, 'snapshot root inode ID') + fileIdOffset;
      const root = directoriesById.get(rootFileId);
      if (root === undefined || !snapshottableDirectories.has(rootFileId)) {
        throw new IOException(`HDFS snapshot metadata references a non-snapshottable directory inode: ${rootFileId}`);
      }
      if (stored.id >= snapshot.snapshotCounter || snapshotIds.has(stored.id)) {
        throw new IOException(`HDFS snapshot metadata has an invalid or duplicate snapshot ID: ${stored.id}`);
      }
      if (normalizeNamespacePath(stored.rootPath) !== stored.rootPath) {
        throw new IOException(`HDFS snapshot metadata has an invalid root path: ${stored.rootPath}`);
      }
      validateSnapshotName(stored.name, stored.rootPath);
      snapshotIds.add(stored.id);
      let directorySnapshots = snapshotsByDirectory.get(rootFileId);
      if (directorySnapshots === undefined) {
        directorySnapshots = new Map();
        snapshotsByDirectory.set(rootFileId, directorySnapshots);
      }
      if (directorySnapshots.has(stored.name)) {
        throw new IOException(`HDFS snapshot metadata has a duplicate name: ${stored.name}`);
      }
      const entries = new Map<string, MutableNamespaceEntry>();
      const inodeIds = new Set<bigint>();
      const blockIds = new Set<bigint>();
      for (const savedEntry of stored.entries) {
        const entry = { ...savedEntry, fileId: savedEntry.fileId + fileIdOffset, blocks: savedEntry.blocks.map((block) => ({ ...block })) };
        const normalizedPath = normalizeNamespacePath(entry.path);
        if (normalizedPath !== entry.path || entries.has(entry.path)
          || (entry.path !== stored.rootPath && !entry.path.startsWith(`${stored.rootPath === '/' ? '' : stored.rootPath}/`))) {
          throw new IOException(`Invalid path in HDFS snapshot ${stored.name}: ${entry.path}`);
        }
        if (inodeIds.has(entry.fileId)) throw new IOException(`Duplicate inode ID in HDFS snapshot ${stored.name}: ${entry.fileId}`);
        inodeIds.add(entry.fileId);
        for (const block of entry.blocks) {
          if (blockIds.has(block.blockId)) throw new IOException(`Duplicate block ID in HDFS snapshot ${stored.name}: ${block.blockId}`);
          blockIds.add(block.blockId);
        }
        entries.set(entry.path, entry);
      }
      const snapshotRootEntry = [...entries.values()].find((entry) => entry.fileId === rootFileId);
      if (snapshotRootEntry === undefined || !snapshotRootEntry.directory || snapshotRootEntry.path !== stored.rootPath) {
        throw new IOException(`HDFS snapshot ${stored.name} is missing its root directory inode`);
      }
      for (const entry of entries.values()) {
        if (entry.path !== stored.rootPath && !entries.get(parentOf(entry.path))?.directory) {
          throw new IOException(`HDFS snapshot ${stored.name} has no parent directory for ${entry.path}`);
        }
      }
      directorySnapshots.set(stored.name, {
        id: stored.id,
        rootFileId,
        rootPath: stored.rootPath,
        name: stored.name,
        modificationTime: stored.modificationTime,
        entries: [...entries.values()],
      });
    }

    this.#snapshottableDirectories.clear();
    for (const fileId of snapshottableDirectories) this.#snapshottableDirectories.add(fileId);
    this.#snapshots.clear();
    for (const [fileId, directorySnapshots] of snapshotsByDirectory) this.#snapshots.set(fileId, directorySnapshots);
    this.#nextSnapshotId = snapshot.snapshotCounter;
  }

  private async persistSnapshot(): Promise<void> {
    const directory = resolve(dirname(this.#snapshotPath), 'fsimage-checkpoints');
    await mkdir(directory, { recursive: true });
    const imageFileName = formatHdfsFsImageFileName(this.#transactionId);
    const imagePath = resolve(directory, imageFileName);
    const md5Path = `${imagePath}.md5`;
    const markerPath = resolve(directory, 'CURRENT');
    const temporarySnapshotPath = `${this.#snapshotPath}.tmp-${randomUUID()}`;
    const temporaryImagePath = `${imagePath}.tmp-${randomUUID()}`;
    const temporaryMd5Path = `${md5Path}.tmp-${randomUUID()}`;
    const temporaryMarkerPath = `${markerPath}.tmp-${randomUUID()}`;
    const entries = [...this.#entries.values()].map((entry) => toPublicEntry(entry));
    const snapshots = [...this.#snapshots.values()]
      .flatMap((directorySnapshots) => [...directorySnapshots.values()])
      .sort((left, right) => left.id - right.id)
      .map((snapshot) => ({
        id: snapshot.id,
        rootFileId: snapshot.rootFileId,
        rootPath: snapshot.rootPath,
        name: snapshot.name,
        modificationTime: snapshot.modificationTime,
        entries: snapshot.entries.map((entry) => toPublicEntry(entry)),
      }));
    let compressionCodec: CompressionCodec | undefined;
    if (this.#configuration.getBoolean('dfs.image.compress', false)) {
      const codecClassName = this.#configuration.getTrimmed(
        'dfs.image.compression.codec',
        DefaultCodec.JAVA_CLASS_NAME,
      );
      compressionCodec = this.#compressionCodecFactory.getCodecByClassName(codecClassName);
      if (compressionCodec === undefined) {
        throw new IOException(`Not a supported HDFS FSImage compression codec: ${codecClassName}`);
      }
    }
    const image = serializeHdfsFsImage(
      entries,
      {
        namespaceId: this.#namespaceId,
        transactionId: this.#transactionId,
        lastInodeId: this.#nextFileId - 1n,
        lastAllocatedBlockId: this.#nextBlockId - 1n,
        lastAllocatedStripedBlockId: this.#lastAllocatedStripedBlockId,
        generationStampV1: 0n,
        generationStampV1Limit: 0n,
        generationStampV2: this.#nextGenerationStamp - 1n,
      },
      {
        snapshotCounter: this.#nextSnapshotId,
        snapshottableDirectories: [...this.#snapshottableDirectories],
        snapshots,
      },
      {
        erasureCodingPolicies: this.#erasureCodingPolicies,
        ...(compressionCodec === undefined ? {} : { compressionCodec }),
      },
    );
    const snapshot = Buffer.from(JSON.stringify(this.serializeSnapshot()));
    const md5 = Buffer.from(formatHdfsFsImageMd5(image, imageFileName), 'utf8');
    const marker = Buffer.from(`${this.#transactionId}\n`, 'utf8');
    try {
      await writeTemporaryFile(temporaryImagePath, image);
      await writeTemporaryFile(temporaryMd5Path, md5);
      await writeTemporaryFile(temporarySnapshotPath, snapshot);
      await writeTemporaryFile(temporaryMarkerPath, marker);
      await rename(temporaryImagePath, imagePath);
      await rename(temporaryMd5Path, md5Path);
      await rename(temporarySnapshotPath, this.#snapshotPath);
      await syncDirectory(this.#editLogDirectory);
      await syncDirectory(directory);
    } catch (error) {
      await Promise.allSettled([
        rm(temporaryImagePath, { force: true }),
        rm(temporaryMd5Path, { force: true }),
        rm(temporarySnapshotPath, { force: true }),
        rm(temporaryMarkerPath, { force: true }),
      ]);
      throw new IOException(`Could not commit HDFS namespace checkpoint ${this.#snapshotPath}`, { cause: error });
    }
    try {
      await rename(temporaryMarkerPath, markerPath);
    } catch (error) {
      await rm(temporaryMarkerPath, { force: true });
      throw new IOException(`Could not commit HDFS FSImage checkpoint marker ${markerPath}`, { cause: error });
    }
    await syncDirectory(directory);
    const imageMetadata = await stat(imagePath);
    this.#lastCheckpointAtMs = Math.floor(imageMetadata.mtimeMs);
    this.#lastCheckpointTransactionId = this.#transactionId;
    await this.pruneOldFsImages(directory, imageFileName);
    await this.pruneEditLogs();
    this.#activeEditLogPath = undefined;
    this.#editLogRecordCount = 0;
  }

  private async pruneEditLogs(): Promise<void> {
    let names: string[];
    try {
      names = await readdir(this.#editLogDirectory);
    } catch {
      return;
    }
    const editLogs = names.filter((name) => /^edits_(?:inprogress_\d+|\d+-\d+)$/.test(name));
    await Promise.all(editLogs.map((name) => rm(resolve(this.#editLogDirectory, name), { force: true })));
  }

  private async pruneOldFsImages(directory: string, currentFileName: string): Promise<void> {
    let names: string[];
    try {
      names = await readdir(directory);
    } catch {
      return;
    }
    const staleImages = names.filter((name) => /^fsimage_\d{19,}$/.test(name) && name !== currentFileName);
    await Promise.allSettled(staleImages.flatMap((name) => [
      rm(resolve(directory, name), { force: true }),
      rm(resolve(directory, `${name}.md5`), { force: true }),
    ]));
  }

  private formatTransactionId(transactionId: bigint): string {
    return transactionId.toString().padStart(19, '0');
  }
}

async function writeTemporaryFile(path: string, data: Uint8Array): Promise<void> {
  const file = await open(path, 'wx', 0o600);
  try {
    await file.writeFile(data);
    await file.sync();
  } finally {
    await file.close();
  }
}

async function syncDirectory(path: string): Promise<void> {
  try {
    const directory = await open(path, 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  } catch (error) {
    if (process.platform !== 'win32') throw error;
  }
}

function snapshotFromFsImage(image: HdfsFsImageSnapshot): PersistedNamespaceSnapshot {
  const entries = image.entries;
  const blocks = entries.flatMap((entry) => entry.blocks);
  const largestFileId = entries.reduce((largest, entry) => maxBigInt(largest, entry.fileId), 0n);
  const largestBlockId = entries
    .filter((entry) => entry.erasureCodingPolicyId === undefined)
    .flatMap((entry) => entry.blocks)
    .filter((block) => block.blockId < stripedBlockTypeMask)
    .reduce((largest, block) => maxBigInt(largest, block.blockId), 0n);
  const largestStripedBlockId = [
    ...entries.filter((entry) => entry.erasureCodingPolicyId !== undefined).flatMap((entry) => entry.blocks),
    ...image.snapshots.flatMap((snapshot) => snapshot.entries
      .filter((entry) => entry.erasureCodingPolicyId !== undefined)
      .flatMap((entry) => entry.blocks)),
  ].reduce((largest, block) => maxBigInt(largest, block.blockId), initialStripedBlockId);
  const largestGenerationStamp = blocks.reduce((largest, block) => maxBigInt(largest, block.generationStamp), 0n);
  const metadata = image.metadata;
  return {
    formatVersion: 1,
    erasureCodingPolicies: image.erasureCodingPolicies,
    namespaceId: metadata.namespaceId,
    transactionId: metadata.transactionId.toString(),
    lastAllocatedStripedBlockId: maxBigInt(
      initialStripedBlockId,
      metadata.lastAllocatedStripedBlockId ?? initialStripedBlockId,
      largestStripedBlockId,
    ).toString(),
    nextFileId: maxBigInt(
      incrementUnsigned(metadata.lastInodeId, 'last inode ID'),
      incrementUnsigned(largestFileId, 'largest inode ID'),
    ).toString(),
    nextBlockId: maxBigInt(
      0x4000_0001n,
      incrementUnsigned(metadata.lastAllocatedBlockId, 'last allocated block ID'),
      incrementUnsigned(largestBlockId, 'largest block ID'),
    ).toString(),
    nextGenerationStamp: maxBigInt(
      1001n,
      incrementUnsigned(metadata.generationStampV2, 'generation stamp'),
      incrementUnsigned(largestGenerationStamp, 'largest block generation stamp'),
    ).toString(),
    entries: entries.map((entry) => ({
      path: entry.path,
      fileId: entry.fileId.toString(),
      directory: entry.directory,
      ...(entry.symlink === undefined ? {} : { symlink: entry.symlink }),
      permission: entry.permission,
      owner: entry.owner,
      group: entry.group,
      ...(entry.storagePolicyId === undefined ? {} : { storagePolicyId: entry.storagePolicyId }),
      ...(entry.erasureCodingPolicyId === undefined ? {} : { erasureCodingPolicyId: entry.erasureCodingPolicyId }),
      ...(entry.aclEntries === undefined ? {} : { aclEntries: entry.aclEntries.map((aclEntry) => ({ ...aclEntry })) }),
      ...(entry.xAttrs === undefined ? {} : { xAttrs: serializeXAttrs(entry.xAttrs) }),
      namespaceQuota: (entry.namespaceQuota ?? -1n).toString(),
      spaceQuota: (entry.spaceQuota ?? -1n).toString(),
      ...(entry.storageTypeQuotas === undefined || entry.storageTypeQuotas.length === 0 ? {} : {
        storageTypeQuotas: entry.storageTypeQuotas.map(({ type, quota }) => ({ type, quota: quota.toString() })),
      }),
      modificationTime: entry.modificationTime.toString(),
      accessTime: entry.accessTime.toString(),
      replication: entry.replication,
      blockSize: entry.blockSize.toString(),
      length: entry.length.toString(),
      underConstruction: entry.underConstruction,
      ...(entry.clientName === undefined ? {} : { clientName: entry.clientName }),
      blocks: entry.blocks.map((block) => ({
        blockId: block.blockId.toString(),
        generationStamp: block.generationStamp.toString(),
        fileOffset: block.fileOffset.toString(),
        numBytes: block.numBytes.toString(),
        complete: block.complete,
      })),
    })),
    snapshotCounter: image.snapshotCounter,
    snapshottableDirectories: image.snapshottableDirectories.map((fileId) => fileId.toString()),
    snapshots: image.snapshots.map((snapshot) => ({
      id: snapshot.id,
      rootFileId: snapshot.rootFileId.toString(),
      rootPath: snapshot.rootPath,
      name: snapshot.name,
      modificationTime: snapshot.modificationTime.toString(),
      entries: snapshot.entries.map((entry) => ({
        path: entry.path,
        fileId: entry.fileId.toString(),
        directory: entry.directory,
        ...(entry.symlink === undefined ? {} : { symlink: entry.symlink }),
        permission: entry.permission,
        owner: entry.owner,
        group: entry.group,
        ...(entry.storagePolicyId === undefined ? {} : { storagePolicyId: entry.storagePolicyId }),
        ...(entry.erasureCodingPolicyId === undefined ? {} : { erasureCodingPolicyId: entry.erasureCodingPolicyId }),
        ...(entry.aclEntries === undefined ? {} : { aclEntries: entry.aclEntries.map((aclEntry) => ({ ...aclEntry })) }),
        ...(entry.xAttrs === undefined ? {} : { xAttrs: serializeXAttrs(entry.xAttrs) }),
        namespaceQuota: (entry.namespaceQuota ?? -1n).toString(),
        spaceQuota: (entry.spaceQuota ?? -1n).toString(),
        ...(entry.storageTypeQuotas === undefined || entry.storageTypeQuotas.length === 0 ? {} : {
          storageTypeQuotas: entry.storageTypeQuotas.map(({ type, quota }) => ({ type, quota: quota.toString() })),
        }),
        modificationTime: entry.modificationTime.toString(),
        accessTime: entry.accessTime.toString(),
        replication: entry.replication,
        blockSize: entry.blockSize.toString(),
        length: entry.length.toString(),
        underConstruction: entry.underConstruction,
        ...(entry.clientName === undefined ? {} : { clientName: entry.clientName }),
        blocks: entry.blocks.map((block) => ({
          blockId: block.blockId.toString(),
          generationStamp: block.generationStamp.toString(),
          fileOffset: block.fileOffset.toString(),
          numBytes: block.numBytes.toString(),
          complete: block.complete,
        })),
      })),
    })),
  };
}

function incrementUnsigned(value: bigint, name: string): bigint {
  if (value === 0xffff_ffff_ffff_ffffn) throw new IOException(`HDFS namespace ${name} space is exhausted`);
  return value + 1n;
}

function maxBigInt(...values: readonly bigint[]): bigint {
  return values.reduce((largest, value) => value > largest ? value : largest);
}

function isStripedBlockGroupId(blockId: bigint): boolean {
  return blockId >= stripedBlockTypeMask
    && blockId <= maximumUInt64
    && (blockId & blockGroupIndexMask) === 0n;
}

function parseStripedBlockGroupHighWaterMark(value: string | undefined): bigint {
  if (value === undefined) return initialStripedBlockId;
  const blockId = parseUnsignedInteger(value, 'last allocated striped block ID');
  if (!isStripedBlockGroupId(blockId)) {
    throw new IOException(`HDFS namespace has an invalid last allocated striped block ID: ${blockId}`);
  }
  return blockId;
}

function parsePersistedErasureCodingPolicies(value: unknown): HdfsErasureCodingPolicy[] {
  if (value === undefined) return [...HDFS_SYSTEM_ERASURE_CODING_POLICIES];
  if (!Array.isArray(value)) throw new IOException('HDFS namespace erasure coding policy list is invalid');
  const policies: HdfsErasureCodingPolicy[] = [];
  const ids = new Set<number>();
  const names = new Set<string>();
  for (const candidate of value) {
    if (typeof candidate !== 'object' || candidate === null) {
      throw new IOException('HDFS namespace erasure coding policy entry is invalid');
    }
    let policy: HdfsErasureCodingPolicy;
    try {
      policy = validateHdfsErasureCodingPolicy(candidate as HdfsErasureCodingPolicy);
    } catch (error) {
      throw new IOException('HDFS namespace erasure coding policy entry is invalid', { cause: error });
    }
    if (ids.has(policy.id) || names.has(policy.name)) {
      throw new IOException(`HDFS namespace has duplicate erasure coding policy ${policy.name}/${policy.id}`);
    }
    ids.add(policy.id);
    names.add(policy.name);
    policies.push(policy);
  }
  return policies.sort((left, right) => left.id - right.id);
}

function parseSnapshot(value: unknown): ParsedNamespaceSnapshot {
  if (typeof value !== 'object' || value === null) throw new IOException('HDFS namespace snapshot is invalid');
  const snapshot = value as Partial<PersistedNamespaceSnapshot>;
  if (snapshot.formatVersion !== 1 || typeof snapshot.nextFileId !== 'string'
    || typeof snapshot.nextBlockId !== 'string' || typeof snapshot.nextGenerationStamp !== 'string'
    || (snapshot.lastAllocatedStripedBlockId !== undefined
      && typeof snapshot.lastAllocatedStripedBlockId !== 'string')
    || (snapshot.namespaceId !== undefined && (typeof snapshot.namespaceId !== 'number'
      || !Number.isInteger(snapshot.namespaceId) || snapshot.namespaceId < 1 || snapshot.namespaceId > 0x7fff_ffff))
    || (snapshot.transactionId !== undefined && typeof snapshot.transactionId !== 'string')
    || !Array.isArray(snapshot.entries)
    || (snapshot.snapshotCounter !== undefined && (!Number.isInteger(snapshot.snapshotCounter)
      || snapshot.snapshotCounter < 0 || snapshot.snapshotCounter > 0x7fff_ffff))
    || (snapshot.snapshottableDirectories !== undefined && !Array.isArray(snapshot.snapshottableDirectories))
    || (snapshot.snapshots !== undefined && !Array.isArray(snapshot.snapshots))) {
    throw new IOException('HDFS namespace snapshot is missing required fields');
  }
  const erasureCodingPolicies = parsePersistedErasureCodingPolicies(snapshot.erasureCodingPolicies);
  const entries = parseNamespaceEntries(snapshot.entries, erasureCodingPolicies);
  const snapshotCounter = snapshot.snapshotCounter ?? 0;
  const snapshottableDirectories = snapshot.snapshottableDirectories ?? [];
  const snapshots = (snapshot.snapshots ?? []).map((value) => {
    if (typeof value !== 'object' || value === null) throw new IOException('HDFS namespace snapshot metadata is invalid');
    const stored = value as Partial<PersistedHdfsNamespaceSnapshot>;
    if (typeof stored.id !== 'number' || !Number.isInteger(stored.id) || stored.id < 0 || stored.id >= 0x7fff_ffff
      || typeof stored.rootFileId !== 'string' || typeof stored.rootPath !== 'string' || typeof stored.name !== 'string'
      || typeof stored.modificationTime !== 'string' || !Array.isArray(stored.entries)) {
      throw new IOException('HDFS namespace snapshot metadata is missing required fields');
    }
    return {
      id: stored.id,
      rootFileId: stored.rootFileId,
      rootPath: stored.rootPath,
      name: stored.name,
      modificationTime: parseUnsignedInteger(stored.modificationTime, 'snapshot modification time'),
      entries: parseNamespaceEntries(stored.entries, erasureCodingPolicies),
    };
  });
  if (snapshottableDirectories.some((fileId) => typeof fileId !== 'string')) {
    throw new IOException('HDFS namespace snapshot has invalid snapshottable directory IDs');
  }
  return {
    ...(snapshot.namespaceId === undefined ? {} : { namespaceId: snapshot.namespaceId }),
    transactionId: snapshot.transactionId === undefined
      ? 0n
      : parseUnsignedInteger(snapshot.transactionId, 'transaction ID'),
    nextFileId: parseUnsignedInteger(snapshot.nextFileId, 'next file ID'),
    nextBlockId: parseUnsignedInteger(snapshot.nextBlockId, 'next block ID'),
    lastAllocatedStripedBlockId: parseStripedBlockGroupHighWaterMark(snapshot.lastAllocatedStripedBlockId),
    nextGenerationStamp: parseUnsignedInteger(snapshot.nextGenerationStamp, 'next generation stamp'),
    entries,
    erasureCodingPolicies,
    snapshotCounter,
    snapshottableDirectories: [...snapshottableDirectories],
    snapshots,
  };
}

function serializeXAttrs(xAttrs: readonly XAttr[]): NonNullable<PersistedNamespaceEntry['xAttrs']> {
  return xAttrs.map((value) => {
    const xAttr = validateXAttr(value);
    return {
      namespace: xAttr.namespace,
      name: xAttr.name,
      ...(xAttr.value === undefined ? {} : { value: xAttr.value.toString('base64') }),
    };
  });
}

function parsePersistedXAttrs(values: readonly unknown[], path: string): XAttr[] {
  const keys = new Set<string>();
  return values.map((value): XAttr => {
    if (typeof value !== 'object' || value === null) throw new IOException(`HDFS namespace XAttr is invalid: ${path}`);
    const stored = value as Partial<NonNullable<PersistedNamespaceEntry['xAttrs']>[number]>;
    if (typeof stored.namespace !== 'string' || typeof stored.name !== 'string'
      || (stored.value !== undefined && typeof stored.value !== 'string')) {
      throw new IOException(`HDFS namespace XAttr is missing fields: ${path}`);
    }
    let xAttr: XAttr;
    try {
      let bytes: Buffer | undefined;
      if (stored.value !== undefined) {
        bytes = Buffer.from(stored.value, 'base64');
        if (bytes.toString('base64') !== stored.value) throw new Error('Invalid base64 value');
      }
      xAttr = validateXAttr({
        namespace: stored.namespace as XAttrNamespace,
        name: stored.name,
        ...(bytes === undefined ? {} : { value: bytes }),
      });
    } catch (error) {
      throw new IOException(`HDFS namespace XAttr is invalid: ${path}`, { cause: error });
    }
    const key = xAttrKey(xAttr);
    if (keys.has(key)) throw new IOException(`HDFS namespace has a duplicate XAttr: ${path}`);
    keys.add(key);
    return xAttr;
  });
}

function parseNamespaceEntries(
  values: readonly unknown[],
  erasureCodingPolicies: readonly HdfsErasureCodingPolicy[] = HDFS_SYSTEM_ERASURE_CODING_POLICIES,
): MutableNamespaceEntry[] {
  return values.map((value): MutableNamespaceEntry => {
    if (typeof value !== 'object' || value === null) throw new IOException('HDFS namespace entry is invalid');
    const entry = value as Partial<PersistedNamespaceEntry>;
    if (typeof entry.path !== 'string' || typeof entry.fileId !== 'string'
      || typeof entry.directory !== 'boolean' || (entry.symlink !== undefined && typeof entry.symlink !== 'string')
      || typeof entry.permission !== 'number'
      || typeof entry.owner !== 'string' || typeof entry.group !== 'string'
      || (entry.aclEntries !== undefined && !Array.isArray(entry.aclEntries))
      || (entry.xAttrs !== undefined && !Array.isArray(entry.xAttrs))
      || typeof entry.modificationTime !== 'string' || typeof entry.accessTime !== 'string'
      || typeof entry.replication !== 'number' || typeof entry.blockSize !== 'string'
      || typeof entry.length !== 'string' || typeof entry.underConstruction !== 'boolean'
      || (entry.storagePolicyId !== undefined && typeof entry.storagePolicyId !== 'number')
      || (entry.erasureCodingPolicyId !== undefined && typeof entry.erasureCodingPolicyId !== 'number')
      || !Array.isArray(entry.blocks)
      || (entry.namespaceQuota !== undefined && typeof entry.namespaceQuota !== 'string')
      || (entry.spaceQuota !== undefined && typeof entry.spaceQuota !== 'string')
      || (entry.storageTypeQuotas !== undefined && !Array.isArray(entry.storageTypeQuotas))) {
      throw new IOException(`HDFS namespace entry is missing fields: ${entry.path ?? '(unknown path)'}`);
    }
    if (!Number.isInteger(entry.permission) || entry.permission < 0 || entry.permission > 0o7777
      || !Number.isInteger(entry.replication) || entry.replication < 0 || entry.replication > 0x7fff) {
      throw new IOException(`HDFS namespace entry has invalid permissions or replication: ${entry.path}`);
    }
    const blocks = entry.blocks.map((blockValue): MutableNamespaceBlock => {
      if (typeof blockValue !== 'object' || blockValue === null) throw new IOException(`Invalid HDFS block entry: ${entry.path}`);
      const block = blockValue as Partial<PersistedNamespaceEntry['blocks'][number]>;
      if (typeof block.blockId !== 'string' || typeof block.generationStamp !== 'string'
        || typeof block.fileOffset !== 'string' || typeof block.numBytes !== 'string'
        || typeof block.complete !== 'boolean') {
        throw new IOException(`HDFS block entry is missing fields: ${entry.path}`);
      }
      return {
        blockId: parseUnsignedInteger(block.blockId, 'block ID'),
        generationStamp: parseUnsignedInteger(block.generationStamp, 'generation stamp'),
        fileOffset: parseUnsignedInteger(block.fileOffset, 'block offset'),
        numBytes: parseUnsignedInteger(block.numBytes, 'block length'),
        complete: block.complete,
      };
    });
    if (entry.erasureCodingPolicyId !== undefined && blocks.some((block) => !isStripedBlockGroupId(block.blockId))) {
      throw new IOException(`Erasure-coded HDFS file has an invalid block group ID: ${entry.path}`);
    }
    let truncateRecovery: HdfsNamespaceTruncateRecovery | undefined;
    if (entry.truncateRecovery !== undefined) {
      const recovery = entry.truncateRecovery;
      if (typeof recovery !== 'object' || recovery === null
        || typeof recovery.blockId !== 'string'
        || typeof recovery.sourceGenerationStamp !== 'string'
        || typeof recovery.sourceLength !== 'string'
        || typeof recovery.recoveryId !== 'string'
        || typeof recovery.truncateLength !== 'string'
        || typeof recovery.targetLength !== 'string') {
        throw new IOException(`HDFS truncate recovery metadata is invalid: ${entry.path}`);
      }
      truncateRecovery = {
        blockId: parseUnsignedInteger(recovery.blockId, 'truncate source block ID'),
        sourceGenerationStamp: parseUnsignedInteger(recovery.sourceGenerationStamp, 'truncate source generation stamp'),
        sourceLength: parseUnsignedInteger(recovery.sourceLength, 'truncate source block length'),
        recoveryId: parseUnsignedInteger(recovery.recoveryId, 'truncate recovery ID'),
        truncateLength: parseUnsignedInteger(recovery.truncateLength, 'truncate target block length'),
        targetLength: parseUnsignedInteger(recovery.targetLength, 'truncate target file length'),
      };
      const target = blocks.at(-1);
      const pendingRecovery = entry.underConstruction && target !== undefined && !target.complete;
      const capturedRecovery = !entry.underConstruction && target !== undefined && target.complete
        && target.generationStamp === truncateRecovery.recoveryId;
      if (entry.directory || target === undefined || (!pendingRecovery && !capturedRecovery)
        || target.numBytes !== truncateRecovery.truncateLength
        || target.fileOffset + target.numBytes !== truncateRecovery.targetLength
        || parseUnsignedInteger(entry.length, 'file length') !== truncateRecovery.targetLength
        || truncateRecovery.truncateLength === 0n
        || truncateRecovery.sourceLength <= truncateRecovery.truncateLength
        || truncateRecovery.recoveryId <= truncateRecovery.sourceGenerationStamp) {
        throw new IOException(`HDFS truncate recovery state is inconsistent: ${entry.path}`);
      }
    }
    let aclEntries: AclEntry[] | undefined;
    if (entry.aclEntries !== undefined) {
      try {
        aclEntries = validateAclEntries(entry.aclEntries);
      } catch (error) {
        throw new IOException(`HDFS namespace entry has invalid ACL entries: ${entry.path}`, { cause: error });
      }
    }
    const xAttrs = entry.xAttrs === undefined ? undefined : parsePersistedXAttrs(entry.xAttrs, entry.path);
    const xAttrPolicyId = getStoragePolicyIdFromXAttrs(xAttrs);
    const persistedPolicyId = entry.storagePolicyId as number | undefined;
    const erasureCodingPolicyId = entry.erasureCodingPolicyId as number | undefined;
    if (persistedPolicyId !== undefined
      && (!Number.isInteger(persistedPolicyId) || (persistedPolicyId !== 0 && getHdfsBlockStoragePolicy(persistedPolicyId) === undefined))) {
      throw new IOException(`HDFS namespace entry has an invalid storage policy ID: ${entry.path}`);
    }
    if (persistedPolicyId !== undefined && xAttrPolicyId !== undefined && persistedPolicyId !== xAttrPolicyId) {
      throw new IOException(`HDFS namespace entry has conflicting storage policy IDs: ${entry.path}`);
    }
    const storagePolicyId = persistedPolicyId ?? xAttrPolicyId;
    const ecPolicyName = getErasureCodingPolicyNameFromXAttrs(xAttrs);
    if (ecPolicyName !== undefined && (!entry.directory
      || getHdfsErasureCodingPolicyByName(ecPolicyName, erasureCodingPolicies) === undefined)) {
      throw new IOException(`HDFS namespace entry has an invalid erasure coding policy XAttr: ${entry.path}`);
    }
    if (erasureCodingPolicyId !== undefined
      && (!Number.isInteger(erasureCodingPolicyId) || erasureCodingPolicyId < 1 || erasureCodingPolicyId > 0x7f
        || entry.directory || getHdfsErasureCodingPolicyById(erasureCodingPolicyId, erasureCodingPolicies) === undefined)) {
      throw new IOException(`HDFS namespace entry has an invalid erasure coding policy ID: ${entry.path}`);
    }
    const namespaceQuota = parsePersistedQuota(entry.namespaceQuota ?? '-1', 'namespace quota', entry.path);
    const spaceQuota = parsePersistedQuota(entry.spaceQuota ?? '-1', 'space quota', entry.path);
    const storageTypeQuotas = new Map<number, bigint>();
    for (const value of entry.storageTypeQuotas ?? []) {
      if (typeof value !== 'object' || value === null || !Number.isInteger(value.type)
        || typeof value.quota !== 'string' || !isQuotaStorageType(value.type)
        || storageTypeQuotas.has(value.type)) {
        throw new IOException(`HDFS namespace entry has invalid storage type quotas: ${entry.path}`);
      }
      storageTypeQuotas.set(value.type, parsePersistedQuota(value.quota, 'storage type quota', entry.path));
    }
    if (!entry.directory && (namespaceQuota !== -1n || spaceQuota !== -1n || storageTypeQuotas.size > 0)) {
      throw new IOException(`HDFS file entry cannot have quotas: ${entry.path}`);
    }
    return {
      path: entry.path,
      fileId: parseUnsignedInteger(entry.fileId, 'file ID'),
      directory: entry.directory,
      ...(typeof entry.symlink === 'string' ? { symlink: entry.symlink } : {}),
      permission: entry.permission,
      owner: entry.owner,
      group: entry.group,
      ...(storagePolicyId === undefined ? {} : { storagePolicyId }),
      ...(erasureCodingPolicyId === undefined ? {} : { erasureCodingPolicyId }),
      ...(aclEntries === undefined ? {} : { aclEntries }),
      ...(xAttrs === undefined || xAttrs.length === 0 ? {} : { xAttrs }),
      namespaceQuota,
      spaceQuota,
      ...(storageTypeQuotas.size === 0 ? {} : { storageTypeQuotas }),
      modificationTime: parseUnsignedInteger(entry.modificationTime, 'modification time'),
      accessTime: parseUnsignedInteger(entry.accessTime, 'access time'),
      replication: entry.replication,
      blockSize: parseUnsignedInteger(entry.blockSize, 'block size'),
      length: parseUnsignedInteger(entry.length, 'file length'),
      underConstruction: entry.underConstruction,
      ...(typeof entry.clientName === 'string' ? { clientName: entry.clientName } : {}),
      ...(typeof entry.clientMachine === 'string' ? { clientMachine: entry.clientMachine } : {}),
      ...(typeof entry.clientNewBlock === 'boolean' ? { clientNewBlock: entry.clientNewBlock } : {}),
      ...(truncateRecovery === undefined ? {} : { truncateRecovery }),
      blocks,
    };
  });
}

function serializeNamespaceEntry(entry: MutableNamespaceEntry): PersistedNamespaceEntry {
  return {
    path: entry.path,
    fileId: entry.fileId.toString(),
    directory: entry.directory,
    ...(entry.symlink === undefined ? {} : { symlink: entry.symlink }),
    permission: entry.permission,
    owner: entry.owner,
    group: entry.group,
    ...(entry.storagePolicyId === undefined ? {} : { storagePolicyId: entry.storagePolicyId }),
    ...(entry.erasureCodingPolicyId === undefined ? {} : { erasureCodingPolicyId: entry.erasureCodingPolicyId }),
    ...(entry.aclEntries === undefined ? {} : { aclEntries: entry.aclEntries.map((aclEntry) => ({ ...aclEntry })) }),
    ...(entry.xAttrs === undefined ? {} : { xAttrs: serializeXAttrs(entry.xAttrs) }),
    namespaceQuota: (entry.namespaceQuota ?? -1n).toString(),
    spaceQuota: (entry.spaceQuota ?? -1n).toString(),
    ...(entry.storageTypeQuotas === undefined || entry.storageTypeQuotas.size === 0 ? {} : {
      storageTypeQuotas: [...entry.storageTypeQuotas]
        .sort(([left], [right]) => left - right)
        .map(([type, quota]) => ({ type, quota: quota.toString() })),
    }),
    modificationTime: entry.modificationTime.toString(),
    accessTime: entry.accessTime.toString(),
    replication: entry.replication,
    blockSize: entry.blockSize.toString(),
    length: entry.length.toString(),
    underConstruction: entry.underConstruction,
    ...(entry.clientName === undefined ? {} : { clientName: entry.clientName }),
    ...(entry.clientMachine === undefined ? {} : { clientMachine: entry.clientMachine }),
    ...(entry.clientNewBlock === undefined ? {} : { clientNewBlock: entry.clientNewBlock }),
    ...(entry.truncateRecovery === undefined ? {} : {
      truncateRecovery: {
        blockId: entry.truncateRecovery.blockId.toString(),
        sourceGenerationStamp: entry.truncateRecovery.sourceGenerationStamp.toString(),
        sourceLength: entry.truncateRecovery.sourceLength.toString(),
        recoveryId: entry.truncateRecovery.recoveryId.toString(),
        truncateLength: entry.truncateRecovery.truncateLength.toString(),
        targetLength: entry.truncateRecovery.targetLength.toString(),
      },
    }),
    blocks: entry.blocks.map((block) => ({
      blockId: block.blockId.toString(),
      generationStamp: block.generationStamp.toString(),
      fileOffset: block.fileOffset.toString(),
      numBytes: block.numBytes.toString(),
      complete: block.complete,
    })),
  };
}

function createEditSnapshot(entries: Iterable<MutableNamespaceEntry>): HdfsEditSnapshot {
  return {
    entries: [...entries].map((entry) => ({
      path: entry.path,
      fileId: entry.fileId.toString(),
      directory: entry.directory,
      ...(entry.symlink === undefined ? {} : { symlink: entry.symlink }),
      permission: entry.permission,
      owner: entry.owner,
      group: entry.group,
      ...(entry.storagePolicyId === undefined ? {} : { storagePolicyId: entry.storagePolicyId }),
      ...(entry.erasureCodingPolicyId === undefined ? {} : { erasureCodingPolicyId: entry.erasureCodingPolicyId }),
      ...(entry.aclEntries === undefined ? {} : { aclEntries: entry.aclEntries.map((aclEntry) => ({ ...aclEntry })) }),
      ...(entry.xAttrs === undefined ? {} : {
        xAttrs: entry.xAttrs.filter((xAttr) => xAttrKey(xAttr) !== xAttrKey(storagePolicyXAttr))
          .map((xAttr) => validateXAttr(xAttr)),
      }),
      modificationTime: entry.modificationTime.toString(),
      accessTime: entry.accessTime.toString(),
      replication: entry.replication,
      blockSize: entry.blockSize.toString(),
      length: entry.length.toString(),
      underConstruction: entry.underConstruction,
      ...(entry.clientName === undefined ? {} : { clientName: entry.clientName }),
      ...(entry.clientMachine === undefined ? {} : { clientMachine: entry.clientMachine }),
      ...(entry.clientNewBlock === undefined ? {} : { clientNewBlock: entry.clientNewBlock }),
      blocks: entry.blocks.map((block) => ({
        blockId: block.blockId.toString(),
        generationStamp: block.generationStamp.toString(),
        fileOffset: block.fileOffset.toString(),
        numBytes: block.numBytes.toString(),
        complete: block.complete,
      })),
    })),
  };
}

function getStoragePolicyIdFromXAttrs(xAttrs: readonly XAttr[] | undefined): number | undefined {
  const policy = xAttrs?.find((xAttr) => xAttrKey(xAttr) === xAttrKey(storagePolicyXAttr));
  if (policy === undefined) return undefined;
  if (policy.value === undefined || policy.value.length !== 1) {
    throw new IOException('HDFS storage policy XAttr must contain exactly one policy ID byte');
  }
  const policyId = policy.value[0]!;
  if (policyId !== 0 && getHdfsBlockStoragePolicy(policyId) === undefined) {
    throw new IOException(`HDFS storage policy XAttr contains an unknown policy ID: ${policyId}`);
  }
  return policyId;
}

function setEntryStoragePolicyId(entry: MutableNamespaceEntry, policyId: number): void {
  if (policyId === 0) delete entry.storagePolicyId;
  else entry.storagePolicyId = policyId;
  if (!entry.directory) return;
  const existing = entry.xAttrs ?? [];
  const otherAttrs = existing.filter((xAttr) => xAttrKey(xAttr) !== xAttrKey(storagePolicyXAttr));
  if (policyId === 0) {
    if (otherAttrs.length === 0) delete entry.xAttrs;
    else entry.xAttrs = otherAttrs;
    return;
  }
  entry.xAttrs = [...otherAttrs, { ...storagePolicyXAttr, value: Buffer.from([policyId]) }];
}

function compareDecimalStrings(left: string, right: string): number {
  const leftValue = BigInt(left);
  const rightValue = BigInt(right);
  return leftValue < rightValue ? -1 : leftValue > rightValue ? 1 : 0;
}

function toPublicEntry(entry: MutableNamespaceEntry, snapshotEnabled = false): HdfsNamespaceEntry {
  return {
    path: entry.path,
    fileId: entry.fileId,
    directory: entry.directory,
    ...(entry.symlink === undefined ? {} : { symlink: entry.symlink }),
    permission: entry.permission,
    owner: entry.owner,
    group: entry.group,
    ...(entry.storagePolicyId === undefined ? {} : { storagePolicyId: entry.storagePolicyId }),
    ...(entry.erasureCodingPolicyId === undefined ? {} : { erasureCodingPolicyId: entry.erasureCodingPolicyId }),
    ...(entry.aclEntries === undefined ? {} : { aclEntries: entry.aclEntries.map((aclEntry) => ({ ...aclEntry })) }),
    ...(entry.xAttrs === undefined ? {} : { xAttrs: entry.xAttrs.map((xAttr) => validateXAttr(xAttr)) }),
    namespaceQuota: entry.namespaceQuota ?? -1n,
    spaceQuota: entry.spaceQuota ?? -1n,
    storageTypeQuotas: [...(entry.storageTypeQuotas ?? [])]
      .sort(([left], [right]) => left - right)
      .map(([type, quota]) => ({ type, quota })),
    modificationTime: entry.modificationTime,
    accessTime: entry.accessTime,
    replication: entry.replication,
    blockSize: entry.blockSize,
    length: entry.length,
    underConstruction: entry.underConstruction,
    ...(snapshotEnabled ? { snapshotEnabled: true } : {}),
    ...(entry.clientName === undefined ? {} : { clientName: entry.clientName }),
    ...(entry.truncateRecovery === undefined ? {} : { truncateRecovery: { ...entry.truncateRecovery } }),
    blocks: entry.blocks.map((block) => ({ ...block })),
  };
}

function copySnapshotEntry(entry: MutableNamespaceEntry): MutableNamespaceEntry {
  const truncateRecovery = entry.truncateRecovery;
  const copy: MutableNamespaceEntry = {
    ...entry,
    ...(entry.storageTypeQuotas === undefined ? {} : { storageTypeQuotas: new Map(entry.storageTypeQuotas) }),
    ...(entry.xAttrs === undefined ? {} : { xAttrs: entry.xAttrs.map((xAttr) => validateXAttr(xAttr)) }),
    ...(truncateRecovery === undefined ? {} : { truncateRecovery: { ...truncateRecovery } }),
    blocks: truncateRecovery === undefined
      ? entry.blocks.filter((block) => block.complete).map((block) => ({ ...block }))
      : entry.blocks.map((block, index) => index === entry.blocks.length - 1
        ? { ...block, generationStamp: truncateRecovery.recoveryId, complete: true }
        : { ...block }),
  };
  if (entry.underConstruction) {
    copy.underConstruction = false;
    delete copy.clientName;
    delete copy.clientMachine;
    delete copy.clientNewBlock;
    copy.length = copy.blocks.reduce((length, block) => length + block.numBytes, 0n);
  }
  return copy;
}

function defaultSnapshotName(timestamp: bigint): string {
  const date = new Date(Number(timestamp));
  const pad = (value: number, length = 2): string => value.toString().padStart(length, '0');
  return `s${date.getFullYear()}${pad(date.getMonth() + 1)}${pad(date.getDate())}-${pad(date.getHours())}${pad(date.getMinutes())}${pad(date.getSeconds())}.${pad(date.getMilliseconds(), 3)}`;
}

function validateSnapshotName(name: string, path: string): void {
  const length = Buffer.byteLength(name, 'utf8');
  if (name.length === 0 || name === '.' || name === '..' || name === '.snapshot'
    || name === '.reserved' || name.includes('/') || name.includes(':') || name.includes('\0') || length > 255) {
    throw new IOException(`Invalid snapshot name for ${path}: ${name}`);
  }
}


function normalizeNamespacePath(path: string): string {
  const parsed = new Path(path);
  if (!parsed.isAbsolute()) throw new IOException(`HDFS path must be absolute: ${path}`);
  const uri = parsed.toUri();
  if (uri.scheme !== undefined || uri.authority !== undefined) {
    throw new IOException(`NameNode namespace path must not contain a URI scheme or authority: ${path}`);
  }
  const normalized = posix.normalize(uri.path);
  return normalized.startsWith('/') ? normalized : `/${normalized}`;
}

function resolveXAttrPath(path: string): { readonly normalized: string; readonly path: string; readonly raw: boolean } {
  const normalized = normalizeNamespacePath(path);
  const rawPrefix = '/.reserved/raw';
  if (normalized === rawPrefix) return { normalized, path: '/', raw: true };
  if (normalized.startsWith(`${rawPrefix}/`)) {
    return { normalized, path: normalized.slice(rawPrefix.length), raw: true };
  }
  return { normalized, path: normalized, raw: false };
}

function isXAttrVisible(xAttr: XAttrName, user: HdfsNamespaceUser, rawPath: boolean): boolean {
  return xAttr.namespace === XAttrNamespace.USER
    || (xAttr.namespace === XAttrNamespace.TRUSTED && user.isSuperuser)
    || (xAttr.namespace === XAttrNamespace.RAW && rawPath)
    || xAttrKey(xAttr) === xAttrKey(unreadableBySuperuserXAttr);
}

function checkXAttrChangeAccess(entry: MutableNamespaceEntry, xAttr: XAttrName, user: HdfsNamespaceUser): void {
  if (!user.permissionsEnabled || xAttr.namespace !== XAttrNamespace.USER) return;
  if (entry.directory && (entry.permission & 0o1000) !== 0) {
    if (!user.isSuperuser && entry.owner !== user.name) {
      throw new AccessControlException(`Permission denied: ${entry.path}`);
    }
    return;
  }
  checkWrite(entry, user);
}

function resolveNamespaceSymlinkPath(symlink: HdfsNamespaceSymlinkResolution): string {
  let targetPath = new Path(symlink.target);
  const targetUri = targetPath.toUri();
  if (targetUri.scheme !== undefined || targetUri.authority !== undefined) return targetPath.toString();
  if (!targetPath.isAbsolute()) {
    const parent = new Path(symlink.path).getParent() ?? new Path('/');
    targetPath = new Path(parent, targetPath);
  }
  if (symlink.remainingPath.length > 0) targetPath = new Path(targetPath, symlink.remainingPath);
  return normalizeNamespacePath(targetPath.toString());
}

function assertWritableNamespacePath(path: string): void {
  if (path.split('/').includes('.snapshot')) {
    throw new IOException(`HDFS snapshot paths are read-only: ${path}`);
  }
}

function parentOf(path: string): string {
  if (path === '/') return '/';
  return posix.dirname(path);
}

function getEffectiveStoragePolicyIdFromEntries(
  entries: ReadonlyMap<string, MutableNamespaceEntry>,
  path: string,
  defaultPolicyId: number,
): number {
  let entry = entries.get(path);
  while (entry !== undefined) {
    const policyId = entry.storagePolicyId ?? 0;
    if (policyId !== 0) return policyId;
    if (entry.path === '/') break;
    entry = entries.get(parentOf(entry.path));
  }
  return defaultPolicyId;
}

function getErasureCodingPolicyNameFromXAttrs(xAttrs: readonly XAttr[] | undefined): string | undefined {
  const xAttr = xAttrs?.find((value) => xAttrKey(value) === xAttrKey(erasureCodingPolicyXAttr));
  if (xAttr === undefined) return undefined;
  if (xAttr.value === undefined) throw new IOException('HDFS erasure coding policy XAttr has no value');
  return decodeHdfsErasureCodingPolicyXAttrValue(xAttr.value);
}

function getEffectiveErasureCodingPolicyIdFromEntries(
  entries: ReadonlyMap<string, MutableNamespaceEntry>,
  path: string,
  policies: readonly HdfsErasureCodingPolicy[],
): number | undefined {
  let entry = entries.get(path);
  while (entry !== undefined) {
    if (!entry.directory && entry.erasureCodingPolicyId !== undefined) return entry.erasureCodingPolicyId;
    const policyName = getErasureCodingPolicyNameFromXAttrs(entry.xAttrs);
    if (policyName !== undefined) {
      const policy = getHdfsErasureCodingPolicyByName(policyName, policies);
      if (policy === undefined) {
        throw new IOException(`Unknown HDFS erasure coding policy ${policyName} on ${entry.path}`);
      }
      return policy.id;
    }
    if (entry.path === '/') break;
    entry = entries.get(parentOf(entry.path));
  }
  return undefined;
}

function basename(path: string): string {
  return posix.basename(path);
}

function joinNamespacePath(parent: string, child: string): string {
  return normalizeNamespacePath(posix.join(parent, child));
}

function snapshotVirtualPath(rootPath: string, snapshotName: string, relativePath: readonly string[] = []): string {
  const prefix = rootPath === '/' ? '' : rootPath;
  const suffix = relativePath.length === 0 ? '' : `/${relativePath.join('/')}`;
  return `${prefix}/.snapshot/${snapshotName}${suffix}`;
}

function isPathWithin(root: string, candidate: string): boolean {
  return candidate === root || candidate.startsWith(root === '/' ? '/' : `${root}/`);
}

function checkContentSummaryDirectoryAccess(
  entries: readonly MutableNamespaceEntry[],
  root: MutableNamespaceEntry | undefined,
  user: HdfsNamespaceUser,
  recursive: boolean,
): void {
  if (root?.directory) checkReadExecute(root, user);
  if (recursive) {
    for (const entry of entries) {
      if (entry.directory && entry.fileId !== root?.fileId) checkReadExecute(entry, user);
    }
  }
}

function calculateContentSummary(
  currentEntries: readonly MutableNamespaceEntry[],
  snapshotViews: readonly { readonly id: number; readonly entries: readonly MutableNamespaceEntry[] }[],
  snapshotOnlyEntries: readonly MutableNamespaceEntry[],
  quotaEntry: MutableNamespaceEntry | undefined,
  includeStorageTypes: boolean,
): ContentSummary {
  let length = 0n;
  let fileCount = 0n;
  let directoryCount = 0n;
  let snapshotLength = 0n;
  let snapshotFileCount = 0n;
  let snapshotDirectoryCount = 0n;
  const currentBlockIds = new Set<bigint>();
  const snapshotOnlyBlockIds = new Set<bigint>();
  const snapshotOnlyIds = new Set(snapshotOnlyEntries.map((entry) => entry.fileId));
  const blockUsage = new Map<bigint, {
    readonly bytes: bigint;
    readonly replication: number;
    readonly snapshotId: number;
    readonly current: boolean;
  }>();

  const addSummaryEntry = (entry: MutableNamespaceEntry, snapshotOnly: boolean): void => {
    if (entry.directory) {
      directoryCount += 1n;
      if (snapshotOnly) snapshotDirectoryCount += 1n;
      return;
    }
    fileCount += 1n;
    if (snapshotOnly) snapshotFileCount += 1n;
    if (isRegularFile(entry)) {
      length += entry.length;
      if (snapshotOnly) snapshotLength += entry.length;
    }
  };

  const addBlocks = (entry: MutableNamespaceEntry, current: boolean, snapshotId: number): void => {
    entry.blocks.forEach((block, index) => {
      const isReservedLastBlock = current && entry.underConstruction
        && index === entry.blocks.length - 1 && !block.complete;
      const bytes = isReservedLastBlock ? maxBigInt(entry.blockSize, block.numBytes) : block.numBytes;
      if (current) currentBlockIds.add(block.blockId);
      const existing = blockUsage.get(block.blockId);
      if (existing === undefined || (current && !existing.current)
        || (!current && !existing.current && snapshotId > existing.snapshotId)) {
        blockUsage.set(block.blockId, { bytes, replication: entry.replication, snapshotId, current });
      } else if (existing.current === current && existing.replication === entry.replication && bytes > existing.bytes) {
        blockUsage.set(block.blockId, { ...existing, bytes });
      }
    });
  };

  for (const entry of currentEntries) {
    addSummaryEntry(entry, false);
    addBlocks(entry, true, Number.MAX_SAFE_INTEGER);
  }
  for (const snapshot of snapshotViews) {
    for (const entry of snapshot.entries) {
      addBlocks(entry, false, snapshot.id);
      if (snapshotOnlyIds.has(entry.fileId)) {
        for (const block of entry.blocks) snapshotOnlyBlockIds.add(block.blockId);
      }
    }
  }
  for (const entry of snapshotOnlyEntries) {
    addSummaryEntry(entry, true);
  }

  let spaceConsumed = 0n;
  let snapshotSpaceConsumed = 0n;
  for (const [blockId, usage] of blockUsage) {
    const consumed = usage.bytes * BigInt(usage.replication);
    spaceConsumed += consumed;
    if (snapshotOnlyBlockIds.has(blockId) && !currentBlockIds.has(blockId)) {
      snapshotSpaceConsumed += consumed;
    }
  }

  const supportedTypes = [
    HdfsStorageType.DISK,
    HdfsStorageType.SSD,
    HdfsStorageType.ARCHIVE,
    HdfsStorageType.PROVIDED,
    HdfsStorageType.NVDIMM,
  ];
  const storageTypeQuotaInfos = includeStorageTypes
    ? supportedTypes.map((type) => ({
        type,
        quota: quotaEntry?.storageTypeQuotas?.get(type) ?? -1n,
        consumed: type === HdfsStorageType.DISK ? spaceConsumed : 0n,
      }))
    : [];

  return new ContentSummary({
    length,
    fileCount,
    directoryCount,
    quota: quotaEntry?.namespaceQuota ?? -1n,
    spaceConsumed,
    spaceQuota: quotaEntry?.spaceQuota ?? -1n,
    storageTypeQuotaInfos,
    snapshotLength,
    snapshotFileCount,
    snapshotDirectoryCount,
    snapshotSpaceConsumed,
  });
}

function normalizeQuotaInput(value: number | bigint, name: string): bigint {
  const result = typeof value === 'bigint' ? value : Number.isSafeInteger(value) ? BigInt(value) : undefined;
  if (result === undefined || result < HDFS_QUOTA_RESET || result > HDFS_QUOTA_DONT_SET) {
    throw new IllegalArgumentException(`Invalid HDFS ${name}: ${String(value)}`);
  }
  return result;
}

function isQuotaStorageType(type: number): boolean {
  return type === HdfsStorageType.DISK || type === HdfsStorageType.SSD
    || type === HdfsStorageType.ARCHIVE || type === HdfsStorageType.PROVIDED
    || type === HdfsStorageType.NVDIMM;
}

function hasQuota(entry: MutableNamespaceEntry): boolean {
  return (entry.namespaceQuota ?? -1n) !== -1n
    || (entry.spaceQuota ?? -1n) !== -1n
    || (entry.storageTypeQuotas?.size ?? 0) > 0;
}

function quotaMetrics(summary: ContentSummary): { namespace: bigint; space: bigint; types: Map<number, bigint> } {
  return {
    namespace: summary.getFileCount() + summary.getDirectoryCount(),
    space: summary.getSpaceConsumed(),
    types: new Map(summary.getStorageTypeQuotaInfos().map((info) => [info.type, info.consumed] as const)),
  };
}

function sameQuotaMap(left: ReadonlyMap<number, bigint> | undefined, right: ReadonlyMap<number, bigint>): boolean {
  if ((left?.size ?? 0) !== right.size) return false;
  for (const [type, quota] of right) if (left?.get(type) !== quota) return false;
  return true;
}

function updateDirectoryModificationTime(directory: MutableNamespaceEntry, timestamp: bigint): void {
  if (!directory.directory) throw new IOException(`HDFS parent path is not a directory: ${directory.path}`);
  if (timestamp > directory.modificationTime) directory.modificationTime = timestamp;
}

function checkTraverse(
  entries: ReadonlyMap<string, MutableNamespaceEntry>,
  path: string,
  user: HdfsNamespaceUser,
  includePath = true,
): void {
  if (!user.permissionsEnabled) return;
  const root = entries.get('/');
  if (root !== undefined && (path !== '/' || includePath) && (permissionBits(root, user) & 0o1) === 0) {
    throw new AccessControlException('Permission denied: /');
  }
  const prefixes = path.split('/').filter((part) => part.length > 0);
  let current = '';
  const count = includePath ? prefixes.length : Math.max(0, prefixes.length - 1);
  for (const prefix of prefixes.slice(0, count)) {
    current += `/${prefix}`;
    const entry = entries.get(current);
    if (entry === undefined) continue;
    if ((permissionBits(entry, user) & 0o1) === 0) throw new AccessControlException(`Permission denied: ${current}`);
  }
}

function isRegularFile(entry: MutableNamespaceEntry): boolean {
  return !entry.directory && entry.symlink === undefined;
}

function checkReadExecute(entry: MutableNamespaceEntry, user: HdfsNamespaceUser): void {
  if ((permissionBits(entry, user) & 0o5) !== 0o5) throw new IOException(`Permission denied: ${entry.path}`);
}

function checkRead(entry: MutableNamespaceEntry, user: HdfsNamespaceUser): void {
  if ((permissionBits(entry, user) & 0o4) === 0) throw new IOException(`Permission denied: ${entry.path}`);
}

function checkWrite(entry: MutableNamespaceEntry, user: HdfsNamespaceUser): void {
  if ((permissionBits(entry, user) & 0o2) === 0) throw new IOException(`Permission denied: ${entry.path}`);
}

function checkWriteExecute(entry: MutableNamespaceEntry, user: HdfsNamespaceUser): void {
  if ((permissionBits(entry, user) & 0o3) !== 0o3) throw new IOException(`Permission denied: ${entry.path}`);
}

function checkTrashRenameAccess(entries: readonly MutableNamespaceEntry[], user: HdfsNamespaceUser): void {
  for (const directory of entries.filter((entry) => entry.directory)) {
    const children = entries.filter((entry) => parentOf(entry.path) === directory.path);
    if (children.length === 0) continue;
    if ((permissionBits(directory, user) & 0o7) !== 0o7) {
      throw new AccessControlException(`Permission denied for rename to trash: ${directory.path}`);
    }
    for (const child of children) checkStickyBit(directory, child, user);
  }
}

function checkStickyBit(
  parent: MutableNamespaceEntry,
  entry: MutableNamespaceEntry,
  user: HdfsNamespaceUser,
): void {
  if (!user.permissionsEnabled || user.isSuperuser || (parent.permission & 0o1000) === 0) return;
  if (parent.owner === user.name || entry.owner === user.name) return;
  throw new AccessControlException(`Permission denied by sticky bit: ${entry.path}`);
}

function getLogicalAcl(entry: MutableNamespaceEntry): AclEntry[] {
  return entry.aclEntries === undefined
    ? createMinimalAcl(entry.permission)
    : entry.aclEntries.map((aclEntry) => ({ ...aclEntry }));
}

function applyDefaultAcl(parent: MutableNamespaceEntry, child: MutableNamespaceEntry): boolean {
  if (parent.aclEntries === undefined || (!child.directory && child.symlink !== undefined)) return false;
  const defaults = parent.aclEntries.filter((entry) => entry.scope === AclEntryScope.DEFAULT);
  if (defaults.length === 0) return false;
  const minimalDefault = defaults.length === 3 && defaults.every((entry) => entry.name === undefined)
    && !defaults.some((entry) => entry.type === AclEntryType.MASK);
  const access = defaults.map((entry): AclEntry => {
    let permission = entry.permission!;
    if (entry.type === AclEntryType.USER && entry.name === undefined) permission &= (child.permission >> 6) & 7;
    else if (entry.type === AclEntryType.GROUP && entry.name === undefined && minimalDefault) {
      permission &= (child.permission >> 3) & 7;
    } else if (entry.type === AclEntryType.MASK) permission &= (child.permission >> 3) & 7;
    else if (entry.type === AclEntryType.OTHER) permission &= child.permission & 7;
    return { ...entry, scope: AclEntryScope.ACCESS, permission };
  });
  const inheritedDefaults = child.directory ? defaults.map((entry) => ({ ...entry })) : [];
  const aclEntries = validateAclEntries([...access, ...inheritedDefaults]);
  child.permission = aclPermissionsToMode(aclEntries, child.permission);
  const accessEntries = aclEntries.filter((entry) => entry.scope === AclEntryScope.ACCESS);
  if (!isMinimalAcl(accessEntries) || inheritedDefaults.length > 0) child.aclEntries = aclEntries;
  else delete child.aclEntries;
  return true;
}

function updateAclEntriesFromMode(entry: MutableNamespaceEntry): void {
  if (entry.aclEntries === undefined) return;
  const mode = entry.permission;
  entry.aclEntries = entry.aclEntries.map((aclEntry) => {
    if (aclEntry.scope !== AclEntryScope.ACCESS || aclEntry.name !== undefined) return aclEntry;
    if (aclEntry.type === AclEntryType.USER) return { ...aclEntry, permission: (mode >> 6) & 7 };
    if (aclEntry.type === AclEntryType.OTHER) return { ...aclEntry, permission: mode & 7 };
    if (aclEntry.type === AclEntryType.MASK) return { ...aclEntry, permission: (mode >> 3) & 7 };
    if (aclEntry.type === AclEntryType.GROUP && !entry.aclEntries!.some((candidate) => (
      candidate.scope === AclEntryScope.ACCESS && candidate.type === AclEntryType.MASK
    ))) return { ...aclEntry, permission: (mode >> 3) & 7 };
    return aclEntry;
  });
}

function permissionBits(
  entry: Pick<HdfsNamespaceEntry, 'path' | 'permission' | 'owner' | 'group' | 'aclEntries'>,
  user: HdfsNamespaceUser,
): number {
  if (!user.permissionsEnabled || user.isSuperuser) return 0o7;
  const permission = entry.permission;
  const acl = entry.aclEntries;
  if (acl === undefined) {
    if (entry.owner === user.name) return (permission >> 6) & 0o7;
    if (user.groups.includes(entry.group)) return (permission >> 3) & 0o7;
    return permission & 0o7;
  }
  const access = acl.filter((aclEntry) => aclEntry.scope === AclEntryScope.ACCESS);
  const owner = access.find((aclEntry) => aclEntry.type === AclEntryType.USER && aclEntry.name === undefined);
  const group = access.find((aclEntry) => aclEntry.type === AclEntryType.GROUP && aclEntry.name === undefined);
  const mask = access.find((aclEntry) => aclEntry.type === AclEntryType.MASK)?.permission ?? 7;
  const other = access.find((aclEntry) => aclEntry.type === AclEntryType.OTHER);
  if (entry.owner === user.name) return owner?.permission ?? ((permission >> 6) & 7);
  const namedUser = access.find((aclEntry) => aclEntry.type === AclEntryType.USER && aclEntry.name === user.name);
  if (namedUser !== undefined) return (namedUser.permission ?? 0) & mask;
  let matchedGroup = false;
  let groupPermissions = 0;
  if (user.groups.includes(entry.group) && group !== undefined) {
    matchedGroup = true;
    groupPermissions |= group.permission ?? 0;
  }
  for (const aclEntry of access) {
    if (aclEntry.type === AclEntryType.GROUP && aclEntry.name !== undefined && user.groups.includes(aclEntry.name)) {
      matchedGroup = true;
      groupPermissions |= aclEntry.permission ?? 0;
    }
  }
  if (matchedGroup) return groupPermissions & mask;
  return other?.permission ?? (permission & 7);
}

function parseUnsignedInteger(value: string, name: string): bigint {
  if (!/^(0|[1-9][0-9]*)$/.test(value)) throw new IOException(`Invalid HDFS namespace ${name}: ${value}`);
  const result = BigInt(value);
  if (result > 0xffffffffffffffffn) throw new IOException(`HDFS namespace ${name} exceeds uint64`);
  return result;
}

function parsePersistedQuota(value: string, name: string, path: string): bigint {
  if (!/^(?:-1|0|[1-9][0-9]*)$/.test(value)) {
    throw new IOException(`Invalid HDFS ${name} in namespace entry ${path}: ${value}`);
  }
  const quota = BigInt(value);
  if (quota > 0x7fff_ffff_ffff_ffffn) {
    throw new IOException(`HDFS ${name} exceeds the signed 64-bit range in ${path}`);
  }
  return quota;
}

function isNotFoundError(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT';
}
