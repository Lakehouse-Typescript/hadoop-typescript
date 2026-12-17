import { IllegalArgumentException } from './errors.js';
import { FsPermission } from './fs-permission.js';
import { Path } from './path.js';

export interface FileStatusOptions {
  length?: number | bigint;
  fileId?: number | bigint;
  directory?: boolean;
  replication?: number;
  blockSize?: number | bigint;
  modificationTime?: number | bigint;
  accessTime?: number | bigint;
  permission?: FsPermission;
  owner?: string;
  group?: string;
  symlink?: Path;
  path: Path;
  hasAcl?: boolean;
  encrypted?: boolean;
  erasureCoded?: boolean;
  snapshotEnabled?: boolean;
}

export class FileStatus {
  readonly #length: bigint;
  readonly #fileId: bigint;
  readonly #directory: boolean;
  readonly #replication: number;
  readonly #blockSize: bigint;
  readonly #modificationTime: bigint;
  readonly #accessTime: bigint;
  readonly #permission: FsPermission;
  readonly #owner: string;
  readonly #group: string;
  readonly #symlink: Path | undefined;
  #path: Path;
  readonly #hasAcl: boolean;
  readonly #encrypted: boolean;
  readonly #erasureCoded: boolean;
  readonly #snapshotEnabled: boolean;

  constructor(options: FileStatusOptions) {
    this.#length = toLong(options.length ?? 0n, 'length');
    this.#fileId = toLong(options.fileId ?? 0n, 'file ID');
    this.#directory = options.directory ?? false;
    this.#replication = options.replication ?? 1;
    this.#blockSize = toLong(options.blockSize ?? 0n, 'block size');
    this.#modificationTime = toLong(options.modificationTime ?? 0n, 'modification time');
    this.#accessTime = toLong(options.accessTime ?? 0n, 'access time');
    this.#permission = options.permission ?? (this.#directory ? FsPermission.getDirDefault() : FsPermission.getFileDefault());
    this.#owner = options.owner ?? '';
    this.#group = options.group ?? '';
    this.#symlink = options.symlink;
    this.#path = options.path;
    this.#hasAcl = options.hasAcl ?? false;
    this.#encrypted = options.encrypted ?? false;
    this.#erasureCoded = options.erasureCoded ?? false;
    this.#snapshotEnabled = options.snapshotEnabled ?? false;

    if (this.#length < 0n) throw new IllegalArgumentException('File length must not be negative');
    if (this.#directory && this.#symlink !== undefined) {
      throw new IllegalArgumentException('A path cannot be both a directory and a symbolic link');
    }
    if (!Number.isInteger(this.#replication) || this.#replication < 0 || this.#replication > 0x7fff) {
      throw new IllegalArgumentException(`Invalid replication value: ${this.#replication}`);
    }
  }

  getLen(): bigint {
    return this.#length;
  }

  getFileId(): bigint {
    return this.#fileId;
  }

  isFile(): boolean {
    return !this.#directory && this.#symlink === undefined;
  }

  isDirectory(): boolean {
    return this.#directory;
  }

  isDir(): boolean {
    return this.isDirectory();
  }

  isSymlink(): boolean {
    return this.#symlink !== undefined;
  }

  getBlockSize(): bigint {
    return this.#blockSize;
  }

  getReplication(): number {
    return this.#replication;
  }

  getModificationTime(): bigint {
    return this.#modificationTime;
  }

  getAccessTime(): bigint {
    return this.#accessTime;
  }

  getPermission(): FsPermission {
    return this.#permission;
  }

  hasAcl(): boolean {
    return this.#hasAcl;
  }

  isEncrypted(): boolean {
    return this.#encrypted;
  }

  isErasureCoded(): boolean {
    return this.#erasureCoded;
  }

  isSnapshotEnabled(): boolean {
    return this.#snapshotEnabled;
  }

  getOwner(): string {
    return this.#owner;
  }

  getGroup(): string {
    return this.#group;
  }

  getPath(): Path {
    return this.#path;
  }

  setPath(path: Path): void {
    this.#path = path;
  }

  getSymlink(): Path {
    if (this.#symlink === undefined) throw new IllegalArgumentException('File status is not a symbolic link');
    return this.#symlink;
  }

  compareTo(other: FileStatus): number {
    return this.#path.compareTo(other.#path);
  }
}

export function copyFileStatusWithPath(status: FileStatus, path: Path): FileStatus {
  return new FileStatus({
    path, length: status.getLen(), fileId: status.getFileId(), directory: status.isDirectory(),
    replication: status.getReplication(), blockSize: status.getBlockSize(),
    modificationTime: status.getModificationTime(), accessTime: status.getAccessTime(),
    permission: status.getPermission(), owner: status.getOwner(), group: status.getGroup(),
    hasAcl: status.hasAcl(), encrypted: status.isEncrypted(), erasureCoded: status.isErasureCoded(),
    snapshotEnabled: status.isSnapshotEnabled(),
    ...(status.isSymlink() ? { symlink: status.getSymlink() } : {}),
  });
}

function toLong(value: number | bigint, name: string): bigint {
  if (typeof value === 'bigint') return value;
  if (!Number.isSafeInteger(value)) {
    throw new IllegalArgumentException(`${name} must be a safe integer or bigint`);
  }
  return BigInt(value);
}
