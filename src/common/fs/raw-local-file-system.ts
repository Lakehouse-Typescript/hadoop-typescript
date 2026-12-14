import { chmod, lstat, mkdir, open, readdir, readlink, rename, rm, rmdir, stat, symlink as createSymlink, unlink, utimes } from 'node:fs/promises';
import type { BigIntStats } from 'node:fs';
import { dirname, join, parse, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Configuration } from '../config/configuration.js';
import {
  AccessControlException,
  DirectoryNotEmptyException,
  FileAlreadyExistsException,
  FileNotFoundException,
  HadoopIOException,
  IllegalArgumentException,
  ParentNotDirectoryException,
} from './errors.js';
import { FileStatus } from './file-status.js';
import { FileSystem, type CreateOptions } from './file-system.js';
import { FsPermission } from './fs-permission.js';
import { HadoopUri, Path } from './path.js';
import { FSDataInputStream, FSDataOutputStream } from './streams.js';

const defaultLocalBlockSize = 32n * 1024n * 1024n;

export class RawLocalFileSystem extends FileSystem {
  static readonly NAME = new HadoopUri('file', '', '/');

  constructor(configuration = new Configuration()) {
    super(RawLocalFileSystem.NAME, configuration);
    this.setWorkingDirectory(new Path(process.cwd()));
  }

  override getDefaultBlockSize(_path?: Path): bigint {
    return this.getConf().getLongBytes('fs.local.block.size', defaultLocalBlockSize);
  }

  override getHomeDirectory(): Path {
    return this.makeQualified(new Path(process.env.HOME ?? process.env.USERPROFILE ?? process.cwd()));
  }

  pathToFile(path: Path): string {
    const qualified = this.makeQualified(path);
    const uri = qualified.toUri();
    if (uri.scheme !== 'file') throw new HadoopIOException(`Unsupported local filesystem path: ${path}`);
    return fileURLToPath(new URL(qualified.toString()));
  }

  async open(path: Path): Promise<FSDataInputStream> {
    const qualified = this.makeQualified(path);
    const file = this.pathToFile(qualified);
    try {
      const metadata = await stat(file, { bigint: true });
      if (!metadata.isFile()) throw new FileNotFoundException(`Cannot open non-file path: ${qualified}`);
      const handle = await open(file, 'r');
      return new FSDataInputStream(handle, metadata.size, this.getStatistics());
    } catch (error) {
      throw mapFileSystemError(error, file, 'open');
    }
  }

  async create(path: Path, options: CreateOptions = {}): Promise<FSDataOutputStream> {
    const qualified = this.makeQualified(path);
    const file = this.pathToFile(qualified);
    if (qualified.isRoot() || file === parse(file).root) {
      throw new FileAlreadyExistsException(`Cannot create a file at the filesystem root: ${qualified}`);
    }
    const parent = qualified.getParent();
    if (parent !== undefined) await this.mkdirs(parent);
    const permission = this.getUfsPermission(options.permission ?? FsPermission.getFileDefault());
    const flags = options.overwrite === false ? 'wx' : 'w';
    try {
      const handle = await open(file, flags, permission.toShort());
      try {
        await handle.chmod(permission.toShort());
      } catch (error) {
        await handle.close();
        await unlink(file).catch(() => undefined);
        throw error;
      }
      return new FSDataOutputStream(handle, {}, this.getStatistics());
    } catch (error) {
      throw mapFileSystemError(error, file, 'create');
    }
  }

  async append(path: Path): Promise<FSDataOutputStream> {
    const qualified = this.makeQualified(path);
    const file = this.pathToFile(qualified);
    let metadata;
    try {
      metadata = await stat(file, { bigint: true });
    } catch (error) {
      throw mapFileSystemError(error, file, 'append');
    }
    if (!metadata.isFile()) throw new FileAlreadyExistsException(`Cannot append to non-file path: ${qualified}`);
    try {
      const handle = await open(file, 'a');
      return new FSDataOutputStream(handle, { append: true, position: metadata.size }, this.getStatistics());
    } catch (error) {
      throw mapFileSystemError(error, file, 'append');
    }
  }

  override async truncate(path: Path, newLength: number | bigint): Promise<boolean> {
    const qualified = this.makeQualified(path);
    const file = this.pathToFile(qualified);
    const length = toSignedFileLength(newLength);
    const status = await this.getFileStatus(qualified);
    if (status.isDirectory()) throw new HadoopIOException(`Cannot truncate a directory (=${qualified})`);
    if (length > status.getLen()) {
      throw new IllegalArgumentException(
        `Cannot truncate to a larger file size. Current size: ${status.getLen()}, truncate size: ${length}.`,
      );
    }
    if (length < 0n) throw new IllegalArgumentException('Negative size');
    if (length > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError('Truncate length exceeds the local filesystem range supported by Node.js');
    }

    try {
      const handle = await open(file, 'r+');
      try {
        await handle.truncate(Number(length));
      } finally {
        await handle.close();
      }
      return true;
    } catch (error) {
      throw mapFileSystemError(error, file, 'truncate');
    }
  }

  override async concat(target: Path, sources: readonly Path[]): Promise<void> {
    const output = await this.create(target);
    try {
      for (const source of sources) {
        const input = await this.open(source);
        try {
          const buffer = Buffer.alloc(4096);
          while (true) {
            const count = await input.read(buffer);
            if (count < 0) break;
            await output.write(buffer, 0, count);
          }
        } finally {
          await input.close();
        }
      }
    } finally {
      await output.close();
    }
  }

  async rename(source: Path, destination: Path): Promise<boolean> {
    const qualifiedSource = this.makeQualified(source);
    const qualifiedDestination = this.makeQualified(destination);
    const sourceFile = this.pathToFile(qualifiedSource);
    const sourceStatus = await this.getFileLinkStatus(qualifiedSource);
    if (qualifiedSource.equals(qualifiedDestination)) return true;
    if (qualifiedSource.isRoot()) throw new HadoopIOException('Cannot rename the filesystem root');

    let finalDestination = qualifiedDestination;
    if (await this.isDirectory(qualifiedDestination)) {
      finalDestination = new Path(qualifiedDestination, new Path(null, null, qualifiedSource.getName()));
    }
    if (qualifiedSource.equals(finalDestination)) return true;
    if (sourceStatus.isDirectory() && isPathWithin(qualifiedSource, finalDestination)) {
      throw new HadoopIOException(`Cannot move a directory under itself: ${qualifiedSource} -> ${finalDestination}`);
    }
    const destinationFile = this.pathToFile(finalDestination);
    const parent = finalDestination.getParent();
    if (parent !== undefined) {
      try {
        const parentStatus = await this.getFileStatus(parent);
        if (!parentStatus.isDirectory()) throw new ParentNotDirectoryException(`Destination parent is not a directory: ${parent}`);
      } catch (error) {
        if (error instanceof FileNotFoundException) return false;
        throw error;
      }
    }
    if (await this.hasPathEntry(finalDestination)) {
      throw new FileAlreadyExistsException(`Rename destination already exists: ${finalDestination}`);
    }
    try {
      await rename(sourceFile, destinationFile);
      return true;
    } catch (error) {
      const code = errorCode(error);
      if (code === 'ENOENT' && parent !== undefined && !(await this.exists(parent))) return false;
      throw mapFileSystemError(error, `${sourceFile} -> ${destinationFile}`, 'rename');
    }
  }

  async delete(path: Path, recursive = false): Promise<boolean> {
    const qualified = this.makeQualified(path);
    const file = this.pathToFile(qualified);
    let metadata;
    try {
      metadata = await lstat(file, { bigint: true });
    } catch (error) {
      if (errorCode(error) === 'ENOENT') return false;
      throw mapFileSystemError(error, file, 'delete');
    }
    if (qualified.isRoot() || file === parse(file).root) return false;
    try {
      if (metadata.isDirectory()) {
        if (recursive) await rm(file, { recursive: true, force: false });
        else await rmdir(file);
      } else {
        await unlink(file);
      }
      return true;
    } catch (error) {
      throw mapFileSystemError(error, file, 'delete');
    }
  }

  async listStatus(path: Path): Promise<FileStatus[]> {
    const qualified = this.makeQualified(path);
    const file = this.pathToFile(qualified);
    const status = await this.getFileStatus(qualified);
    if (!status.isDirectory()) return [status];
    let names;
    try {
      names = await readdir(file);
    } catch (error) {
      throw mapFileSystemError(error, file, 'list');
    }
    const results = await Promise.all(names.map(async (name) => {
      const child = new Path(qualified, new Path(null, null, name));
      try {
        return await this.getFileStatus(child);
      } catch (error) {
        if (error instanceof FileNotFoundException) return undefined;
        throw error;
      }
    }));
    return results.filter((entry): entry is FileStatus => entry !== undefined);
  }

  async mkdirs(path: Path, permission = FsPermission.getDirDefault()): Promise<boolean> {
    const qualified = this.makeQualified(path);
    const target = this.pathToFile(qualified);
    const mode = this.getUfsPermission(permission).toShort();
    const root = parse(target).root;
    const components = target.slice(root.length).split(sep).filter((part) => part.length > 0);
    let current = root;

    for (let index = 0; index < components.length; index += 1) {
      const component = components[index];
      if (component === undefined) continue;
      current = join(current, component);
      const isTarget = index === components.length - 1;
      try {
        await mkdir(current, { mode });
        await chmod(current, mode);
      } catch (error) {
        if (errorCode(error) !== 'EEXIST') {
          if (errorCode(error) === 'ENOTDIR') {
            throw new ParentNotDirectoryException(`Parent path is not a directory: ${dirname(current)}`, { cause: error });
          }
          throw mapFileSystemError(error, current, 'mkdir');
        }
        let metadata;
        try {
          metadata = await stat(current, { bigint: true });
        } catch (statError) {
          throw mapFileSystemError(statError, current, 'mkdir');
        }
        if (!metadata.isDirectory()) {
          if (isTarget) throw new FileAlreadyExistsException(`Destination exists and is not a directory: ${current}`);
          throw new ParentNotDirectoryException(`Parent path is not a directory: ${current}`);
        }
      }
    }
    return true;
  }

  async getFileStatus(path: Path): Promise<FileStatus> {
    const qualified = this.makeQualified(path);
    const file = this.pathToFile(qualified);
    try {
      const metadata = await stat(file, { bigint: true });
      return this.toFileStatus(metadata, qualified);
    } catch (error) {
      throw mapFileSystemError(error, file, 'stat');
    }
  }

  override async setPermission(path: Path, permission: FsPermission): Promise<void> {
    const qualified = this.makeQualified(path);
    const file = this.pathToFile(qualified);
    try {
      await chmod(file, permission.toShort());
    } catch (error) {
      throw mapFileSystemError(error, file, 'set permission');
    }
  }

  override async setTimes(
    path: Path,
    modificationTime: number | bigint,
    accessTime: number | bigint,
  ): Promise<void> {
    const qualified = this.makeQualified(path);
    const file = this.pathToFile(qualified);
    const requestedModificationTime = toOptionalDate(modificationTime, 'modification time');
    const requestedAccessTime = toOptionalDate(accessTime, 'access time');
    try {
      const metadata = await stat(file, { bigint: true });
      await utimes(
        file,
        requestedAccessTime ?? metadata.atime,
        requestedModificationTime ?? metadata.mtime,
      );
    } catch (error) {
      throw mapFileSystemError(error, file, 'set times');
    }
  }

  override async getFileLinkStatus(path: Path): Promise<FileStatus> {
    const qualified = this.makeQualified(path);
    const file = this.pathToFile(qualified);
    try {
      const metadata = await lstat(file, { bigint: true });
      const symlink = metadata.isSymbolicLink() ? new Path(await readlink(file)) : undefined;
      return this.toFileStatus(metadata, qualified, symlink);
    } catch (error) {
      throw mapFileSystemError(error, file, 'lstat');
    }
  }

  override async getLinkTarget(path: Path): Promise<Path> {
    const status = await this.getFileLinkStatus(path);
    if (!status.isSymlink()) throw new HadoopIOException(`Path is not a symbolic link: ${path}`);
    return status.getSymlink();
  }

  override async createSymlink(target: Path, link: Path, createParent = false): Promise<void> {
    this.checkPath(target);
    const qualifiedLink = this.makeQualified(link);
    const linkFile = this.pathToFile(qualifiedLink);
    const parent = qualifiedLink.getParent();
    if (createParent && parent !== undefined) await this.mkdirs(parent);
    const targetFile = target.isAbsolute() ? this.pathToFile(target) : target.toUri().path;
    try {
      let linkType: 'dir' | 'file' | 'junction' | undefined;
      if (process.platform === 'win32') {
        linkType = await this.isDirectory(target) ? 'junction' : 'file';
      }
      await createSymlink(targetFile, linkFile, linkType);
    } catch (error) {
      throw mapFileSystemError(error, linkFile, 'create symbolic link');
    }
  }

  override supportsSymlinks(): boolean {
    return true;
  }

  private async hasPathEntry(path: Path): Promise<boolean> {
    const file = this.pathToFile(path);
    try {
      await lstat(file);
      return true;
    } catch (error) {
      if (errorCode(error) === 'ENOENT') return false;
      throw mapFileSystemError(error, file, 'lstat');
    }
  }

  private toFileStatus(
    metadata: BigIntStats,
    path: Path,
    symlink?: Path,
  ): FileStatus {
    const directory = metadata.isDirectory();
    const length = directory || symlink !== undefined ? 0n : metadata.size;
    const mode = Number(metadata.mode & 0o7777n);
    return new FileStatus({
      length,
      directory,
      replication: 1,
      blockSize: this.getDefaultBlockSize(path),
      modificationTime: metadata.mtimeMs,
      accessTime: metadata.atimeMs,
      permission: new FsPermission(mode),
      owner: String(metadata.uid),
      group: String(metadata.gid),
      path,
      ...(symlink === undefined ? {} : { symlink }),
    });
  }
}

function isPathWithin(parent: Path, candidate: Path): boolean {
  const parentPath = parent.toUri().path.replace(/\/+$/, '') || '/';
  const candidatePath = candidate.toUri().path.replace(/\/+$/, '') || '/';
  return candidatePath === parentPath
    || candidatePath.startsWith(parentPath === '/' ? '/' : `${parentPath}/`);
}

function errorCode(error: unknown): string | undefined {
  return typeof error === 'object' && error !== null && 'code' in error
    ? String((error as NodeJS.ErrnoException).code)
    : undefined;
}

function toOptionalDate(value: number | bigint, name: string): Date | undefined {
  const milliseconds = typeof value === 'bigint'
    ? value
    : Number.isSafeInteger(value) ? BigInt(value) : undefined;
  if (milliseconds === undefined) throw new RangeError(`${name} must be a safe integer or bigint`);
  if (milliseconds < 0n) return undefined;
  const numericValue = Number(milliseconds);
  if (!Number.isSafeInteger(numericValue)) throw new RangeError(`${name} exceeds the local filesystem timestamp range`);
  const date = new Date(numericValue);
  if (Number.isNaN(date.getTime())) throw new RangeError(`${name} exceeds the local filesystem timestamp range`);
  return date;
}

function toSignedFileLength(value: number | bigint): bigint {
  const length = typeof value === 'bigint'
    ? value
    : Number.isSafeInteger(value) ? BigInt(value) : undefined;
  if (length === undefined || length < -(1n << 63n) || length > (1n << 63n) - 1n) {
    throw new RangeError('Truncate length must be a signed 64-bit integer');
  }
  return length;
}

function mapFileSystemError(error: unknown, path: string, operation: string): Error {
  if (error instanceof HadoopIOException) return error;
  const message = error instanceof Error ? error.message : String(error);
  const code = errorCode(error);
  const detail = `${operation} failed for ${path}: ${message}`;
  if (code === 'ENOENT') return new FileNotFoundException(detail, { cause: error });
  if (code === 'EEXIST' || code === 'EISDIR') return new FileAlreadyExistsException(detail, { cause: error });
  if (code === 'ENOTDIR') return new ParentNotDirectoryException(detail, { cause: error });
  if (code === 'ENOTEMPTY') return new DirectoryNotEmptyException(detail, { cause: error });
  if (code === 'EACCES' || code === 'EPERM') return new AccessControlException(detail, { cause: error });
  return new HadoopIOException(detail, { cause: error });
}

FileSystem.register('file', (configuration, uri) => {
  const authority = uri.authority?.toLowerCase();
  if (authority !== undefined && authority !== '' && authority !== 'localhost') {
    throw new HadoopIOException(`The local filesystem does not serve authority ${uri.authority}`);
  }
  return new RawLocalFileSystem(configuration);
});
