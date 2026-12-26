import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { constants } from 'node:fs';
import { access as accessFile, chmod, chown, copyFile, cp, link, lstat, mkdir, open, readdir, readlink, realpath, rename, rm, rmdir, stat, statfs, symlink as createSymlink, unlink, utimes } from 'node:fs/promises';
import type { BigIntStats } from 'node:fs';
import { basename, dirname, join, parse, sep } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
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
import { FsStatus } from './fs-status.js';
import { FileSystem, type CreateOptions } from './file-system.js';
import { FsAction, FsPermission, isFsAction } from './fs-permission.js';
import { HadoopUri, Path } from './path.js';
import { FSDataInputStream, FSDataOutputStream } from './streams.js';

const defaultLocalBlockSize = 32n * 1024n * 1024n;
const execFileAsync = promisify(execFile);
// These need a directory as the parent; for the others, a path below a regular file does not exist.
const creatingOperations: ReadonlySet<string> = new Set(['create', 'mkdir', 'rename', 'rename file', 'create symbolic link']);

export class RawLocalFileSystem extends FileSystem {
  static readonly NAME = new HadoopUri('file', '', '/');
  readonly #names = new Map<string, Promise<string>>();
  // Cache only the conversion of immutable Paths. Always read file metadata and links from disk.
  #lastLocalPath?: { path: Path; directory: Path; qualified: Path; file: string };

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

  override async getStatus(path?: Path): Promise<FsStatus> {
    const file = this.pathToFile(path ?? new Path('/'));
    try {
      const stats = await statfs(file, { bigint: true });
      const capacity = stats.blocks * stats.bsize;
      const remaining = stats.bfree * stats.bsize;
      return new FsStatus(capacity, capacity - remaining, remaining);
    } catch (error) {
      if (isMissing(error)) return new FsStatus(0n, 0n, 0n);
      throw mapFileSystemError(error, file, 'filesystem status');
    }
  }

  pathToFile(path: Path): string {
    return this.localPath(path).file;
  }

  private localPath(path: Path): { qualified: Path; file: string } {
    const directory = this.getWorkingDirectory();
    const cached = this.#lastLocalPath;
    if (cached?.path === path && cached.directory === directory) return cached;
    const qualified = this.makeQualified(path);
    const uri = qualified.toUri();
    if (uri.scheme !== 'file') throw new HadoopIOException(`Unsupported local filesystem path: ${path}`);
    const result = { path, directory, qualified, file: fileURLToPath(uri.toString()) };
    this.#lastLocalPath = result;
    return result;
  }

  override async resolvePath(path: Path): Promise<Path> {
    const file = this.pathToFile(path);
    try {
      return new Path(pathToFileURL(await realpath(file)));
    } catch (error) {
      throw mapFileSystemError(error, file, 'resolve');
    }
  }

  async open(path: Path): Promise<FSDataInputStream> {
    const { qualified, file } = this.localPath(path);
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
    const { qualified, file } = this.localPath(path);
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
    const { qualified, file } = this.localPath(path);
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
    const { qualified, file } = this.localPath(path);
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
    if (sources.length === 0) throw new IllegalArgumentException('Concat requires at least one source');
    const targetFile = this.pathToFile(target);
    const sourceFiles = sources.map((source) => this.pathToFile(source));
    const stage = join(dirname(targetFile), '._CONCAT_.' + randomUUID());
    let staged = false;
    try {
      const directory = await realpath(dirname(targetFile));
      const targetMetadata = await lstat(targetFile, { bigint: true });
      if (!targetMetadata.isFile()) throw new HadoopIOException('Concat target must be a regular file: ' + target);
      await accessFile(targetFile, constants.W_OK);
      const seen = new Set([targetMetadata.dev + ':' + targetMetadata.ino]);
      const metadata: BigIntStats[] = [];
      for (const file of sourceFiles) {
        if (await realpath(dirname(file)) !== directory) throw new HadoopIOException('Concat files must share a directory: ' + file);
        const info = await lstat(file, { bigint: true });
        const identity = info.dev + ':' + info.ino;
        if (!info.isFile() || seen.has(identity)) throw new HadoopIOException('Invalid concat source: ' + file);
        seen.add(identity);
        metadata.push(info);
      }

      await copyFile(targetFile, stage, constants.COPYFILE_EXCL);
      staged = true;
      await chmod(stage, 0o600);
      const handle = await open(stage, 'a');
      const output = new FSDataOutputStream(handle, { append: true, position: targetMetadata.size });
      try {
        const buffer = Buffer.allocUnsafe(128 * 1024);
        for (const [index, file] of sourceFiles.entries()) {
          const expected = metadata[index]!;
          const input = await open(file, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0));
          try {
            if (!sameLocalFile(await input.stat({ bigint: true }), expected)) {
              throw new HadoopIOException('Concat source changed: ' + file);
            }
            let remaining = expected.size;
            while (remaining > 0n) {
              const length = Number(remaining > BigInt(buffer.length) ? BigInt(buffer.length) : remaining);
              const { bytesRead } = await input.read(buffer, 0, length, null);
              if (bytesRead === 0) throw new HadoopIOException('Concat source ended early: ' + file);
              await output.write(buffer, 0, bytesRead);
              remaining -= BigInt(bytesRead);
            }
          } finally {
            await input.close();
          }
        }
        await output.hsync();
      } finally {
        await output.close();
      }
      const stageInfo = await lstat(stage, { bigint: true });
      if (stageInfo.uid !== targetMetadata.uid || stageInfo.gid !== targetMetadata.gid) {
        await chown(stage, Number(targetMetadata.uid), Number(targetMetadata.gid));
      }
      await chmod(stage, Number(targetMetadata.mode & 0o7777n));
      if (!sameLocalFile(await lstat(targetFile, { bigint: true }), targetMetadata)) {
        throw new HadoopIOException('Concat target changed: ' + target);
      }
      for (const [index, file] of sourceFiles.entries()) {
        if (!sameLocalFile(await lstat(file, { bigint: true }), metadata[index]!)) {
          throw new HadoopIOException('Concat source changed: ' + file);
        }
      }
      await rename(stage, targetFile);
      staged = false;
      for (const [index, file] of sourceFiles.entries()) {
        try {
          if (!sameLocalFile(await lstat(file, { bigint: true }), metadata[index]!)) {
            throw new HadoopIOException('Source changed');
          }
          await unlink(file);
        } catch (error) {
          throw new HadoopIOException('Concat completed; could not remove source: ' + file, { cause: error });
        }
      }
    } catch (error) {
      if (error instanceof HadoopIOException) throw error;
      throw mapFileSystemError(error, targetFile, 'concat');
    } finally {
      if (staged) await unlink(stage).catch(() => undefined);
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
        if (!parentStatus.isDirectory()) {
          throw new FileAlreadyExistsException(`Destination exists and is not a directory: ${this.pathToFile(parent)}`);
        }
      } catch (error) {
        if (!(error instanceof FileNotFoundException)) throw error;
        if (errorCode(error.cause) === 'ENOTDIR') {
          throw new ParentNotDirectoryException(`Parent path is not a directory: ${this.pathToFile(parent)}`, { cause: error });
        }
        return false;
      }
    }
    if (await this.hasPathEntry(finalDestination)) {
      throw new FileAlreadyExistsException(`Rename destination already exists: ${finalDestination}`);
    }
    try {
      try {
        await rename(sourceFile, destinationFile);
      } catch (error) {
        if (errorCode(error) !== 'EXDEV') throw error;
        await moveAcrossDevices(sourceFile, destinationFile);
      }
      return true;
    } catch (error) {
      const code = errorCode(error);
      if (code === 'ENOENT' && parent !== undefined && !(await this.exists(parent))) return false;
      throw mapFileSystemError(error, `${sourceFile} -> ${destinationFile}`, 'rename');
    }
  }

  override async renameFile(source: Path, destination: Path, overwrite = false): Promise<boolean> {
    const from = this.pathToFile(source);
    const to = this.pathToFile(destination);
    try {
      if (!(await lstat(from)).isFile()) throw new HadoopIOException('Expected a regular file: ' + source);
      if (overwrite) {
        await rename(from, to);
      } else {
        // A hard link publishes the complete file without replacing a concurrent writer.
        await link(from, to);
        await unlink(from).catch(() => undefined);
      }
      return true;
    } catch (error) {
      if (!overwrite && errorCode(error) === 'EEXIST') return false;
      throw mapFileSystemError(error, from + ' -> ' + to, 'rename file');
    }
  }

  async delete(path: Path, recursive = false): Promise<boolean> {
    const { qualified, file } = this.localPath(path);
    let metadata;
    try {
      metadata = await lstat(file, { bigint: true });
    } catch (error) {
      if (isMissing(error)) return false;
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
    const { qualified, file } = this.localPath(path);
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
    const { qualified, file: target } = this.localPath(path);
    const targetMode = this.getUfsPermission(permission).toShort();
    const parentMode = this.getUfsPermission(FsPermission.getDirDefault()).toShort();
    const root = parse(target).root;
    const components = target.slice(root.length).split(sep).filter((part) => part.length > 0);
    let current = root;

    for (let index = 0; index < components.length; index += 1) {
      const component = components[index];
      if (component === undefined) continue;
      current = join(current, component);
      const isTarget = index === components.length - 1;
      const mode = isTarget ? targetMode : parentMode;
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
    const { qualified, file } = this.localPath(path);
    try {
      const metadata = await stat(file, { bigint: true });
      return await this.toFileStatus(metadata, qualified);
    } catch (error) {
      throw mapFileSystemError(error, file, 'stat');
    }
  }

  override async setPermission(path: Path, permission: FsPermission): Promise<void> {
    const { qualified, file } = this.localPath(path);
    try {
      await chmod(file, permission.toShort());
    } catch (error) {
      throw mapFileSystemError(error, file, 'set permission');
    }
  }

  override async setOwner(path: Path, owner?: string, group?: string): Promise<void> {
    if (owner === undefined && group === undefined) {
      throw new HadoopIOException('Owner and group must not both be unset');
    }
    const file = this.pathToFile(path);
    try {
      const metadata = await stat(file, { bigint: true });
      const uid = owner === undefined ? Number(metadata.uid) : await resolveLocalId(owner, 'user');
      const gid = group === undefined ? Number(metadata.gid) : await resolveLocalId(group, 'group');
      await chown(file, uid, gid);
    } catch (error) {
      throw mapFileSystemError(error, file, 'set owner');
    }
  }

  override async access(path: Path, action: FsAction): Promise<void> {
    if (!isFsAction(action)) throw new IllegalArgumentException('Invalid filesystem action: ' + action);
    const file = this.pathToFile(path);
    const mode = ((action & FsAction.READ) !== 0 ? constants.R_OK : 0)
      | ((action & FsAction.WRITE) !== 0 ? constants.W_OK : 0)
      | ((action & FsAction.EXECUTE) !== 0 ? constants.X_OK : 0);
    try {
      await accessFile(file, mode);
    } catch (error) {
      throw mapFileSystemError(error, file, 'access');
    }
  }

  override async setTimes(
    path: Path,
    modificationTime: number | bigint,
    accessTime: number | bigint,
  ): Promise<void> {
    const { qualified, file } = this.localPath(path);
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
    const { qualified, file } = this.localPath(path);
    try {
      const metadata = await lstat(file, { bigint: true });
      const symlink = metadata.isSymbolicLink() ? new Path(await readlink(file)) : undefined;
      return await this.toFileStatus(metadata, qualified, symlink);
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
      if (isMissing(error)) return false;
      throw mapFileSystemError(error, file, 'lstat');
    }
  }

  private async toFileStatus(
    metadata: BigIntStats,
    path: Path,
    symlink?: Path,
  ): Promise<FileStatus> {
    const directory = metadata.isDirectory();
    const length = directory || symlink !== undefined ? 0n : metadata.size;
    const mode = Number(metadata.mode & 0o7777n);
    const [owner, group] = await Promise.all([
      this.localName(metadata.uid, 'user'),
      this.localName(metadata.gid, 'group'),
    ]);
    return new FileStatus({
      length,
      directory,
      replication: 1,
      blockSize: this.getDefaultBlockSize(path),
      modificationTime: metadata.mtimeMs,
      accessTime: metadata.atimeMs,
      permission: new FsPermission(mode),
      owner,
      group,
      path,
      ...(symlink === undefined ? {} : { symlink }),
    });
  }

  private localName(id: bigint, kind: 'user' | 'group'): Promise<string> {
    const key = kind + ':' + id;
    let name = this.#names.get(key);
    if (name === undefined) {
      name = lookupLocalName(id, kind);
      this.#names.set(key, name);
    }
    return name;
  }
}

function isPathWithin(parent: Path, candidate: Path): boolean {
  const parentPath = parent.toUri().path.replace(/\/+$/, '') || '/';
  const candidatePath = candidate.toUri().path.replace(/\/+$/, '') || '/';
  return candidatePath === parentPath
    || candidatePath.startsWith(parentPath === '/' ? '/' : `${parentPath}/`);
}

function sameLocalFile(left: BigIntStats, right: BigIntStats): boolean {
  return left.dev === right.dev && left.ino === right.ino && left.size === right.size
    && left.mtimeNs === right.mtimeNs && left.ctimeNs === right.ctimeNs;
}

function errorCode(error: unknown): string | undefined {
  return typeof error === 'object' && error !== null && 'code' in error
    ? String((error as NodeJS.ErrnoException).code)
    : undefined;
}

async function resolveLocalId(name: string, kind: 'user' | 'group'): Promise<number> {
  if (/^\d+$/.test(name)) return parseLocalId(name, kind);
  if (!/^[A-Za-z_][A-Za-z0-9_.-]*\$?$/.test(name)) {
    throw new IllegalArgumentException('Invalid local ' + kind + ' name: ' + name);
  }
  try {
    if (kind === 'user') {
      const { stdout } = await execFileAsync('id', ['-u', name], { encoding: 'utf8' });
      return parseLocalId(stdout.trim(), kind);
    }
    if (process.platform === 'darwin') {
      const { stdout } = await execFileAsync('dscl', ['.', '-read', '/Groups/' + name, 'PrimaryGroupID'], { encoding: 'utf8' });
      return parseLocalId(stdout.trim().split(/\s+/).at(-1) ?? '', kind);
    }
    const { stdout } = await execFileAsync('getent', ['group', name], { encoding: 'utf8' });
    return parseLocalId(stdout.trim().split(':')[2] ?? '', kind);
  } catch (error) {
    throw new HadoopIOException('Could not resolve local ' + kind + ': ' + name, { cause: error });
  }
}

async function lookupLocalName(id: bigint, kind: 'user' | 'group'): Promise<string> {
  const fallback = id.toString();
  if (process.platform === 'win32') return fallback;
  try {
    if (process.platform === 'darwin' && kind === 'group') {
      const { stdout } = await execFileAsync('dscacheutil', ['-q', 'group', '-a', 'gid', fallback], { encoding: 'utf8' });
      return /^name:\s*(.+)$/m.exec(stdout)?.[1]?.trim() || fallback;
    }
    const { stdout } = await execFileAsync('getent', [kind === 'user' ? 'passwd' : 'group', fallback], { encoding: 'utf8' });
    return stdout.split(':')[0]?.trim() || fallback;
  } catch {
    if (kind === 'user') {
      try {
        const { stdout } = await execFileAsync('id', ['-nu', fallback], { encoding: 'utf8' });
        return stdout.trim() || fallback;
      } catch { /* Keep the numeric ID when the system has no name. */ }
    }
    return fallback;
  }
}

/** Moves a file or directory to another device. The destination appears only after the whole copy succeeds. */
async function moveAcrossDevices(source: string, destination: string): Promise<void> {
  const stage = join(dirname(destination), `.${basename(destination)}.${randomUUID()}.rename`);
  try {
    await cp(source, stage, {
      recursive: true, preserveTimestamps: true, verbatimSymlinks: true, errorOnExist: true, force: false,
    });
    await rename(stage, destination);
  } catch (error) {
    await rm(stage, { recursive: true, force: true }).catch(() => undefined);
    throw error;
  }
  await rm(source, { recursive: true });
}

/** Whether a path does not exist, including one below a regular file. */
function isMissing(error: unknown): boolean {
  const code = errorCode(error);
  return code === 'ENOENT' || code === 'ENOTDIR';
}

function parseLocalId(value: string, kind: string): number {
  if (!/^\d+$/.test(value)) throw new IllegalArgumentException('Invalid local ' + kind + ' ID: ' + value);
  const id = Number(value);
  if (!Number.isSafeInteger(id) || id < 0 || id > 0xffff_ffff) {
    throw new IllegalArgumentException('Local ' + kind + ' ID is out of range: ' + value);
  }
  return id;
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
  if (code === 'ENOENT' || (code === 'ENOTDIR' && !creatingOperations.has(operation))) {
    return new FileNotFoundException(detail, { cause: error });
  }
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
