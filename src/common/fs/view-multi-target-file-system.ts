import { randomUUID } from 'node:crypto';
import type { HdfsErasureCodingPolicy } from '../../hdfs/protocol/erasure-coding-policy.js';
import type { HdfsSyncFlag } from '../../hdfs/protocol/sync-flag.js';
import type { Configuration } from '../config/configuration.js';
import type { AclEntry, AclStatus } from './acl.js';
import {
  FileAlreadyExistsException, FileNotFoundException, HadoopIOException, UnsupportedOperationException,
} from './errors.js';
import type { FileBlockLocation } from './file-block-location.js';
import type { FileChecksum } from './file-checksum.js';
import { copyFileStatusWithPath, type FileStatus } from './file-status.js';
import { FileSystem, type CreateOptions } from './file-system.js';
import type { FsAction, FsPermission } from './fs-permission.js';
import type { FsStatus } from './fs-status.js';
import { HadoopUri, Path } from './path.js';
import { FSDataInputStream, FSDataOutputStream, type FSDataOutputBackend } from './streams.js';
import type { BlockStoragePolicy } from './storage-policy.js';
import { defaultXAttrSetFlags, type XAttr, type XAttrName, type XAttrSetFlag } from './xattr.js';

export type ViewFsMultiTargetOptions =
  | { readonly mode: 'merge'; readonly targets: readonly Path[] }
  | {
    readonly mode: 'nfly'; readonly targets: readonly Path[]; readonly minReplication: number;
    readonly readMostRecent: boolean; readonly repairOnRead: boolean;
  };

interface Target {
  readonly root: Path;
  readonly fs: FileSystem;
}

interface Location {
  readonly target: Target;
  readonly path: Path;
}

type Probe = Location & ({ readonly status: FileStatus } | { readonly error: unknown });
type Found = Location & { readonly status: FileStatus };

interface StagedFile extends Location {
  readonly temporary: Path;
  readonly stream: FSDataOutputStream;
}

/** The filesystem behind a ViewFS merge or Nfly mount. Children are owned by ViewFS. */
export class ViewFsMultiTargetFileSystem extends FileSystem {
  readonly #options: ViewFsMultiTargetOptions;
  readonly #targets: readonly Target[];

  constructor(configuration: Configuration, options: ViewFsMultiTargetOptions, targets: readonly Target[]) {
    super(new HadoopUri(options.mode, '', '/'), configuration);
    this.#options = options;
    this.#targets = targets;
    this.setWorkingDirectory(new Path('/'));
  }

  #locations(path: Path): Location[] {
    const suffix = this.makeQualified(path).toUri().path;
    return this.#targets.map((target) => ({
      target,
      path: suffix === '/' ? target.root : Path.mergePaths(target.root, new Path(suffix)),
    }));
  }

  async #probe(path: Path, link = false): Promise<Probe[]> {
    return Promise.all(this.#locations(path).map(async (location): Promise<Probe> => {
      try {
        const status = link
          ? await location.target.fs.getFileLinkStatus(location.path)
          : await location.target.fs.getFileStatus(location.path);
        return { ...location, status };
      } catch (error) {
        return { ...location, error };
      }
    }));
  }

  async #read<T>(path: Path, operation: (fs: FileSystem, path: Path) => Promise<T>, link = false): Promise<T> {
    if (this.#options.mode === 'merge') {
      const location = await this.#selected(path, true);
      return operation(location.target.fs, location.path);
    }
    let locations = this.#locations(path);
    if (this.#options.mode === 'nfly' && this.#options.readMostRecent) {
      const probes = await this.#probe(path, link);
      const found = probes.filter(isFound).sort(compareNewest);
      if (found.length === 0) throw readFailure(path, probes.filter(isFailure).map((probe) => probe.error));
      locations = found.filter((entry) => entry.status.getModificationTime() === found[0]!.status.getModificationTime());
    }
    const errors: unknown[] = [];
    for (const location of locations) {
      try {
        return await operation(location.target.fs, location.path);
      } catch (error) {
        errors.push(error);
      }
    }
    throw readFailure(path, errors);
  }

  async #found(path: Path, link = false): Promise<Found[]> {
    const probes = await this.#probe(path, link);
    if (this.#options.mode === 'merge') {
      const failure = probes.find((probe) => isFailure(probe) && !(probe.error instanceof FileNotFoundException));
      if (failure !== undefined && isFailure(failure)) throw failure.error;
    }
    const found = probes.filter(isFound);
    if (this.#options.mode === 'nfly' && this.#options.readMostRecent) found.sort(compareNewest);
    return found;
  }

  async #selected(path: Path, link = false): Promise<Found> {
    if (this.#options.mode === 'merge') {
      const errors: unknown[] = [];
      for (const location of this.#locations(path)) {
        try {
          const status = link ? await location.target.fs.getFileLinkStatus(location.path)
            : await location.target.fs.getFileStatus(location.path);
          return { ...location, status };
        } catch (error) {
          if (!(error instanceof FileNotFoundException)) throw error;
          errors.push(error);
        }
      }
      throw readFailure(path, errors);
    }
    const probes = await this.#probe(path, link);
    const found = probes.filter(isFound);
    if (this.#options.mode === 'nfly' && this.#options.readMostRecent) found.sort(compareNewest);
    if (found.length > 0) return found[0]!;
    throw readFailure(path, probes.filter(isFailure).map((probe) => probe.error));
  }

  override async open(path: Path): Promise<FSDataInputStream> {
    if (this.#options.mode !== 'nfly' || !this.#options.repairOnRead) {
      return this.#read(path, (fs, target) => fs.open(target));
    }
    const probes = await this.#probe(path);
    const found = probes.filter(isFound).sort(compareNewest);
    if (found.length === 0) throw readFailure(path, probes.filter(isFailure).map((probe) => probe.error));
    const newest = found[0]!;
    const errors: unknown[] = [];
    for (const candidate of found.filter((entry) => entry.status.getModificationTime() === newest.status.getModificationTime())) {
      let input: FSDataInputStream;
      try {
        input = await candidate.target.fs.open(candidate.path);
      } catch (error) {
        errors.push(error);
        continue;
      }
      if (candidate.status.isFile()) {
        for (const probe of probes) {
          const stale = isFound(probe)
            ? probe.status.isFile() && probe.status.getModificationTime() < candidate.status.getModificationTime()
            : probe.error instanceof FileNotFoundException;
          if (stale && probe.target !== candidate.target) {
            await copyReplica(candidate, probe).catch(() => undefined);
          }
        }
      }
      return input;
    }
    throw readFailure(path, errors);
  }

  override async getFileStatus(path: Path): Promise<FileStatus> {
    const status = await this.#read(path, (fs, target) => fs.getFileStatus(target));
    return copyFileStatusWithPath(status, this.makeQualified(path));
  }

  override async getFileLinkStatus(path: Path): Promise<FileStatus> {
    const status = await this.#read(path, (fs, target) => fs.getFileLinkStatus(target), true);
    return copyFileStatusWithPath(status, this.makeQualified(path));
  }

  override async listStatus(path: Path): Promise<FileStatus[]> {
    const qualified = this.makeQualified(path);
    if (this.#options.mode === 'nfly') {
      const selected = await this.#read(path, async (fs, target) => ({
        status: await fs.getFileStatus(target), entries: await fs.listStatus(target),
      }));
      return selected.entries.map((entry) => copyFileStatusWithPath(entry,
        selected.status.isDirectory() ? new Path(qualified, entry.getPath().getName()) : qualified));
    }
    const found = await this.#found(path);
    if (found.length === 0) throw new FileNotFoundException('No ViewFS target for ' + path);
    if (!found[0]!.status.isDirectory()) return [copyFileStatusWithPath(found[0]!.status, qualified)];
    const entries = new Map<string, FileStatus>();
    for (const directory of found.filter((entry) => entry.status.isDirectory())) {
      for (const entry of await directory.target.fs.listStatus(directory.path)) {
        const name = entry.getPath().getName();
        if (!entries.has(name)) entries.set(name, copyFileStatusWithPath(entry, new Path(qualified, name)));
      }
    }
    return [...entries.values()];
  }

  async #mergeDestination(path: Path): Promise<Location> {
    const existing = await this.#found(path, true);
    if (existing.length > 0) return existing[0]!;
    let parent = this.makeQualified(path).getParent();
    while (parent !== undefined) {
      const directories = (await this.#found(parent)).filter((entry) => entry.status.isDirectory());
      if (directories.length > 0) {
        return this.#locations(path).find((entry) => entry.target === directories[0]!.target)!;
      }
      parent = parent.getParent();
    }
    return this.#locations(path)[0]!;
  }

  override async create(path: Path, options: CreateOptions = {}): Promise<FSDataOutputStream> {
    if (this.makeQualified(path).isRoot()) throw new FileAlreadyExistsException('Cannot create a mount root');
    if (this.#options.mode === 'merge') {
      const location = await this.#mergeDestination(path);
      return location.target.fs.create(location.path, options);
    }
    if (options.overwrite === false) {
      const existing = await this.#probe(path, true);
      if (existing.some(isFound)) throw new FileAlreadyExistsException('File already exists: ' + path);
    }
    const results = await Promise.allSettled(this.#locations(path).map(async (location): Promise<StagedFile> => {
      const temporary = temporaryPath(location.path);
      try {
        const stream = await location.target.fs.create(temporary, { ...options, overwrite: false });
        return { ...location, temporary, stream };
      } catch (error) {
        if (!(error instanceof FileAlreadyExistsException)) {
          await location.target.fs.delete(temporary, false).catch(() => undefined);
        }
        throw error;
      }
    }));
    const stages = results.flatMap((result) => result.status === 'fulfilled' ? [result.value] : []);
    if (stages.length < this.#options.minReplication) {
      await Promise.all(stages.map(discardStage));
      throw replicationFailure(path, this.#options.minReplication, stages.length,
        results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []));
    }
    return new FSDataOutputStream(new NflyOutputBackend(path, stages, this.#options.minReplication, options.overwrite !== false));
  }

  override async append(path: Path): Promise<FSDataOutputStream> {
    if (this.#options.mode === 'nfly') throw new UnsupportedOperationException('Nfly does not support append');
    const location = await this.#selected(path);
    return location.target.fs.append(location.path);
  }

  async #broadcastBoolean(path: Path, operation: (fs: FileSystem, path: Path) => Promise<boolean>): Promise<boolean> {
    const results = await Promise.allSettled(this.#locations(path).map((entry) => operation(entry.target.fs, entry.path)));
    if (results.every((result) => result.status === 'rejected')) {
      throw readFailure(path, results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []));
    }
    return results.every((result) => result.status === 'fulfilled' && result.value);
  }

  override async mkdirs(path: Path, permission?: FsPermission): Promise<boolean> {
    if (this.#options.mode === 'nfly') return this.#broadcastBoolean(path, (fs, target) => fs.mkdirs(target, permission));
    const location = await this.#mergeDestination(path);
    return location.target.fs.mkdirs(location.path, permission);
  }

  override async delete(path: Path, recursive = false): Promise<boolean> {
    if (this.#options.mode === 'nfly') return this.#broadcastBoolean(path, (fs, target) => fs.delete(target, recursive));
    const found = await this.#found(path, true);
    if (found.length === 0) return false;
    const results = await Promise.all(found.map((entry) => entry.target.fs.delete(entry.path, recursive)));
    return results.every(Boolean);
  }

  override async rename(source: Path, destination: Path): Promise<boolean> {
    if (this.#options.mode === 'nfly') {
      const destinations = this.#locations(destination);
      const results = await Promise.allSettled(this.#locations(source).map((entry, index) =>
        entry.target.fs.rename(entry.path, destinations[index]!.path)));
      if (results.every((result) => result.status === 'rejected')) {
        throw readFailure(source, results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []));
      }
      return results.every((result) => result.status === 'fulfilled' && result.value);
    }
    const sources = await this.#found(source, true);
    if (sources.length === 0) throw new FileNotFoundException('No ViewFS target for ' + source);
    if (sources.length > 1) throw new UnsupportedOperationException('Cannot rename a path present in multiple merge targets');
    const from = sources[0]!;
    const destinations = await this.#found(destination, true);
    if (destinations.length > 0 && !destinations.some((entry) => entry.target === from.target)) {
      throw new HadoopIOException('Cannot rename across merge targets: ' + source + ' -> ' + destination);
    }
    const to = this.#locations(destination).find((entry) => entry.target === from.target)!;
    return from.target.fs.rename(from.path, to.path);
  }

  async #mutate<T>(path: Path, operation: (fs: FileSystem, path: Path) => Promise<T>): Promise<T[]> {
    if (this.#options.mode === 'merge') {
      const location = await this.#selected(path, true);
      return [await operation(location.target.fs, location.path)];
    }
    const results = await Promise.allSettled(this.#locations(path).map((entry) => operation(entry.target.fs, entry.path)));
    const errors = results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []);
    if (errors.length > 0) throw readFailure(path, errors);
    return results.flatMap((result) => result.status === 'fulfilled' ? [result.value] : []);
  }

  override async getStatus(path?: Path): Promise<FsStatus> {
    const entry = path === undefined ? this.#locations(new Path('/'))[0]! : await this.#selected(path);
    return entry.target.fs.getStatus(entry.path);
  }

  override getDefaultBlockSize(_path?: Path): bigint { return this.#targets[0]!.fs.getDefaultBlockSize(this.#targets[0]!.root); }
  override getDefaultReplication(_path?: Path): number { return this.#targets[0]!.fs.getDefaultReplication(this.#targets[0]!.root); }
  override async getFileChecksum(path: Path, length?: number | bigint): Promise<FileChecksum | undefined> {
    return this.#read(path, (fs, target) => fs.getFileChecksum(target, length));
  }
  override async getFileBlockLocations(path: Path, start: number | bigint, length: number | bigint): Promise<readonly FileBlockLocation[]> {
    return this.#read(path, (fs, target) => fs.getFileBlockLocations(target, start, length));
  }
  override async access(path: Path, action: FsAction): Promise<void> {
    await this.#read(path, (fs, target) => fs.access(target, action));
  }
  override async setPermission(path: Path, permission: FsPermission): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.setPermission(target, permission));
  }
  override async setOwner(path: Path, owner?: string, group?: string): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.setOwner(target, owner, group));
  }
  override async setTimes(path: Path, modified: number | bigint, accessed: number | bigint): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.setTimes(target, modified, accessed));
  }
  override async setReplication(path: Path, replication: number): Promise<boolean> {
    return (await this.#mutate(path, (fs, target) => fs.setReplication(target, replication))).every(Boolean);
  }
  override async modifyAclEntries(path: Path, entries: readonly AclEntry[]): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.modifyAclEntries(target, entries));
  }
  override async removeAclEntries(path: Path, entries: readonly AclEntry[]): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.removeAclEntries(target, entries));
  }
  override async removeDefaultAcl(path: Path): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.removeDefaultAcl(target));
  }
  override async removeAcl(path: Path): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.removeAcl(target));
  }
  override async setAcl(path: Path, entries: readonly AclEntry[]): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.setAcl(target, entries));
  }
  override async getAclStatus(path: Path): Promise<AclStatus> {
    return this.#read(path, (fs, target) => fs.getAclStatus(target));
  }
  override async setXAttr(path: Path, attribute: XAttr, flags: readonly XAttrSetFlag[] = defaultXAttrSetFlags): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.setXAttr(target, attribute, flags));
  }
  override async getXAttrs(path: Path, names?: readonly XAttrName[]): Promise<readonly XAttr[]> {
    return this.#read(path, (fs, target) => fs.getXAttrs(target, names));
  }
  override async listXAttrs(path: Path): Promise<readonly XAttrName[]> {
    return this.#read(path, (fs, target) => fs.listXAttrs(target));
  }
  override async removeXAttr(path: Path, attribute: XAttrName): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.removeXAttr(target, attribute));
  }
  override async setStoragePolicy(path: Path, name: string): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.setStoragePolicy(target, name));
  }
  override async unsetStoragePolicy(path: Path): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.unsetStoragePolicy(target));
  }
  override async getStoragePolicy(path: Path): Promise<BlockStoragePolicy> {
    return this.#read(path, (fs, target) => fs.getStoragePolicy(target));
  }
  override async setErasureCodingPolicy(path: Path, name?: string): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.setErasureCodingPolicy(target, name));
  }
  override async unsetErasureCodingPolicy(path: Path): Promise<void> {
    await this.#mutate(path, (fs, target) => fs.unsetErasureCodingPolicy(target));
  }
  override async getErasureCodingPolicy(path: Path): Promise<HdfsErasureCodingPolicy | undefined> {
    return this.#read(path, (fs, target) => fs.getErasureCodingPolicy(target));
  }
}

function isFound(probe: Probe): probe is Found { return 'status' in probe; }
function isFailure(probe: Probe): probe is Location & { readonly error: unknown } { return 'error' in probe; }
function compareNewest(left: Found, right: Found): number {
  const a = left.status.getModificationTime();
  const b = right.status.getModificationTime();
  return a > b ? -1 : a < b ? 1 : 0;
}

function readFailure(path: Path, errors: readonly unknown[]): Error {
  if (errors.length > 0 && errors.every((error) => error instanceof FileNotFoundException)) {
    return new FileNotFoundException('No ViewFS target for ' + path, { cause: errors[0] });
  }
  return new HadoopIOException('ViewFS target operation failed: ' + path, { cause: new AggregateError(errors) });
}

function temporaryPath(path: Path): Path {
  const parent = path.getParent();
  if (parent === undefined) throw new FileAlreadyExistsException('Cannot stage a filesystem root: ' + path);
  return new Path(parent, '_nfly_tmp_' + randomUUID());
}

function replicationFailure(path: Path, required: number, actual: number, errors: readonly unknown[]): Error {
  return new HadoopIOException('Nfly replication failed for ' + path + ': required=' + required + ' actual=' + actual,
    { cause: new AggregateError(errors) });
}

async function discardStage(stage: StagedFile): Promise<void> {
  await stage.stream.close().catch(() => undefined);
  await stage.target.fs.delete(stage.temporary, false).catch(() => undefined);
}

async function commitTemporary(target: Target, temporary: Path, destination: Path, overwrite: boolean): Promise<void> {
  const fs = target.fs;
  let backup: Path | undefined;
  try {
    const existing = await fs.getFileLinkStatus(destination).catch((error: unknown) => {
      if (error instanceof FileNotFoundException) return undefined;
      throw error;
    });
    if (existing !== undefined) {
      if (!overwrite || existing.isDirectory()) throw new FileAlreadyExistsException('File already exists: ' + destination);
      const candidate = temporaryPath(destination);
      if (!await fs.rename(destination, candidate)) throw new HadoopIOException('Cannot preserve existing file: ' + destination);
      backup = candidate;
    }
    if (!await fs.rename(temporary, destination)) throw new HadoopIOException('Cannot commit Nfly file: ' + destination);
  } catch (error) {
    if (backup !== undefined) {
      try {
        if (await fs.exists(destination)) throw new HadoopIOException('Destination changed: ' + destination);
        if (!await fs.rename(backup, destination)) throw new HadoopIOException('Cannot restore ' + backup);
      } catch (restoreError) {
        throw new HadoopIOException('Nfly commit failed; existing file may be at ' + backup,
          { cause: new AggregateError([error, restoreError]) });
      }
    }
    throw error;
  }
  if (backup !== undefined) await fs.delete(backup, false).catch(() => undefined);
}

async function copyReplica(source: Found, destination: Location): Promise<void> {
  const temporary = temporaryPath(destination.path);
  let input: FSDataInputStream | undefined;
  let output: FSDataOutputStream | undefined;
  try {
    input = await source.target.fs.open(source.path);
    output = await destination.target.fs.create(temporary, { overwrite: false, permission: source.status.getPermission() });
    const buffer = Buffer.allocUnsafe(64 * 1024);
    for (;;) {
      const count = await input.read(buffer);
      if (count < 0) break;
      await output.write(buffer, 0, count);
    }
    await output.close();
    const current = await destination.target.fs.getFileLinkStatus(destination.path).catch((error: unknown) => {
      if (error instanceof FileNotFoundException) return undefined;
      throw error;
    });
    if (current !== undefined && (current.isSymlink() || !current.isFile()
      || current.getModificationTime() >= source.status.getModificationTime())) return;
    await commitTemporary(destination.target, temporary, destination.path, true);
    await destination.target.fs.setTimes(destination.path, source.status.getModificationTime(), source.status.getAccessTime())
      .catch(() => undefined);
  } finally {
    await input?.close().catch(() => undefined);
    await output?.close().catch(() => undefined);
    await destination.target.fs.delete(temporary, false).catch(() => undefined);
  }
}

class NflyOutputBackend implements FSDataOutputBackend {
  #stages: StagedFile[];
  #position = 0n;
  #failure: Error | undefined;

  constructor(readonly path: Path, stages: StagedFile[], readonly minimum: number, readonly overwrite: boolean) {
    this.#stages = stages;
  }

  getPos(): bigint { return this.#position; }

  async #apply(operation: (stream: FSDataOutputStream) => Promise<void>): Promise<void> {
    if (this.#failure !== undefined) throw this.#failure;
    const results = await Promise.allSettled(this.#stages.map((stage) => operation(stage.stream)));
    const kept: StagedFile[] = [];
    const errors: unknown[] = [];
    for (let i = 0; i < results.length; i++) {
      const stage = this.#stages[i]!;
      const result = results[i]!;
      if (result.status === 'fulfilled') kept.push(stage);
      else {
        errors.push(result.reason);
        await discardStage(stage);
      }
    }
    this.#stages = kept;
    if (kept.length < this.minimum) {
      await Promise.all(kept.map(discardStage));
      this.#stages = [];
      this.#failure = replicationFailure(this.path, this.minimum, kept.length, errors);
      throw this.#failure;
    }
  }

  async write(data: Uint8Array | string, offset?: number, length?: number): Promise<void> {
    const bytes = typeof data === 'string' ? Buffer.from(data) : data;
    const count = length ?? bytes.byteLength - (offset ?? 0);
    await this.#apply((stream) => stream.write(bytes, offset, count));
    this.#position += BigInt(count);
  }
  async flush(): Promise<void> { await this.#apply((stream) => stream.flush()); }
  async hflush(): Promise<void> { await this.#apply((stream) => stream.hflush()); }
  async hsync(flags: Iterable<HdfsSyncFlag> = []): Promise<void> {
    const syncFlags = [...flags];
    await this.#apply((stream) => stream.hsync(syncFlags));
  }
  hasCapability(capability: string): boolean {
    return this.#stages.length > 0 && this.#stages.every((stage) => stage.stream.hasCapability(capability));
  }

  async close(): Promise<void> {
    if (this.#failure !== undefined) throw this.#failure;
    await this.#apply((stream) => stream.close());
    if (!this.overwrite) {
      const existing = await Promise.all(this.#stages.map((stage) => stage.target.fs.getFileLinkStatus(stage.path)
        .catch(() => undefined)));
      if (existing.some((status) => status !== undefined)) {
        await Promise.all(this.#stages.map(discardStage));
        this.#stages = [];
        throw new FileAlreadyExistsException('File already exists: ' + this.path);
      }
    }
    const results = await Promise.allSettled(this.#stages.map(async (stage) => {
      try {
        await commitTemporary(stage.target, stage.temporary, stage.path, this.overwrite);
        return stage;
      } finally {
        await stage.target.fs.delete(stage.temporary, false).catch(() => undefined);
      }
    }));
    const committed = results.flatMap((result) => result.status === 'fulfilled' ? [result.value] : []);
    const time = BigInt(Date.now());
    await Promise.all(committed.map((stage) => stage.target.fs.setTimes(stage.path, time, time).catch(() => undefined)));
    this.#stages = [];
    if (committed.length < this.minimum) {
      throw replicationFailure(this.path, this.minimum, committed.length,
        results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []));
    }
  }
}
