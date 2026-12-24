import { randomUUID } from 'node:crypto';
import type { Readable } from 'node:stream';
import {
  FileAlreadyExistsException, FileNotFoundException, HadoopIOException, Path,
  type FSDataInputStream, type FSDataOutputStream, type FileStatus,
} from '../common/fs/index.js';
import { childPath, isWithin, type ShellLocation, type ShellPath } from './common.js';

export interface CopyOptions {
  readonly overwrite: boolean;
  readonly direct: boolean;
  readonly preserve: string;
}

export async function copyPath(source: ShellPath, destination: ShellLocation, options: CopyOptions): Promise<void> {
  const sourceStatus = await source.fs.getFileStatus(source.path);
  const resolvedSource = await source.fs.resolvePath(source.path);
  const resolvedDestination = await resolveProspective(destination);
  if (resolvedSource.equals(resolvedDestination)
    || (sourceStatus.isDirectory() && (isWithin(resolvedSource, resolvedDestination)
      || isWithin(resolvedDestination, resolvedSource)))) {
    throw new HadoopIOException('Cannot copy a path into itself: ' + source.path + ' -> ' + destination.path);
  }
  await copyEntry(source, destination, options, new Set(), resolvedDestination);
}

async function copyEntry(
  source: ShellPath, destination: ShellLocation, options: CopyOptions, ancestors: Set<string>, destinationRoot: Path,
): Promise<void> {
  const status = await source.fs.getFileStatus(source.path);
  const resolvedSource = await source.fs.resolvePath(source.path);
  if (isWithin(destinationRoot, resolvedSource)) {
    throw new HadoopIOException('Copy source resolves inside the destination: ' + source.path);
  }
  if (status.isDirectory()) {
    const identity = resolvedSource.toString();
    if (ancestors.has(identity)) throw new HadoopIOException('Directory cycle while copying ' + source.path);
    const existing = await statusOrUndefined(destination);
    if (existing !== undefined && !existing.isDirectory()) {
      throw new FileAlreadyExistsException('Destination is not a directory: ' + destination.path);
    }
    if (existing === undefined && !await destination.fs.mkdirs(destination.path)) {
      throw new HadoopIOException('Could not create directory: ' + destination.path);
    }
    ancestors.add(identity);
    try {
      for (const child of await source.fs.listStatus(source.path)) {
        const name = child.getPath().getName();
        await copyEntry(
          { fs: source.fs, path: childPath(source.path, name), status: child },
          { fs: destination.fs, path: childPath(destination.path, name) }, options, ancestors, destinationRoot,
        );
      }
    } finally {
      ancestors.delete(identity);
    }
    await preserveAttributes(source, destination, status, options.preserve);
    return;
  }
  const input = await source.fs.open(source.path);
  try {
    await writeDestination(destination, options, (output) => copyInput(input, output));
  } finally {
    await input.close();
  }
  await preserveAttributes(source, destination, status, options.preserve);
}

export async function copyStdin(input: Readable, destination: ShellLocation, options: CopyOptions): Promise<void> {
  await writeDestination(destination, options, async (output) => {
    for await (const chunk of input) {
      await output.write(typeof chunk === 'string' ? chunk : new Uint8Array(chunk as Uint8Array));
    }
  });
}

export async function copyInput(input: FSDataInputStream, output: FSDataOutputStream): Promise<void> {
  const buffer = Buffer.allocUnsafe(128 * 1024);
  for (;;) {
    const count = await input.read(buffer);
    if (count < 0) return;
    if (count === 0) throw new HadoopIOException('Input stream made no progress');
    await output.write(buffer, 0, count);
  }
}

export async function writeDestination(
  destination: ShellLocation, options: CopyOptions, write: (output: FSDataOutputStream) => Promise<void>,
): Promise<void> {
  const existing = await statusOrUndefined(destination);
  if (existing !== undefined && (existing.isDirectory() || !options.overwrite)) {
    throw new FileAlreadyExistsException('Destination already exists: ' + destination.path);
  }
  const stage = options.direct ? destination.path : destination.path.suffix('._COPYING_.' + randomUUID());
  const output = await destination.fs.create(stage, { overwrite: options.direct && options.overwrite });
  let closed = false;
  let published = false;
  try {
    await write(output);
    await output.close();
    closed = true;
    if (!options.direct) await publish(destination, stage, existing !== undefined);
    published = true;
  } finally {
    if (!closed) await output.close().catch(() => undefined);
    if (!published && !options.direct) await destination.fs.delete(stage, false).catch(() => undefined);
  }
}

async function publish(destination: ShellLocation, stage: Path, replace: boolean): Promise<void> {
  const backup = replace ? destination.path.suffix('._BACKUP_.' + randomUUID()) : undefined;
  if (backup !== undefined && !await destination.fs.rename(destination.path, backup)) {
    throw new HadoopIOException('Could not stage existing destination: ' + destination.path);
  }
  try {
    if (!await destination.fs.rename(stage, destination.path)) {
      throw new HadoopIOException('Could not publish copied file: ' + destination.path);
    }
  } catch (error) {
    if (backup !== undefined) {
      try {
        if (!await destination.fs.rename(backup, destination.path)) throw new Error('rename returned false');
      } catch (restoreError) {
        throw new HadoopIOException('Copy failed; original destination is at ' + backup + ': ' + String(restoreError), { cause: error });
      }
    }
    throw error;
  }
  if (backup !== undefined && !await destination.fs.delete(backup, false)) {
    throw new HadoopIOException('Copy completed; could not remove backup: ' + backup);
  }
}

export async function statusOrUndefined(location: ShellLocation): Promise<FileStatus | undefined> {
  try {
    return await location.fs.getFileStatus(location.path);
  } catch (error) {
    if (error instanceof FileNotFoundException) return undefined;
    throw error;
  }
}

/** Refuses a destination whose parent directory does not exist. */
export async function requireParent(destination: ShellLocation): Promise<void> {
  const parent = destination.path.getParent();
  if (parent === undefined) return;
  const status = await statusOrUndefined({ fs: destination.fs, path: parent });
  if (!status?.isDirectory()) throw new FileNotFoundException('No such file or directory: ' + destination.path);
}

async function resolveProspective(location: ShellLocation): Promise<Path> {
  try {
    return await location.fs.resolvePath(location.path);
  } catch (error) {
    if (!(error instanceof FileNotFoundException)) throw error;
    const parent = location.path.getParent();
    if (parent === undefined) throw error;
    const resolvedParent = await resolveProspective({ fs: location.fs, path: parent });
    return childPath(resolvedParent, location.path.getName());
  }
}

async function preserveAttributes(
  source: ShellPath, destination: ShellLocation, status: FileStatus, attributes: string,
): Promise<void> {
  if (attributes.includes('p') || attributes.includes('a')) {
    await destination.fs.setPermission(destination.path, status.getPermission());
  }
  if (attributes.includes('o')) await destination.fs.setOwner(destination.path, status.getOwner(), status.getGroup());
  if (attributes.includes('a') && status.hasAcl()) {
    const acl = await source.fs.getAclStatus(source.path);
    await destination.fs.modifyAclEntries(destination.path, acl.entries);
  }
  if (attributes.includes('x')) {
    for (const attribute of await source.fs.getXAttrs(source.path)) {
      await destination.fs.setXAttr(destination.path, attribute);
    }
  }
  if (attributes.includes('t')) {
    await destination.fs.setTimes(destination.path, status.getModificationTime(), status.getAccessTime());
  }
}
