import type { Readable, Writable } from 'node:stream';
import { FileStatus, Path, type FileSystem } from '../common/fs/index.js';
import { childPath, FileSystemPool, ShellUsageError, writeOutput, type ShellLocation, type ShellPath } from './common.js';

export interface ShellIO {
  readonly stdin: Readable;
  readonly stdout: Writable;
  readonly stderr: Writable;
}

export class CommandContext {
  errors = 0;
  exitCode = 0;

  constructor(
    readonly command: string,
    readonly pool: FileSystemPool,
    readonly io: ShellIO,
    readonly signal: AbortSignal | undefined,
  ) {}

  async print(value: string | Uint8Array): Promise<void> {
    await writeOutput(this.io.stdout, value);
  }

  async report(error: unknown, path?: string): Promise<void> {
    if (error instanceof ShellUsageError) throw error;
    this.errors += 1;
    const message = error instanceof Error ? error.message : String(error);
    await writeOutput(this.io.stderr, this.command + ': ' + (path === undefined ? '' : path + ': ') + message + '\n');
  }

  async forPaths(
    args: readonly string[], action: (entry: ShellPath, original: string) => Promise<void>, local = false,
  ): Promise<void> {
    for (const arg of args) {
      let entries: ShellPath[];
      try {
        entries = await this.pool.expand(arg, local);
      } catch (error) {
        await this.report(error, arg);
        continue;
      }
      for (const entry of entries) {
        try {
          await action(entry, arg);
        } catch (error) {
          await this.report(error, displayPath(entry.path, arg));
        }
      }
    }
  }

  async forNewPaths(args: readonly string[], action: (entry: ShellLocation) => Promise<void>): Promise<void> {
    for (const arg of args) {
      try {
        await action(this.pool.location(arg));
      } catch (error) {
        await this.report(error, arg);
      }
    }
  }
}

/** Shows a qualified path. Like Java, keeps the slashes of "file:///x", which Path.toString() leaves out. */
export function displayPath(path: Path, original: string): string {
  const uri = path.toUri();
  return /^[A-Za-z][A-Za-z0-9+.-]*:/.test(original) ? uri.scheme + '://' + (uri.authority ?? '') + uri.path : uri.path;
}

/** Walk links as entries without following them into another directory. */
export async function walk(
  fs: FileSystem, path: Path, status: FileStatus, recursive: boolean,
  visit: (path: Path, status: FileStatus) => Promise<void>,
): Promise<void> {
  if (recursive && status.isDirectory() && !status.isSymlink()) {
    for (const child of await fs.listStatus(path)) {
      const childLocation = childPath(path, child.getPath().getName());
      const linkStatus = await fs.getFileLinkStatus(childLocation);
      await walk(fs, childLocation, linkStatus, true, visit);
    }
  }
  await visit(path, status);
}
