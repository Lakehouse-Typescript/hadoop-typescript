import { setTimeout as delay } from 'node:timers/promises';
import {
  AccessControlException, DirectoryNotEmptyException, FileAlreadyExistsException, FileNotFoundException,
  FsAction, GlobPattern, HadoopIOException, Path, ViewFileSystem, type FileStatus, type FsStatus,
} from '../common/fs/index.js';
import { HdfsFileSystem } from '../hdfs/client/hdfs-file-system.js';
import {
  applyMode, childPath, formatBytes, formatDate, parseOptions, requireArgs, ShellUsageError,
  type ShellLocation, type ShellPath,
} from './common.js';
import { CommandContext, displayPath, walk } from './command-context.js';
import { copyInput, copyPath, copyStdin, requireParent, statusOrUndefined, writeDestination, type CopyOptions } from './copy.js';
import { expungeTrash, moveToTrash } from './trash.js';
import { readCommands } from './read-commands.js';
import { adminCommands } from './admin-commands.js';

export interface ShellCommand {
  readonly usage: string;
  readonly description: string;
  run(context: CommandContext, args: readonly string[]): Promise<void>;
}

const list: ShellCommand = {
  usage: '[-C] [-d] [-h] [-q] [-R] [-t] [-S] [-r] [-u] [-e] [path ...]',
  description: 'List files and directories.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['C', 'd', 'h', 'q', 'R', 't', 'S', 'r', 'u', 'e']);
    const ancestors = new Set<string>();
    const visit = async (entry: ShellPath, original: string, depth: number): Promise<void> => {
      const { fs, path, status } = entry;
      if (flags.has('e') && (await fs.getContentSummary(path)).getErasureCodingPolicy() === undefined) {
        throw new HadoopIOException('Filesystem does not report erasure coding policies');
      }
      if (status.isDirectory() && !flags.has('d')) {
        const identity = flags.has('R') ? (await fs.resolvePath(path)).toString() : undefined;
        if (identity !== undefined && ancestors.has(identity)) return;
        if (identity !== undefined) ancestors.add(identity);
        try {
          const children = await fs.listStatus(path);
          children.sort((left, right) => {
            const compare = (a: bigint, b: bigint): number => a < b ? -1 : a > b ? 1 : 0;
            const primary = flags.has('t')
              ? compare(flags.has('u') ? right.getAccessTime() : right.getModificationTime(),
                flags.has('u') ? left.getAccessTime() : left.getModificationTime())
              : flags.has('S') ? compare(right.getLen(), left.getLen()) : 0;
            return (primary || left.getPath().compareTo(right.getPath())) * (flags.has('r') ? -1 : 1);
          });
          if (children.length > 0 && !flags.has('C') && !flags.has('R') && depth === 0) {
            await context.print('Found ' + children.length + ' items\n');
          }
          const ownerWidth = children.reduce((width, child) => Math.max(width, child.getOwner().length), 0);
          const groupWidth = children.reduce((width, child) => Math.max(width, child.getGroup().length), 0);
          for (const child of children) {
            const childLocation = childPath(path, child.getPath().getName());
            await printListing(context, { fs, path: childLocation, status: child }, original, flags, ownerWidth, groupWidth);
            if (flags.has('R') && child.isDirectory() && !child.isSymlink()) {
              await visit({ fs, path: childLocation, status: child }, original, depth + 1);
            }
          }
        } finally {
          if (identity !== undefined) ancestors.delete(identity);
        }
      } else {
        await printListing(context, entry, original, flags, status.getOwner().length, status.getGroup().length);
      }
    };
    await context.forPaths(paths.length === 0 ? ['.'] : paths, async (entry, original) => {
      const status = entry.status.isSymlink() ? await entry.fs.getFileStatus(entry.path) : entry.status;
      await visit({ ...entry, status }, original, 0);
    });
  },
};

async function printListing(
  context: CommandContext, entry: ShellPath, original: string, flags: ReadonlySet<string>,
  ownerWidth: number, groupWidth: number,
): Promise<void> {
  const { fs, path, status } = entry;
  let name = displayPath(path, original);
  if (flags.has('q')) name = name.replace(/[\x00-\x1f\x7f-\x9f]/g, '?');
  if (flags.has('C')) { await context.print(name + '\n'); return; }
  const policy = flags.has('e') ? (await fs.getContentSummary(path)).getErasureCodingPolicy() : undefined;
  const kind = status.isDirectory() ? 'd' : status.isSymlink() ? 'l' : '-';
  const replication = status.isDirectory() || status.isSymlink() ? '-' : String(status.getReplication());
  const time = flags.has('u') ? status.getAccessTime() : status.getModificationTime();
  const fields = [
    kind + status.getPermission().toString() + (status.hasAcl() ? '+' : ''),
    replication.padStart(3), status.getOwner().padEnd(ownerWidth), status.getGroup().padEnd(groupWidth),
    ...(flags.has('e') ? [(policy ?? 'Replicated')] : []),
    formatBytes(status.getLen(), flags.has('h')).padStart(10), formatDate(time), name,
  ];
  await context.print(fields.join(' ') + '\n');
}

const cat: ShellCommand = {
  usage: 'path ...',
  description: 'Write file contents to standard output.',
  async run(context, args) {
    const { args: paths } = parseOptions(args, []);
    requireArgs(paths, 1);
    await context.forPaths(paths, async ({ fs, path }) => {
      const input = await fs.open(path);
      try {
        const buffer = Buffer.allocUnsafe(128 * 1024);
        for (;;) {
          const count = await input.read(buffer);
          if (count < 0) break;
          if (count === 0) throw new HadoopIOException('Input stream made no progress');
          await context.print(buffer.subarray(0, count));
        }
      } finally {
        await input.close();
      }
    });
  },
};

const mkdir: ShellCommand = {
  usage: '[-p] path ...',
  description: 'Create directories.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['p']);
    requireArgs(paths, 1);
    await context.forNewPaths(paths, async (entry) => {
      const existing = await statusOrUndefined(entry);
      if (existing !== undefined) {
        if (flags.has('p') && existing.isDirectory()) return;
        throw new FileAlreadyExistsException('Path already exists');
      }
      if (!flags.has('p')) {
        const parent = entry.path.getParent();
        if (parent !== undefined && !await entry.fs.isDirectory(parent)) {
          throw new FileNotFoundException('Parent directory does not exist: ' + parent);
        }
      }
      if (!await entry.fs.mkdirs(entry.path)) throw new HadoopIOException('Could not create directory');
    });
  },
};

const remove: ShellCommand = {
  usage: '[-f] [-r|-R] [-skipTrash] path ...',
  description: 'Move paths to trash or delete them.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['f', 'r', 'R', 'skipTrash']);
    requireArgs(paths, 1);
    const recursive = flags.has('r') || flags.has('R');
    for (const arg of paths) {
      let entries: ShellPath[];
      try {
        entries = await context.pool.expand(arg);
      } catch (error) {
        if (!(flags.has('f') && error instanceof FileNotFoundException)) await context.report(error, arg);
        continue;
      }
      for (const entry of entries) {
        try {
          if (entry.status.isDirectory() && !recursive) throw new HadoopIOException('Is a directory');
          if (entry.path.isRoot()) throw new HadoopIOException('Cannot remove the filesystem root');
          const trash = flags.has('skipTrash') ? undefined : await moveToTrash(context.pool, entry);
          if (trash !== undefined) {
            await context.print('Moved: ' + displayPath(entry.path, arg) + ' to trash at: ' + trash + '\n');
          } else {
            if (!await entry.fs.delete(entry.path, recursive)) {
              if (flags.has('f')) continue;
              throw new FileNotFoundException('Path does not exist');
            }
            await context.print('Deleted ' + displayPath(entry.path, arg) + '\n');
          }
        } catch (error) {
          if (flags.has('f') && error instanceof FileNotFoundException) continue;
          await context.report(error, displayPath(entry.path, arg));
        }
      }
    }
  },
};

const expunge: ShellCommand = {
  usage: '[-immediate] [-fs path]',
  description: 'Delete expired trash checkpoints and checkpoint the current trash.',
  async run(context, args) {
    const { flags, values, args: paths } = parseOptions(args, ['immediate'], ['fs']);
    requireArgs(paths, 0, 0);
    await expungeTrash(context.pool, context.pool.location(values.get('fs') ?? '/').fs, flags.has('immediate'));
  },
};

const rmdir: ShellCommand = {
  usage: '[-p] [--ignore-fail-on-non-empty] path ...',
  description: 'Remove empty directories.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['p', '-ignore-fail-on-non-empty']);
    requireArgs(paths, 1);
    await context.forPaths(paths, async ({ fs, path, status }) => {
      if (!status.isDirectory()) throw new HadoopIOException('Not a directory');
      let current: Path | undefined = path;
      while (current !== undefined && !current.isRoot()) {
        try {
          if (!await fs.delete(current, false)) throw new FileNotFoundException('Directory does not exist');
        } catch (error) {
          if (flags.has('-ignore-fail-on-non-empty') && error instanceof DirectoryNotEmptyException) return;
          throw error;
        }
        if (!flags.has('p')) return;
        current = current.getParent();
      }
    });
  },
};

const copy: ShellCommand = {
  usage: '[-f] [-p[topax]] [-d] source ... destination',
  description: 'Copy files and directories.',
  async run(context, args) {
    const { flags, values, args: paths } = parseOptions(args, ['f', 'p', 'd'], [], true);
    requireArgs(paths, 2);
    const sourceLocal = ['-put', '-copyFromLocal', '-moveFromLocal'].includes(context.command);
    const destinationLocal = ['-get', '-copyToLocal'].includes(context.command);
    const destination = context.pool.location(paths.at(-1)!, destinationLocal);
    const sources = paths.slice(0, -1);
    const options: CopyOptions = {
      overwrite: flags.has('f'), direct: flags.has('d'),
      preserve: flags.has('p') ? values.get('p') ?? 'top' : '',
    };
    if (sources.includes('-')) {
      if (!sourceLocal || sources.length !== 1) throw new ShellUsageError('Standard input must be the only source');
      const status = await statusOrUndefined(destination);
      const target = status?.isDirectory()
        ? { fs: destination.fs, path: childPath(destination.path, '-') } : destination;
      if (status === undefined) await requireParent(destination);
      await copyStdin(context.io.stdin, target, options);
      return;
    }
    const entries: Array<{ entry: ShellPath; original: string }> = [];
    for (const source of sources) {
      try {
        for (const entry of await context.pool.expand(source, sourceLocal)) entries.push({ entry, original: source });
      } catch (error) {
        await context.report(error, source);
      }
    }
    const targetStatus = await statusOrUndefined(destination);
    if ((sources.length > 1 || entries.length > 1) && !targetStatus?.isDirectory()) {
      throw new HadoopIOException('Destination must be an existing directory: ' + destination.path);
    }
    if (targetStatus === undefined && entries.length > 0) await requireParent(destination);
    for (const { entry, original } of entries) {
      const target = targetStatus?.isDirectory()
        ? { fs: destination.fs, path: childPath(destination.path, entry.path.getName()) } : destination;
      try {
        await copyPath(entry, target, options);
        if (context.command === '-moveFromLocal' && !await entry.fs.delete(entry.path, true)) {
          throw new HadoopIOException('Copy completed; could not remove source');
        }
      } catch (error) {
        await context.report(error, displayPath(entry.path, original));
      }
    }
  },
};

const move: ShellCommand = {
  usage: 'source ... destination',
  description: 'Move files and directories within a filesystem.',
  async run(context, args) {
    const { args: paths } = parseOptions(args, []);
    requireArgs(paths, 2);
    const destination = context.pool.location(paths.at(-1)!);
    const sources: Array<{ entry: ShellPath; original: string }> = [];
    for (const original of paths.slice(0, -1)) {
      try {
        for (const entry of await context.pool.expand(original)) sources.push({ entry, original });
      } catch (error) {
        await context.report(error, original);
      }
    }
    const targetStatus = await statusOrUndefined(destination);
    if ((paths.length > 2 || sources.length > 1) && !targetStatus?.isDirectory()) {
      throw new HadoopIOException('Destination must be an existing directory: ' + destination.path);
    }
    for (const { entry, original } of sources) {
      try {
        if (entry.fs !== destination.fs) throw new HadoopIOException('Cannot move across filesystems');
        const target = targetStatus?.isDirectory()
          ? childPath(destination.path, entry.path.getName()) : destination.path;
        if (await statusOrUndefined({ fs: destination.fs, path: target }) !== undefined) {
          throw new FileAlreadyExistsException('Destination already exists: ' + target);
        }
        if (!await entry.fs.rename(entry.path, target)) throw new HadoopIOException('Could not rename to ' + target);
      } catch (error) {
        await context.report(error, displayPath(entry.path, original));
      }
    }
  },
};

const stat: ShellCommand = {
  usage: '[-R] [format] path ...',
  description: 'Print file and directory statistics.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['R']);
    requireArgs(paths, 1);
    const hasFormat = paths[0]!.includes('%');
    const format = hasFormat ? paths[0]! : '%y';
    const targets = hasFormat ? paths.slice(1) : paths;
    requireArgs(targets, 1);
    await context.forPaths(targets, async ({ fs, path, status }) => {
      const print = async (current: Path, info: FileStatus): Promise<void> => {
        const date = (time: bigint): string => {
          const value = new Date(Number(time));
          return Number.isNaN(value.getTime()) ? '-' : value.toISOString().slice(0, 19).replace('T', ' ');
        };
        const fields: Record<string, string> = {
          a: info.getPermission().toShort().toString(8).padStart(3, '0'),
          A: info.getPermission().toString(), b: info.getLen().toString(),
          F: info.isDirectory() ? 'directory' : info.isFile() ? 'regular file' : 'symlink',
          g: info.getGroup(), n: current.getName(), o: info.getBlockSize().toString(),
          r: info.getReplication().toString(), u: info.getOwner(),
          x: date(info.getAccessTime()), X: info.getAccessTime().toString(),
          y: date(info.getModificationTime()), Y: info.getModificationTime().toString(), '%': '%',
        };
        await context.print(format.replace(/%([\s\S])|%$/g, (_, key: string | undefined) =>
          key === undefined ? '' : fields[key] ?? key) + '\n');
      };
      // Hadoop prints the parent before its children for recursive stat.
      const visit = async (current: Path, info: FileStatus): Promise<void> => {
        await print(current, info);
        if (flags.has('R') && info.isDirectory() && !info.isSymlink()) {
          for (const child of await fs.listStatus(current)) {
            const childLocation = childPath(current, child.getPath().getName());
            await visit(childLocation, await fs.getFileLinkStatus(childLocation));
          }
        }
      };
      await visit(path, status);
    });
  },
};

const test: ShellCommand = {
  usage: '-[defrswz] path',
  description: 'Return success when a path satisfies a condition.',
  async run(context, args) {
    requireArgs(args, 2, 2);
    const flag = args[0]!;
    if (!/^-[defrswz]$/.test(flag)) throw new ShellUsageError('Expected one condition: -[defrswz]');
    try {
      const { fs, path } = context.pool.location(args[1]!);
      const status = await fs.getFileStatus(path);
      let result: boolean;
      switch (flag) {
        case '-d': result = status.isDirectory(); break;
        case '-e': result = true; break;
        case '-f': result = status.isFile(); break;
        case '-s': result = status.getLen() > 0n; break;
        case '-z': result = status.isFile() && status.getLen() === 0n; break;
        case '-r':
        case '-w':
          await fs.access(path, flag === '-r' ? FsAction.READ : FsAction.WRITE);
          result = true;
          break;
        default: throw new ShellUsageError('Unknown condition: ' + flag);
      }
      if (!result) context.exitCode = 1;
    } catch (error) {
      if (error instanceof FileNotFoundException || error instanceof AccessControlException) context.exitCode = 1;
      else throw error;
    }
  },
};

const touch: ShellCommand = {
  usage: '[-a] [-m] [-c] [-t yyyyMMdd:HHmmss] path ...',
  description: 'Update timestamps or create empty files.',
  async run(context, args) {
    const { flags, values, args: paths } = parseOptions(args, ['a', 'm', 'c'], ['t']);
    requireArgs(paths, 1);
    const timestamp = values.has('t') ? parseTimestamp(values.get('t')!) : BigInt(Date.now());
    const zeroOnly = context.command === '-touchz';
    if (zeroOnly && (flags.size > 0 || values.size > 0)) throw new ShellUsageError('touchz accepts paths only');
    const update = async (entry: ShellLocation, exists: boolean): Promise<void> => {
      const { fs, path } = entry;
      if (!exists) {
        if (flags.has('c')) return;
        const parent = path.getParent();
        if (parent !== undefined && !await fs.isDirectory(parent)) throw new FileNotFoundException('Parent does not exist: ' + parent);
      }
      if (zeroOnly) {
        const status = await statusOrUndefined(entry);
        if (status !== undefined && (!status.isFile() || status.getLen() !== 0n)) {
          throw new HadoopIOException('Not a zero-length file');
        }
        await (await fs.create(path)).close();
      } else if (!exists) {
        await (await fs.create(path, { overwrite: false })).close();
        if (values.has('t')) {
          await fs.setTimes(path, flags.has('a') && !flags.has('m') ? -1n : timestamp,
            flags.has('m') && !flags.has('a') ? -1n : timestamp);
        }
      } else {
        await fs.setTimes(path, flags.has('a') && !flags.has('m') ? -1n : timestamp,
          flags.has('m') && !flags.has('a') ? -1n : timestamp);
      }
    };
    for (const arg of paths) {
      let entries: ShellPath[];
      try {
        entries = await context.pool.expand(arg);
      } catch (error) {
        if (!(error instanceof FileNotFoundException) || new GlobPattern(new Path(arg).toUri().path).hasWildcard) {
          await context.report(error, arg);
          continue;
        }
        try { await update(context.pool.location(arg), false); } catch (createError) { await context.report(createError, arg); }
        continue;
      }
      for (const entry of entries) {
        try { await update(entry, true); } catch (error) { await context.report(error, displayPath(entry.path, arg)); }
      }
    }
  },
};

function parseTimestamp(value: string): bigint {
  const match = /^(\d{4})(\d{2})(\d{2}):(\d{2})(\d{2})(\d{2})$/.exec(value);
  if (match === null) throw new ShellUsageError('Expected timestamp yyyyMMdd:HHmmss');
  const parts = match.slice(1).map(Number);
  const [year, month, day, hour, minute, second] = parts as [number, number, number, number, number, number];
  const date = new Date(0);
  date.setFullYear(year, month - 1, day);
  date.setHours(hour, minute, second, 0);
  if (date.getFullYear() !== year || date.getMonth() !== month - 1 || date.getDate() !== day
    || date.getHours() !== hour || date.getMinutes() !== minute || date.getSeconds() !== second) {
    throw new ShellUsageError('Invalid timestamp: ' + value);
  }
  return BigInt(date.getTime());
}

const metadata: ShellCommand = {
  usage: '[-R] mode-or-owner path ...',
  description: 'Change permissions or ownership.',
  async run(context, args) {
    const recursive = args[0] === '-R';
    const remaining = recursive ? args.slice(1) : args;
    requireArgs(remaining, 2);
    const value = remaining[0]!;
    const paths = remaining.slice(1);
    let owner: string | undefined;
    let group: string | undefined;
    if (context.command === '-chgrp') {
      if (value.includes(':') || value.length === 0) throw new ShellUsageError('Invalid group: ' + value);
      group = value;
    } else if (context.command === '-chown') {
      const parts = value.split(':');
      if (parts.length > 2 || parts.every((part) => part.length === 0)) throw new ShellUsageError('Invalid owner: ' + value);
      owner = parts[0] || undefined;
      group = parts[1] || undefined;
    }
    await context.forPaths(paths, async ({ fs, path, status }) => {
      const root = status.isSymlink() ? await fs.getFileStatus(path) : status;
      await walk(fs, path, root, recursive, async (current, info) => {
        if (info.isSymlink()) return;
        if (context.command === '-chmod') await fs.setPermission(current, applyMode(value, info));
        else await fs.setOwner(current, owner, group);
      });
    });
  },
};

const setReplication: ShellCommand = {
  usage: '[-R] [-w] replicas path ...',
  description: 'Set replication on files in a directory tree.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['R', 'w']);
    requireArgs(paths, 2);
    const replication = Number(paths[0]);
    if (!/^\d+$/.test(paths[0]!) || !Number.isInteger(replication) || replication < 1 || replication > 32767) {
      throw new ShellUsageError('Replication must be between 1 and 32767');
    }
    await context.forPaths(paths.slice(1), async ({ fs, path, status }, original) => {
      const pending: Path[] = [];
      const root = status.isSymlink() ? await fs.getFileStatus(path) : status;
      await walk(fs, path, root, true, async (current, info) => {
        if (!info.isFile()) return;
        const name = displayPath(current, original);
        if (info.isErasureCoded()) {
          await context.print('Did not set replication for: ' + name + ", because it's an erasure coded file.\n");
          return;
        }
        if (!await fs.setReplication(current, replication)) throw new HadoopIOException('Could not set replication: ' + current);
        await context.print('Replication ' + replication + ' set: ' + name + '\n');
        if (flags.has('w') && info.getLen() > 0n) pending.push(current);
      });
      for (const file of pending) {
        const scheme = (await fs.resolvePath(file)).toUri().scheme?.toLowerCase();
        if (scheme !== 'hdfs' && scheme !== 'webhdfs' && scheme !== 'swebhdfs') continue;
        let pause = 1000;
        for (;;) {
          if (context.signal?.aborted) throw new HadoopIOException('Wait cancelled');
          const info = await fs.getFileStatus(file);
          const blocks = await fs.getFileBlockLocations(file, 0n, info.getLen());
          if (blocks.length > 0 && blocks.every((block) => block.hosts.length >= replication)) break;
          await delay(pause, undefined, context.signal === undefined ? {} : { signal: context.signal });
          pause = Math.min(pause * 2, 10_000);
        }
      }
    });
  },
};

const diskUsage: ShellCommand = {
  usage: '[-s] [-h] [-v] [-x] [path ...]',
  description: 'Show file sizes and space consumed.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['s', 'h', 'v', 'x']);
    const rows: string[][] = [];
    if (flags.has('v')) rows.push(['SIZE', 'DISK_SPACE_CONSUMED_WITH_ALL_REPLICAS', 'FULL_PATH_NAME']);
    await context.forPaths(paths.length === 0 ? ['.'] : paths, async ({ fs, path, status }, original) => {
      const entries = status.isDirectory() && !flags.has('s') ? await fs.listStatus(path) : [status];
      for (const entry of entries) {
        const current = status.isDirectory() && !flags.has('s') ? childPath(path, entry.getPath().getName()) : path;
        const summary = await fs.getContentSummary(current);
        const length = summary.getLength() - (flags.has('x') ? summary.getSnapshotLength() : 0n);
        const space = summary.getSpaceConsumed() - (flags.has('x') ? summary.getSnapshotSpaceConsumed() : 0n);
        rows.push([formatBytes(length, flags.has('h')), formatBytes(space, flags.has('h')), displayPath(current, original)]);
      }
    });
    await printTable(context, rows, new Set(), '  ');
  },
};

const filesystemUsage: ShellCommand = {
  usage: '[-h] [path ...]',
  description: 'Show filesystem capacity and available space.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['h']);
    const rows: Array<{ name: string; mount: string; status: FsStatus }> = [];
    let showMounts = false;
    await context.forPaths(paths.length === 0 ? ['/'] : paths, async ({ fs, path }) => {
      if (fs instanceof ViewFileSystem) {
        showMounts = true;
        for (const mount of await fs.getMountPointStatuses(path)) {
          rows.push({ name: mount.target.toString(), mount: mount.mountedOn.toString(), status: mount.status });
        }
      } else {
        rows.push({ name: fs.getUri().toString(), mount: '/', status: await fs.getStatus(path) });
      }
    });
    const table: string[][] = [['Filesystem', 'Size', 'Used', 'Available', 'Use%', ...(showMounts ? ['Mounted on'] : [])]];
    for (const { name, mount, status } of rows) {
      const capacity = status.getCapacity();
      const percent = capacity === 0n ? '0%' : Math.round(Number(status.getUsed()) / Number(capacity) * 100) + '%';
      table.push([name, formatBytes(capacity, flags.has('h')), formatBytes(status.getUsed(), flags.has('h')),
        formatBytes(status.getRemaining(), flags.has('h')), percent, ...(showMounts ? [mount] : [])]);
    }
    if (rows.length > 0) await printTable(context, table, new Set([1, 2, 3, 4]));
  },
};

async function printTable(
  context: CommandContext, rows: readonly string[][], right: ReadonlySet<number>, separator = ' ',
): Promise<void> {
  if (rows.length === 0) return;
  const widths: number[] = [];
  for (const row of rows) {
    for (const [column, cell] of row.entries()) widths[column] = Math.max(widths[column] ?? 0, cell.length);
  }
  for (const row of rows) {
    const last = row.length - 1;
    await context.print(row.map((cell, column) => column === last ? cell
      : right.has(column) ? cell.padStart(widths[column]!) : cell.padEnd(widths[column]!)).join(separator) + '\n');
  }
}

const storageTypes: Readonly<Record<string, number>> = {
  DISK: 1, SSD: 2, ARCHIVE: 3, RAM_DISK: 4, PROVIDED: 5, NVDIMM: 6,
};
const quotaTypes = ['SSD', 'DISK', 'ARCHIVE', 'PROVIDED', 'NVDIMM'];

const count: ShellCommand = {
  usage: '[-q] [-u] [-h] [-v] [-x] [-e] [-s] [-t [types]] [path ...]',
  description: 'Count directories, files, bytes and quotas.',
  async run(context, args) {
    const rest: string[] = [];
    let types: string[] | undefined;
    for (let index = 0; index < args.length; index += 1) {
      const arg = args[index]!;
      if (arg === '-t') {
        const next = args[index + 1]?.toUpperCase();
        if (next === 'ALL' || next === '' || (next !== undefined && next.split(',').every((type) => type in storageTypes))) {
          index += 1;
          types = next === 'ALL' || next === '' ? [...quotaTypes] : next.split(',');
        } else {
          types = [...quotaTypes];
        }
      } else {
        rest.push(arg);
      }
    }
    const { flags, args: paths } = parseOptions(rest, ['q', 'u', 'h', 'v', 'x', 'e', 's']);
    const quota = flags.has('q') || flags.has('u');
    if (!quota) types = undefined;
    const summaryWidths = [12, 12, 18];
    const quotaWidths = [12, 15, 15, 15];
    const snapshotWidths = [18, 24, 24, 28];
    const formatColumns = (values: string[], widths: readonly number[]): string =>
      values.map((value, index) => value.padStart(widths[index] ?? 0)).join(' ') + ' ';
    if (flags.has('v')) {
      let header = types !== undefined
        ? types.map((type) => formatColumns([type + '_QUOTA', 'REM_' + type + '_QUOTA'], [14, 18])).join('')
        : quota ? formatColumns(['QUOTA', 'REM_QUOTA', 'SPACE_QUOTA', 'REM_SPACE_QUOTA'], quotaWidths) : '';
      if (types === undefined && !flags.has('u')) {
        header += formatColumns(['DIR_COUNT', 'FILE_COUNT', 'CONTENT_SIZE'], summaryWidths);
      }
      if (flags.has('e')) header += formatColumns(['ERASURECODING_POLICY'], [20]);
      if (flags.has('s')) {
        header += formatColumns(['SNAPSHOT_LENGTH', 'SNAPSHOT_FILE_COUNT', 'SNAPSHOT_DIR_COUNT', 'SNAPSHOT_SPACE_CONSUMED'], snapshotWidths);
      }
      await context.print(header + 'PATHNAME\n');
    }
    await context.forPaths(paths.length === 0 ? ['.'] : paths, async ({ fs, path }, original) => {
      const human = flags.has('h');
      const size = (value: bigint): string => formatBytes(value, human);
      const summary = !flags.has('u') && types === undefined || flags.has('e') || flags.has('s')
        ? await fs.getContentSummary(path) : undefined;
      let line = '';
      if (quota) {
        const usage = flags.has('u') || types !== undefined ? await fs.getQuotaUsage(path) : undefined;
        const namespaceQuota = usage?.getQuota() ?? summary!.getQuota();
        const spaceQuota = usage?.getSpaceQuota() ?? summary!.getSpaceQuota();
        const space = usage?.getSpaceConsumed() ?? summary!.getSpaceConsumed();
        const entries = usage?.getFileAndDirectoryCount() ?? (summary!.getFileCount() + summary!.getDirectoryCount());
        if (types !== undefined && usage !== undefined) {
          for (const type of types) {
            const id = storageTypes[type]!;
            const limit = usage.getTypeQuota(id);
            line += formatColumns([limit < 0n ? 'none' : size(limit),
              limit < 0n ? 'inf' : size(limit - usage.getTypeConsumed(id))], [14, 18]);
          }
        } else {
          line += formatColumns([namespaceQuota > 0n ? size(namespaceQuota) : 'none',
            namespaceQuota > 0n ? size(namespaceQuota - entries) : 'inf',
            spaceQuota >= 0n ? size(spaceQuota) : 'none',
            spaceQuota >= 0n ? size(spaceQuota - space) : 'inf'], quotaWidths);
        }
      }
      if (types === undefined && !flags.has('u') && summary !== undefined) {
        const exclude = flags.has('x') && !quota;
        line += formatColumns([
          size(summary.getDirectoryCount() - (exclude ? summary.getSnapshotDirectoryCount() : 0n)),
          size(summary.getFileCount() - (exclude ? summary.getSnapshotFileCount() : 0n)),
          size(summary.getLength() - (exclude ? summary.getSnapshotLength() : 0n)),
        ], summaryWidths);
      }
      if (flags.has('e') && summary !== undefined) {
        const policy = summary.getErasureCodingPolicy() ?? 'Replicated';
        line += formatColumns([policy === 'Replicated' ? policy : 'EC:' + policy], [20]);
      }
      if (flags.has('s') && summary !== undefined) {
        line += formatColumns([size(summary.getSnapshotLength()), size(summary.getSnapshotFileCount()),
          size(summary.getSnapshotDirectoryCount()), size(summary.getSnapshotSpaceConsumed())], snapshotWidths);
      }
      await context.print(line + displayPath(path, original) + '\n');
    });
  },
};

const checksum: ShellCommand = {
  usage: '[-v] path ...',
  description: 'Print file checksums.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['v']);
    requireArgs(paths, 1);
    await context.forPaths(paths, async ({ fs, path }, original) => {
      const status = await fs.getFileStatus(path);
      if (!status.isFile()) throw new HadoopIOException('Not a file');
      const value = await fs.getFileChecksum(path);
      const fields = [displayPath(path, original), value?.getAlgorithmName() ?? 'NONE',
        value?.getBytes().toString('hex') ?? ''];
      if (flags.has('v')) fields.push('BlockSize=' + status.getBlockSize());
      await context.print(fields.join('\t') + '\n');
    });
  },
};

const merge: ShellCommand = {
  usage: '[-nl] [-skip-empty-file] source ... local-destination',
  description: 'Merge files into a local file in name order.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['nl', 'skip-empty-file']);
    requireArgs(paths, 2);
    const destination = context.pool.location(paths.at(-1)!, true);
    const existing = await statusOrUndefined(destination);
    if (existing?.isDirectory()) throw new HadoopIOException('Destination is a directory: ' + destination.path);
    const sources: ShellPath[] = [];
    await context.forPaths(paths.slice(0, -1), async (entry) => {
      const status = await entry.fs.getFileStatus(entry.path);
      if (!status.isDirectory()) sources.push({ ...entry, status });
      else {
        for (const child of await entry.fs.listStatus(entry.path)) {
          if (child.isFile()) sources.push({ fs: entry.fs, path: childPath(entry.path, child.getPath().getName()), status: child });
        }
      }
    });
    if (context.errors > 0) return;
    sources.sort((left, right) => left.path.compareTo(right.path));
    const resolvedDestination = existing === undefined ? undefined : await destination.fs.resolvePath(destination.path);
    if (resolvedDestination !== undefined) {
      for (const source of sources) {
        if (resolvedDestination.equals(await source.fs.resolvePath(source.path))) {
          throw new HadoopIOException('Destination is also a source: ' + source.path);
        }
      }
    }
    await writeDestination(destination, { overwrite: true, direct: false, preserve: '' }, async (output) => {
      for (const source of sources) {
        if (source.status.getLen() > 0n) {
          const input = await source.fs.open(source.path);
          try { await copyInput(input, output); } finally { await input.close(); }
        }
        if (flags.has('nl') && (source.status.getLen() > 0n || !flags.has('skip-empty-file'))) await output.write('\n');
      }
    });
  },
};

const append: ShellCommand = {
  usage: 'local-source ... destination',
  description: 'Append local files or standard input to a file.',
  async run(context, args) {
    const { args: paths } = parseOptions(args, []);
    requireArgs(paths, 2);
    const destination = context.pool.location(paths.at(-1)!);
    const sources = paths.slice(0, -1);
    if (sources.includes('-') && sources.length !== 1) throw new ShellUsageError('Standard input must be the only source');
    const entries: ShellPath[] = [];
    if (sources[0] !== '-') {
      await context.forPaths(sources, async (entry) => {
        const status = await entry.fs.getFileStatus(entry.path);
        if (!status.isFile()) throw new HadoopIOException('Not a file');
        entries.push({ ...entry, status });
      }, true);
      if (context.errors > 0) return;
    }
    const existing = await statusOrUndefined(destination);
    if (existing !== undefined && !existing.isFile()) throw new HadoopIOException('Destination is not a file');
    if (existing !== undefined) {
      const resolved = await destination.fs.resolvePath(destination.path);
      for (const entry of entries) {
        if (resolved.equals(await entry.fs.resolvePath(entry.path))) {
          throw new HadoopIOException('Cannot append a file to itself: ' + entry.path);
        }
      }
    }
    const output = existing === undefined
      ? await destination.fs.create(destination.path, { overwrite: false })
      : await destination.fs.append(destination.path);
    try {
      if (sources[0] === '-') {
        for await (const chunk of context.io.stdin) {
          await output.write(typeof chunk === 'string' ? chunk : new Uint8Array(chunk as Uint8Array));
        }
      } else {
        for (const entry of entries) {
          const input = await entry.fs.open(entry.path);
          try { await copyInput(input, output); } finally { await input.close(); }
        }
      }
    } finally {
      await output.close();
    }
  },
};

const partialRead: ShellCommand = {
  usage: '[-f] path',
  description: 'Print the first or last 1024 bytes of a file.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, context.command === '-tail' ? ['f'] : []);
    requireArgs(paths, 1, 1);
    await context.forPaths(paths, async ({ fs, path }) => {
      let position = 0n;
      let initial = true;
      for (;;) {
        const status = await fs.getFileStatus(path);
        if (!status.isFile()) throw new HadoopIOException('Not a file');
        if (initial && context.command === '-tail') position = status.getLen() > 1024n ? status.getLen() - 1024n : 0n;
        if (position > status.getLen()) position = 0n;
        const input = await fs.open(path);
        try {
          input.seek(position);
          const buffer = Buffer.allocUnsafe(1024);
          let remaining = initial && context.command === '-head' ? 1024 : Infinity;
          while (remaining > 0) {
            const size = Math.min(buffer.length, remaining);
            const count = await input.read(buffer, 0, size);
            if (count < 0) break;
            if (count === 0) throw new HadoopIOException('Input stream made no progress');
            await context.print(buffer.subarray(0, count));
            position += BigInt(count);
            remaining -= count;
          }
        } finally {
          await input.close();
        }
        if (!flags.has('f') || context.signal?.aborted) return;
        initial = false;
        try { await delay(1000, undefined, context.signal === undefined ? {} : { signal: context.signal }); }
        catch (error) {
          if (context.signal?.aborted) return;
          throw error;
        }
      }
    });
  },
};

const truncate: ShellCommand = {
  usage: '[-w] length path ...',
  description: 'Truncate files to the specified length.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['w']);
    requireArgs(paths, 2);
    if (!/^\d+$/.test(paths[0]!) || BigInt(paths[0]!) > 0x7fff_ffff_ffff_ffffn) {
      throw new ShellUsageError('Length must be a nonnegative signed 64-bit integer');
    }
    const length = BigInt(paths[0]!);
    await context.forPaths(paths.slice(1), async ({ fs, path }, original) => {
      const status = await fs.getFileStatus(path);
      if (!status.isFile()) throw new HadoopIOException('Not a file');
      const complete = await fs.truncate(path, length);
      const name = displayPath(path, original);
      if (!complete && !flags.has('w')) {
        await context.print('Truncating ' + name + ' to length: ' + length
          + '. Wait for block recovery to complete before further updating this file.\n');
        return;
      }
      if (!complete) {
        const resolved = context.pool.location(await fs.resolvePath(path));
        if (!(resolved.fs instanceof HdfsFileSystem)) {
          throw new HadoopIOException('This filesystem does not expose block recovery status');
        }
        while (!await resolved.fs.isFileClosed(resolved.path)) {
          if (context.signal?.aborted) throw new HadoopIOException('Wait cancelled');
          await delay(1000, undefined, context.signal === undefined ? {} : { signal: context.signal });
        }
      }
      await context.print('Truncated ' + name + ' to length: ' + length + '\n');
    });
  },
};

const concat: ShellCommand = {
  usage: 'target source ...',
  description: 'Concatenate files into an existing target.',
  async run(context, args) {
    const { args: paths } = parseOptions(args, []);
    requireArgs(paths, 2);
    const target = context.pool.location(paths[0]!);
    const sources: Path[] = [];
    await context.forPaths(paths.slice(1), async (entry) => {
      if (entry.fs !== target.fs) throw new HadoopIOException('Source is on a different filesystem');
      sources.push(entry.path);
    });
    if (context.errors === 0) await target.fs.concat(target.path, sources);
  },
};

export const commands: ReadonlyMap<string, ShellCommand> = new Map([
  ...adminCommands, ...readCommands,
  ['-ls', list], ['-lsr', { ...list, usage: '[path ...]', run: (context, args) => list.run(context, ['-R', ...args]) }],
  ['-cat', cat], ['-mkdir', mkdir], ['-rm', remove], ['-rmr', {
    ...remove, usage: '[path ...]', run: (context, args) => remove.run(context, ['-r', ...args]),
  }], ['-rmdir', rmdir], ['-expunge', expunge], ['-cp', copy], ['-put', copy], ['-get', copy],
  ['-copyFromLocal', copy], ['-copyToLocal', copy], ['-moveFromLocal', copy], ['-mv', move],
  ['-stat', stat], ['-test', test], ['-touch', touch], ['-touchz', touch],
  ['-chmod', metadata], ['-chown', metadata], ['-chgrp', metadata], ['-setrep', setReplication],
  ['-du', diskUsage], ['-dus', { ...diskUsage, usage: '[path ...]', run: (context, args) => diskUsage.run(context, ['-s', ...args]) }],
  ['-df', filesystemUsage], ['-count', count], ['-checksum', checksum], ['-getmerge', merge],
  ['-appendToFile', append], ['-head', partialRead],
  ['-tail', { ...partialRead, description: 'Print the last 1024 bytes of a file.' }],
  ['-truncate', truncate], ['-concat', concat],
]);
