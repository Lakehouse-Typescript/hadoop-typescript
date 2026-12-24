import type { Writable } from 'node:stream';
import { Configuration } from '../common/config/configuration.js';
import {
  expandGlobPattern, FileNotFoundException, FileStatus, FileSystem, FsPermission, GlobPattern, HadoopIOException, HadoopUri,
  Path, unescapeGlobPattern,
} from '../common/fs/index.js';
import '../hdfs/client/hdfs-file-system.js';
import '../hdfs/client/webhdfs-file-system.js';
import { ShellUsageError } from '../error-definitions.js';


export interface ShellPath {
  readonly fs: FileSystem;
  readonly path: Path;
  readonly status: FileStatus;
}

export interface ShellLocation {
  readonly fs: FileSystem;
  readonly path: Path;
}

export { ShellUsageError } from '../error-definitions.js';

/** Reports whether an argument asks for command help. */
export function isHelpOption(argument: string | undefined): boolean {
  return argument === '-help' || argument === '--help' || argument === '-h';
}

export class FileSystemPool {
  readonly #filesystems = new Map<string, FileSystem>();

  constructor(readonly configuration: Configuration) {}

  location(value: string | Path, local = false): ShellLocation {
    let path = typeof value === 'string' ? new Path(value) : value;
    if (path.toUri().scheme !== undefined && path.toUri().path === '') {
      path = new Path(new HadoopUri(path.toUri().scheme, path.toUri().authority, '/'));
    }
    const uri = path.toUri();
    const defaultUri = local ? new HadoopUri('file', '', '/') : FileSystem.getDefaultUri(this.configuration);
    const scheme = uri.scheme ?? defaultUri.scheme;
    let authority = (uri.authority || undefined) ?? (uri.scheme === undefined || uri.scheme.toLowerCase() === defaultUri.scheme?.toLowerCase()
      ? defaultUri.authority : undefined);
    if (scheme === undefined) throw new HadoopIOException('No default filesystem scheme');
    if (scheme.toLowerCase() === 'file' && (authority === undefined || authority.toLowerCase() === 'localhost')) authority = '';
    if (local && scheme.toLowerCase() !== 'file') throw new HadoopIOException('Expected a local path: ' + path);
    const key = scheme.toLowerCase() + '://' + (authority ?? '').toLowerCase();
    let fs = this.#filesystems.get(key);
    if (fs === undefined) {
      fs = FileSystem.get(new HadoopUri(scheme, authority, '/'), this.configuration);
      this.#filesystems.set(key, fs);
    }
    const normalized = uri.scheme === undefined ? path : new Path(new HadoopUri(scheme, authority, uri.path || '/'));
    return { fs, path: fs.makeQualified(normalized) };
  }

  async expand(value: string, local = false): Promise<ShellPath[]> {
    const location = this.location(value, local);
    const uri = location.path.toUri();
    const alternatives = expandGlobPattern(uri.path);
    if (alternatives[0] !== uri.path) {
      const matches: ShellPath[] = [];
      for (const alternative of alternatives) {
        try {
          matches.push(...await this.expand(new Path(new HadoopUri(uri.scheme, uri.authority, alternative)).toString(), local));
        } catch (error) {
          if (!(error instanceof FileNotFoundException)) throw error;
        }
      }
      if (matches.length === 0) throw new FileNotFoundException('No matches for ' + value);
      return matches.sort((a, b) => a.path.compareTo(b.path));
    }
    const parts = uri.path.split('/').filter(Boolean);
    const patterns = parts.map((part) => new GlobPattern(part));
    const firstWildcard = patterns.findIndex((pattern) => pattern.hasWildcard);
    const literal = (end: number): Path => new Path(new HadoopUri(
      uri.scheme, uri.authority, '/' + parts.slice(0, end).map(unescapeGlobPattern).join('/'),
    ));
    if (firstWildcard < 0) {
      const path = literal(parts.length);
      return [{ fs: location.fs, path, status: await location.fs.getFileLinkStatus(path) }];
    }
    let paths = [literal(firstWildcard)];
    for (let index = firstWildcard; index < parts.length; index += 1) {
      const pattern = patterns[index]!;
      const next: Path[] = [];
      for (const parent of paths) {
        try {
          if (!await location.fs.isDirectory(parent)) continue;
          if (pattern.hasWildcard) {
            for (const entry of await location.fs.listStatus(parent)) {
              const name = entry.getPath().getName();
              if (pattern.matches(name)) next.push(childPath(parent, name));
            }
          } else {
            const child = childPath(parent, unescapeGlobPattern(parts[index]!));
            await location.fs.getFileLinkStatus(child);
            next.push(child);
          }
        } catch (error) {
          if (!(error instanceof FileNotFoundException)) throw error;
        }
      }
      paths = next;
    }
    const result: ShellPath[] = [];
    for (const path of paths) {
      try {
        result.push({ fs: location.fs, path, status: await location.fs.getFileLinkStatus(path) });
      } catch (error) {
        if (!(error instanceof FileNotFoundException)) throw error;
      }
    }
    if (result.length === 0) throw new FileNotFoundException('No matches for ' + value);
    return result.sort((a, b) => a.path.compareTo(b.path));
  }

  async close(): Promise<void> {
    const results = await Promise.allSettled([...this.#filesystems.values()].map((fs) => fs.close()));
    this.#filesystems.clear();
    const failure = results.find((result) => result.status === 'rejected');
    if (failure?.status === 'rejected') throw failure.reason;
  }
}

export function childPath(parent: Path, name: string): Path {
  return new Path(parent, new Path(null, null, name));
}

export interface ParsedOptions {
  readonly flags: ReadonlySet<string>;
  readonly values: ReadonlyMap<string, string>;
  readonly args: readonly string[];
}

export function parseOptions(
  args: readonly string[],
  flags: readonly string[],
  valued: readonly string[] = [],
  preserve = false,
): ParsedOptions {
  const selected = new Set<string>();
  const values = new Map<string, string>();
  const positional: string[] = [];
  let options = true;
  for (let index = 0; index < args.length; index += 1) {
    const arg = args[index]!;
    if (options && arg === '--') { options = false; continue; }
    if (!options || arg === '-' || !arg.startsWith('-')) { positional.push(arg); continue; }
    const option = arg.slice(1);
    if (valued.includes(option)) {
      const value = args[++index];
      if (value === undefined) throw new ShellUsageError('Missing value for ' + arg);
      values.set(option, value);
    } else if (flags.includes(option)) {
      selected.add(option);
    } else if (preserve && /^p[topax]+$/.test(option)) {
      selected.add('p');
      values.set('p', option.slice(1));
    } else if (option.length > 1 && [...option].every((flag) => flags.includes(flag))) {
      for (const flag of option) selected.add(flag);
    } else {
      throw new ShellUsageError('Unknown option: ' + arg);
    }
  }
  return { flags: selected, values, args: positional };
}

export function requireArgs(args: readonly string[], minimum: number, maximum = Infinity): void {
  if (args.length < minimum || args.length > maximum) throw new ShellUsageError('Invalid number of arguments');
}

export async function writeOutput(stream: Writable, data: string | Uint8Array): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    stream.write(data, (error?: Error | null) => error ? reject(error) : resolve());
  });
}

export function isWithin(parent: Path, child: Path): boolean {
  const left = parent.toUri();
  const right = child.toUri();
  return left.scheme?.toLowerCase() === right.scheme?.toLowerCase()
    && (left.authority ?? '').toLowerCase() === (right.authority ?? '').toLowerCase()
    && (right.path === left.path || right.path.startsWith(left.path === '/' ? '/' : left.path + '/'));
}

export function formatBytes(value: bigint, human: boolean): string {
  if (!human) return value.toString();
  const sign = value < 0n ? '-' : '';
  const amount = value < 0n ? -value : value;
  if (amount < 1024n) return value.toString();
  const units = ['K', 'M', 'G', 'T', 'P', 'E'];
  let divisor = 1024n;
  let index = 0;
  while (index < units.length - 1 && amount >= divisor * 1024n) { divisor *= 1024n; index += 1; }
  if (amount % divisor === 0n) return sign + (amount / divisor) + ' ' + units[index];
  let tenths = (amount * 10n + divisor / 2n) / divisor;
  if (tenths >= 10240n && index < units.length - 1) {
    divisor *= 1024n;
    index += 1;
    tenths = (amount * 10n + divisor / 2n) / divisor;
  }
  return sign + (tenths / 10n) + '.' + (tenths % 10n) + ' ' + units[index];
}

export function formatDate(value: bigint, seconds = false): string {
  const date = new Date(Number(value));
  if (Number.isNaN(date.getTime())) return '-';
  const pad = (n: number): string => String(n).padStart(2, '0');
  return date.getFullYear() + '-' + pad(date.getMonth() + 1) + '-' + pad(date.getDate())
    + ' ' + pad(date.getHours()) + ':' + pad(date.getMinutes()) + (seconds ? ':' + pad(date.getSeconds()) : '');
}

export function applyMode(mode: string, status: FileStatus): FsPermission {
  if (/^\+?[01]?[0-7]{3}$/.test(mode)) return new FsPermission(mode.replace(/^\+/, ''));
  let result = status.getPermission().toShort();
  const executable = status.isDirectory() || (result & 0o111) !== 0;
  const clauses = mode.split(',');
  if (clauses.length === 0) throw new ShellUsageError('Invalid permission: ' + mode);
  for (const clause of clauses) {
    const match = /^([ugoa]*)([+=-])([rwxXt]+)$/.exec(clause);
    if (match === null) throw new ShellUsageError('Invalid permission: ' + mode);
    const who = match[1]!;
    const op = match[2]!;
    const bits = match[3]!;
    const all = who.length === 0 || who.includes('a');
    let value = (bits.includes('r') ? 4 : 0) | (bits.includes('w') ? 2 : 0)
      | (bits.includes('x') || (bits.includes('X') && executable) ? 1 : 0);
    if (bits.includes('X') && !executable && !bits.includes('x') && op !== '=') value &= ~1;
    for (const [whoFlag, shift] of [['u', 6], ['g', 3], ['o', 0]] as const) {
      if (!all && !who.includes(whoFlag)) continue;
      const mask = 7 << shift;
      const selected = value << shift;
      result = op === '+' ? result | selected : op === '-' ? result & ~selected : (result & ~mask) | selected;
      if (whoFlag === 'o') {
        if (bits.includes('t')) result = op === '-' ? result & ~0o1000 : result | 0o1000;
        else if (op === '=') result &= ~0o1000;
      }
    }
  }
  return new FsPermission(result);
}
