import { HdfsConfiguration } from '../common/config/index.js';
import type { Configuration } from '../common/config/configuration.js';
import { HdfsFileSystem } from '../hdfs/client/hdfs-file-system.js';
import {
  HDFS_CACHE_MAX_RELATIVE_EXPIRY_MS, HDFS_CACHE_UNLIMITED,
  type HdfsCacheDirectiveInfo, type HdfsCachePoolInfo,
} from '../hdfs/protocol/cache-directives.js';
import { CommandContext, type ShellIO } from './command-context.js';
import { FileSystemPool, isHelpOption, parseOptions, requireArgs, ShellUsageError, writeOutput } from './common.js';
import { parseGenericOptions, type FsShellOptions } from './fs-shell.js';

const usage: Readonly<Record<string, string>> = Object.freeze({
  '-addDirective': '-path path -pool name [-force] [-replication n] [-ttl time]',
  '-modifyDirective': '-id id [-path path] [-pool name] [-force] [-replication n] [-ttl time]',
  '-removeDirective': 'id',
  '-removeDirectives': '-path path',
  '-listDirectives': '[-stats] [-path path] [-pool name] [-id id]',
  '-addPool': 'name [-owner user] [-group group] [-mode octal] [-limit bytes] [-defaultReplication n] [-maxTtl time]',
  '-modifyPool': 'name [-owner user] [-group group] [-mode octal] [-limit bytes] [-defaultReplication n] [-maxTtl time]',
  '-removePool': 'name',
  '-listPools': '[-stats] [name]',
});

/** Runs Hadoop centralized cache administration commands. */
export class CacheAdmin {
  readonly #io: ShellIO;
  readonly #signal: AbortSignal | undefined;

  constructor(readonly configuration: Configuration = new HdfsConfiguration(), options: FsShellOptions = {}) {
    this.#io = {
      stdin: options.stdin ?? process.stdin,
      stdout: options.stdout ?? process.stdout,
      stderr: options.stderr ?? process.stderr,
    };
    this.#signal = options.signal;
  }

  async run(arguments_: readonly string[]): Promise<number> {
    const configuration = this.configuration.clone({ additionalLayers: ['hdfs'] });
    let pool: FileSystemPool | undefined;
    let code = 0;
    try {
      const args = parseGenericOptions(arguments_, configuration);
      const command = args.shift();
      if (command === undefined || isHelpOption(command)) {
        const names = args.length === 0 ? Object.keys(usage) : args.map((name) => name.startsWith('-') ? name : '-' + name);
        for (const name of names) {
          if (!Object.hasOwn(usage, name)) throw new ShellUsageError('Unknown command: ' + name);
          await writeOutput(this.#io.stdout, 'Usage: hadoop-cacheadmin ' + name + ' ' + usage[name] + '\n');
        }
        return command === undefined ? 2 : 0;
      }
      if (!Object.hasOwn(usage, command)) throw new ShellUsageError('Unknown command: ' + command);
      pool = new FileSystemPool(configuration);
      const context = new CommandContext(command, pool, this.#io, this.#signal);
      await this.execute(context, args);
      code = context.exitCode;
    } catch (error) {
      await writeOutput(this.#io.stderr, 'hadoop-cacheadmin: ' + (error instanceof Error ? error.message : String(error)) + '\n');
      code = error instanceof ShellUsageError ? 2 : 1;
    } finally {
      if (pool !== undefined) {
        try { await pool.close(); }
        catch (error) {
          await writeOutput(this.#io.stderr, 'hadoop-cacheadmin: ' + (error instanceof Error ? error.message : String(error)) + '\n');
          if (code === 0) code = 1;
        }
      }
    }
    return code;
  }

  private async execute(context: CommandContext, args: readonly string[]): Promise<void> {
    const fsFor = (path = '/'): HdfsFileSystem => {
      const fs = context.pool.location(path).fs;
      if (!(fs instanceof HdfsFileSystem)) throw new ShellUsageError('Cache administration requires an HDFS filesystem');
      return fs;
    };
    const required = (values: ReadonlyMap<string, string>, key: string): string => {
      const value = values.get(key);
      if (value === undefined || value.length === 0) throw new ShellUsageError('Specify -' + key);
      return value;
    };
    switch (context.command) {
      case '-addDirective':
      case '-modifyDirective': {
        const { flags, values, args: positional } = parseOptions(args, ['force'], ['id', 'path', 'pool', 'replication', 'ttl']);
        requireArgs(positional, 0, 0);
        const path = values.get('path');
        const id = values.get('id');
        const replication = values.get('replication');
        const ttl = values.get('ttl');
        if (context.command === '-addDirective' && (id !== undefined || path === undefined || !values.has('pool'))) {
          throw new ShellUsageError('Adding a directive requires -path and -pool');
        }
        if (context.command === '-modifyDirective' && (id === undefined
          || !['path', 'pool', 'replication', 'ttl'].some((key) => values.has(key)))) {
          throw new ShellUsageError('Modifying a directive requires -id and a change');
        }
        const info: HdfsCacheDirectiveInfo = {
          ...(id === undefined ? {} : { id: parsePositiveId(id) }),
          ...(path === undefined ? {} : { path }),
          ...(values.has('pool') ? { pool: required(values, 'pool') } : {}),
          ...(replication === undefined ? {} : { replication: parseShort(replication) }),
          ...(ttl === undefined ? {} : { expiration: { millis: parseCacheTime(ttl), relative: true } }),
        };
        const fs = fsFor(context.command === '-addDirective' ? path : undefined);
        if (context.command === '-addDirective') {
          const added = await fs.addCacheDirective(info, flags.has('force'));
          await context.print('Added cache directive ' + added + '\n');
        } else {
          await fs.modifyCacheDirective(info, flags.has('force'));
          await context.print('Modified cache directive ' + info.id + '\n');
        }
        return;
      }
      case '-removeDirective': {
        requireArgs(args, 1, 1);
        const id = parsePositiveId(args[0]!);
        await fsFor().removeCacheDirective(id);
        await context.print('Removed cache directive ' + id + '\n');
        return;
      }
      case '-removeDirectives': {
        const { values, args: positional } = parseOptions(args, [], ['path']);
        requireArgs(positional, 0, 0);
        const path = required(values, 'path');
        const fs = fsFor(path);
        const ids: bigint[] = [];
        let previous = 0n, more = true;
        while (more) {
          const page = await fs.listCacheDirectives({ path }, previous);
          for (const entry of page.entries) if (entry.info.id !== undefined) ids.push(entry.info.id);
          more = page.hasMore;
          const next = page.entries.at(-1)?.info.id;
          if (more && (next === undefined || next <= previous)) throw new Error('Cache directive listing did not advance');
          if (next !== undefined) previous = next;
        }
        for (const id of ids) {
          await fs.removeCacheDirective(id);
          await context.print('Removed cache directive ' + id + '\n');
        }
        return;
      }
      case '-listDirectives': {
        const { flags, values, args: positional } = parseOptions(args, ['stats'], ['path', 'pool', 'id']);
        requireArgs(positional, 0, 0);
        const path = values.get('path'), pool = values.get('pool'), id = values.get('id');
        const filter: HdfsCacheDirectiveInfo = {
          ...(path === undefined ? {} : { path }), ...(pool === undefined ? {} : { pool }),
          ...(id === undefined ? {} : { id: parsePositiveId(id) }),
        };
        const rows: string[][] = [];
        let previous = 0n, more = true;
        while (more) {
          const page = await fsFor().listCacheDirectives(filter, previous);
          for (const { info, stats } of page.entries) {
            rows.push([
              String(info.id ?? ''), info.pool ?? '', String(info.replication ?? ''),
              formatExpiry(info.expiration?.millis), info.path ?? '',
              ...(flags.has('stats') ? [stats.bytesNeeded, stats.bytesCached, stats.filesNeeded, stats.filesCached].map(String) : []),
            ]);
          }
          more = page.hasMore;
          const next = page.entries.at(-1)?.info.id;
          if (more && (next === undefined || next <= previous)) throw new Error('Cache directive listing did not advance');
          if (next !== undefined) previous = next;
        }
        await context.print('Found ' + rows.length + ' entr' + (rows.length === 1 ? 'y' : 'ies') + '\n');
        if (rows.length > 0) {
          await context.print(['ID', 'POOL', 'REPL', 'EXPIRY', 'PATH',
            ...(flags.has('stats') ? ['BYTES_NEEDED', 'BYTES_CACHED', 'FILES_NEEDED', 'FILES_CACHED'] : [])].join('\t') + '\n');
          for (const row of rows) await context.print(row.join('\t') + '\n');
        }
        return;
      }
      case '-addPool':
      case '-modifyPool': {
        const { values, args: positional } = parseOptions(args, [], ['owner', 'group', 'mode', 'limit', 'defaultReplication', 'maxTtl']);
        requireArgs(positional, 1, 1);
        const name = positional[0]!;
        const mode = values.get('mode'), limit = values.get('limit'), replication = values.get('defaultReplication'), ttl = values.get('maxTtl');
        const info: HdfsCachePoolInfo = {
          poolName: name, ...(values.has('owner') ? { ownerName: required(values, 'owner') } : {}),
          ...(values.has('group') ? { groupName: required(values, 'group') } : {}),
          ...(mode === undefined ? {} : { mode: parseMode(mode) }),
          ...(limit === undefined ? {} : { limit: limit.toLowerCase() === 'unlimited' ? HDFS_CACHE_UNLIMITED : parseUnsigned(limit, 'limit') }),
          ...(replication === undefined ? {} : { defaultReplication: parseShort(replication) }),
          ...(ttl === undefined ? {} : { maxRelativeExpiryMs: parseCacheTime(ttl) }),
        };
        if (context.command === '-addPool') await fsFor().addCachePool(info);
        else await fsFor().modifyCachePool(info);
        await context.print((context.command === '-addPool' ? 'Successfully added cache pool ' : 'Successfully modified cache pool ') + name + '\n');
        return;
      }
      case '-removePool':
        requireArgs(args, 1, 1);
        await fsFor().removeCachePool(args[0]!);
        await context.print('Successfully removed cache pool ' + args[0] + '\n');
        return;
      case '-listPools': {
        const { flags, args: positional } = parseOptions(args, ['stats']);
        requireArgs(positional, 0, 1);
        const rows: string[][] = [];
        let previous = '', more = true;
        while (more) {
          const page = await fsFor().listCachePools(previous);
          for (const { info, stats } of page.entries) {
            if (positional.length > 0 && info.poolName !== positional[0]) continue;
            rows.push([
              info.poolName, info.ownerName ?? '', info.groupName ?? '', info.mode?.toString(8) ?? '',
              info.limit === HDFS_CACHE_UNLIMITED ? 'unlimited' : String(info.limit ?? ''),
              info.maxRelativeExpiryMs === HDFS_CACHE_MAX_RELATIVE_EXPIRY_MS ? 'never' : String(info.maxRelativeExpiryMs ?? ''),
              String(info.defaultReplication ?? ''),
              ...(flags.has('stats') ? [stats.bytesNeeded, stats.bytesCached, stats.bytesOverlimit, stats.filesNeeded, stats.filesCached].map(String) : []),
            ]);
          }
          more = page.hasMore;
          const next = page.entries.at(-1)?.info.poolName;
          if (more && (next === undefined || next <= previous)) throw new Error('Cache pool listing did not advance');
          if (next !== undefined) previous = next;
        }
        await context.print('Found ' + rows.length + ' entr' + (rows.length === 1 ? 'y' : 'ies') + '\n');
        if (rows.length > 0) {
          await context.print(['NAME', 'OWNER', 'GROUP', 'MODE', 'LIMIT', 'MAXTTL', 'DEFAULT_REPLICATION',
            ...(flags.has('stats') ? ['BYTES_NEEDED', 'BYTES_CACHED', 'BYTES_OVERLIMIT', 'FILES_NEEDED', 'FILES_CACHED'] : [])].join('\t') + '\n');
          for (const row of rows) await context.print(row.join('\t') + '\n');
        }
        return;
      }
    }
  }
}

function parseUnsigned(value: string, label: string): bigint {
  if (!/^\d+$/.test(value)) throw new ShellUsageError('Invalid ' + label + ': ' + value);
  const number = BigInt(value);
  if (number > HDFS_CACHE_UNLIMITED) throw new ShellUsageError('Invalid ' + label + ': ' + value);
  return number;
}

function parsePositiveId(value: string): bigint {
  const id = parseUnsigned(value, 'directive ID');
  if (id === 0n) throw new ShellUsageError('Directive IDs must be positive');
  return id;
}

function parseShort(value: string): number {
  const number = parseUnsigned(value, 'replication');
  if (number > 0x7fffn) throw new ShellUsageError('Replication is too large');
  return Number(number);
}

function parseMode(value: string): number {
  if (!/^[0-7]{1,4}$/.test(value)) throw new ShellUsageError('Invalid cache pool mode: ' + value);
  return Number.parseInt(value, 8);
}

function parseCacheTime(value: string): bigint {
  if (value.toLowerCase() === 'never') return HDFS_CACHE_MAX_RELATIVE_EXPIRY_MS;
  const match = /^(\d+)([smhd])$/.exec(value);
  if (match === null) throw new ShellUsageError('Invalid cache time: ' + value);
  const units: Readonly<Record<string, bigint>> = { s: 1000n, m: 60_000n, h: 3_600_000n, d: 86_400_000n };
  const millis = BigInt(match[1]!) * units[match[2]!]!;
  if (millis > HDFS_CACHE_MAX_RELATIVE_EXPIRY_MS) throw new ShellUsageError('Cache time is too large');
  return millis;
}

function formatExpiry(millis: bigint | undefined): string {
  if (millis === undefined) return '';
  if (millis > HDFS_CACHE_MAX_RELATIVE_EXPIRY_MS / 2n) return 'never';
  const date = new Date(Number(millis));
  return Number.isNaN(date.getTime()) ? String(millis) : date.toISOString();
}
