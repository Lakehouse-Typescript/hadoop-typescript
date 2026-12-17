import {
  aclEntryKey, AclEntryScope, AclEntryType, compareAclEntries, createMinimalAcl, formatAclEntry,
  parseAclSpec, validateXAttrName, XAttrNamespace, type AclEntry, type FileStatus, type FileSystem,
  type Path, type XAttr, type XAttrName,
} from '../common/fs/index.js';
import { HdfsStorageType } from '../hdfs/protocol/block-locations.js';
import { childPath, parseOptions, requireArgs, ShellUsageError } from './common.js';
import { displayPath, walk } from './command-context.js';
import type { ShellCommand } from './commands.js';

const getfacl: ShellCommand = {
  usage: '[-R] path',
  description: 'Print access and default ACLs.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['R']);
    requireArgs(paths, 1, 1);
    const visit = async (fs: FileSystem, path: Path, status: FileStatus, original: string): Promise<void> => {
      const permission = status.getPermission().toShort();
      const feature = status.hasAcl() ? (await fs.getAclStatus(path)).entries : [];
      const entries = new Map<string, AclEntry>(createMinimalAcl(permission).map((entry) => [aclEntryKey(entry), entry]));
      const access = feature.filter((entry) => entry.scope === AclEntryScope.ACCESS);
      const hasFullAccess = access.some((entry) => entry.type === AclEntryType.USER && entry.name === undefined)
        && access.some((entry) => entry.type === AclEntryType.OTHER);
      if (access.length > 0 && !hasFullAccess) {
        const mask: AclEntry = { scope: AclEntryScope.ACCESS, type: AclEntryType.MASK, permission: (permission >> 3) & 7 };
        entries.set(aclEntryKey(mask), mask);
      }
      for (const entry of feature) entries.set(aclEntryKey(entry), entry);
      const ordered = [...entries.values()].sort(compareAclEntries);
      const defaultMask = ordered.find((entry) => entry.scope === AclEntryScope.DEFAULT && entry.type === AclEntryType.MASK)?.permission;
      let output = '# file: ' + displayPath(path, original) + '\n# owner: ' + status.getOwner()
        + '\n# group: ' + status.getGroup() + '\n';
      if ((permission & 0o1000) !== 0) output += '# flags: --' + ((permission & 1) !== 0 ? 't' : 'T') + '\n';
      for (const entry of ordered) {
        const mask = entry.scope === AclEntryScope.ACCESS ? (permission >> 3) & 7 : defaultMask;
        const masked = entry.name !== undefined || entry.type === AclEntryType.GROUP;
        const effective = entry.permission === undefined || mask === undefined ? entry.permission : entry.permission & mask;
        output += formatAclEntry(entry);
        if (masked && effective !== entry.permission && effective !== undefined) output += '\t#effective:' + permissionText(effective);
        output += '\n';
      }
      await context.print(output + '\n');
      if (flags.has('R') && status.isDirectory()) {
        for (const child of await fs.listStatus(path)) {
          const location = childPath(path, child.getPath().getName());
          const link = await fs.getFileLinkStatus(location);
          if (!link.isSymlink()) await visit(fs, location, link, original);
        }
      }
    };
    await context.forPaths(paths, async ({ fs, path }, original) => visit(fs, path, await fs.getFileStatus(path), original));
  },
};

const setfacl: ShellCommand = {
  usage: '[-R] {-b | -k | -m spec | -x spec | --set spec} path',
  description: 'Modify, remove or replace ACL entries.',
  async run(context, args) {
    const { flags, args: paths } = parseOptions(args, ['R', 'b', 'k', 'm', 'x', '-set']);
    const actions = ['b', 'k', 'm', 'x', '-set'].filter((flag) => flags.has(flag));
    if (actions.length !== 1) throw new ShellUsageError('Choose one of -b, -k, -m, -x or --set');
    const action = actions[0]!;
    const needsSpec = action === 'm' || action === 'x' || action === '-set';
    requireArgs(paths, needsSpec ? 2 : 1, needsSpec ? 2 : 1);
    let entries: AclEntry[] = [];
    if (needsSpec) {
      try { entries = parseAclSpec(paths[0]!, action !== 'x'); }
      catch (error) { throw new ShellUsageError(error instanceof Error ? error.message : String(error)); }
      if (entries.length === 0) throw new ShellUsageError('ACL specification is empty');
    }
    const path = paths.at(-1)!;
    await context.forPaths([path], async ({ fs, path: root, status }) => {
      const rootStatus = status.isSymlink() ? await fs.getFileStatus(root) : status;
      await walk(fs, root, rootStatus, flags.has('R'), async (current, info) => {
        if (info.isSymlink()) return;
        const selected = flags.has('R') && !info.isDirectory()
          ? entries.filter((entry) => entry.scope === AclEntryScope.ACCESS) : entries;
        switch (action) {
          case 'b': await fs.removeAcl(current); return;
          case 'k': await fs.removeDefaultAcl(current); return;
          case 'm': if (selected.length > 0) await fs.modifyAclEntries(current, selected); return;
          case 'x': if (selected.length > 0) await fs.removeAclEntries(current, selected); return;
          case '-set': if (selected.length > 0) await fs.setAcl(current, selected); return;
          default: throw new ShellUsageError('Unknown ACL action');
        }
      });
    });
  },
};

function permissionText(permission: number): string {
  return (permission & 4 ? 'r' : '-') + (permission & 2 ? 'w' : '-') + (permission & 1 ? 'x' : '-');
}

const getfattr: ShellCommand = {
  usage: '[-R] {-n name | -d} [-e text|hex|base64] path',
  description: 'Print extended attributes.',
  async run(context, args) {
    const { flags, values, args: paths } = parseOptions(args, ['R', 'd'], ['n', 'e']);
    requireArgs(paths, 1, 1);
    const name = values.get('n');
    if (flags.has('d') === (name !== undefined)) throw new ShellUsageError('Choose -n name or -d');
    const selected = name === undefined ? undefined : parseXAttrName(name);
    const encoding = (values.get('e') ?? 'text').toLowerCase();
    if (!['text', 'hex', 'base64'].includes(encoding)) throw new ShellUsageError('Invalid encoding: ' + encoding);
    await context.forPaths(paths, async ({ fs, path, status }, original) => {
      const root = status.isSymlink() ? await fs.getFileStatus(path) : status;
      const visit = async (current: Path, info: FileStatus): Promise<void> => {
        await context.print('# file: ' + displayPath(current, original) + '\n');
        const attributes = await fs.getXAttrs(current, selected === undefined ? undefined : [selected]);
        for (const attribute of attributes) {
          const key = attribute.namespace + '.' + attribute.name;
          const data = attribute.value;
          await context.print(key + (data === undefined || data.length === 0 ? '' : '=' + encodeXAttr(data, encoding)) + '\n');
        }
        if (flags.has('R') && info.isDirectory()) {
          for (const child of await fs.listStatus(current)) {
            const location = childPath(current, child.getPath().getName());
            const link = await fs.getFileLinkStatus(location);
            if (!link.isSymlink()) await visit(location, link);
          }
        }
      };
      await visit(path, root);
    });
  },
};

const setfattr: ShellCommand = {
  usage: '{-n name [-v value] | -x name} path',
  description: 'Set or remove an extended attribute.',
  async run(context, args) {
    const { values, args: paths } = parseOptions(args, [], ['n', 'v', 'x']);
    requireArgs(paths, 1, 1);
    const name = values.get('n');
    const remove = values.get('x');
    if ((name === undefined) === (remove === undefined) || (remove !== undefined && values.has('v'))) {
      throw new ShellUsageError('Choose -n name [-v value] or -x name');
    }
    const key = parseXAttrName((name ?? remove)!);
    const value = values.get('v');
    const attribute: XAttr = { ...key, ...(value === undefined ? {} : { value: decodeXAttr(value) }) };
    await context.forPaths(paths, async ({ fs, path }) => {
      if (remove !== undefined) await fs.removeXAttr(path, key);
      else await fs.setXAttr(path, attribute);
    });
  },
};

function parseXAttrName(value: string): XAttrName {
  const separator = value.indexOf('.');
  const namespace = value.slice(0, separator).toLowerCase() as XAttrNamespace;
  if (separator < 1) throw new ShellUsageError('Expected namespace.name: ' + value);
  try { return validateXAttrName({ namespace, name: value.slice(separator + 1) }); }
  catch (error) { throw new ShellUsageError(error instanceof Error ? error.message : String(error)); }
}

function decodeXAttr(value: string): Buffer {
  if (value.length >= 2 && value.startsWith('"') && value.endsWith('"')) return Buffer.from(value.slice(1, -1), 'utf8');
  if (/^0x/i.test(value)) {
    const hex = value.slice(2);
    if (hex.length % 2 !== 0 || !/^[\da-f]*$/i.test(hex)) throw new ShellUsageError('Invalid hexadecimal value');
    return Buffer.from(hex, 'hex');
  }
  if (/^0s/i.test(value)) {
    const base64 = value.slice(2);
    if (!/^[A-Za-z0-9+/]*={0,2}$/.test(base64) || base64.length % 4 === 1
      || (base64.includes('=') && base64.length % 4 !== 0)) throw new ShellUsageError('Invalid base64 value');
    return Buffer.from(base64, 'base64');
  }
  return Buffer.from(value, 'utf8');
}

function encodeXAttr(value: Buffer, encoding: string): string {
  if (encoding === 'hex') return '0x' + value.toString('hex');
  if (encoding === 'base64') return '0s' + value.toString('base64');
  return '"' + value.toString('utf8') + '"';
}

const snapshot: ShellCommand = {
  usage: 'directory [name]',
  description: 'Create a snapshot.',
  async run(context, args) {
    requireArgs(args, context.command === '-renameSnapshot' ? 3 : context.command === '-deleteSnapshot' ? 2 : 1,
      context.command === '-renameSnapshot' ? 3
        : context.command === '-createSnapshot' || context.command === '-deleteSnapshot' ? 2 : 1);
    const entries = await context.pool.expand(args[0]!);
    if (entries.length !== 1) throw new ShellUsageError('Expected one snapshot directory');
    const { fs, path } = entries[0]!;
    if (!(await fs.getFileStatus(path)).isDirectory()) throw new ShellUsageError('Snapshot path must be a directory');
    switch (context.command) {
      case '-createSnapshot': {
        const created = await fs.createSnapshot(path, args[1]);
        await context.print('Created snapshot ' + created + '\n');
        return;
      }
      case '-deleteSnapshot':
        await fs.deleteSnapshot(path, args[1]!);
        await context.print('Deleted snapshot ' + args[1] + ' under ' + path + '\n');
        return;
      case '-renameSnapshot':
        await fs.renameSnapshot(path, args[1]!, args[2]!);
        await context.print('Renamed snapshot ' + args[1] + ' to ' + args[2] + ' under ' + path + '\n');
        return;
      case '-allowSnapshot': await fs.allowSnapshot(path); return;
      case '-disallowSnapshot': await fs.disallowSnapshot(path); return;
      default: throw new ShellUsageError('Unknown snapshot action');
    }
  },
};

const snapshotDiff: ShellCommand = {
  usage: 'directory from-snapshot to-snapshot',
  description: 'Show changes between snapshots or the current directory.',
  async run(context, args) {
    requireArgs(args, 3, 3);
    const entries = await context.pool.expand(args[0]!);
    if (entries.length !== 1) throw new ShellUsageError('Expected one snapshot directory');
    const { fs, path } = entries[0]!;
    const snapshotName = (value: string): string => value === '.' ? ''
      : value.replace(/^\/?\.snapshot\//, '');
    const report = await fs.getSnapshotDiffReport(path, snapshotName(args[1]!), snapshotName(args[2]!));
    const describe = (name: string): string => name.length === 0 ? 'current directory' : 'snapshot ' + name;
    const display = (name: Buffer): string => name.length === 0 ? '.' : './' + name.toString('utf8');
    const labels = { CREATE: '+', MODIFY: 'M', DELETE: '-', RENAME: 'R' } as const;
    let output = 'Difference between ' + describe(report.fromSnapshot) + ' and ' + describe(report.toSnapshot)
      + ' under directory ' + report.snapshotRoot + ':\n';
    for (const entry of report.entries) {
      output += labels[entry.type] + '\t' + display(entry.sourcePath);
      if (entry.type === 'RENAME' && entry.targetPath !== undefined) output += ' -> ' + display(entry.targetPath);
      output += '\n';
    }
    await context.print(output);
  },
};

const storagePolicy: ShellCommand = {
  usage: 'path [policy]',
  description: 'Show or change a filesystem storage policy.',
  async run(context, args) {
    if (context.command === '-listStoragePolicies') {
      requireArgs(args, 0, 0);
      const { fs } = context.pool.location('/');
      for (const policy of await fs.getAllStoragePolicies()) await context.print(formatStoragePolicy(policy) + '\n');
      return;
    }
    const set = context.command === '-setStoragePolicy';
    requireArgs(args, set ? 2 : 1, set ? 2 : 1);
    await context.forPaths([args[0]!], async ({ fs, path }, original) => {
      if (set) await fs.setStoragePolicy(path, args[1]!);
      else if (context.command === '-unsetStoragePolicy') await fs.unsetStoragePolicy(path);
      else if (context.command === '-satisfyStoragePolicy') await fs.satisfyStoragePolicy(path);
      else await context.print(displayPath(path, original) + ': ' + formatStoragePolicy(await fs.getStoragePolicy(path)) + '\n');
    });
  },
};

function formatStoragePolicy(policy: Awaited<ReturnType<FileSystem['getStoragePolicy']>>): string {
  const names = (types: readonly number[]): string => types.map((type) => HdfsStorageType[type] ?? String(type)).join(', ');
  return 'BlockStoragePolicy{' + policy.name + ':' + policy.id + ', storageTypes=[' + names(policy.storageTypes)
    + '], creationFallbacks=[' + names(policy.creationFallbacks) + '], replicationFallbacks=['
    + names(policy.replicationFallbacks) + ']}';
}

export const adminCommands: ReadonlyMap<string, ShellCommand> = new Map([
  ['-getfacl', getfacl], ['-setfacl', setfacl], ['-getfattr', getfattr], ['-setfattr', setfattr],
  ['-createSnapshot', snapshot],
  ['-deleteSnapshot', { ...snapshot, usage: 'directory name', description: 'Delete a snapshot.' }],
  ['-renameSnapshot', { ...snapshot, usage: 'directory old-name new-name', description: 'Rename a snapshot.' }],
  ['-allowSnapshot', { ...snapshot, usage: 'directory', description: 'Enable snapshots on a directory.' }],
  ['-disallowSnapshot', { ...snapshot, usage: 'directory', description: 'Disable snapshots on a directory.' }],
  ['-snapshotDiff', snapshotDiff],
  ['-setStoragePolicy', { ...storagePolicy, usage: 'path policy', description: 'Set a storage policy.' }],
  ['-unsetStoragePolicy', { ...storagePolicy, usage: 'path', description: 'Unset a storage policy.' }],
  ['-satisfyStoragePolicy', { ...storagePolicy, usage: 'path', description: 'Schedule storage policy moves.' }],
  ['-getStoragePolicy', { ...storagePolicy, usage: 'path', description: 'Show a storage policy.' }],
  ['-listStoragePolicies', { ...storagePolicy, usage: '', description: 'List available storage policies.' }],
]);
