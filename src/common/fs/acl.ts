import { IllegalArgumentException } from './errors.js';

export enum AclEntryScope {
  ACCESS = 'ACCESS',
  DEFAULT = 'DEFAULT',
}

export enum AclEntryType {
  USER = 'USER',
  GROUP = 'GROUP',
  MASK = 'MASK',
  OTHER = 'OTHER',
}

export interface AclEntry {
  readonly scope: AclEntryScope;
  readonly type: AclEntryType;
  readonly permission?: number;
  readonly name?: string;
}

export interface AclStatus {
  readonly owner: string;
  readonly group: string;
  readonly stickyBit: boolean;
  readonly entries: readonly AclEntry[];
  readonly permission?: number;
}

const scopeOrder: Readonly<Record<AclEntryScope, number>> = {
  [AclEntryScope.ACCESS]: 0,
  [AclEntryScope.DEFAULT]: 1,
};

const typeOrder: Readonly<Record<AclEntryType, number>> = {
  [AclEntryType.USER]: 0,
  [AclEntryType.GROUP]: 1,
  [AclEntryType.MASK]: 2,
  [AclEntryType.OTHER]: 3,
};

export function parseAclEntry(specification: string, includePermission = true): AclEntry {
  const parts = specification.trim().split(':');
  let scope = AclEntryScope.ACCESS;
  if (parts[0]?.toLowerCase() === 'default') {
    scope = AclEntryScope.DEFAULT;
    parts.shift();
  }
  const expectedLength = includePermission ? 3 : 2;
  if (parts.length !== expectedLength) {
    throw new IllegalArgumentException(`Invalid ACL entry: ${specification}`);
  }
  const typeValue = parts[0]?.toUpperCase();
  if (!Object.values(AclEntryType).includes(typeValue as AclEntryType)) {
    throw new IllegalArgumentException(`Invalid ACL entry type: ${parts[0] ?? ''}`);
  }
  const type = typeValue as AclEntryType;
  const name = parts[1] || undefined;
  if (name?.includes('\0') || (name !== undefined && type !== AclEntryType.USER && type !== AclEntryType.GROUP)) {
    throw new IllegalArgumentException(`Invalid ACL entry name: ${name ?? ''}`);
  }
  if (!includePermission) return { scope, type, ...(name === undefined ? {} : { name }) };
  return {
    scope,
    type,
    permission: parsePermission(parts[2] ?? '', specification),
    ...(name === undefined ? {} : { name }),
  };
}

export function parseAclSpec(specification: string, includePermission = true): AclEntry[] {
  if (specification.trim().length === 0) return [];
  return specification.split(',').map((part) => {
    if (part.trim().length === 0) throw new IllegalArgumentException('ACL spec contains an empty entry');
    return parseAclEntry(part, includePermission);
  });
}

export function formatAclEntry(entry: AclEntry): string {
  const prefix = entry.scope === AclEntryScope.DEFAULT ? 'default:' : '';
  const type = entry.type.toLowerCase();
  const name = entry.name ?? '';
  return entry.permission === undefined
    ? `${prefix}${type}:${name}`
    : `${prefix}${type}:${name}:${formatPermission(entry.permission)}`;
}

export function compareAclEntries(left: AclEntry, right: AclEntry): number {
  const leftName = left.name ?? '';
  const rightName = right.name ?? '';
  return scopeOrder[left.scope] - scopeOrder[right.scope]
    || typeOrder[left.type] - typeOrder[right.type]
    || (leftName < rightName ? -1 : leftName > rightName ? 1 : 0);
}

export function aclEntryKey(entry: AclEntry): string {
  return `${entry.scope}\0${entry.type}\0${entry.name ?? ''}`;
}

export function validateAclEntries(
  entries: readonly AclEntry[],
  requireBaseEntries = true,
  requirePermissions = true,
): AclEntry[] {
  const sorted = entries.map((entry) => {
    if (!Object.values(AclEntryScope).includes(entry.scope)
      || !Object.values(AclEntryType).includes(entry.type)
      || (entry.permission !== undefined && (!Number.isInteger(entry.permission) || entry.permission < 0 || entry.permission > 7))
      || (entry.name !== undefined && (entry.name.length === 0 || entry.name.includes('\0')))
      || (entry.name !== undefined && entry.type !== AclEntryType.USER && entry.type !== AclEntryType.GROUP)) {
      throw new IllegalArgumentException('Invalid ACL entry');
    }
    if (requirePermissions && entry.permission === undefined) {
      throw new IllegalArgumentException('ACL entry is missing its permission');
    }
    return { ...entry };
  }).sort(compareAclEntries);
  const keys = new Set<string>();
  const counts = new Map<AclEntryScope, number>();
  for (const entry of sorted) {
    const key = aclEntryKey(entry);
    if (keys.has(key)) throw new IllegalArgumentException('Invalid ACL: multiple entries have the same scope, type, and name');
    keys.add(key);
    const count = (counts.get(entry.scope) ?? 0) + 1;
    counts.set(entry.scope, count);
    if (count > 32) throw new IllegalArgumentException(`Invalid ACL: ${entry.scope.toLowerCase()} scope exceeds 32 entries`);
  }
  if (requireBaseEntries) {
    for (const scope of [AclEntryScope.ACCESS, ...(sorted.some((entry) => entry.scope === AclEntryScope.DEFAULT) ? [AclEntryScope.DEFAULT] : [])]) {
      for (const type of [AclEntryType.USER, AclEntryType.GROUP, AclEntryType.OTHER]) {
        if (!keys.has(aclEntryKey({ scope, type }))) {
          throw new IllegalArgumentException(`Invalid ACL: ${scope.toLowerCase()} user, group, and other entries are required`);
        }
      }
    }
  }
  return sorted;
}

export function createMinimalAcl(permission: number): AclEntry[] {
  return [
    { scope: AclEntryScope.ACCESS, type: AclEntryType.USER, permission: (permission >> 6) & 7 },
    { scope: AclEntryScope.ACCESS, type: AclEntryType.GROUP, permission: (permission >> 3) & 7 },
    { scope: AclEntryScope.ACCESS, type: AclEntryType.OTHER, permission: permission & 7 },
  ];
}

export function isMinimalAcl(entries: readonly AclEntry[]): boolean {
  return entries.length === 3
    && entries.every((entry) => entry.scope === AclEntryScope.ACCESS && entry.name === undefined)
    && new Set(entries.map((entry) => entry.type)).size === 3
    && entries.some((entry) => entry.type === AclEntryType.USER)
    && entries.some((entry) => entry.type === AclEntryType.GROUP)
    && entries.some((entry) => entry.type === AclEntryType.OTHER);
}

export function replaceAclEntries(existing: readonly AclEntry[], specification: readonly AclEntry[]): AclEntry[] {
  const incoming = validateAclEntries(specification, false);
  if (incoming.length === 0) return [...existing];
  const replacedScopes = new Set(incoming.map((entry) => entry.scope));
  const result = existing.filter((entry) => !replacedScopes.has(entry.scope));
  result.push(...incoming);
  return completeAcl(result, incoming);
}

export function modifyAclEntries(existing: readonly AclEntry[], specification: readonly AclEntry[]): AclEntry[] {
  const incoming = validateAclEntries(specification, false);
  const byKey = new Map(existing.map((entry) => [aclEntryKey(entry), entry]));
  for (const entry of incoming) byKey.set(aclEntryKey(entry), entry);
  return completeAcl([...byKey.values()], incoming);
}

export function removeAclEntries(existing: readonly AclEntry[], specification: readonly AclEntry[]): AclEntry[] {
  const incoming = validateAclEntries(specification, false, false);
  const removedKeys = new Set(incoming.map(aclEntryKey));
  return completeAcl(existing.filter((entry) => !removedKeys.has(aclEntryKey(entry))), incoming, removedKeys);
}

export function removeDefaultAclEntries(existing: readonly AclEntry[]): AclEntry[] {
  return validateAclEntries(existing.filter((entry) => entry.scope === AclEntryScope.ACCESS));
}

export function removeExtendedAcl(existing: readonly AclEntry[]): AclEntry[] {
  const access = existing.filter((entry) => entry.scope === AclEntryScope.ACCESS);
  const defaultEntries = existing.filter((entry) => entry.scope === AclEntryScope.DEFAULT);
  const base = [AclEntryType.USER, AclEntryType.GROUP, AclEntryType.OTHER].map((type) => {
    const entry = access.find((candidate) => candidate.type === type && candidate.name === undefined);
    if (entry === undefined) throw new IllegalArgumentException(`Invalid ACL: missing ${type.toLowerCase()} entry`);
    return { ...entry };
  });
  if (defaultEntries.length === 0) return validateAclEntries(base);
  return validateAclEntries(base);
}

export function aclPermissionsToMode(entries: readonly AclEntry[], existingMode: number): number {
  const access = entries.filter((entry) => entry.scope === AclEntryScope.ACCESS);
  const owner = access.find((entry) => entry.type === AclEntryType.USER && entry.name === undefined);
  const group = access.find((entry) => entry.type === AclEntryType.GROUP && entry.name === undefined);
  const mask = access.find((entry) => entry.type === AclEntryType.MASK);
  const other = access.find((entry) => entry.type === AclEntryType.OTHER);
  if (owner?.permission === undefined || group?.permission === undefined || other?.permission === undefined) {
    throw new IllegalArgumentException('Invalid ACL: access user, group, and other entries are required');
  }
  const hasExtendedAccess = access.some((entry) => entry.name !== undefined) || mask !== undefined;
  return (existingMode & 0o7000)
    | (owner.permission << 6)
    | ((hasExtendedAccess ? mask?.permission : group.permission)! << 3)
    | other.permission;
}

function completeAcl(entries: readonly AclEntry[], changedEntries: readonly AclEntry[], removedKeys = new Set<string>()): AclEntry[] {
  let result = entries.map((entry) => ({ ...entry }));
  const defaults = result.filter((entry) => entry.scope === AclEntryScope.DEFAULT);
  if (defaults.length > 0) {
    for (const type of [AclEntryType.USER, AclEntryType.GROUP, AclEntryType.OTHER]) {
      if (defaults.some((entry) => entry.type === type && entry.name === undefined)) continue;
      const access = result.find((entry) => entry.scope === AclEntryScope.ACCESS && entry.type === type && entry.name === undefined);
      if (access?.permission !== undefined) result.push({ scope: AclEntryScope.DEFAULT, type, permission: access.permission });
    }
  }
  const changedScopes = new Set(changedEntries.map((entry) => entry.scope));
  const suppliedMasks = new Set(changedEntries
    .filter((entry) => entry.type === AclEntryType.MASK)
    .map((entry) => entry.scope));
  for (const scope of [AclEntryScope.ACCESS, AclEntryScope.DEFAULT]) {
    const scoped = result.filter((entry) => entry.scope === scope);
    if (scoped.length === 0) continue;
    const named = scoped.some((entry) => entry.name !== undefined);
    const group = scoped.find((entry) => entry.type === AclEntryType.GROUP && entry.name === undefined);
    const maskIndex = result.findIndex((entry) => entry.scope === scope && entry.type === AclEntryType.MASK);
    const maskRemoved = removedKeys.has(aclEntryKey({ scope, type: AclEntryType.MASK }));
    if (named && maskRemoved) throw new IllegalArgumentException('Invalid ACL: mask is required and cannot be deleted');
    if (suppliedMasks.has(scope)) continue;
    if (named || (maskIndex >= 0 && changedScopes.has(scope))) {
      if (group?.permission === undefined) throw new IllegalArgumentException('Invalid ACL: group entry is required to calculate a mask');
      const union = scoped.reduce((permissions, entry) => (
        entry.type === AclEntryType.GROUP || entry.name !== undefined
          ? permissions | (entry.permission ?? 0)
          : permissions
      ), 0);
      const replacement: AclEntry = { scope, type: AclEntryType.MASK, permission: union };
      if (maskIndex >= 0) result[maskIndex] = replacement;
      else result.push(replacement);
    }
  }
  return validateAclEntries(result);
}

function parsePermission(value: string, specification: string): number {
  if (!/^[r-][w-][x-]$/.test(value)) throw new IllegalArgumentException(`Invalid ACL permission in ${specification}`);
  return (value[0] === 'r' ? 4 : 0) | (value[1] === 'w' ? 2 : 0) | (value[2] === 'x' ? 1 : 0);
}

function formatPermission(permission: number): string {
  if (!Number.isInteger(permission) || permission < 0 || permission > 7) throw new IllegalArgumentException(`Invalid ACL permission: ${permission}`);
  return `${permission & 4 ? 'r' : '-'}${permission & 2 ? 'w' : '-'}${permission & 1 ? 'x' : '-'}`;
}
