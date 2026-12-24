import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { Configuration } from '../config/configuration.js';
import { IOException } from '../io/errors.js';

export type UserGroupResolver = ((user: string) => readonly string[] | Promise<readonly string[]>) & {
  readonly refresh?: () => void | Promise<void>;
};

interface CachedGroups {
  readonly groups: readonly string[];
  readonly expiresAt: number;
}

const execFileAsync = promisify(execFile);

/** Hadoop-style user-to-group lookup with static overrides and TTL caching. */
export class HadoopGroups {
  readonly #resolveUserGroups: UserGroupResolver | undefined;
  readonly #staticMappings: ReadonlyMap<string, readonly string[]>;
  readonly #positiveCacheTtlMs: number;
  readonly #negativeCacheTtlMs: number;
  readonly #shellCommandTimeoutMs: number;
  readonly #cache = new Map<string, CachedGroups>();
  readonly #inFlight = new Map<string, Promise<readonly string[]>>();
  #generation = 0;
  #refreshInFlight: Promise<void> | undefined;

  constructor(configuration: Configuration, resolveUserGroups?: UserGroupResolver) {
    this.#resolveUserGroups = resolveUserGroups;
    this.#staticMappings = parseStaticMappings(
      configuration.get('hadoop.user.group.static.mapping.overrides', 'dr.who=;'),
    );
    this.#positiveCacheTtlMs = secondsToMilliseconds(
      configuration.getInt('hadoop.security.groups.cache.secs', 300),
    );
    this.#negativeCacheTtlMs = secondsToMilliseconds(
      configuration.getInt('hadoop.security.groups.negative-cache.secs', 30),
    );
    this.#shellCommandTimeoutMs = Number(
      configuration.getTimeDuration('hadoop.security.groups.shell.command.timeout', 0n, 's', 'ms'),
    );
    if (!Number.isSafeInteger(this.#shellCommandTimeoutMs) || this.#shellCommandTimeoutMs < 0) {
      throw new IOException('Invalid Hadoop group shell command timeout: '
        + configuration.get('hadoop.security.groups.shell.command.timeout'));
    }
  }

  getGroups(user: string): Promise<readonly string[]> {
    if (user.length === 0) return Promise.reject(new IOException('Hadoop group lookup requires a user name'));
    if (this.#refreshInFlight !== undefined) return this.#refreshInFlight.then(() => this.getGroups(user));
    const staticGroups = this.#staticMappings.get(user);
    if (staticGroups !== undefined) return Promise.resolve(staticGroups);

    const now = Date.now();
    const cached = this.#cache.get(user);
    if (cached !== undefined) {
      if (cached.expiresAt > now) return Promise.resolve(cached.groups);
      this.#cache.delete(user);
    }
    const inFlight = this.#inFlight.get(user);
    if (inFlight !== undefined) return inFlight;

    const generation = this.#generation;
    const lookup: Promise<readonly string[]> = this.loadGroups(user).then((groups) => {
      const ttl = groups.length === 0 ? this.#negativeCacheTtlMs : this.#positiveCacheTtlMs;
      if (ttl > 0 && generation === this.#generation) this.#cache.set(user, { groups, expiresAt: Date.now() + ttl });
      return groups;
    }).finally(() => {
      if (this.#inFlight.get(user) === lookup) this.#inFlight.delete(user);
    });
    this.#inFlight.set(user, lookup);
    return lookup;
  }

  refresh(): Promise<void> {
    if (this.#refreshInFlight !== undefined) return this.#refreshInFlight;
    this.#generation++;
    this.#cache.clear();
    this.#inFlight.clear();
    const refresh: Promise<void> = Promise.resolve().then(() => this.#resolveUserGroups?.refresh?.())
      .then(() => undefined).finally(() => {
        if (this.#refreshInFlight === refresh) this.#refreshInFlight = undefined;
      });
    this.#refreshInFlight = refresh;
    return refresh;
  }

  private async loadGroups(user: string): Promise<readonly string[]> {
    if (this.#resolveUserGroups !== undefined) {
      return normalizeGroups(await this.#resolveUserGroups(user), user);
    }
    if (process.platform === 'win32') return Object.freeze([]);
    try {
      const { stdout } = await execFileAsync('id', ['-Gn', user], {
        encoding: 'utf8',
        env: { ...process.env, LC_ALL: 'C' },
        maxBuffer: 1024 * 1024,
        timeout: this.#shellCommandTimeoutMs,
      });
      return normalizeGroups(stdout.split(/\s+/), user);
    } catch (error) {
      if (isUnknownUser(error)) return Object.freeze([]);
      throw new IOException(`Could not resolve Hadoop groups for user ${user}`, { cause: error });
    }
  }
}

/** Tells a user that the host does not know from a lookup that could not run or finish. */
function isUnknownUser(error: unknown): boolean {
  if (!(error instanceof Error) || !('code' in error) || !('stderr' in error)) return false;
  return typeof error.code === 'number' && /no such user|unknown user/i.test(String(error.stderr));
}

function parseStaticMappings(value: string): ReadonlyMap<string, readonly string[]> {
  const mappings = new Map<string, readonly string[]>();
  for (const rawMapping of value.split(';')) {
    const mapping = rawMapping.trim();
    if (mapping.length === 0) continue;
    const separator = mapping.indexOf('=');
    if (separator < 1) {
      throw new IOException(`Invalid hadoop.user.group.static.mapping.overrides entry: ${mapping}`);
    }
    const user = mapping.slice(0, separator).trim();
    if (user.length === 0) {
      throw new IOException('Static Hadoop user-to-group mappings require a user name');
    }
    const groups = normalizeGroups(mapping.slice(separator + 1).split(','), user);
    mappings.set(user, groups);
  }
  return mappings;
}

function normalizeGroups(groups: readonly string[], user: string): readonly string[] {
  if (!Array.isArray(groups)) throw new IOException(`Hadoop group resolver returned an invalid result for ${user}`);
  const unique: string[] = [];
  const seen = new Set<string>();
  for (const group of groups) {
    if (typeof group !== 'string') throw new IOException(`Hadoop group resolver returned a non-string group for ${user}`);
    const normalized = group.trim();
    if (normalized.length === 0 || seen.has(normalized)) continue;
    seen.add(normalized);
    unique.push(normalized);
  }
  return Object.freeze(unique);
}

function secondsToMilliseconds(seconds: number): number {
  return seconds > 0 ? seconds * 1000 : 0;
}
