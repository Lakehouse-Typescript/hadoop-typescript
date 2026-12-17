import { createHash, randomUUID } from 'node:crypto';
import type { Configuration } from '../../common/config/configuration.js';
import { FileNotFoundException, HadoopIOException } from '../../common/fs/errors.js';
import { FileSystem } from '../../common/fs/file-system.js';
import '../../common/fs/raw-local-file-system.js';
import { FsPermission } from '../../common/fs/fs-permission.js';
import { Path } from '../../common/fs/path.js';
import type { HdfsNameNodeRpcEndpoint } from '../client/name-node-failover-client.js';
import type { HdfsRouterMount } from './federation-router.js';

export interface HdfsFederationMountTable {
  readonly revision: number;
  readonly mounts: readonly HdfsRouterMount[];
}

export interface HdfsFederationDisabledNameservices {
  readonly revision: number;
  readonly nameservices: readonly string[];
}

export type HdfsFederationNamenodeState = 'active' | 'observer' | 'standby' | 'unavailable';

export interface HdfsFederationMembership {
  readonly routerId: string;
  readonly nameserviceId: string;
  readonly endpoint: HdfsNameNodeRpcEndpoint;
  readonly state: HdfsFederationNamenodeState;
  readonly observedAt: number;
  readonly blockPoolId?: string;
  readonly capacity?: bigint;
  readonly remaining?: bigint;
  readonly used?: bigint;
}

/** Shared mount revisions and independently published NameNode observations. */
export interface HdfsFederationStateStore {
  getMountTable(): Promise<HdfsFederationMountTable | undefined>;
  compareAndSetMountTable(expectedRevision: number, mounts: readonly HdfsRouterMount[]): Promise<HdfsFederationMountTable | undefined>;
  putMembership(membership: HdfsFederationMembership): Promise<void>;
  getMemberships(): Promise<readonly HdfsFederationMembership[]>;
  getDisabledNameservices?(): Promise<HdfsFederationDisabledNameservices | undefined>;
  compareAndSetDisabledNameservices?(
    expectedRevision: number, nameservices: readonly string[],
  ): Promise<HdfsFederationDisabledNameservices | undefined>;
}

/** A process-local store for embedded routers. */
export class InMemoryFederationStateStore implements HdfsFederationStateStore {
  #table: HdfsFederationMountTable | undefined;
  #disabled: HdfsFederationDisabledNameservices | undefined;
  readonly #memberships = new Map<string, HdfsFederationMembership>();

  async getMountTable(): Promise<HdfsFederationMountTable | undefined> {
    return this.#table === undefined ? undefined : structuredClone(this.#table);
  }

  async compareAndSetMountTable(
    expectedRevision: number, mounts: readonly HdfsRouterMount[],
  ): Promise<HdfsFederationMountTable | undefined> {
    const next = nextTable(expectedRevision, mounts);
    if ((this.#table?.revision ?? -1) !== expectedRevision) return undefined;
    this.#table = next;
    return structuredClone(next);
  }

  async putMembership(membership: HdfsFederationMembership): Promise<void> {
    const record = validateMembership(membership);
    this.#memberships.set(membershipKey(record), record);
  }

  async getMemberships(): Promise<readonly HdfsFederationMembership[]> {
    return structuredClone([...this.#memberships.values()]);
  }

  async getDisabledNameservices(): Promise<HdfsFederationDisabledNameservices | undefined> {
    return this.#disabled === undefined ? undefined : structuredClone(this.#disabled);
  }

  async compareAndSetDisabledNameservices(
    expectedRevision: number, nameservices: readonly string[],
  ): Promise<HdfsFederationDisabledNameservices | undefined> {
    const next = nextDisabled(expectedRevision, nameservices);
    if ((this.#disabled?.revision ?? -1) !== expectedRevision) return undefined;
    this.#disabled = next;
    return structuredClone(next);
  }
}

/**
 * A shared filesystem store. Mount revisions are immutable and published with
 * an atomic rename without replacement. Each reporter owns its membership files.
 */
export class FileSystemFederationStateStore implements HdfsFederationStateStore {
  readonly #root: Path;
  readonly #configuration: Configuration;
  readonly #directoryPermission = new FsPermission(0o700);
  readonly #filePermission = new FsPermission(0o600);

  constructor(root: Path | string, configuration: Configuration) {
    this.#root = root instanceof Path ? root : new Path(root);
    if (!this.#root.isAbsolute()) throw new RangeError('The federation store root must be absolute');
    this.#configuration = configuration;
  }

  async getMountTable(): Promise<HdfsFederationMountTable | undefined> {
    return this.#withFileSystem((fs, root) => this.#readTable(fs, new Path(root, 'mounts')));
  }

  async compareAndSetMountTable(
    expectedRevision: number, mounts: readonly HdfsRouterMount[],
  ): Promise<HdfsFederationMountTable | undefined> {
    const next = nextTable(expectedRevision, mounts);
    return this.#withFileSystem(async (fs, root) => {
      const directory = new Path(root, 'mounts');
      await fs.mkdirs(directory, this.#directoryPermission);
      const current = await this.#readTable(fs, directory);
      if ((current?.revision ?? -1) !== expectedRevision) return undefined;
      const destination = new Path(directory, revisionName(next.revision));
      if (!await this.#publish(fs, directory, destination, encode(next), false)) {
        if (!await fs.exists(destination)) throw new HadoopIOException('Could not publish mount revision: ' + destination);
        return undefined;
      }
      return next;
    });
  }

  async getDisabledNameservices(): Promise<HdfsFederationDisabledNameservices | undefined> {
    return this.#withFileSystem((fs, root) => this.#readDisabled(fs, new Path(root, 'disabled')));
  }

  async compareAndSetDisabledNameservices(
    expectedRevision: number, nameservices: readonly string[],
  ): Promise<HdfsFederationDisabledNameservices | undefined> {
    const next = nextDisabled(expectedRevision, nameservices);
    return this.#withFileSystem(async (fs, root) => {
      const directory = new Path(root, 'disabled');
      await fs.mkdirs(directory, this.#directoryPermission);
      const current = await this.#readDisabled(fs, directory);
      if ((current?.revision ?? -1) !== expectedRevision) return undefined;
      const destination = new Path(directory, revisionName(next.revision));
      if (!await this.#publish(fs, directory, destination, encode(next), false)) {
        if (!await fs.exists(destination)) throw new HadoopIOException('Could not publish disabled nameservices: ' + destination);
        return undefined;
      }
      return next;
    });
  }

  async putMembership(membership: HdfsFederationMembership): Promise<void> {
    const record = validateMembership(membership);
    await this.#withFileSystem(async (fs, root) => {
      const directory = new Path(root, 'membership');
      await fs.mkdirs(directory, this.#directoryPermission);
      const destination = new Path(directory, membershipKey(record) + '.json');
      if (!await this.#publish(fs, directory, destination, encode(record), true)) {
        throw new HadoopIOException('Could not publish membership: ' + destination);
      }
    });
  }

  async getMemberships(): Promise<readonly HdfsFederationMembership[]> {
    return this.#withFileSystem(async (fs, root) => {
      const directory = new Path(root, 'membership');
      const entries = await listIfPresent(fs, directory);
      const paths = entries.map((status) => status.getPath()).filter((path) => /^[a-f0-9]{64}\.json$/.test(path.getName()));
      const records = new Array<HdfsFederationMembership>(paths.length);
      const failures: unknown[] = [];
      let cursor = 0;
      const worker = async (): Promise<void> => {
        while (failures.length === 0) {
          const index = cursor++;
          const path = paths[index];
          if (path === undefined) return;
          try {
            const record = validateMembership(await readRecord(fs, path));
            if (path.getName() !== membershipKey(record) + '.json') {
              throw new HadoopIOException('Invalid membership key: ' + path.getName());
            }
            records[index] = record;
          } catch (error) {
            failures.push(error);
          }
        }
      };
      await Promise.all(Array.from({ length: Math.min(paths.length, 16) }, worker));
      if (failures.length !== 0) throw failures[0];
      return records;
    });
  }

  async #readTable(fs: FileSystem, directory: Path): Promise<HdfsFederationMountTable | undefined> {
    const value = await readLatestRevision(fs, directory);
    return value === undefined ? undefined : { revision: value.revision, mounts: validateFederationMounts(value.mounts) };
  }

  async #readDisabled(fs: FileSystem, directory: Path): Promise<HdfsFederationDisabledNameservices | undefined> {
    const value = await readLatestRevision(fs, directory);
    return value === undefined ? undefined : validateFederationDisabledNameservices(value);
  }

  async #publish(fs: FileSystem, directory: Path, destination: Path, bytes: Buffer, overwrite: boolean): Promise<boolean> {
    if (bytes.length > maximumRecordBytes) throw new HadoopIOException('Federation record exceeds the size limit');
    const temporary = new Path(directory, '.pending-' + randomUUID());
    let created = false;
    try {
      const output = await fs.create(temporary, { overwrite: false, permission: this.#filePermission });
      created = true;
      try {
        await output.write(bytes);
        await output.hsync();
      } finally {
        await output.close();
      }
      return await fs.renameFile(temporary, destination, overwrite);
    } finally {
      if (created) await fs.delete(temporary).catch(() => false);
    }
  }

  async #withFileSystem<T>(operation: (fs: FileSystem, root: Path) => Promise<T>): Promise<T> {
    return FileSystem.withFileSystemScope(async () => {
      const fs = FileSystem.get(this.#root, this.#configuration);
      return operation(fs, fs.makeQualified(this.#root));
    });
  }
}

const maximumRecordBytes = 4 * 1024 * 1024;

function nextTable(expected: number, mounts: readonly HdfsRouterMount[]): HdfsFederationMountTable {
  if (!Number.isSafeInteger(expected) || expected < -1 || expected >= Number.MAX_SAFE_INTEGER) {
    throw new RangeError('Invalid federation mount revision');
  }
  return { revision: expected + 1, mounts: validateFederationMounts(mounts) };
}

function nextDisabled(expected: number, nameservices: readonly string[]): HdfsFederationDisabledNameservices {
  if (!Number.isSafeInteger(expected) || expected < -1 || expected >= Number.MAX_SAFE_INTEGER) {
    throw new RangeError('Invalid disabled nameservice revision');
  }
  return validateFederationDisabledNameservices({ revision: expected + 1, nameservices });
}

export function validateFederationDisabledNameservices(value: unknown): HdfsFederationDisabledNameservices {
  if (!isRecord(value) || !Number.isSafeInteger(value.revision) || (value.revision as number) < 0
    || !Array.isArray(value.nameservices) || !value.nameservices.every(nonempty)
    || new Set(value.nameservices).size !== value.nameservices.length) {
    throw new HadoopIOException('Invalid disabled nameservices');
  }
  return { revision: value.revision as number, nameservices: [...value.nameservices as string[]].sort() };
}

async function readLatestRevision(fs: FileSystem, directory: Path): Promise<(Record<string, unknown> & { revision: number }) | undefined> {
  const entries = await listIfPresent(fs, directory);
  let latest: { name: string; path: Path } | undefined;
  for (const status of entries) {
    const name = status.getPath().getName();
    if (/^\d{16}\.json$/.test(name) && (latest === undefined || name > latest.name)) {
      latest = { name, path: status.getPath() };
    }
  }
  if (latest === undefined) return undefined;
  const value = await readRecord(fs, latest.path);
  if (!isRecord(value) || !Number.isSafeInteger(value.revision) || (value.revision as number) < 0
    || revisionName(value.revision as number) !== latest.name) {
    throw new HadoopIOException('Invalid federation revision: ' + latest.path);
  }
  return { ...value, revision: value.revision as number };
}

export function validateFederationMounts(value: unknown): HdfsRouterMount[] {
  if (!Array.isArray(value)) throw new HadoopIOException('Invalid federation mount table');
  return value.map((mount: unknown) => {
    if (!isRecord(mount) || !nonempty(mount.source) || !nonempty(mount.destination) || !nonempty(mount.nameserviceId)) {
      throw new HadoopIOException('Invalid federation mount');
    }
    if ((mount.readOnly !== undefined && typeof mount.readOnly !== 'boolean')
      || (mount.owner !== undefined && !nonempty(mount.owner))
      || (mount.group !== undefined && !nonempty(mount.group))
      || (mount.mode !== undefined && (!Number.isInteger(mount.mode) || (mount.mode as number) < 0 || (mount.mode as number) > 0o7777))
      || (mount.destinationOrder !== undefined && (!Number.isInteger(mount.destinationOrder)
        || (mount.destinationOrder as number) < 0 || (mount.destinationOrder as number) > 5))
      || [mount.createdAt, mount.modifiedAt].some((time) => time !== undefined
        && (!Number.isSafeInteger(time) || (time as number) < 0))) {
      throw new HadoopIOException('Invalid federation mount metadata');
    }
    return {
      source: mount.source, destination: mount.destination, nameserviceId: mount.nameserviceId,
      ...(mount.readOnly === undefined ? {} : { readOnly: mount.readOnly as boolean }),
      ...(mount.owner === undefined ? {} : { owner: mount.owner as string }),
      ...(mount.group === undefined ? {} : { group: mount.group as string }),
      ...(mount.mode === undefined ? {} : { mode: mount.mode as number }),
      ...(mount.destinationOrder === undefined ? {} : { destinationOrder: mount.destinationOrder as number }),
      ...(mount.createdAt === undefined ? {} : { createdAt: mount.createdAt as number }),
      ...(mount.modifiedAt === undefined ? {} : { modifiedAt: mount.modifiedAt as number }),
    };
  });
}

function validateMembership(value: unknown): HdfsFederationMembership {
  if (!isRecord(value) || !nonempty(value.routerId) || !nonempty(value.nameserviceId) || !isRecord(value.endpoint)
    || !nonempty(value.endpoint.host) || !Number.isInteger(value.endpoint.port)
    || (value.endpoint.port as number) < 1 || (value.endpoint.port as number) > 65535
    || typeof value.state !== 'string' || !['active', 'observer', 'standby', 'unavailable'].includes(value.state)
    || !Number.isSafeInteger(value.observedAt) || (value.observedAt as number) < 0
    || (value.blockPoolId !== undefined && !nonempty(value.blockPoolId))) {
    throw new HadoopIOException('Invalid federation membership');
  }
  const metrics: { capacity?: bigint; remaining?: bigint; used?: bigint } = {};
  for (const key of ['capacity', 'remaining', 'used'] as const) {
    const number = value[key];
    if (number === undefined) continue;
    if (typeof number !== 'bigint' && (typeof number !== 'string' || !/^\d+$/.test(number))) {
      throw new HadoopIOException('Invalid federation membership metric: ' + key);
    }
    if (BigInt(number) < 0n) throw new HadoopIOException('Invalid federation membership metric: ' + key);
    metrics[key] = BigInt(number);
  }
  return {
    routerId: value.routerId, nameserviceId: value.nameserviceId,
    endpoint: { host: value.endpoint.host, port: value.endpoint.port as number },
    state: value.state as HdfsFederationNamenodeState, observedAt: value.observedAt as number,
    ...(value.blockPoolId === undefined ? {} : { blockPoolId: value.blockPoolId as string }), ...metrics,
  };
}

function membershipKey(record: HdfsFederationMembership): string {
  return createHash('sha256').update(JSON.stringify([
    record.routerId, record.nameserviceId, record.endpoint.host, record.endpoint.port,
  ])).digest('hex');
}

function revisionName(revision: number): string {
  return String(revision).padStart(16, '0') + '.json';
}

function encode(value: unknown): Buffer {
  return Buffer.from(JSON.stringify(value, (_, item: unknown) => typeof item === 'bigint' ? item.toString() : item));
}

async function readRecord(fs: FileSystem, path: Path): Promise<unknown> {
  let failure: unknown;
  // A membership can be replaced between the status and the read.
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const size = (await fs.getFileStatus(path)).getLen();
      if (size <= 0n || size > BigInt(maximumRecordBytes)) throw new HadoopIOException('Invalid federation record size: ' + path);
      const input = await fs.open(path);
      try {
        const bytes = Buffer.alloc(Number(size));
        await input.readFully(bytes);
        return JSON.parse(bytes.toString('utf8')) as unknown;
      } finally {
        await input.close();
      }
    } catch (error) {
      failure = error;
    }
  }
  throw new HadoopIOException('Invalid federation record: ' + path, { cause: failure });
}

async function listIfPresent(fs: FileSystem, path: Path) {
  try {
    return await fs.listStatus(path);
  } catch (error) {
    if (error instanceof FileNotFoundException) return [];
    throw error;
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function nonempty(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && value.length <= 4096 && !value.includes('\0');
}
