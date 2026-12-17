import { open } from 'node:fs/promises';
import { Configuration } from '../common/config/configuration.js';
import { FileSystem } from '../common/fs/file-system.js';
import { FsPermission } from '../common/fs/fs-permission.js';
import { HadoopIOException } from '../common/fs/errors.js';
import { Path } from '../common/fs/path.js';
import { DataInputBuffer, WritableUtils } from '../common/io/index.js';
import { decodeYarnContainerLaunchContext, encodeYarnContainerLaunchContext } from '../yarn/protocol/container-management-protocol.js';
import type { YarnLocalResource } from '../yarn/protocol/container-management-protocol.js';
import { decodeResource, encodeResource, type YarnResource } from '../yarn/protocol/application-client-protocol.js';
import type { MapReduceClassRegistry } from './class-registry.js';
import { createRegisteredInputSplit } from './split/input-split-factory.js';
import {
  encodeJobSplitFiles, JOB_SPLIT_FILE_NAME, JOB_SPLIT_METAINFO_FILE_NAME, type HadoopInputSplit,
} from './split/job-split-writer.js';

const privatePermission = new FsPermission(0o700);
const filePermission = new FsPermission(0o600);
const maximumArtifactBytes = 64 * 1024 * 1024;
const bufferSize = 64 * 1024;
const splitIndexEntryBytes = 16;
const splitIndexName = 'split-index.bin';

export interface YarnJobManifest {
  readonly version: 1;
  readonly jobId: string;
  readonly submittedAt?: number;
  readonly configuration: readonly (readonly [string, string])[];
  readonly outputStagingPath: string;
  readonly command: readonly string[];
  readonly modulePath?: string;
  readonly environment?: Readonly<Record<string, string>>;
  readonly taskCredentialKinds?: readonly string[];
  readonly localResources: string;
  readonly taskResource: string;
  readonly mapCount: number;
  readonly reduceCount: number;
}

export interface YarnMapSegment {
  readonly partition: number;
  readonly index: number;
  readonly length: number;
}

export interface YarnMapWinner {
  readonly applicationAttempt: number;
  readonly attempt: number;
}

export function jobApplicationDirectory(jobDirectory: Path, applicationAttempt: number): Path {
  if (!Number.isSafeInteger(applicationAttempt) || applicationAttempt < 1) {
    throw new RangeError('Invalid MapReduce application attempt');
  }
  return new Path(new Path(jobDirectory, 'recovery'), 'app-' + applicationAttempt);
}

export function mapWinnersPath(jobDirectory: Path, applicationAttempt: number): Path {
  return new Path(jobApplicationDirectory(jobDirectory, applicationAttempt), 'map-winners.json');
}

export function taskOutputDirectory(stagingPath: Path): Path {
  const parent = stagingPath.getParent();
  if (parent === undefined) throw new HadoopIOException('MapReduce staging output must have a parent');
  return new Path(parent, stagingPath.getName() + '.tasks');
}

export function encodeJobResources(resources: ReadonlyMap<string, YarnLocalResource>): string {
  return encodeYarnContainerLaunchContext({ localResources: resources }).toString('base64');
}

export function decodeJobResources(encoded: string): ReadonlyMap<string, YarnLocalResource> {
  return decodeYarnContainerLaunchContext(Buffer.from(encoded, 'base64')).localResources ?? new Map();
}

export function encodeJobResource(resource: YarnResource): string {
  return encodeResource(resource).toString('base64');
}

export function decodeJobResource(encoded: string): YarnResource {
  return decodeResource(Buffer.from(encoded, 'base64'));
}

export function jobConfiguration(manifest: YarnJobManifest): Configuration {
  const configuration = new Configuration({ loadDefaults: false, layers: ['core', 'hdfs', 'yarn', 'mapreduce'] });
  for (const [key, value] of manifest.configuration) configuration.set(key, value, 'job submission');
  return configuration;
}

export function taskAttemptDirectory(
  jobDirectory: Path, kind: 'm' | 'r', index: number, attempt: number, applicationAttempt: number,
): Path {
  if (!Number.isSafeInteger(index) || index < 0 || !Number.isSafeInteger(attempt) || attempt < 1
    || !Number.isSafeInteger(applicationAttempt) || applicationAttempt < 1) {
    throw new RangeError('Invalid MapReduce task or attempt number');
  }
  const applicationDirectory = new Path(new Path(jobDirectory, 'tasks'), 'app-' + applicationAttempt);
  return new Path(new Path(applicationDirectory, kind + '-' + index), 'attempt-' + attempt);
}

export function segmentName(index: number): string {
  return 'segment-' + String(index).padStart(8, '0');
}

export async function writeJobArtifact(
  fs: FileSystem, path: Path, bytes: Uint8Array, maximumBytes = maximumArtifactBytes,
): Promise<void> {
  if (bytes.byteLength > maximumBytes) throw new HadoopIOException('Job artifact exceeds the size limit: ' + path);
  const parent = path.getParent();
  if (parent !== undefined && !await fs.mkdirs(parent, privatePermission)) {
    throw new HadoopIOException('Could not create job directory: ' + parent);
  }
  const output = await fs.create(path, { overwrite: false, permission: filePermission });
  try {
    await output.write(bytes);
  } finally {
    await output.close();
  }
}

export async function readJobArtifact(fs: FileSystem, path: Path): Promise<Buffer> {
  const length = (await fs.getFileStatus(path)).getLen();
  if (length < 0n || length > BigInt(maximumArtifactBytes)) {
    throw new HadoopIOException('Job artifact exceeds the size limit: ' + path);
  }
  const input = await fs.open(path);
  try {
    const bytes = Buffer.alloc(Number(length));
    await input.readFully(bytes);
    return bytes;
  } finally {
    await input.close();
  }
}

export async function readJobManifest(fs: FileSystem, directory: Path): Promise<YarnJobManifest> {
  const value: unknown = JSON.parse((await readJobArtifact(fs, new Path(directory, 'job.json'))).toString('utf8'));
  if (value === null || typeof value !== 'object') throw new HadoopIOException('Invalid MapReduce job manifest');
  const manifest = value as Partial<YarnJobManifest>;
  if (manifest.version !== 1 || typeof manifest.jobId !== 'string' || typeof manifest.outputStagingPath !== 'string'
    || (manifest.submittedAt !== undefined && (!Number.isSafeInteger(manifest.submittedAt) || manifest.submittedAt < 0))
    || !Array.isArray(manifest.configuration) || !manifest.configuration.every(
      (entry: unknown) => Array.isArray(entry) && entry.length === 2
        && typeof entry[0] === 'string' && typeof entry[1] === 'string',
    ) || !Array.isArray(manifest.command) || manifest.command.length === 0
    || !manifest.command.every((part: unknown) => typeof part === 'string' && part.length > 0 && !/[\0\r\n]/.test(part))
    || (manifest.modulePath !== undefined && typeof manifest.modulePath !== 'string')
    || (manifest.environment !== undefined && (manifest.environment === null
      || typeof manifest.environment !== 'object' || Array.isArray(manifest.environment)
      || !Object.values(manifest.environment).every((entry: unknown) => typeof entry === 'string')))
    || (manifest.taskCredentialKinds !== undefined && (!Array.isArray(manifest.taskCredentialKinds)
      || !manifest.taskCredentialKinds.every((entry: unknown) => typeof entry === 'string')))
    || typeof manifest.localResources !== 'string' || typeof manifest.taskResource !== 'string'
    || !Number.isSafeInteger(manifest.mapCount) || manifest.mapCount! < 0 || manifest.mapCount! > 0x7fffffff
    || !Number.isSafeInteger(manifest.reduceCount) || manifest.reduceCount! < 0 || manifest.reduceCount! > 0x7fffffff) {
    throw new HadoopIOException('Invalid MapReduce job manifest');
  }
  return manifest as YarnJobManifest;
}

export async function writeYarnJobSplits(fs: FileSystem, directory: Path, splits: readonly HadoopInputSplit[]): Promise<void> {
  const encoded = encodeJobSplitFiles(splits);
  const index = Buffer.alloc(encoded.splits.length * splitIndexEntryBytes);
  for (let i = 0; i < encoded.splits.length; i += 1) {
    const split = encoded.splits[i]!;
    index.writeBigInt64BE(split.startOffset, i * splitIndexEntryBytes);
    index.writeBigInt64BE(split.inputDataLength, i * splitIndexEntryBytes + 8);
  }
  await writeJobArtifact(fs, new Path(directory, JOB_SPLIT_FILE_NAME), encoded.splitFile, Number.MAX_SAFE_INTEGER);
  await writeJobArtifact(fs, new Path(directory, JOB_SPLIT_METAINFO_FILE_NAME), encoded.metaInfoFile, Number.MAX_SAFE_INTEGER);
  await writeJobArtifact(fs, new Path(directory, splitIndexName), index, Number.MAX_SAFE_INTEGER);
}

export async function readJobSplit(
  fs: FileSystem, directory: Path, index: number, count: number,
  registry: MapReduceClassRegistry, configuration: Configuration,
): Promise<HadoopInputSplit> {
  if (!Number.isSafeInteger(index) || index < 0 || index >= count) throw new HadoopIOException('Unknown map split: ' + index);
  const indexPath = new Path(directory, splitIndexName);
  if ((await fs.getFileStatus(indexPath)).getLen() !== BigInt(count) * BigInt(splitIndexEntryBytes)) {
    throw new HadoopIOException('Invalid map split index');
  }
  const indexInput = await fs.open(indexPath);
  const entry = Buffer.alloc(index + 1 < count ? splitIndexEntryBytes * 2 : splitIndexEntryBytes);
  try {
    indexInput.seek(BigInt(index) * BigInt(splitIndexEntryBytes));
    await indexInput.readFully(entry);
  } finally {
    await indexInput.close();
  }
  const start = entry.readBigInt64BE(0);
  const inputLength = entry.readBigInt64BE(8);
  const splitPath = new Path(directory, JOB_SPLIT_FILE_NAME);
  const end = index + 1 < count ? entry.readBigInt64BE(splitIndexEntryBytes) : (await fs.getFileStatus(splitPath)).getLen();
  const length = end - start;
  if (start < 7n || inputLength < 0n || length <= 0n || length > BigInt(maximumArtifactBytes)) {
    throw new HadoopIOException('Invalid map split length');
  }
  const input = await fs.open(splitPath);
  try {
    input.seek(start);
    const bytes = Buffer.alloc(Number(length));
    await input.readFully(bytes);
    const record = new DataInputBuffer(bytes);
    const className = WritableUtils.readStringSafely(record, record.available());
    const split = createRegisteredInputSplit(registry, className, configuration);
    split.readFields(record);
    const splitLength = split.getLength();
    if (record.available() !== 0 || (typeof splitLength !== 'bigint' && !Number.isSafeInteger(splitLength))
      || BigInt(splitLength) !== inputLength) {
      throw new HadoopIOException('Map split does not match its metadata: ' + index);
    }
    return split;
  } finally {
    await input.close();
  }
}

export async function uploadSegment(
  fs: FileSystem, destination: Path, localPath: string, offset: number, length: number,
): Promise<void> {
  const source = await open(localPath, 'r');
  try {
    const output = await fs.create(destination, { overwrite: false, permission: filePermission });
    try {
      const buffer = Buffer.allocUnsafe(bufferSize);
      let position = 0;
      while (position < length) {
        const { bytesRead } = await source.read(buffer, 0, Math.min(buffer.length, length - position), offset + position);
        if (bytesRead === 0) throw new HadoopIOException('Truncated local shuffle segment: ' + localPath);
        await output.write(buffer, 0, bytesRead);
        position += bytesRead;
      }
    } finally {
      await output.close();
    }
  } finally {
    await source.close();
  }
}

export async function downloadSegment(fs: FileSystem, source: Path, localPath: string, length: number): Promise<void> {
  const actual = (await fs.getFileStatus(source)).getLen();
  if (actual !== BigInt(length)) throw new HadoopIOException('Shuffle segment length changed: ' + source);
  const input = await fs.open(source);
  try {
    const output = await open(localPath, 'wx', 0o600);
    try {
      const buffer = Buffer.allocUnsafe(bufferSize);
      let remaining = length;
      while (remaining > 0) {
        const count = await input.read(buffer, 0, Math.min(buffer.length, remaining));
        if (count <= 0) throw new HadoopIOException('Truncated shuffle segment: ' + source);
        await output.writeFile(buffer.subarray(0, count));
        remaining -= count;
      }
    } finally {
      await output.close();
    }
  } finally {
    await input.close();
  }
}
