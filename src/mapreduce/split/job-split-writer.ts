import { DataOutputBuffer, IOException, WritableUtils } from '../../common/io/index.js';
import type { Writable } from '../../common/io/index.js';
import { FileSystem } from '../../common/fs/file-system.js';
import { FsPermission } from '../../common/fs/fs-permission.js';
import { Path } from '../../common/fs/path.js';

export const JOB_SPLIT_FILE_NAME = 'job.split';
export const JOB_SPLIT_METAINFO_FILE_NAME = 'job.splitmetainfo';
export const JOB_SPLIT_METAINFO_VERSION = 1;
export const MAX_BLOCK_LOCATIONS_DEFAULT = 15;

const splitHeader = Buffer.from('SPL', 'utf8');
const metaInfoHeader = Buffer.from('META-SPL', 'utf8');
const jobFilePermission = new FsPermission(0o644);

export interface HadoopInputSplit extends Writable {
  readonly className: string;
  getLength(): number | bigint;
  getLocations(): readonly string[];
}

export interface JobSplitWriterOptions {
  readonly maxBlockLocations?: number;
  readonly replication?: number;
}

export interface JobSplitMetaInfo {
  readonly locations: readonly string[];
  readonly startOffset: bigint;
  readonly inputDataLength: bigint;
}

export interface EncodedJobSplitFiles {
  readonly splitFile: Buffer;
  readonly metaInfoFile: Buffer;
  readonly splits: readonly JobSplitMetaInfo[];
}

export interface WrittenJobSplitFiles {
  readonly splitPath: Path;
  readonly metaInfoPath: Path;
  readonly splitCount: number;
}

/** Encode Hadoop 3.5 job.split and job.splitmetainfo artifacts. */
export function encodeJobSplitFiles(
  splits: readonly HadoopInputSplit[],
  options: JobSplitWriterOptions = {},
): EncodedJobSplitFiles {
  const maxBlockLocations = options.maxBlockLocations ?? MAX_BLOCK_LOCATIONS_DEFAULT;
  if (!Number.isInteger(maxBlockLocations) || maxBlockLocations < 0) {
    throw new RangeError(`maxBlockLocations must be a nonnegative integer: ${maxBlockLocations}`);
  }
  if (splits.length > 0x7fffffff) throw new RangeError('Hadoop job split count exceeds the signed 32-bit range');

  const splitOutput = new DataOutputBuffer();
  splitOutput.write(splitHeader);
  splitOutput.writeInt(JOB_SPLIT_METAINFO_VERSION);

  const metadata: JobSplitMetaInfo[] = [];
  for (const split of splits) {
    if (split.className.length === 0) throw new IOException('Input split class name cannot be empty');
    const startOffset = BigInt(splitOutput.getLength());
    const length = toNonNegativeLong(split.getLength(), 'Input split length');
    const locations = split.getLocations();
    const selectedLocations = locations.slice(0, maxBlockLocations);
    WritableUtils.writeString(splitOutput, split.className);
    split.write(splitOutput);
    metadata.push({ locations: selectedLocations, startOffset, inputDataLength: length });
  }

  const metaOutput = new DataOutputBuffer();
  metaOutput.write(metaInfoHeader);
  WritableUtils.writeVInt(metaOutput, JOB_SPLIT_METAINFO_VERSION);
  WritableUtils.writeVInt(metaOutput, metadata.length);
  for (const split of metadata) {
    WritableUtils.writeVInt(metaOutput, split.locations.length);
    for (const location of split.locations) WritableUtils.writeString(metaOutput, location);
    WritableUtils.writeVLong(metaOutput, split.startOffset);
    WritableUtils.writeVLong(metaOutput, split.inputDataLength);
  }

  return {
    splitFile: splitOutput.toBuffer(),
    metaInfoFile: metaOutput.toBuffer(),
    splits: metadata,
  };
}

/** Persist split artifacts in a Hadoop job submission directory. */
export async function writeJobSplitFiles(
  fileSystem: FileSystem,
  jobSubmissionDirectory: Path,
  splits: readonly HadoopInputSplit[],
  options: JobSplitWriterOptions = {},
): Promise<WrittenJobSplitFiles> {
  const encoded = encodeJobSplitFiles(splits, options);
  const replication = options.replication ?? 10;
  if (!Number.isInteger(replication) || replication < 1 || replication > 0x7fff) {
    throw new RangeError(`replication must be between 1 and 32767: ${replication}`);
  }
  const splitPath = new Path(jobSubmissionDirectory, JOB_SPLIT_FILE_NAME);
  const metaInfoPath = new Path(jobSubmissionDirectory, JOB_SPLIT_METAINFO_FILE_NAME);
  await writeArtifact(fileSystem, splitPath, encoded.splitFile, replication);
  await writeArtifact(fileSystem, metaInfoPath, encoded.metaInfoFile);
  return { splitPath, metaInfoPath, splitCount: encoded.splits.length };
}

async function writeArtifact(
  fileSystem: FileSystem,
  path: Path,
  contents: Buffer,
  replication?: number,
): Promise<void> {
  const output = await fileSystem.create(path, {
    overwrite: true,
    permission: jobFilePermission,
    ...(replication === undefined ? {} : { replication }),
  });
  try {
    await output.write(contents);
  } finally {
    await output.close();
  }
}

function toNonNegativeLong(value: number | bigint, name: string): bigint {
  const result = typeof value === 'bigint'
    ? value
    : Number.isSafeInteger(value) ? BigInt(value) : undefined;
  if (result === undefined || result < 0n || result > (1n << 63n) - 1n) {
    throw new RangeError(`${name} must be a nonnegative signed 64-bit integer`);
  }
  return result;
}
