import { DataInputBuffer, IOException, WritableUtils } from '../../common/io/index.js';
import type { HadoopInputSplit, JobSplitMetaInfo } from './job-split-writer.js';
import { JOB_SPLIT_METAINFO_VERSION } from './job-split-writer.js';
import { FileSplit, FILE_SPLIT_CLASS_NAME } from '../input/file-split.js';

const splitFileHeader = Buffer.from('SPL', 'utf8');
const metaInfoFileHeader = Buffer.from('META-SPL', 'utf8');
const splitFileVersion = JOB_SPLIT_METAINFO_VERSION;
const minimumMetaInfoBytesPerSplit = 3;

export interface JobSplitReaderOptions {
  readonly createSplit?: (className: string) => HadoopInputSplit;
}

export interface DecodedJobSplit {
  readonly className: string;
  readonly split: HadoopInputSplit;
  readonly metaInfo: JobSplitMetaInfo;
}

/** Decode Hadoop 3.5 job.split and job.splitmetainfo artifacts. */
export function decodeJobSplitFiles(
  splitFile: Uint8Array,
  metaInfoFile: Uint8Array,
  options: JobSplitReaderOptions = {},
): DecodedJobSplit[] {
  const splitBytes = Buffer.from(splitFile);
  const metaInfo = decodeJobSplitMetaInfo(metaInfoFile);
  const splitInput = new DataInputBuffer(splitBytes);
  readHeader(splitInput, splitFileHeader, 'job.split');
  const version = splitInput.readInt();
  if (version !== splitFileVersion) {
    throw new IOException(`Unsupported job.split version ${version}; expected ${splitFileVersion}`);
  }

  const results: DecodedJobSplit[] = [];
  let previousOffset = BigInt(splitInput.getPosition());
  const createSplit = options.createSplit ?? createDefaultSplit;
  for (let index = 0; index < metaInfo.length; index += 1) {
    const item = metaInfo[index]!;
    const startOffset = item.startOffset;
    if (startOffset !== previousOffset || startOffset >= BigInt(splitBytes.byteLength)) {
      throw new IOException(`Invalid or noncontiguous job split offset ${startOffset} at index ${index}`);
    }
    const endOffset = index + 1 < metaInfo.length
      ? metaInfo[index + 1]!.startOffset
      : BigInt(splitBytes.byteLength);
    if (endOffset <= startOffset || endOffset > BigInt(splitBytes.byteLength)) {
      throw new IOException(`Invalid job split range ${startOffset}..${endOffset} at index ${index}`);
    }

    const record = new DataInputBuffer(splitBytes.subarray(Number(startOffset), Number(endOffset)));
    const className = WritableUtils.readStringSafely(record, record.available());
    if (className.length === 0) throw new IOException(`Input split class name is empty at index ${index}`);
    const split = createSplit(className);
    split.readFields(record);
    if (record.available() !== 0) {
      throw new IOException(`Input split ${className} at index ${index} left ${record.available()} unread bytes`);
    }
    const splitLength = toNonNegativeLong(split.getLength(), `Input split ${index} length`);
    if (splitLength !== item.inputDataLength) {
      throw new IOException(
        `Input split ${className} at index ${index} has length ${splitLength}; metadata records ${item.inputDataLength}`,
      );
    }
    results.push({ className, split, metaInfo: item });
    previousOffset = endOffset;
  }

  if (previousOffset !== BigInt(splitBytes.byteLength)) {
    throw new IOException(`job.split has ${splitBytes.byteLength - Number(previousOffset)} trailing bytes`);
  }
  return results;
}

/** Decode the locality and byte-range metadata Hadoop stores beside the split payloads. */
export function decodeJobSplitMetaInfo(metaInfoFile: Uint8Array): JobSplitMetaInfo[] {
  const input = new DataInputBuffer(metaInfoFile);
  readHeader(input, metaInfoFileHeader, 'job.splitmetainfo');
  const version = WritableUtils.readVInt(input);
  if (version !== JOB_SPLIT_METAINFO_VERSION) {
    throw new IOException(
      `Unsupported job.splitmetainfo version ${version}; expected ${JOB_SPLIT_METAINFO_VERSION}`,
    );
  }

  const splitCount = WritableUtils.readVIntInRange(input, 0, 0x7fffffff);
  if (splitCount > Math.floor(input.available() / minimumMetaInfoBytesPerSplit)) {
    throw new IOException(`job.splitmetainfo split count ${splitCount} exceeds the available metadata bytes`);
  }

  const metadata: JobSplitMetaInfo[] = [];
  let previousOffset = -1n;
  for (let index = 0; index < splitCount; index += 1) {
    if (input.available() < minimumMetaInfoBytesPerSplit) {
      throw new IOException(`Truncated job.splitmetainfo entry at index ${index}`);
    }
    const locationCount = WritableUtils.readVIntInRange(input, 0, input.available() - 2);
    const locations: string[] = [];
    for (let locationIndex = 0; locationIndex < locationCount; locationIndex += 1) {
      locations.push(WritableUtils.readStringSafely(input, input.available()));
    }
    const startOffset = WritableUtils.readVLong(input);
    const inputDataLength = WritableUtils.readVLong(input);
    if (startOffset < 0n || inputDataLength < 0n) {
      throw new IOException(`Negative split offset or length at metadata index ${index}`);
    }
    if (startOffset <= previousOffset) {
      throw new IOException(`Split offsets are not strictly increasing at metadata index ${index}`);
    }
    metadata.push({ locations, startOffset, inputDataLength });
    previousOffset = startOffset;
  }

  if (input.available() !== 0) {
    throw new IOException(`job.splitmetainfo has ${input.available()} trailing bytes`);
  }
  return metadata;
}

function readHeader(input: DataInputBuffer, expected: Buffer, fileName: string): void {
  if (input.available() < expected.byteLength) throw new IOException(`${fileName} is missing its file header`);
  const actual = Buffer.alloc(expected.byteLength);
  input.readFully(actual);
  if (!actual.equals(expected)) throw new IOException(`${fileName} has an invalid file header`);
}

function createDefaultSplit(className: string): HadoopInputSplit {
  if (className === FILE_SPLIT_CLASS_NAME) return new FileSplit('/', 0n, 0n);
  throw new IOException(`No Writable split factory is registered for ${className}`);
}

function toNonNegativeLong(value: number | bigint, name: string): bigint {
  const result = typeof value === 'bigint'
    ? value
    : Number.isSafeInteger(value) ? BigInt(value) : undefined;
  if (result === undefined || result < 0n || result > (1n << 63n) - 1n) {
    throw new IOException(`${name} must be a nonnegative signed 64-bit integer`);
  }
  return result;
}
