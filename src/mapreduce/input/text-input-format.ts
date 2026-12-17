import type { Configuration } from '../../common/config/configuration.js';
import { FileStatus } from '../../common/fs/file-status.js';
import { FileSystem } from '../../common/fs/file-system.js';
import { HadoopIOException } from '../../common/fs/errors.js';
import { Path } from '../../common/fs/path.js';
import { CompressionCodecFactory } from '../../common/io/compression-codec-factory.js';
import { FileInputFormat, splitEscapedPaths } from './file-input-format.js';
import { FileSplit } from './file-split.js';
import { LineRecordReader } from './line-record-reader.js';

export const TEXT_INPUT_FORMAT_CLASS_NAME = 'org.apache.hadoop.mapreduce.lib.input.TextInputFormat';

export const FILEINPUTFORMAT_SPLIT_MAXSIZE = 'mapreduce.input.fileinputformat.split.maxsize';
export const FILEINPUTFORMAT_SPLIT_MINSIZE = 'mapreduce.input.fileinputformat.split.minsize';
export const FILEINPUTFORMAT_NUM_INPUT_FILES = 'mapreduce.input.fileinputformat.numinputfiles';
export const FILEINPUTFORMAT_INPUT_DIR_RECURSIVE = 'mapreduce.input.fileinputformat.input.dir.recursive';
export const FILEINPUTFORMAT_NONRECURSIVE_IGNORE_SUBDIRS =
  'mapreduce.input.fileinputformat.input.dir.nonrecursive.ignore.subdirs';

const minimumFormatSplitSize = 1n;
const defaultMinimumSplitSize = 1n;
const maximumLong = (1n << 63n) - 1n;
const splitSlopNumerator = 11n;
const splitSlopDenominator = 10n;

export interface TextInputFormatOptions {
  readonly configuration?: Configuration;
  readonly pathFilter?: (path: Path) => boolean;
}

/** Hadoop TextInputFormat input discovery and split generation. */
export class TextInputFormat extends FileInputFormat {
  readonly #configuration: Configuration | undefined;
  readonly #pathFilter: ((path: Path) => boolean) | undefined;

  constructor(options: TextInputFormatOptions = {}) {
    super();
    this.#configuration = options.configuration;
    this.#pathFilter = options.pathFilter;
  }

  createRecordReader(): LineRecordReader {
    return this.#configuration === undefined
      ? new LineRecordReader()
      : new LineRecordReader({ configuration: this.#configuration });
  }

  async getSplits(
    fileSystem: FileSystem,
    inputPaths: string | readonly (Path | string)[] = FileInputFormat.getInputPaths(
      this.#configuration ?? fileSystem.getConf(),
    ),
  ): Promise<FileSplit[]> {
    const configuration = this.#configuration ?? fileSystem.getConf();
    const filesystems = new Map<string, FileSystem>();
    const defaultUri = FileSystem.getDefaultUri(configuration);
    const getFileSystem = (path: Path): FileSystem => {
      const uri = path.toUri();
      const scheme = uri.scheme ?? defaultUri.scheme;
      const authority = uri.scheme === undefined ? uri.authority ?? defaultUri.authority : uri.authority;
      const key = (scheme ?? '') + '://' + (authority ?? '');
      let result = filesystems.get(key);
      if (result === undefined) {
        result = FileSystem.get(path, configuration);
        filesystems.set(key, result);
      }
      return result;
    };
    return FileSystem.withFileSystemScope(() => this.getSplitsFromFileSystems(configuration, inputPaths, getFileSystem));
  }

  private async getSplitsFromFileSystems(
    configuration: Configuration, inputPaths: string | readonly (Path | string)[],
    getFileSystem: (path: Path) => FileSystem,
  ): Promise<FileSplit[]> {
    const recursive = configuration.getBoolean(FILEINPUTFORMAT_INPUT_DIR_RECURSIVE, false);
    const ignoreSubdirectories = !recursive
      && configuration.getBoolean(FILEINPUTFORMAT_NONRECURSIVE_IGNORE_SUBDIRS, false);
    const minimumSplitSize = maximum(minimumFormatSplitSize, configuration.getLong(
      FILEINPUTFORMAT_SPLIT_MINSIZE,
      defaultMinimumSplitSize,
    ));
    const maximumSplitSize = configuration.getLong(FILEINPUTFORMAT_SPLIT_MAXSIZE, maximumLong);
    const codecs = new CompressionCodecFactory(configuration);
    const paths = typeof inputPaths === 'string'
      ? splitEscapedPaths(inputPaths).filter((path) => path.length > 0).map((path) => new Path(path))
      : inputPaths.map((path) => path instanceof Path ? path : new Path(path));
    if (paths.length === 0) throw new HadoopIOException('No MapReduce input paths were provided');
    const files: FileStatus[] = [];
    const pathFilter = (path: Path): boolean => isVisible(path)
      && (this.#pathFilter?.(path) ?? true);

    for (const inputPath of paths) {
      const inputFileSystem = getFileSystem(inputPath);
      const matches = await inputFileSystem.globStatus(inputPath, pathFilter);
      if (matches === null) throw new HadoopIOException(`Input path does not exist: ${inputPath}`);
      if (matches.length === 0) throw new HadoopIOException(`Input pattern ${inputPath} matches 0 files`);
      for (const match of matches) {
        if (!match.isDirectory()) {
          files.push(match);
        } else if (recursive) {
          await collectRecursive(inputFileSystem, match.getPath(), pathFilter, files);
        } else {
          for (const child of await inputFileSystem.listStatus(match.getPath())) {
            if (!pathFilter(child.getPath())) continue;
            if (child.isDirectory() && ignoreSubdirectories) continue;
            files.push(child);
          }
        }
      }
    }

    configuration.setLong(FILEINPUTFORMAT_NUM_INPUT_FILES, BigInt(files.length));
    const splits: FileSplit[] = [];
    for (const file of files) {
      const path = file.getPath();
      const length = file.isDirectory() ? 0n : file.getLen();
      if (length === 0n) {
        splits.push(new FileSplit(path, 0n, 0n));
        continue;
      }

      const fileSystemForPath = getFileSystem(path);
      const blockLocations = await fileSystemForPath.getFileBlockLocations(path, 0n, length);
      if (blockLocations.length === 0) {
        throw new HadoopIOException(`No block locations returned for input file ${path} with length ${length}`);
      }
      const codec = codecs.getCodec(path);
      if (codec !== undefined && codec.splittable !== true) {
        splits.push(new FileSplit(path, 0n, length, blockLocations[0]!.hosts));
        continue;
      }

      const configuredBlockSize = file.getBlockSize();
      const blockSize = configuredBlockSize > 0n ? configuredBlockSize : fileSystemForPath.getDefaultBlockSize(path);
      const splitSize = computeSplitSize(blockSize, minimumSplitSize, maximumSplitSize);
      let bytesRemaining = length;
      while (bytesRemaining * splitSlopDenominator > splitSize * splitSlopNumerator) {
        const start = length - bytesRemaining;
        splits.push(new FileSplit(path, start, splitSize, getBlockHosts(blockLocations, start)));
        bytesRemaining -= splitSize;
      }
      if (bytesRemaining !== 0n) {
        const start = length - bytesRemaining;
        splits.push(new FileSplit(path, start, bytesRemaining, getBlockHosts(blockLocations, start)));
      }
    }
    return splits;
  }
}

async function collectRecursive(
  fileSystem: FileSystem,
  directory: Path,
  pathFilter: (path: Path) => boolean,
  files: FileStatus[],
): Promise<void> {
  for (const child of await fileSystem.listStatus(directory)) {
    const path = child.getPath();
    if (!pathFilter(path)) continue;
    if (child.isDirectory()) await collectRecursive(fileSystem, path, pathFilter, files);
    else files.push(child);
  }
}

function computeSplitSize(blockSize: bigint, minimum: bigint, maximumSize: bigint): bigint {
  const upperBound = blockSize < maximumSize ? blockSize : maximumSize;
  return upperBound > minimum ? upperBound : minimum;
}

function getBlockHosts(
  locations: Awaited<ReturnType<FileSystem['getFileBlockLocations']>>,
  offset: bigint,
): readonly string[] {
  const block = locations.find((location) => location.offset <= offset
    && offset < location.offset + location.length);
  if (block === undefined) throw new HadoopIOException(`Input split offset ${offset} is outside the returned block locations`);
  return block.hosts;
}

function isVisible(path: Path): boolean {
  const name = path.getName();
  return !name.startsWith('_') && !name.startsWith('.');
}

function maximum(left: bigint, right: bigint): bigint {
  return left > right ? left : right;
}
