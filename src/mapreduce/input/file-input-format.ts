import { Configuration } from '../../common/config/configuration.js';
import { Path } from '../../common/fs/path.js';
import type { JobContext } from '../job-context.js';
import { InputFormat } from '../classes.js';
import type { FileSplit } from './file-split.js';
import type { HadoopInputSplit } from '../split/job-split-writer.js';

export const FILE_INPUT_FORMAT_CLASS_NAME = 'org.apache.hadoop.mapreduce.lib.input.FileInputFormat';
export const FILE_INPUT_DIR = 'mapreduce.input.fileinputformat.inputdir';

type ConfigurationSource = Configuration | Pick<JobContext, 'getConfiguration'>;

/** Common input path configuration for file-backed input formats. */
export abstract class FileInputFormat<SPLIT extends HadoopInputSplit = FileSplit> extends InputFormat<SPLIT> {
  static readonly INPUT_DIR = FILE_INPUT_DIR;

  static setInputPaths(source: ConfigurationSource, ...inputPaths: (Path | string)[]): void {
    const configuration = getConfiguration(source);
    configuration.set(FILE_INPUT_DIR, inputPaths.map((path) => escapePath(String(path))).join(','));
  }

  static addInputPath(source: ConfigurationSource, inputPath: Path | string): void {
    const configuration = getConfiguration(source);
    const encodedPath = escapePath(String(inputPath));
    const existing = configuration.get(FILE_INPUT_DIR);
    configuration.set(FILE_INPUT_DIR, existing === undefined || existing.length === 0
      ? encodedPath
      : `${existing},${encodedPath}`);
  }

  static getInputPaths(source: ConfigurationSource): Path[] {
    const configured = getConfiguration(source).get(FILE_INPUT_DIR, '');
    return splitEscapedPaths(configured).filter((path) => path.length > 0).map((path) => new Path(path));
  }
}

export function splitEscapedPaths(value: string): string[] {
  const paths: string[] = [];
  let current = '';
  let escaped = false;
  for (const character of value) {
    if (escaped) {
      current += character;
      escaped = false;
    } else if (character === '\\') {
      escaped = true;
    } else if (character === ',') {
      paths.push(current);
      current = '';
    } else {
      current += character;
    }
  }
  if (escaped) current += '\\';
  paths.push(current);
  return paths;
}

function escapePath(path: string): string {
  return path.replaceAll('\\', '\\\\').replaceAll(',', '\\,');
}

function getConfiguration(source: ConfigurationSource): Configuration {
  return source instanceof Configuration ? source : source.getConfiguration();
}
