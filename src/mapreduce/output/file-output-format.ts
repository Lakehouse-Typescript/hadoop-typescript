import { Configuration } from '../../common/config/configuration.js';
import { FileSystem } from '../../common/fs/file-system.js';
import { FileAlreadyExistsException, IllegalArgumentException } from '../../common/fs/errors.js';
import { Path } from '../../common/fs/path.js';
import type { JobContext } from '../job-context.js';
import { OutputFormat } from '../classes.js';
import { FileOutputCommitter } from './file-output-committer.js';
import type { TaskAttemptContext } from '../classes.js';

export const FILE_OUTPUT_FORMAT_CLASS_NAME = 'org.apache.hadoop.mapreduce.lib.output.FileOutputFormat';
export const FILE_OUTPUT_DIR = 'mapreduce.output.fileoutputformat.outputdir';

type ConfigurationSource = Configuration | Pick<JobContext, 'getConfiguration'>;

/** Common output path configuration and validation for file-backed formats. */
export abstract class FileOutputFormat extends OutputFormat {
  static readonly OUTDIR = FILE_OUTPUT_DIR;

  static setOutputPath(source: ConfigurationSource, outputPath: Path | string): void {
    const configuration = getConfiguration(source);
    const path = outputPath instanceof Path ? outputPath : new Path(outputPath);
    const fileSystem = FileSystem.get(path, configuration);
    configuration.set(FILE_OUTPUT_DIR, fileSystem.makeQualified(path).toString());
  }

  static getOutputPath(source: ConfigurationSource): Path | null {
    const value = getConfiguration(source).get(FILE_OUTPUT_DIR);
    return value === undefined ? null : new Path(value);
  }

  static async checkOutputSpecs(source: ConfigurationSource): Promise<{ fileSystem: FileSystem; outputPath: Path }> {
    const configuration = getConfiguration(source);
    const outputPath = this.getOutputPath(configuration);
    if (outputPath === null) throw new IllegalArgumentException('Output directory is not set');
    const fileSystem = FileSystem.get(outputPath, configuration);
    if (await fileSystem.exists(outputPath)) {
      throw new FileAlreadyExistsException(`Output directory already exists: ${outputPath}`);
    }
    return { fileSystem, outputPath };
  }

  override async checkOutputSpecs(
    _fileSystem: FileSystem,
    _outputPath: Path,
    configuration: Configuration,
  ): Promise<void> {
    await FileOutputFormat.checkOutputSpecs(configuration);
  }

  override getOutputCommitter(context: TaskAttemptContext): FileOutputCommitter {
    const configuration = context.getConfiguration();
    const outputPath = FileOutputFormat.getOutputPath(configuration);
    if (outputPath === null) throw new IllegalArgumentException('Output directory is not set');
    return new FileOutputCommitter(FileSystem.get(outputPath, configuration), outputPath, configuration);
  }
}

function getConfiguration(source: ConfigurationSource): Configuration {
  return source instanceof Configuration ? source : source.getConfiguration();
}
