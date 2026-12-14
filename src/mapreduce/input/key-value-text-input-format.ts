import type { Configuration } from '../../common/config/configuration.js';
import type { FileSystem } from '../../common/fs/file-system.js';
import { Path } from '../../common/fs/path.js';
import { FileInputFormat } from './file-input-format.js';
import { FileSplit } from './file-split.js';
import {
  KeyValueLineRecordReader,
  type KeyValueLineRecordReaderOptions,
} from './key-value-line-record-reader.js';
import { TextInputFormat } from './text-input-format.js';
import type { TextInputFormatOptions } from './text-input-format.js';

export const KEY_VALUE_TEXT_INPUT_FORMAT_CLASS_NAME =
  'org.apache.hadoop.mapreduce.lib.input.KeyValueTextInputFormat';

export interface KeyValueTextInputFormatOptions extends TextInputFormatOptions {}

/** Discovers TextInputFormat splits and parses each line into Text key/value pairs. */
export class KeyValueTextInputFormat extends FileInputFormat {
  readonly #configuration: Configuration | undefined;
  readonly #textInputFormat: TextInputFormat;

  constructor(options: KeyValueTextInputFormatOptions = {}) {
    super();
    this.#configuration = options.configuration;
    this.#textInputFormat = new TextInputFormat(options);
  }

  createRecordReader(): KeyValueLineRecordReader {
    const options: KeyValueLineRecordReaderOptions = this.#configuration === undefined
      ? {}
      : { configuration: this.#configuration };
    return new KeyValueLineRecordReader(options);
  }

  getSplits(
    fileSystem: FileSystem,
    inputPaths: string | readonly (Path | string)[] = FileInputFormat.getInputPaths(
      this.#configuration ?? fileSystem.getConf(),
    ),
  ): Promise<FileSplit[]> {
    return this.#textInputFormat.getSplits(fileSystem, inputPaths);
  }
}
