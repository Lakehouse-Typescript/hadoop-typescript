import type { Configuration } from '../../common/config/configuration.js';
import { HadoopIOException } from '../../common/fs/errors.js';
import type { FileSystem } from '../../common/fs/file-system.js';
import { Text } from '../../common/io/bytes-writable.js';
import { FileSplit } from './file-split.js';
import { LineRecordReader } from './line-record-reader.js';

export const KEY_VALUE_SEPARATOR =
  'mapreduce.input.keyvaluelinerecordreader.key.value.separator';
export const KEY_VALUE_SEPERATOR = KEY_VALUE_SEPARATOR;

export interface KeyValueLineRecordReaderOptions {
  readonly configuration?: Configuration;
}

/** Splits each TextInputFormat line at its first key/value separator byte. */
export class KeyValueLineRecordReader {
  readonly #configuration: Configuration | undefined;
  #lineRecordReader: LineRecordReader | undefined;
  #separator = 0x09;
  #initialized = false;
  #closed = false;
  #key: Text | null = null;
  #value: Text | null = null;

  constructor(options: KeyValueLineRecordReaderOptions = {}) {
    this.#configuration = options.configuration;
  }

  async initialize(fileSystem: FileSystem, split: FileSplit): Promise<void> {
    if (this.#initialized || this.#lineRecordReader !== undefined) {
      throw new HadoopIOException('KeyValueLineRecordReader has already been initialized');
    }
    if (this.#closed) throw new HadoopIOException('KeyValueLineRecordReader is closed');

    const configuration = this.#configuration ?? fileSystem.getConf();
    const separator = configuration.get(KEY_VALUE_SEPARATOR, '\t');
    if (separator.length === 0) throw new RangeError('Key/value separator must not be empty');
    this.#separator = separator.charCodeAt(0) & 0xff;
    this.#lineRecordReader = this.#configuration === undefined
      ? new LineRecordReader()
      : new LineRecordReader({ configuration: this.#configuration });

    try {
      await this.#lineRecordReader.initialize(fileSystem, split);
      this.#initialized = true;
    } catch (error) {
      await this.close();
      throw error;
    }
  }

  async nextKeyValue(): Promise<boolean> {
    this.ensureInitialized();
    if (!await this.#lineRecordReader!.nextKeyValue()) return false;

    const line = this.#lineRecordReader!.getCurrentValue();
    if (line === null) return false;
    const bytes = line.getBytes();
    const length = line.getLength();
    const separatorPosition = KeyValueLineRecordReader.findSeparator(
      bytes,
      0,
      length,
      this.#separator,
    );

    this.#key ??= new Text();
    this.#value ??= new Text();
    KeyValueLineRecordReader.setKeyValue(this.#key, this.#value, bytes, length, separatorPosition);
    return true;
  }

  getCurrentKey(): Text | null {
    return this.#key;
  }

  getCurrentValue(): Text | null {
    return this.#value;
  }

  getKeyClass(): typeof Text {
    return Text;
  }

  getProgress(): number {
    return this.#lineRecordReader?.getProgress() ?? 0;
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    await this.#lineRecordReader?.close();
  }

  static findSeparator(utf: Uint8Array, start: number, length: number, separator: number): number {
    for (let index = start; index < start + length; index += 1) {
      if (utf[index] === separator) return index;
    }
    return -1;
  }

  static setKeyValue(key: Text, value: Text, line: Uint8Array, lineLength: number, position: number): void {
    if (position === -1) {
      key.set(line, 0, lineLength);
      value.set('');
    } else {
      key.set(line, 0, position);
      value.set(line, position + 1, lineLength - position - 1);
    }
  }

  private ensureInitialized(): void {
    if (!this.#initialized || this.#closed || this.#lineRecordReader === undefined) {
      throw new HadoopIOException('KeyValueLineRecordReader is not initialized or has been closed');
    }
  }
}
