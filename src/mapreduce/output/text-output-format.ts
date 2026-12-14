import { Writable as NodeWritable } from 'node:stream';
import { finished } from 'node:stream/promises';
import { Configuration } from '../../common/config/configuration.js';
import { FileSystem } from '../../common/fs/file-system.js';
import { Path } from '../../common/fs/path.js';
import type { FSDataOutputStream } from '../../common/fs/streams.js';
import { Text } from '../../common/io/bytes-writable.js';
import { CompressionCodecFactory } from '../../common/io/compression-codec-factory.js';
import { GzipCodec } from '../../common/io/compression-codec.js';
import type { CompressionCodec } from '../../common/io/compression-codec.js';
import { IOException } from '../../common/io/errors.js';
import { NullWritable } from '../../common/io/null-writable.js';
import type { RecordWriter } from '../classes.js';
import { FileOutputFormat } from './file-output-format.js';

export { TEXT_OUTPUT_FORMAT_CLASS_NAME } from '../classes.js';
export const TEXT_OUTPUT_FORMAT_SEPARATOR = 'mapreduce.output.textoutputformat.separator';
export const FILE_OUTPUT_COMPRESS = 'mapreduce.output.fileoutputformat.compress';
export const FILE_OUTPUT_COMPRESS_CODEC = 'mapreduce.output.fileoutputformat.compress.codec';

const newline = Buffer.from('\n');

interface CompressedOutput {
  readonly compressor: NodeWritable;
  readonly sink: NodeWritable;
  readonly completion: Promise<void>;
  getFailure(): Error | undefined;
  reportFailure(error: Error): void;
}

/** Writes key/value records as UTF-8 text lines. */
export class TextOutputFormat extends FileOutputFormat {
  override async getRecordWriter(
    fileSystem: FileSystem,
    path: Path,
    configuration: Configuration,
  ): Promise<RecordWriter> {
    const compressed = configuration.getBoolean(FILE_OUTPUT_COMPRESS, false);
    let outputPath = path;
    let codec;
    if (compressed) {
      const codecName = configuration.getClassName(
        FILE_OUTPUT_COMPRESS_CODEC,
        GzipCodec.JAVA_CLASS_NAME,
      );
      codec = new CompressionCodecFactory(configuration).getCodecByClassName(codecName ?? '');
      if (codec === undefined) throw new IOException(`Output compression codec is not registered: ${codecName}`);
      outputPath = new Path(`${path}${codec.getDefaultExtension()}`);
    }
    const output = await fileSystem.create(outputPath, { overwrite: false });
    const separator = Buffer.from(configuration.get(TEXT_OUTPUT_FORMAT_SEPARATOR, '\t'), 'utf8');
    if (codec === undefined) {
      return {
        write: async (key, value) => {
          const keyIsNull = isNullOutput(key);
          const valueIsNull = isNullOutput(value);
          if (keyIsNull && valueIsNull) return;
          if (!keyIsNull) await output.write(outputBytes(key));
          if (!keyIsNull && !valueIsNull) await output.write(separator);
          if (!valueIsNull) await output.write(outputBytes(value));
          await output.write(newline);
        },
        close: () => output.close(),
      };
    }

    const sink = new NodeWritable({
      write(chunk: Buffer, _encoding, callback) {
        void output.write(chunk).then(() => callback(), callback);
      },
    });
    let compressedOutput: CompressedOutput;
    try {
      compressedOutput = createCompressedOutput(codec, sink);
    } catch (error) {
      await output.close().catch(() => {});
      throw error;
    }
    const separatorCopy = Buffer.from(separator);
    return {
      write: async (key, value) => {
        const keyIsNull = isNullOutput(key);
        const valueIsNull = isNullOutput(value);
        if (keyIsNull && valueIsNull) return;
        if (!keyIsNull) await writeCompressed(compressedOutput, outputBytes(key));
        if (!keyIsNull && !valueIsNull) await writeCompressed(compressedOutput, separatorCopy);
        if (!valueIsNull) await writeCompressed(compressedOutput, outputBytes(value));
        await writeCompressed(compressedOutput, newline);
      },
      close: () => closeCompressed(compressedOutput, output),
    };
  }
}

function outputBytes(value: unknown): Buffer {
  if (value instanceof Text) return value.getBytes().subarray(0, value.getLength());
  return Buffer.from(String(value), 'utf8');
}

function isNullOutput(value: unknown): boolean {
  return value === null || value === undefined || value instanceof NullWritable;
}

function createCompressedOutput(codec: CompressionCodec, sink: NodeWritable): CompressedOutput {
  const compressor = codec.createOutputStream(sink);
  let failure: Error | undefined;
  const rememberError = (error: Error): void => {
    failure ??= error;
  };
  compressor.on('error', rememberError);
  sink.on('error', rememberError);
  const completion = finished(sink).then(
    () => undefined,
    (error: Error) => { rememberError(error); },
  );
  return {
    compressor,
    sink,
    completion,
    getFailure: () => failure,
    reportFailure: rememberError,
  };
}

async function writeCompressed(output: CompressedOutput, value: Uint8Array): Promise<void> {
  const previousFailure = output.getFailure();
  if (previousFailure !== undefined) throw previousFailure;
  await new Promise<void>((resolve, reject) => {
    output.compressor.write(value, (error?: Error | null) => {
      if (error !== undefined && error !== null) {
        output.reportFailure(error);
        reject(error);
      } else resolve();
    });
  });
  const failure = output.getFailure();
  if (failure !== undefined) throw failure;
}

async function closeCompressed(output: CompressedOutput, destination: FSDataOutputStream): Promise<void> {
  let failure = output.getFailure();
  if (failure === undefined) {
    try {
      output.compressor.end();
      await output.completion;
      failure = output.getFailure();
    } catch (error) {
      failure = toError(error);
    }
  } else {
    output.compressor.destroy();
    output.sink.destroy();
    await output.completion;
  }
  try {
    await destination.close();
  } catch (error) {
    failure ??= toError(error);
  }
  if (failure !== undefined) throw failure;
}

function toError(error: unknown): Error {
  return error instanceof Error ? error : new IOException(String(error));
}
