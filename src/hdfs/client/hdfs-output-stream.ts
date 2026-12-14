import { IOException } from '../../common/io/index.js';
import { HdfsDataNodeBlockWriter, type HdfsDataNodeBlockWriterOptions } from './data-node-writer.js';
import type { HdfsLocatedBlock } from '../protocol/block-locations.js';

export interface HdfsOutputStreamOptions {
  readonly fileId: bigint;
  readonly blockSize: bigint;
  readonly initialPosition?: bigint;
  readonly previousBlock?: HdfsLocatedBlock;
  readonly blockWriter: Omit<HdfsDataNodeBlockWriterOptions, 'blockSize'>;
  readonly addBlock: (previousBlock?: HdfsLocatedBlock) => Promise<HdfsLocatedBlock>;
  readonly abandonBlock: (block: HdfsLocatedBlock) => Promise<void>;
  readonly complete: (lastBlock?: HdfsLocatedBlock) => Promise<boolean>;
  readonly completeRetries?: number;
  readonly completeRetryDelayMs?: number;
  readonly completeRetryMaxDelayMs?: number;
}

/** Sequential HDFS file writer backed by NameNode and DataNode RPCs. */
export class HdfsOutputStream {
  readonly #options: HdfsOutputStreamOptions;
  #writer: HdfsDataNodeBlockWriter | undefined;
  #currentBlock: HdfsLocatedBlock | undefined;
  #currentBlockBytes = 0n;
  #lastBlock: HdfsLocatedBlock | undefined;
  #position = 0n;
  #closed = false;
  #failure: Error | undefined;
  #tail: Promise<void> = Promise.resolve();

  constructor(options: HdfsOutputStreamOptions) {
    if (options.fileId < 0n) throw new RangeError(`Invalid HDFS file ID: ${options.fileId}`);
    if (options.blockSize <= 0n) throw new RangeError(`Invalid HDFS block size: ${options.blockSize}`);
    if ((options.initialPosition ?? 0n) < 0n) throw new RangeError(`Invalid initial HDFS file position: ${options.initialPosition}`);
    const retries = options.completeRetries ?? 5;
    const delay = options.completeRetryDelayMs ?? 400;
    const maximumDelay = options.completeRetryMaxDelayMs ?? 60_000;
    if (!Number.isSafeInteger(retries) || retries < 0) throw new RangeError(`Invalid HDFS completion retry count: ${retries}`);
    if (!Number.isSafeInteger(delay) || delay < 0) throw new RangeError(`Invalid HDFS completion retry delay: ${delay}`);
    if (!Number.isSafeInteger(maximumDelay) || maximumDelay < delay) {
      throw new RangeError(`Invalid maximum HDFS completion retry delay: ${maximumDelay}`);
    }
    this.#options = options;
    this.#position = options.initialPosition ?? 0n;
    this.#lastBlock = options.previousBlock;
  }

  getPos(): bigint {
    return this.#position;
  }

  write(data: Uint8Array | string, offset?: number, length?: number): Promise<void> {
    const bytes = typeof data === 'string' ? Buffer.from(data, 'utf8') : data;
    const start = offset ?? 0;
    const count = length ?? bytes.byteLength - start;
    validateBufferRange(bytes, start, count);
    return this.runSerially(async () => {
      this.ensureWritable();
      try {
        let written = 0;
        while (written < count) {
          if (this.#writer === undefined) await this.openNextBlock();
          const availableInBlock = this.#options.blockSize - this.#currentBlockBytes;
          const chunkLength = Math.min(count - written, Number(availableInBlock));
          const chunk = bytes.subarray(start + written, start + written + chunkLength);
          await this.#writer!.write(chunk);
          this.#currentBlockBytes += BigInt(chunkLength);
          this.#position += BigInt(chunkLength);
          written += chunkLength;
          if (this.#currentBlockBytes === this.#options.blockSize) await this.finishCurrentBlock();
        }
      } catch (error) {
        throw await this.captureFailure(error);
      }
    });
  }

  flush(): Promise<void> {
    return this.runSerially(async () => {
      this.ensureWritable();
      try {
        await this.#writer?.flush();
      } catch (error) {
        throw await this.captureFailure(error);
      }
    });
  }

  hflush(): Promise<void> {
    return this.flush();
  }

  hsync(): Promise<void> {
    return this.runSerially(async () => {
      this.ensureWritable();
      try {
        await this.#writer?.sync();
      } catch (error) {
        throw await this.captureFailure(error);
      }
    });
  }

  close(): Promise<void> {
    return this.runSerially(async () => {
      if (this.#closed) return;
      if (this.#failure !== undefined) throw this.#failure;
      if (this.#writer !== undefined) {
        try {
          await this.finishCurrentBlock();
        } catch (error) {
          throw await this.captureFailure(error);
        }
      }
      await this.completeFile();
      this.#closed = true;
    });
  }

  private async openNextBlock(): Promise<void> {
    const block = await this.#options.addBlock(this.#lastBlock);
    this.#currentBlock = block;
    if (block.fileOffset !== this.#position) {
      throw new IOException(`NameNode allocated block at file offset ${block.fileOffset}; expected ${this.#position}`);
    }
    this.#currentBlockBytes = 0n;
    this.#writer = await HdfsDataNodeBlockWriter.connect(block, {
      ...this.#options.blockWriter,
      blockSize: this.#options.blockSize,
    });
  }

  private async finishCurrentBlock(): Promise<void> {
    if (this.#writer === undefined || this.#currentBlock === undefined) return;
    const writer = this.#writer;
    try {
      this.#lastBlock = await writer.finish();
      this.#writer = undefined;
      this.#currentBlock = undefined;
      this.#currentBlockBytes = 0n;
    } catch (error) {
      this.#failure = asError(error);
      writer.close();
      this.#writer = undefined;
      throw this.#failure;
    }
  }

  private ensureWritable(): void {
    if (this.#closed) throw new IOException('HDFS output stream is closed');
    if (this.#failure !== undefined) throw this.#failure;
  }

  private async captureFailure(error: unknown): Promise<Error> {
    if (this.#failure === undefined) this.#failure = asError(error);
    this.#writer?.close();
    this.#writer = undefined;
    if (this.#currentBlock !== undefined) {
      try {
        await this.#options.abandonBlock(this.#currentBlock);
        this.#currentBlock = undefined;
        this.#currentBlockBytes = 0n;
      } catch (abandonError) {
        this.#failure = new IOException('HDFS write failed and its open block could not be abandoned', {
          cause: new AggregateError([this.#failure, asError(abandonError)]),
        });
      }
    }
    try {
      await this.completeFile();
    } catch (completionError) {
      this.#failure = new IOException('HDFS write failed and the valid file prefix could not be completed', {
        cause: new AggregateError([this.#failure, asError(completionError)]),
      });
    }
    return this.#failure;
  }

  private async completeFile(): Promise<void> {
    const retries = this.#options.completeRetries ?? 5;
    const maximumDelay = this.#options.completeRetryMaxDelayMs ?? 60_000;
    let delay = this.#options.completeRetryDelayMs ?? 400;
    for (let attempt = 0; attempt <= retries; attempt += 1) {
      if (await this.#options.complete(this.#lastBlock)) return;
      if (attempt === retries) break;
      await wait(delay);
      delay = Math.min(delay * 2, maximumDelay);
    }
    throw new IOException('NameNode did not complete the HDFS file after the configured retries');
  }

  private runSerially<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.#tail.then(operation);
    this.#tail = result.then(() => undefined, () => undefined);
    return result;
  }
}

function validateBufferRange(buffer: Uint8Array, offset: number, length: number): void {
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length)
    || offset < 0 || length < 0 || offset + length > buffer.byteLength) {
    throw new RangeError(`Invalid buffer range: offset=${offset}, length=${length}, size=${buffer.byteLength}`);
  }
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new IOException(String(error));
}

function wait(durationMs: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, durationMs));
}
