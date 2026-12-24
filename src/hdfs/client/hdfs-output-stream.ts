import { IOException } from '../../common/io/index.js';
import { UnsupportedOperationException } from '../../common/fs/errors.js';
import type { HdfsDataNodeBlockWriterOptions } from './data-node-writer.js';
import {
  defaultHdfsBlockWriteRetries, HdfsBlockPipeline, HdfsExcludedDataNodes, openHdfsBlock, validateHdfsBlockWriteRetries,
  type HdfsBlockPipelineOptions,
} from './hdfs-block-pipeline.js';
import type { HdfsDataNodeInfo, HdfsLocatedBlock } from '../protocol/block-locations.js';
import { HdfsSyncFlag, hdfsSyncFlags } from '../protocol/sync-flag.js';

export interface HdfsOutputStreamOptions {
  readonly fileId: bigint;
  readonly blockSize: bigint;
  readonly initialPosition?: bigint;
  readonly previousBlock?: HdfsLocatedBlock;
  readonly appendBlock?: HdfsLocatedBlock;
  readonly blockWriter: Omit<HdfsDataNodeBlockWriterOptions, 'blockSize'>;
  readonly addBlock: (
    previousBlock?: HdfsLocatedBlock, excludedNodes?: readonly HdfsDataNodeInfo[],
  ) => Promise<HdfsLocatedBlock>;
  /** How often to ask for another block after the DataNodes of a new one could not be reached. */
  readonly blockWriteRetries?: number;
  readonly fsync?: (lastBlockLength: bigint) => Promise<void>;
  readonly updateBlockForPipeline?: (block: HdfsLocatedBlock) => Promise<HdfsLocatedBlock>;
  readonly updatePipeline?: (oldBlock: HdfsLocatedBlock, newBlock: HdfsLocatedBlock) => Promise<void>;
  readonly releaseLease?: () => void;
  readonly abandonBlock: (block: HdfsLocatedBlock) => Promise<void>;
  readonly complete: (lastBlock?: HdfsLocatedBlock) => Promise<boolean>;
  readonly completeRetries?: number;
  readonly completeRetryDelayMs?: number;
  readonly completeRetryMaxDelayMs?: number;
}

/** Sequential HDFS file writer backed by NameNode and DataNode RPCs. */
export class HdfsOutputStream {
  readonly #options: HdfsOutputStreamOptions;
  readonly #excludedNodes = new HdfsExcludedDataNodes();
  #writer: HdfsBlockPipeline | undefined;
  #currentBlock: HdfsLocatedBlock | undefined;
  #currentBlockBytes = 0n;
  #lastBlock: HdfsLocatedBlock | undefined;
  #appendBlock: HdfsLocatedBlock | undefined;
  #appendingExistingBlock = false;
  #blockNeedsPersistence = false;
  #hasAllocatedBlock = false;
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
    validateHdfsBlockWriteRetries(options.blockWriteRetries ?? defaultHdfsBlockWriteRetries);
    if (!Number.isSafeInteger(retries) || retries < 0) throw new RangeError(`Invalid HDFS completion retry count: ${retries}`);
    if (!Number.isSafeInteger(delay) || delay < 0) throw new RangeError(`Invalid HDFS completion retry delay: ${delay}`);
    if (!Number.isSafeInteger(maximumDelay) || maximumDelay < delay) {
      throw new RangeError(`Invalid maximum HDFS completion retry delay: ${maximumDelay}`);
    }
    this.#options = options;
    this.#position = options.initialPosition ?? 0n;
    this.#lastBlock = options.previousBlock;
    this.#appendBlock = options.appendBlock;
    if (this.#appendBlock !== undefined && (options.updateBlockForPipeline === undefined || options.updatePipeline === undefined
      || this.#appendBlock.numBytes >= options.blockSize
      || this.#appendBlock.fileOffset + this.#appendBlock.numBytes !== this.#position)) {
      throw new IOException('Invalid HDFS append block or pipeline callbacks');
    }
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
    return this.flushOrSync(false, new Set());
  }

  hsync(flags: Iterable<HdfsSyncFlag> = []): Promise<void> {
    return this.flushOrSync(true, hdfsSyncFlags(flags));
  }

  hasCapability(capability: string): boolean {
    return capability.toLowerCase() === 'hflush' || capability.toLowerCase() === 'hsync';
  }

  private flushOrSync(sync: boolean, flags: ReadonlySet<HdfsSyncFlag>): Promise<void> {
    return this.runSerially(async () => {
      this.ensureWritable();
      try {
        if (flags.has(HdfsSyncFlag.END_BLOCK) && this.#writer !== undefined) {
          await this.finishCurrentBlock(true);
        } else if (sync) {
          await this.#writer?.sync();
        } else {
          await this.#writer?.flush();
        }
      } catch (error) {
        throw await this.captureFailure(error);
      }
      if (this.#blockNeedsPersistence || flags.has(HdfsSyncFlag.UPDATE_LENGTH)) {
        if (this.#options.fsync === undefined) {
          if (flags.has(HdfsSyncFlag.UPDATE_LENGTH)) {
            throw new UnsupportedOperationException('Updating the HDFS file length requires an fsync callback');
          }
          this.#blockNeedsPersistence = false;
          return;
        }
        const length = this.#hasAllocatedBlock
          ? this.#currentBlock === undefined ? this.#lastBlock?.numBytes ?? -1n : this.#currentBlockBytes
          : -1n;
        await this.#options.fsync(length);
        this.#blockNeedsPersistence = false;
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

  abort(): Promise<void> {
    return this.runSerially(async () => {
      if (this.#closed) return;
      this.#closed = true;
      const acknowledgedLength = this.#writer?.getAcknowledgedLength() ?? 0n;
      this.#writer?.close();
      this.#writer = undefined;
      try {
        if (this.#currentBlock !== undefined && !this.#appendingExistingBlock && acknowledgedLength === 0n) {
          await this.#options.abandonBlock(this.#currentBlock);
        }
      } finally {
        this.#options.releaseLease?.();
      }
    });
  }

  private async openNextBlock(): Promise<void> {
    if (this.#appendBlock !== undefined) {
      this.#appendingExistingBlock = true;
      this.#currentBlock = this.#appendBlock;
      this.#currentBlockBytes = this.#appendBlock.numBytes;
      this.#writer = await HdfsBlockPipeline.append(this.#appendBlock, this.getPipelineOptions());
      this.#appendBlock = undefined;
      this.#hasAllocatedBlock = true;
      this.#blockNeedsPersistence = true;
      return;
    }
    this.#currentBlockBytes = 0n;
    this.#writer = await openHdfsBlock({
      retries: this.#options.blockWriteRetries ?? defaultHdfsBlockWriteRetries,
      excludedNodes: this.#excludedNodes,
      allocate: (excludedNodes) => this.#options.addBlock(this.#lastBlock, excludedNodes),
      open: (block) => {
        this.#currentBlock = block;
        if (block.fileOffset !== this.#position) {
          throw new IOException(`NameNode allocated block at file offset ${block.fileOffset}; expected ${this.#position}`);
        }
        return HdfsBlockPipeline.create(block, this.getPipelineOptions());
      },
      abandon: async (block) => {
        await this.#options.abandonBlock(block);
        this.#currentBlock = undefined;
      },
    });
    this.#hasAllocatedBlock = true;
    this.#blockNeedsPersistence = true;
  }

  private getPipelineOptions(): HdfsBlockPipelineOptions {
    const { updateBlockForPipeline, updatePipeline } = this.#options;
    return {
      blockWriter: { ...this.#options.blockWriter, blockSize: this.#options.blockSize },
      ...(updateBlockForPipeline === undefined ? {} : { updateBlockForPipeline }),
      ...(updatePipeline === undefined ? {} : { updatePipeline }),
    };
  }

  private async finishCurrentBlock(syncBlock = false): Promise<void> {
    if (this.#writer === undefined || this.#currentBlock === undefined) return;
    this.#lastBlock = await this.#writer.finish(syncBlock);
    this.#writer = undefined;
    this.#currentBlock = undefined;
    this.#currentBlockBytes = 0n;
    this.#appendingExistingBlock = false;
  }

  private ensureWritable(): void {
    if (this.#closed) throw new IOException('HDFS output stream is closed');
    if (this.#failure !== undefined) throw this.#failure;
  }

  private async captureFailure(error: unknown): Promise<Error> {
    if (this.#failure === undefined) this.#failure = asError(error);
    const acknowledgedLength = this.#writer?.getAcknowledgedLength() ?? 0n;
    this.#writer?.close();
    this.#writer = undefined;
    // Acknowledged data must stay in the file, so only lease recovery can finish its block now.
    if (this.#appendingExistingBlock || acknowledgedLength > 0n) {
      this.#options.releaseLease?.();
      this.#failure = new IOException(this.#appendingExistingBlock
        ? 'HDFS append failed and the existing block requires lease recovery'
        : `HDFS write failed and ${acknowledgedLength} acknowledged bytes of its last block require lease recovery`,
      { cause: this.#failure });
      return this.#failure;
    }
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
    this.#options.releaseLease?.();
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
