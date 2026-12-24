import { constants as bufferConstants } from 'node:buffer';
import { IOException } from '../../common/io/index.js';
import { HdfsDataNodeBlockWriter, HdfsPipelineException, type HdfsDataNodeBlockWriterOptions } from './data-node-writer.js';
import {
  defaultHdfsBlockWriteRetries, HdfsExcludedDataNodes, openHdfsBlock, validateHdfsBlockWriteRetries,
} from './hdfs-block-pipeline.js';
import type { HdfsDataNodeInfo, HdfsLocatedBlock } from '../protocol/block-locations.js';
import { expandHdfsStripedBlockGroup } from '../protocol/block-locations.js';
import {
  encodeHdfsErasureCodingStripe,
} from '../protocol/erasure-coding-codec.js';
import { validateHdfsErasureCodingPolicy, type HdfsErasureCodingPolicy } from '../protocol/erasure-coding-policy.js';
import { type HdfsSyncFlag, hdfsSyncFlags } from '../protocol/sync-flag.js';

export interface HdfsStripedOutputStreamOptions {
  readonly fileId: bigint;
  readonly blockSize: bigint;
  readonly policy: HdfsErasureCodingPolicy;
  readonly initialPosition?: bigint;
  readonly previousBlock?: HdfsLocatedBlock;
  readonly blockWriter: Omit<HdfsDataNodeBlockWriterOptions, 'blockSize'>;
  readonly addBlock: (
    previousBlock?: HdfsLocatedBlock, excludedNodes?: readonly HdfsDataNodeInfo[],
  ) => Promise<HdfsLocatedBlock>;
  /** How often to ask for another block group after a data-cell DataNode of a new one could not be reached. */
  readonly blockWriteRetries?: number;
  readonly abandonBlock: (block: HdfsLocatedBlock) => Promise<void>;
  readonly releaseLease?: () => void;
  readonly complete: (lastBlock?: HdfsLocatedBlock) => Promise<boolean>;
  readonly completeRetries?: number;
  readonly completeRetryDelayMs?: number;
  readonly completeRetryMaxDelayMs?: number;
}

/** Writes EC file data to data cells and generates parity for complete stripes. */
export class HdfsStripedOutputStream {
  readonly #options: HdfsStripedOutputStreamOptions;
  readonly #policy: HdfsErasureCodingPolicy;
  readonly #groupCapacity: bigint;
  readonly #stripeSize: number;
  readonly #excludedNodes = new HdfsExcludedDataNodes();
  #writers: (HdfsDataNodeBlockWriter | undefined)[] | undefined;
  #stripeBuffer: Buffer | undefined;
  #stripeLength = 0;
  #currentBlock: HdfsLocatedBlock | undefined;
  #currentGroupBytes = 0n;
  #lastBlock: HdfsLocatedBlock | undefined;
  #position: bigint;
  #closed = false;
  #failure: Error | undefined;
  #tail: Promise<void> = Promise.resolve();

  constructor(options: HdfsStripedOutputStreamOptions) {
    if (options.fileId < 0n) throw new RangeError(`Invalid HDFS file ID: ${options.fileId}`);
    if (options.blockSize <= 0n) throw new RangeError(`Invalid HDFS block size: ${options.blockSize}`);
    if ((options.initialPosition ?? 0n) < 0n) {
      throw new RangeError(`Invalid initial HDFS file position: ${options.initialPosition}`);
    }
    const policy = validateHdfsErasureCodingPolicy(options.policy);
    if (options.blockSize % BigInt(policy.cellSize) !== 0n) {
      throw new RangeError(`HDFS erasure-coded block size must be a multiple of cell size ${policy.cellSize}`);
    }
    const stripeSize = policy.cellSize * policy.schema.dataUnits;
    if (!Number.isSafeInteger(stripeSize) || stripeSize > bufferConstants.MAX_LENGTH) {
      throw new RangeError(`HDFS erasure-coded stripe exceeds the maximum buffer size: ${stripeSize}`);
    }
    validateHdfsBlockWriteRetries(options.blockWriteRetries ?? defaultHdfsBlockWriteRetries);
    const retries = options.completeRetries ?? 5;
    const delay = options.completeRetryDelayMs ?? 400;
    const maximumDelay = options.completeRetryMaxDelayMs ?? 60_000;
    if (!Number.isSafeInteger(retries) || retries < 0) {
      throw new RangeError(`Invalid HDFS completion retry count: ${retries}`);
    }
    if (!Number.isSafeInteger(delay) || delay < 0) {
      throw new RangeError(`Invalid HDFS completion retry delay: ${delay}`);
    }
    if (!Number.isSafeInteger(maximumDelay) || maximumDelay < delay) {
      throw new RangeError(`Invalid maximum HDFS completion retry delay: ${maximumDelay}`);
    }
    this.#options = options;
    this.#policy = policy;
    this.#groupCapacity = options.blockSize * BigInt(policy.schema.dataUnits);
    this.#stripeSize = stripeSize;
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
          await this.openNextGroup();
          const groupRemaining = this.#groupCapacity - this.#currentGroupBytes;
          const cellOffset = this.#stripeLength % this.#policy.cellSize;
          const cellRemaining = this.#policy.cellSize - cellOffset;
          const groupAvailable = groupRemaining < BigInt(count - written)
            ? Number(groupRemaining)
            : count - written;
          const chunkLength = Math.min(count - written, groupAvailable, cellRemaining);
          if (chunkLength <= 0) throw new IOException('Striped HDFS block group has no remaining capacity');
          const chunk = Buffer.from(bytes.subarray(start + written, start + written + chunkLength));
          const dataUnit = Math.floor(this.#stripeLength / this.#policy.cellSize);
          await this.useWriter(dataUnit, (writer) => writer.write(chunk));
          this.#stripeBuffer!.set(chunk, this.#stripeLength);
          this.#stripeLength += chunkLength;
          this.#currentGroupBytes += BigInt(chunkLength);
          this.#position += BigInt(chunkLength);
          written += chunkLength;

          if (this.#stripeLength === this.#stripeSize) await this.encodeCurrentStripe();
          if (this.#currentGroupBytes === this.#groupCapacity) {
            if (this.#stripeLength > 0) await this.encodeCurrentStripe();
            await this.finishCurrentGroup();
          }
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
        await Promise.all((this.#writers ?? []).map((_, index) => this.useWriter(index, (writer) => writer.flush())));
      } catch (error) {
        throw await this.captureFailure(error);
      }
    });
  }

  hflush(): Promise<void> {
    return this.runSerially(async () => { this.ensureWritable(); });
  }

  hsync(flags: Iterable<HdfsSyncFlag> = []): Promise<void> {
    hdfsSyncFlags(flags);
    return this.runSerially(async () => {
      this.ensureWritable();
    });
  }

  hasCapability(_capability: string): boolean {
    return false;
  }

  close(): Promise<void> {
    return this.runSerially(async () => {
      if (this.#closed) return;
      if (this.#failure !== undefined) throw this.#failure;
      try {
        if (this.#stripeLength > 0) await this.encodeCurrentStripe();
        if (this.#writers !== undefined) await this.finishCurrentGroup();
      } catch (error) {
        throw await this.captureFailure(error);
      }
      await this.completeFile();
      this.#closed = true;
    });
  }

  abort(): Promise<void> {
    return this.runSerially(async () => {
      if (this.#closed) return;
      this.#closed = true;
      for (const writer of this.#writers ?? []) writer?.close();
      this.#writers = undefined;
      this.#stripeBuffer = undefined;
      try {
        if (this.#currentBlock !== undefined) await this.#options.abandonBlock(this.#currentBlock);
      } finally {
        this.#options.releaseLease?.();
      }
    });
  }

  private async openNextGroup(): Promise<void> {
    if (this.#writers !== undefined) return;
    this.#writers = await openHdfsBlock({
      retries: this.#options.blockWriteRetries ?? defaultHdfsBlockWriteRetries,
      excludedNodes: this.#excludedNodes,
      allocate: (excludedNodes) => this.#options.addBlock(this.#lastBlock, excludedNodes),
      open: (group) => this.openGroupWriters(group),
      abandon: async (group) => {
        await this.#options.abandonBlock(group);
        this.#currentBlock = undefined;
      },
    });
    this.#stripeBuffer = Buffer.alloc(this.#stripeSize);
    this.#stripeLength = 0;
    this.#currentGroupBytes = 0n;
  }

  private async openGroupWriters(group: HdfsLocatedBlock): Promise<(HdfsDataNodeBlockWriter | undefined)[]> {
    this.#currentBlock = group;
    const expectedOffset = this.#position - this.#currentGroupBytes;
    if (group.fileOffset !== expectedOffset) {
      throw new IOException(`NameNode allocated block group at file offset ${group.fileOffset}; expected ${expectedOffset}`);
    }
    const { dataUnits, parityUnits } = this.#policy.schema;
    const internalBlocks = expandHdfsStripedBlockGroup(group, this.#policy);
    if (internalBlocks.length !== dataUnits + parityUnits
      || internalBlocks.slice(0, dataUnits).some((block) => block === undefined)) {
      throw new IOException(`NameNode did not allocate every data block in striped group ${group.blockId}`);
    }
    const results = await Promise.allSettled(internalBlocks.map(async (block) => block === undefined ? undefined
      : HdfsDataNodeBlockWriter.connect(block, { ...this.#options.blockWriter, blockSize: this.#options.blockSize })));
    const writers = results.map((result) => result.status === 'fulfilled' ? result.value : undefined);
    const dataFailures: Error[] = [];
    let unreachableNode: HdfsDataNodeInfo | undefined;
    for (const [index, result] of results.entries()) {
      if (result.status === 'fulfilled') continue;
      if (index < dataUnits) dataFailures.push(asError(result.reason));
      if (!(result.reason instanceof HdfsPipelineException)) continue;
      const node = internalBlocks[index]!.locations[0]!;
      this.#excludedNodes.add(node);
      if (index < dataUnits) unreachableNode ??= node;
    }
    if (dataFailures.length > 0) {
      for (const writer of writers) writer?.close();
      const message = `Could not open every data-cell writer for striped block group ${group.blockId}`;
      const options = { cause: new AggregateError(dataFailures) };
      if (unreachableNode === undefined) throw new IOException(message, options);
      throw new HdfsPipelineException(message, group.locations.indexOf(unreachableNode), options);
    }
    return writers;
  }

  /** Runs an operation on one internal block. Parity makes up for DataNodes that fail while the group is written. */
  private async useWriter(index: number, operation: (writer: HdfsDataNodeBlockWriter) => Promise<unknown>): Promise<void> {
    const writer = this.#writers?.[index];
    if (writer === undefined) return;
    try {
      await operation(writer);
    } catch (error) {
      if (!(error instanceof HdfsPipelineException) && index < this.#policy.schema.dataUnits) throw error;
      writer.close();
      if (this.#writers === undefined) return;
      this.#writers[index] = undefined;
      const remaining = this.#writers.filter((value) => value !== undefined).length;
      if (remaining < this.#policy.schema.dataUnits) {
        throw new IOException(`Too many DataNodes failed in striped block group ${this.#currentBlock?.blockId}`, { cause: error });
      }
    }
  }

  private async encodeCurrentStripe(): Promise<void> {
    if (this.#stripeLength === 0) return;
    const stripe = this.#stripeBuffer!.subarray(0, this.#stripeLength);
    const dataCells = Array.from({ length: this.#policy.schema.dataUnits }, (_, index) => {
      const start = index * this.#policy.cellSize;
      return stripe.subarray(start, Math.min(start + this.#policy.cellSize, this.#stripeLength));
    });
    const encoded = encodeHdfsErasureCodingStripe(this.#policy, dataCells);
    for (let parityIndex = 0; parityIndex < encoded.parityShards.length; parityIndex += 1) {
      await this.useWriter(this.#policy.schema.dataUnits + parityIndex, (writer) => (
        writer.write(encoded.parityShards[parityIndex]!)
      ));
    }
    this.#stripeLength = 0;
  }

  private async finishCurrentGroup(): Promise<void> {
    if (this.#writers === undefined || this.#currentBlock === undefined) return;
    const results = await Promise.allSettled(this.#writers.map((_, index) => this.useWriter(index, (writer) => writer.finish())));
    const failures = results.flatMap((result) => result.status === 'rejected' ? [asError(result.reason)] : []);
    if (failures.length > 0) {
      throw new IOException(`Could not finalize every data block in striped group ${this.#currentBlock.blockId}`, {
        cause: new AggregateError(failures),
      });
    }
    this.#lastBlock = { ...this.#currentBlock, numBytes: this.#currentGroupBytes };
    this.#writers = undefined;
    this.#stripeBuffer = undefined;
    this.#currentBlock = undefined;
    this.#currentGroupBytes = 0n;
    this.#stripeLength = 0;
  }

  private ensureWritable(): void {
    if (this.#closed) throw new IOException('HDFS output stream is closed');
    if (this.#failure !== undefined) throw this.#failure;
  }

  private async captureFailure(error: unknown): Promise<Error> {
    if (this.#failure === undefined) this.#failure = asError(error);
    for (const writer of this.#writers ?? []) writer?.close();
    this.#writers = undefined;
    if (this.#currentBlock !== undefined) {
      try {
        await this.#options.abandonBlock(this.#currentBlock);
        this.#currentBlock = undefined;
        this.#currentGroupBytes = 0n;
        this.#stripeLength = 0;
        this.#stripeBuffer = undefined;
      } catch (abandonError) {
        this.#failure = new IOException('HDFS striped write failed and its open block group could not be abandoned', {
          cause: new AggregateError([this.#failure, asError(abandonError)]),
        });
      }
    }
    try {
      await this.completeFile();
    } catch (completionError) {
      this.#failure = new IOException('HDFS striped write failed and the valid file prefix could not be completed', {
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
