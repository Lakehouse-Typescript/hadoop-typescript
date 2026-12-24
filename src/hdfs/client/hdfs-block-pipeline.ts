import { IOException } from '../../common/io/index.js';
import type { HdfsDataNodeInfo, HdfsLocatedBlock } from '../protocol/block-locations.js';
import {
  HdfsDataNodeBlockWriter,
  HdfsPipelineException,
  type HdfsBlockReopening,
  type HdfsDataNodeBlockWriterOptions,
} from './data-node-writer.js';

export const defaultHdfsBlockWriteRetries = 3;
const excludedDataNodeExpiryMs = 600_000;

export interface HdfsBlockPipelineOptions {
  readonly blockWriter: HdfsDataNodeBlockWriterOptions;
  readonly updateBlockForPipeline?: (block: HdfsLocatedBlock) => Promise<HdfsLocatedBlock>;
  readonly updatePipeline?: (oldBlock: HdfsLocatedBlock, newBlock: HdfsLocatedBlock) => Promise<void>;
}

/** Writes one replicated block and continues on the remaining DataNodes when one of them fails. */
export class HdfsBlockPipeline {
  readonly #options: HdfsBlockPipelineOptions;
  #block: HdfsLocatedBlock;
  #writer: HdfsDataNodeBlockWriter | undefined;
  #acknowledgedLength: bigint;
  #length: bigint;

  private constructor(block: HdfsLocatedBlock, options: HdfsBlockPipelineOptions) {
    this.#block = block;
    this.#options = options;
    this.#acknowledgedLength = block.numBytes;
    this.#length = block.numBytes;
  }

  static async create(block: HdfsLocatedBlock, options: HdfsBlockPipelineOptions): Promise<HdfsBlockPipeline> {
    const pipeline = new HdfsBlockPipeline(block, options);
    pipeline.#writer = await HdfsDataNodeBlockWriter.connect(block, options.blockWriter);
    return pipeline;
  }

  static async append(block: HdfsLocatedBlock, options: HdfsBlockPipelineOptions): Promise<HdfsBlockPipeline> {
    const pipeline = new HdfsBlockPipeline(block, options);
    await pipeline.reopen('append');
    return pipeline;
  }

  /** Returns the length that every DataNode was known to have stored after the last flush or pipeline failure. */
  getAcknowledgedLength(): bigint {
    return this.#acknowledgedLength;
  }

  async write(data: Uint8Array): Promise<void> {
    const end = this.#length + BigInt(data.byteLength);
    await this.run(async (writer) => {
      try {
        await writer.write(data.subarray(data.byteLength - Number(end - this.#length)));
        this.#length = end;
      } catch (error) {
        if (error instanceof HdfsPipelineException) this.#length = writer.getBytesWritten();
        throw error;
      }
    });
  }

  async flush(): Promise<void> {
    await this.run((writer) => writer.flush());
    this.#acknowledgedLength = this.#length;
  }

  async sync(): Promise<void> {
    await this.run((writer) => writer.sync());
    this.#acknowledgedLength = this.#length;
  }

  async finish(syncBlock = false): Promise<HdfsLocatedBlock> {
    return await this.run((writer) => writer.finish(syncBlock)) ?? { ...this.#block, numBytes: this.#acknowledgedLength };
  }

  close(): void {
    this.#writer?.close();
  }

  /** Repeats an operation after each pipeline recovery. Returns undefined if a recovery already finalized the block. */
  private async run<T>(operation: (writer: HdfsDataNodeBlockWriter) => Promise<T>): Promise<T | undefined> {
    while (this.#writer !== undefined) {
      const writer = this.#writer;
      try {
        return await operation(writer);
      } catch (error) {
        if (!(error instanceof HdfsPipelineException)) throw error;
        writer.close();
        this.#acknowledgedLength = writer.getAcknowledgedLength();
        if (this.#options.updateBlockForPipeline === undefined || this.#options.updatePipeline === undefined) throw error;
        await this.reopen(writer.isClosing() ? 'closeRecovery' : 'streamingRecovery', error, {
          bytesSent: writer.getBytesSent(), unacknowledged: writer.getUnacknowledgedData(),
        });
      }
    }
    return undefined;
  }

  private async reopen(
    firstStage: HdfsBlockReopening['stage'] | 'closeRecovery',
    failure?: HdfsPipelineException,
    data: Pick<HdfsBlockReopening, 'bytesSent' | 'unacknowledged'> = {},
  ): Promise<void> {
    const previous = { ...this.#block, numBytes: this.#acknowledgedLength };
    const failures: Error[] = [];
    let block = previous;
    let stage = firstStage;
    while (true) {
      if (failure !== undefined) {
        failures.push(failure);
        block = withoutDataNode(block, failure.badNodeIndex);
        if (stage === 'append') stage = 'appendRecovery';
      }
      if (block.locations.length === 0 && failures.length > 0) {
        throw new IOException(`Every DataNode in the pipeline of HDFS block ${block.blockId} failed: ${failures.at(-1)!.message}`, {
          cause: new AggregateError(failures),
        });
      }
      const reserved = await this.#options.updateBlockForPipeline!(previous);
      const target = { ...block, blockToken: reserved.blockToken };
      let writer: HdfsDataNodeBlockWriter | undefined;
      try {
        if (stage === 'closeRecovery') {
          await HdfsDataNodeBlockWriter.recoverClose(target, this.#options.blockWriter, reserved.generationStamp);
        } else {
          writer = await HdfsDataNodeBlockWriter.connect(target, this.#options.blockWriter, {
            ...data, stage, generationStamp: reserved.generationStamp,
          });
        }
      } catch (error) {
        if (!(error instanceof HdfsPipelineException)) throw error;
        failure = error;
        continue;
      }
      const updated = { ...target, generationStamp: reserved.generationStamp };
      try {
        await this.#options.updatePipeline!(previous, updated);
      } catch (error) {
        writer?.close();
        throw error;
      }
      this.#block = updated;
      this.#writer = writer;
      return;
    }
  }
}

/** Remembers the DataNodes that refused a new block, so that the NameNode can be asked for others. */
export class HdfsExcludedDataNodes {
  readonly #nodes = new Map<string, { readonly node: HdfsDataNodeInfo; readonly expiresAt: number }>();

  add(node: HdfsDataNodeInfo): void {
    this.#nodes.set(node.datanodeUuid, { node, expiresAt: performance.now() + excludedDataNodeExpiryMs });
  }

  list(): HdfsDataNodeInfo[] {
    for (const [uuid, { expiresAt }] of this.#nodes) if (expiresAt <= performance.now()) this.#nodes.delete(uuid);
    return [...this.#nodes.values()].map(({ node }) => node);
  }
}

export function validateHdfsBlockWriteRetries(retries: number): void {
  if (!Number.isSafeInteger(retries) || retries < 0) throw new RangeError(`Invalid HDFS block write retry count: ${retries}`);
}

/** Allocates a block and opens it, choosing other DataNodes when the allocated ones cannot be reached. */
export async function openHdfsBlock<T>({ retries, excludedNodes, allocate, open, abandon }: {
  readonly retries: number;
  readonly excludedNodes: HdfsExcludedDataNodes;
  readonly allocate: (excludedNodes: readonly HdfsDataNodeInfo[]) => Promise<HdfsLocatedBlock>;
  readonly open: (block: HdfsLocatedBlock) => Promise<T>;
  readonly abandon: (block: HdfsLocatedBlock) => Promise<void>;
}): Promise<T> {
  const failures: Error[] = [];
  while (true) {
    let block: HdfsLocatedBlock;
    try {
      block = await allocate(excludedNodes.list());
    } catch (error) {
      if (failures.length === 0) throw error;
      throw new IOException(`Could not create a new HDFS block after a DataNode failed: ${failures.at(-1)!.message}`, {
        cause: new AggregateError([...failures, error]),
      });
    }
    try {
      return await open(block);
    } catch (error) {
      const badNode = error instanceof HdfsPipelineException ? block.locations[error.badNodeIndex] : undefined;
      if (!(error instanceof Error) || badNode === undefined || failures.length === retries) throw error;
      failures.push(error);
      excludedNodes.add(badNode);
      await abandon(block);
    }
  }
}

function withoutDataNode(block: HdfsLocatedBlock, index: number): HdfsLocatedBlock {
  const keep = (_: unknown, position: number): boolean => position !== index;
  return {
    ...block,
    locations: block.locations.filter(keep),
    storageTypes: block.storageTypes.filter(keep),
    storageIds: block.storageIds.filter(keep),
  };
}
