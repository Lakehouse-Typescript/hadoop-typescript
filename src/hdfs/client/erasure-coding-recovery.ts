import { randomUUID } from 'node:crypto';
import type { HdfsConfiguration } from '../../common/config/index.js';
import { ChecksumException, ChecksumType, DataChecksum, IOException } from '../../common/io/index.js';
import type { HdfsDataNodeInfo, HdfsLocatedBlock } from '../protocol/block-locations.js';
import { HdfsBlockAccessMode, type HdfsBlockTokenManager } from '../protocol/block-token.js';
import type { HdfsDataNodeErasureCodingReconstruction } from '../protocol/data-node-protocol.js';
import type { HdfsDataTransferProtection } from '../protocol/data-transfer-sasl.js';
import {
  getHdfsStripedInternalBlockId, getHdfsStripedInternalBlockLength, reconstructHdfsErasureCodingShards,
} from '../protocol/erasure-coding-codec.js';
import { readDataNodeBlockChunks } from './data-node-reader.js';
import { HdfsDataNodeBlockWriter } from './data-node-writer.js';

interface RecoverySourceReader {
  readonly chunks: AsyncGenerator<Buffer, void, unknown>;
  readonly end: bigint;
  position: bigint;
  pending: Buffer;
}

async function readRecoverySource(
  readers: Map<string, RecoverySourceReader>, key: string, block: HdfsLocatedBlock,
  source: HdfsDataNodeInfo, offset: bigint, length: number, end: bigint,
  clientName: string, socketTimeoutMs: number | undefined, signal: AbortSignal | undefined,
  dataTransferProtection: HdfsDataTransferProtection | undefined,
): Promise<Buffer> {
  let reader = readers.get(key);
  if (reader !== undefined && (reader.position !== offset || reader.end !== end)) {
    readers.delete(key);
    await reader.chunks.return(undefined);
    reader = undefined;
  }
  if (reader === undefined) {
    reader = {
      chunks: readDataNodeBlockChunks(block, offset, end - offset, source.ipAddress, source.xferPort, {
        clientName, verifyChecksum: true, ...(signal === undefined ? {} : { signal }),
        ...(socketTimeoutMs === undefined ? {} : { socketTimeoutMs }),
        ...(dataTransferProtection === undefined ? {} : { dataTransferProtection }),
      }),
      end, position: offset, pending: Buffer.alloc(0),
    };
    readers.set(key, reader);
  }
  try {
    const result = Buffer.allocUnsafe(length);
    let copied = 0;
    while (copied < length) {
      if (reader.pending.byteLength === 0) {
        const next = await reader.chunks.next();
        if (next.done) throw new IOException(`HDFS recovery source ended at ${reader.position}`);
        reader.pending = next.value;
      }
      const count = Math.min(length - copied, reader.pending.byteLength);
      reader.pending.copy(result, copied, 0, count);
      reader.pending = reader.pending.subarray(count);
      reader.position += BigInt(count);
      copied += count;
    }
    if (reader.position === reader.end) {
      const next = await reader.chunks.next();
      if (!next.done) throw new IOException('HDFS recovery source returned excess data');
      readers.delete(key);
    }
    return result;
  } catch (error) {
    readers.delete(key);
    await reader.chunks.return(undefined).catch(() => undefined);
    throw error;
  }
}

/** Reconstructs requested internal blocks and streams them to their target DataNodes. */
export async function reconstructHdfsErasureCodingBlocks(
  request: HdfsDataNodeErasureCodingReconstruction,
  configuration: HdfsConfiguration,
  sourceDataNode: HdfsDataNodeInfo,
  socketTimeoutMs?: number,
  signal?: AbortSignal,
  reportCorruption?: (block: HdfsLocatedBlock) => Promise<void>,
  blockTokens?: HdfsBlockTokenManager,
  dataTransferProtection?: HdfsDataTransferProtection,
): Promise<void> {
  const { policy } = request;
  const checksumName = configuration.getTrimmed('dfs.checksum.type', 'CRC32C').toUpperCase();
  const checksumType = checksumName === 'NULL' ? ChecksumType.NULL
    : checksumName === 'CRC32' ? ChecksumType.CRC32
      : checksumName === 'CRC32C' ? ChecksumType.CRC32C : undefined;
  if (checksumType === undefined) throw new IOException(`Unsupported HDFS checksum type: ${checksumName}`);
  const checksum = new DataChecksum(checksumType, configuration.getInt('dfs.bytes-per-checksum', 512));
  const packetSize = configuration.getInt('dfs.client-write-packet-size', 64 * 1024);
  const configuredBufferSize = configuration.getInt('dfs.datanode.ec.reconstruction.stripedread.buffer.size', 64 * 1024);
  if (!Number.isSafeInteger(configuredBufferSize) || configuredBufferSize < 1) {
    throw new RangeError(`Invalid HDFS erasure coding read buffer size: ${configuredBufferSize}`);
  }
  const bytesPerChecksum = checksum.getBytesPerChecksum();
  const bufferSize = Math.max(bytesPerChecksum, configuredBufferSize - configuredBufferSize % bytesPerChecksum);
  const clientName = `HDFS-EC-Recovery-${randomUUID()}`;
  const totalUnits = policy.schema.dataUnits + policy.schema.parityUnits;
  const internalLengths = Array.from({ length: totalUnits }, (_, index) => (
    getHdfsStripedInternalBlockLength(request.numBytes, policy, index)
  ));
  const sourcesByIndex = Array.from({ length: totalUnits }, (_, index) => (
    request.sources.filter((source) => source.index === index)
  ));
  for (const target of request.targets) {
    signal?.throwIfAborted();
    const internalBlockId = getHdfsStripedInternalBlockId(request.blockId, target.index, policy);
    const internalLength = internalLengths[target.index];
    if (internalLength === undefined || internalLength === 0n) {
      throw new IOException(`Invalid HDFS reconstruction target index ${target.index}`);
    }
    const block: HdfsLocatedBlock = {
      blockPoolId: request.blockPoolId,
      blockId: internalBlockId,
      generationStamp: request.generationStamp,
      numBytes: internalLength,
      fileOffset: 0n,
      corrupt: false,
      blockToken: blockTokens?.issueToken(
        internalBlockId, HdfsBlockAccessMode.WRITE, undefined, [target.storageType], [target.storageUuid],
      ) ?? { identifier: Buffer.alloc(0), password: Buffer.alloc(0), kind: '', service: '' },
      locations: [target.info],
      storageTypes: [target.storageType],
      storageIds: [target.storageUuid],
    };
    const failedSources = new Set<string>();
    const readers = new Map<string, RecoverySourceReader>();
    let writer: HdfsDataNodeBlockWriter | undefined;
    try {
      for (let offset = 0n; offset < internalLength;) {
        signal?.throwIfAborted();
        const chunkLength = Number(internalLength - offset < BigInt(bufferSize)
          ? internalLength - offset : BigInt(bufferSize));
        const shards: (Buffer | undefined)[] = Array.from({ length: totalUnits }, () => undefined);
        let available = 0;
        let nextIndex = 0;
        while (available < policy.schema.dataUnits && nextIndex < totalUnits) {
          const reads: Promise<void>[] = [];
          while (available + reads.length < policy.schema.dataUnits && nextIndex < totalUnits) {
            const index = nextIndex++;
            const sourceLength = internalLengths[index]!;
            if (index === target.index) continue;
            if (sourceLength <= offset) {
              if (index < policy.schema.dataUnits) {
                shards[index] = Buffer.alloc(chunkLength);
                available += 1;
              }
              continue;
            }
            if (sourcesByIndex[index]!.length === 0) continue;
            reads.push((async () => {
              for (const source of sourcesByIndex[index]!) {
                const sourceKey = `${index}\0${source.info.datanodeUuid}`;
                if (failedSources.has(sourceKey)) continue;
                const sourceBlock: HdfsLocatedBlock = {
                  ...block,
                  blockId: getHdfsStripedInternalBlockId(request.blockId, index, policy),
                  numBytes: sourceLength,
                  blockToken: blockTokens?.issueToken(
                    getHdfsStripedInternalBlockId(request.blockId, index, policy), HdfsBlockAccessMode.READ,
                  ) ?? block.blockToken,
                  locations: [source.info],
                  storageTypes: [],
                  storageIds: [],
                };
                try {
                  const readLength = Number(sourceLength - offset < BigInt(chunkLength)
                    ? sourceLength - offset : BigInt(chunkLength));
                  const data = await readRecoverySource(
                    readers, sourceKey, sourceBlock, source.info, offset, readLength,
                    sourceLength < internalLength ? sourceLength : internalLength, clientName, socketTimeoutMs, signal,
                    dataTransferProtection,
                  );
                  const padded = Buffer.alloc(chunkLength);
                  data.copy(padded);
                  shards[index] = padded;
                  return;
                } catch (error) {
                  signal?.throwIfAborted();
                  failedSources.add(sourceKey);
                  if (error instanceof ChecksumException && reportCorruption !== undefined) {
                    await reportCorruption(sourceBlock).catch((reportError: unknown) => {
                      console.warn(`HDFS could not report corrupt block ${sourceBlock.blockId} on ${source.info.datanodeUuid}`, reportError);
                    });
                  }
                }
              }
            })());
          }
          await Promise.all(reads);
          available = shards.filter((shard) => shard !== undefined).length;
        }
        const output = reconstructHdfsErasureCodingShards(policy, shards)[target.index];
        if (output === undefined || output.byteLength < chunkLength) {
          throw new IOException(`HDFS reconstruction returned an incomplete internal block ${internalBlockId}`);
        }
        writer ??= await HdfsDataNodeBlockWriter.connect(block, {
          clientName: '', sourceDataNode, blockSize: internalLength, checksum, packetSize,
          ...(signal === undefined ? {} : { signal }),
          ...(socketTimeoutMs === undefined ? {} : { socketTimeoutMs }),
          ...(dataTransferProtection === undefined ? {} : { dataTransferProtection }),
        });
        await writer.write(output.subarray(0, chunkLength));
        offset += BigInt(chunkLength);
      }
      if (writer === undefined || writer.getBytesWritten() !== internalLength) {
        throw new IOException(`HDFS reconstruction did not complete internal block ${internalBlockId}`);
      }
      await writer.finish();
    } finally {
      writer?.close();
      await Promise.allSettled([...readers.values()].map((reader) => reader.chunks.return(undefined)));
    }
  }
}
