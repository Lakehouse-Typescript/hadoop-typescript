import { createHash } from 'node:crypto';
import { FileChecksum } from '../../common/fs/file-checksum.js';
import {
  ChecksumType, combineCrc32, DataChecksum, DataOutputBuffer, IOException,
} from '../../common/io/index.js';
import { expandHdfsStripedBlockGroup, type HdfsLocatedBlock } from '../protocol/block-locations.js';
import {
  computeHdfsBlockChecksum, type HdfsBlockChecksum, type HdfsBlockChecksumMode,
} from '../protocol/block-checksum.js';
import { getHdfsStripedInternalBlockLength } from '../protocol/erasure-coding-codec.js';
import type { HdfsErasureCodingPolicy } from '../protocol/erasure-coding-policy.js';
import { readDataNodeBlockChecksum } from './data-node-checksum.js';
import type { HdfsBlockReadOptions } from './data-node-reader.js';

export interface ChecksumContext {
  readonly readOptions: HdfsBlockReadOptions;
  readonly useDataNodeHostname: boolean;
  readonly readStripedRange: (block: HdfsLocatedBlock, policy: HdfsErasureCodingPolicy, start: bigint, length: bigint) => Promise<Buffer>;
}

/** Combines native block checksums in file order using Hadoop's wire formats. */
export async function calculateHdfsFileChecksum(
  blocks: readonly HdfsLocatedBlock[],
  policy: HdfsErasureCodingPolicy | undefined,
  length: bigint,
  mode: HdfsBlockChecksumMode,
  context: ChecksumContext,
): Promise<FileChecksum | undefined> {
  if (blocks.length === 0 || length === 0n) {
    return md5FileChecksum(0, 0n, ChecksumType.CRC32, createHash('md5').update(Buffer.alloc(32)).digest());
  }
  const md5s = new DataOutputBuffer();
  let first: HdfsBlockChecksum | undefined;
  let composite = 0;
  let consumed = 0n;
  let blockCount = 0;
  for (const block of blocks) {
    if (consumed >= length) break;
    if (block.corrupt) throw new IOException(`HDFS block ${block.blockId} is marked corrupt`);
    if (block.fileOffset !== consumed) throw new IOException(`HDFS checksum block map has a gap at ${consumed}`);
    const size = block.numBytes < length - consumed ? block.numBytes : length - consumed;
    if (size === 0n) continue;
    const result = policy === undefined
      ? await checksumBlock(block, size, mode, undefined, context)
      : await checksumStripedBlock(block, policy, size, mode, context);
    if (result.crcType === undefined || result.crcType === ChecksumType.NULL) return undefined;
    if (first === undefined) first = result;
    else if (first.bytesPerCrc !== result.bytesPerCrc && mode === 'MD5CRC') {
      throw new IOException('HDFS blocks use different bytes per checksum');
    } else if (first.crcType !== result.crcType) {
      if (mode === 'MD5CRC') return undefined;
      throw new IOException('Composite CRC cannot combine different checksum types');
    }
    if (mode === 'MD5CRC') {
      if (result.checksum.byteLength !== 16) throw new IOException('HDFS block MD5 has an invalid length');
      md5s.write(result.checksum);
    } else {
      if (result.checksum.byteLength !== 4) throw new IOException('HDFS block CRC has an invalid length');
      composite = combineCrc32(composite, result.checksum.readUInt32BE(), size, result.crcType);
    }
    consumed += size;
    blockCount += 1;
  }
  if (consumed !== length || first === undefined || first.crcType === undefined) {
    throw new IOException(`HDFS checksum covered ${consumed} of ${length} bytes`);
  }
  if (mode === 'COMPOSITE_CRC') {
    const bytes = Buffer.allocUnsafe(4);
    bytes.writeUInt32BE(composite);
    return new FileChecksum(`COMPOSITE-${first.crcType === ChecksumType.CRC32 ? 'CRC32' : 'CRC32C'}`, bytes);
  }
  return md5FileChecksum(
    first.bytesPerCrc, blockCount > 1 ? first.crcPerBlock : 0n, first.crcType,
    createHash('md5').update(md5s.getData()).digest(),
  );
}

async function checksumBlock(
  block: HdfsLocatedBlock,
  length: bigint,
  mode: HdfsBlockChecksumMode,
  stripeLength: bigint | undefined,
  context: ChecksumContext,
): Promise<HdfsBlockChecksum> {
  let lastError: unknown;
  for (let index = 0; index < block.locations.length; index += 1) {
    const location = block.locations[index]!;
    const { blockTokens: _tokens, ...base } = block;
    const replica = { ...base, blockToken: block.blockTokens?.[index] ?? block.blockToken, locations: [location] };
    try {
      return await readDataNodeBlockChecksum(
        replica, length, context.useDataNodeHostname ? location.hostName : location.ipAddress,
        location.xferPort, mode, stripeLength, context.readOptions,
      );
    } catch (error) {
      lastError = error;
    }
  }
  throw new IOException(`Could not get checksum for HDFS block ${block.blockId}`, { cause: lastError });
}

export async function checksumStripedBlock(
  group: HdfsLocatedBlock,
  policy: HdfsErasureCodingPolicy,
  length: bigint,
  mode: HdfsBlockChecksumMode,
  context: ChecksumContext,
): Promise<HdfsBlockChecksum> {
  const blocks = expandHdfsStripedBlockGroup(group, policy);
  const cell = BigInt(policy.cellSize);
  const dataUnits = policy.schema.dataUnits;
  const checksums: (HdfsBlockChecksum | undefined)[] = Array.from({ length: dataUnits });
  const lengths = Array.from({ length: dataUnits }, (_, index) => getHdfsStripedInternalBlockLength(length, policy, index));
  let reference: HdfsBlockChecksum | undefined;
  for (let index = 0; index < dataUnits; index += 1) {
    const block = blocks[index];
    if (block === undefined || lengths[index] === 0n) continue;
    try {
      const result = await checksumBlock(block, lengths[index]!, mode, mode === 'COMPOSITE_CRC' ? cell : undefined, context);
      if (reference !== undefined && (reference.bytesPerCrc !== result.bytesPerCrc || reference.crcType !== result.crcType)) {
        throw new RangeError('HDFS striped blocks use different checksum parameters');
      }
      reference ??= result;
      checksums[index] = result;
    } catch (error) {
      if (error instanceof RangeError) throw error;
    }
  }
  if (reference === undefined) {
    for (const block of blocks.slice(dataUnits)) {
      if (block === undefined || block.numBytes === 0n) continue;
      try {
        reference = await checksumBlock(block, 1n, 'MD5CRC', undefined, context);
        break;
      } catch { /* Try another available parity block. */ }
    }
  }
  if (reference?.crcType === undefined) throw new IOException(`No checksum metadata for HDFS block group ${group.blockId}`);
  for (let index = 0; index < dataUnits; index += 1) {
    const size = lengths[index]!;
    if (size === 0n || checksums[index] !== undefined) continue;
    const fullSize = getHdfsStripedInternalBlockLength(group.numBytes, policy, index);
    const dataIndex = index;
    checksums[index] = await computeHdfsBlockChecksum(
      size, fullSize, new DataChecksum(reference.crcType, reference.bytesPerCrc), mode,
      mode === 'COMPOSITE_CRC' ? cell : undefined,
      async (offset, count) => {
        const pieces: Buffer[] = [];
        let position = offset;
        const end = offset + BigInt(count);
        while (position < end) {
          const withinCell = position % cell;
          const chunk = end - position < cell - withinCell ? end - position : cell - withinCell;
          const logical = (position / cell * BigInt(dataUnits) + BigInt(dataIndex)) * cell + withinCell;
          pieces.push(await context.readStripedRange(group, policy, logical, chunk));
          position += chunk;
        }
        return Buffer.concat(pieces, count);
      },
    );
  }
  if (mode === 'MD5CRC') {
    const md5s = new DataOutputBuffer();
    for (const result of checksums) {
      if (result === undefined) continue;
      if (result.checksum.byteLength !== 16) throw new IOException('HDFS striped block MD5 has an invalid length');
      md5s.write(result.checksum);
    }
    return { ...checksums[0]!, checksum: createHash('md5').update(md5s.getData()).digest(), mode };
  }
  if (reference.crcType === ChecksumType.NULL) throw new IOException('Composite CRC requires a CRC checksum');
  let crc = 0;
  let offset = 0n;
  let cellIndex = 0;
  while (offset < length) {
    const shard = cellIndex % dataUnits;
    const stripe = Math.floor(cellIndex / dataUnits);
    const result = checksums[shard];
    const cursor = stripe * 4;
    if (result === undefined || cursor + 4 > result.checksum.byteLength) throw new IOException('HDFS striped CRC is missing a cell');
    const size = length - offset < cell ? length - offset : cell;
    crc = combineCrc32(crc, result.checksum.readUInt32BE(cursor), size, reference.crcType);
    offset += size;
    cellIndex += 1;
  }
  const bytes = Buffer.allocUnsafe(4);
  bytes.writeUInt32BE(crc);
  return { ...reference, checksum: bytes, mode };
}

function md5FileChecksum(bytesPerCrc: number, crcPerBlock: bigint, type: ChecksumType, md5: Buffer): FileChecksum {
  const bytes = Buffer.allocUnsafe(28);
  bytes.writeInt32BE(bytesPerCrc, 0);
  bytes.writeBigUInt64BE(crcPerBlock, 4);
  md5.copy(bytes, 12);
  const crcName = type === ChecksumType.CRC32 ? 'CRC32' : 'CRC32C';
  return new FileChecksum(`MD5-of-${crcPerBlock}MD5-of-${bytesPerCrc}${crcName}`, bytes);
}
