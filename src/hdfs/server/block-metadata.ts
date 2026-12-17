import { randomUUID } from 'node:crypto';
import { open, rename, rm, type FileHandle } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { ChecksumException, ChecksumType, CRC32, CRC32C, DataChecksum, IOException } from '../../common/io/index.js';

const headerSize = 7;
const metadataVersion = 1;
const ioChunkSize = 65_536;

export function getBlockMetadataPath(dataPath: string): string {
  return dataPath.slice(0, -'.data'.length) + '.meta';
}

export async function readBlockMetadataHeader(file: FileHandle, expected: DataChecksum): Promise<void> {
  const header = await readFileAt(file, 0n, headerSize);
  if (header.readUInt16BE(0) !== metadataVersion || header[2] !== expected.getChecksumType()
    || header.readUInt32BE(3) !== expected.getBytesPerChecksum()) {
    throw new IOException('HDFS block checksum metadata has an invalid header');
  }
}

export async function createBlockMetadata(path: string, data: FileHandle, checksum: DataChecksum, length: bigint): Promise<void> {
  const temporaryPath = join(dirname(path), `.metadata-${randomUUID()}`);
  const file = await open(temporaryPath, 'wx');
  try {
    const header = Buffer.alloc(headerSize);
    header.writeUInt16BE(metadataVersion, 0);
    header[2] = checksum.getChecksumType();
    header.writeUInt32BE(checksum.getBytesPerChecksum(), 3);
    await writeFileAt(file, 0n, header);
    await writeFileChecksums(file, data, checksum, 0n, length);
    await file.sync();
    await file.close();
    await rename(temporaryPath, path);
  } catch (error) {
    await file.close().catch(() => undefined);
    await rm(temporaryPath, { force: true });
    throw error;
  }
}

export async function validateBlockMetadata(path: string, checksum: DataChecksum, length: bigint): Promise<void> {
  const file = await open(path, 'r');
  try {
    await readBlockMetadataHeader(file, checksum);
    const size = (await file.stat({ bigint: true })).size;
    const expected = metadataLength(checksum, length);
    if (size < expected) throw new IOException(`HDFS block checksum metadata has ${size} bytes, expected at least ${expected}`);
  } finally {
    await file.close();
  }
}

export async function readBlockChecksums(
  metadata: FileHandle, checksum: DataChecksum, offset: bigint, length: number,
): Promise<Buffer> {
  const chunkSize = BigInt(checksum.getBytesPerChecksum());
  if (offset < 0n || offset % chunkSize !== 0n) throw new IOException('HDFS checksum offset is not chunk aligned');
  const size = checksum.getChecksumSizeForData(length);
  if (size === 0) return Buffer.alloc(0);
  return readFileAt(metadata, BigInt(headerSize) + offset / chunkSize * 4n, size);
}

export async function verifyBlockRange(
  data: FileHandle, metadata: FileHandle, checksum: DataChecksum, offset: bigint, length: bigint, fullLength: bigint,
): Promise<void> {
  if (offset < 0n || length < 0n || offset + length > fullLength) throw new IOException('Invalid HDFS checksum range');
  if (length === 0n || checksum.getChecksumType() === ChecksumType.NULL) return;
  const chunkSize = BigInt(checksum.getBytesPerChecksum());
  let position = offset - offset % chunkSize;
  const end = minBigInt(((offset + length + chunkSize - 1n) / chunkSize) * chunkSize, fullLength);
  const batchSize = BigInt(Math.max(Number(chunkSize), Math.floor(ioChunkSize / Number(chunkSize)) * Number(chunkSize)));
  while (position < end) {
    const size = minBigInt(batchSize, end - position);
    if (chunkSize <= BigInt(ioChunkSize)) {
      const bytes = await readFileAt(data, position, Number(size));
      const sums = await readBlockChecksums(metadata, checksum, position, Number(size));
      checksum.verifyChunkedSums(bytes, sums, position);
    } else {
      const actual = await computeFileChunk(data, position, size, checksum);
      const expected = await readBlockChecksums(metadata, checksum, position, Number(size));
      if (!actual.equals(expected)) throw new ChecksumException(`Checksum mismatch at block offset ${position}`, position);
    }
    position += size;
  }
}

export async function appendBlockChecksums(
  data: FileHandle, metadata: FileHandle, checksum: DataChecksum, previousLength: bigint, appended: Uint8Array,
): Promise<void> {
  if (appended.byteLength === 0 || checksum.getChecksumType() === ChecksumType.NULL) return;
  const chunkSize = BigInt(checksum.getBytesPerChecksum());
  const remainder = previousLength % chunkSize;
  let position = previousLength - remainder;
  let consumed = 0;
  if (remainder > 0n) {
    const crc = createCrc(checksum);
    await updateCrcFromFile(crc, data, position, remainder);
    const expected = await readBlockChecksums(metadata, checksum, position, Number(remainder));
    if (crc.digest() !== expected.readUInt32BE(0)) {
      throw new ChecksumException(`Checksum mismatch at block offset ${position}`, position);
    }
    consumed = Number(minBigInt(chunkSize - remainder, BigInt(appended.byteLength)));
    crc.update(appended, 0, consumed);
    const sum = Buffer.allocUnsafe(4);
    sum.writeUInt32BE(crc.digest());
    await writeFileAt(metadata, BigInt(headerSize) + position / chunkSize * 4n, sum);
    position += chunkSize;
  }
  const batchSize = Math.max(Number(chunkSize), Math.floor(ioChunkSize / Number(chunkSize)) * Number(chunkSize));
  while (consumed < appended.byteLength) {
    const size = Math.min(batchSize, appended.byteLength - consumed);
    const sums = checksum.computeChunkedSums(appended.subarray(consumed, consumed + size));
    await writeFileAt(metadata, BigInt(headerSize) + position / chunkSize * 4n, sums);
    position += BigInt(size);
    consumed += size;
  }
}

export async function restoreBlockMetadata(
  metadata: FileHandle, checksum: DataChecksum, length: bigint, previousLastChecksum: Buffer | undefined,
): Promise<void> {
  if (previousLastChecksum !== undefined) {
    const chunkSize = BigInt(checksum.getBytesPerChecksum());
    await writeFileAt(metadata, BigInt(headerSize) + length / chunkSize * 4n, previousLastChecksum);
  }
  await metadata.truncate(Number(metadataLength(checksum, length)));
  await metadata.sync();
}

export async function trimBlockMetadata(data: FileHandle, path: string, checksum: DataChecksum, length: bigint): Promise<void> {
  const metadata = await open(path, 'r+');
  try {
    await readBlockMetadataHeader(metadata, checksum);
    const chunkSize = BigInt(checksum.getBytesPerChecksum());
    const remainder = length % chunkSize;
    if (remainder > 0n && checksum.getChecksumType() !== ChecksumType.NULL) {
      const start = length - remainder;
      const sum = await computeFileChunk(data, start, remainder, checksum);
      await writeFileAt(metadata, BigInt(headerSize) + start / chunkSize * 4n, sum);
    }
    await metadata.truncate(Number(metadataLength(checksum, length)));
    await metadata.sync();
  } finally {
    await metadata.close();
  }
}

export async function verifyInterruptedAppend(
  data: FileHandle, metadata: FileHandle, checksum: DataChecksum, recordedLength: bigint, actualLength: bigint,
): Promise<void> {
  if (checksum.getChecksumType() === ChecksumType.NULL) return;
  const chunkSize = BigInt(checksum.getBytesPerChecksum());
  const remainder = recordedLength % chunkSize;
  const start = recordedLength - remainder;
  await verifyBlockRange(data, metadata, checksum, 0n, start, start);
  if (remainder === 0n) return;
  const expected = await readBlockChecksums(metadata, checksum, start, Number(remainder));
  const recorded = await computeFileChunk(data, start, remainder, checksum);
  const extendedLength = minBigInt(chunkSize, actualLength - start);
  if (!recorded.equals(expected) && !(await computeFileChunk(data, start, extendedLength, checksum)).equals(expected)) {
    throw new ChecksumException(`Checksum mismatch at block offset ${start}`, start);
  }
}

export async function getVisibleBlockChecksum(
  data: FileHandle, metadata: FileHandle, checksum: DataChecksum, visibleLength: bigint, actualLength: bigint,
): Promise<Buffer | undefined> {
  const chunkSize = BigInt(checksum.getBytesPerChecksum());
  const remainder = visibleLength % chunkSize;
  if (remainder === 0n || checksum.getChecksumType() === ChecksumType.NULL) return undefined;
  if (visibleLength > actualLength) throw new IOException('Visible HDFS block length exceeds the written length');
  const start = visibleLength - remainder;
  await verifyBlockRange(data, metadata, checksum, start, remainder, actualLength);
  return computeFileChunk(data, start, remainder, checksum);
}

export async function verifyBlockTailChecksum(
  data: FileHandle, checksum: DataChecksum, length: bigint, expected: number,
): Promise<void> {
  const chunkSize = BigInt(checksum.getBytesPerChecksum());
  const remainder = length % chunkSize;
  if (remainder === 0n || checksum.getChecksumType() === ChecksumType.NULL) {
    throw new IOException('Invalid HDFS recovery checksum range');
  }
  const start = length - remainder;
  const actual = await computeFileChunk(data, start, remainder, checksum);
  if (actual.readUInt32BE(0) !== expected) {
    throw new ChecksumException(`Checksum mismatch at block offset ${start}`, start);
  }
}

async function writeFileChecksums(
  metadata: FileHandle, data: FileHandle, checksum: DataChecksum, offset: bigint, length: bigint,
): Promise<void> {
  if (checksum.getChecksumType() === ChecksumType.NULL) return;
  const chunkSize = BigInt(checksum.getBytesPerChecksum());
  const batchSize = BigInt(Math.max(Number(chunkSize), Math.floor(ioChunkSize / Number(chunkSize)) * Number(chunkSize)));
  let position = offset;
  while (position < length) {
    const size = minBigInt(batchSize, length - position);
    const sums = chunkSize > BigInt(ioChunkSize)
      ? await computeFileChunk(data, position, size, checksum)
      : checksum.computeChunkedSums(await readFileAt(data, position, Number(size)));
    await writeFileAt(metadata, BigInt(headerSize) + position / chunkSize * 4n, sums);
    position += size;
  }
}

async function computeFileChunk(data: FileHandle, offset: bigint, length: bigint, checksum: DataChecksum): Promise<Buffer> {
  const crc = createCrc(checksum);
  await updateCrcFromFile(crc, data, offset, length);
  const result = Buffer.allocUnsafe(4);
  result.writeUInt32BE(crc.digest());
  return result;
}

function createCrc(checksum: DataChecksum): CRC32 | CRC32C {
  return checksum.getChecksumType() === ChecksumType.CRC32 ? new CRC32() : new CRC32C();
}

async function updateCrcFromFile(crc: CRC32 | CRC32C, data: FileHandle, offset: bigint, length: bigint): Promise<void> {
  let position = offset;
  while (position < offset + length) {
    const size = Number(minBigInt(BigInt(ioChunkSize), offset + length - position));
    crc.update(await readFileAt(data, position, size));
    position += BigInt(size);
  }
}

async function readFileAt(file: FileHandle, offset: bigint, length: number): Promise<Buffer> {
  const buffer = Buffer.allocUnsafe(length);
  let read = 0;
  while (read < length) {
    const result = await file.read(buffer, read, length - read, Number(offset) + read);
    if (result.bytesRead === 0) throw new IOException('HDFS block checksum metadata or data is truncated');
    read += result.bytesRead;
  }
  return buffer;
}

async function writeFileAt(file: FileHandle, offset: bigint, data: Uint8Array): Promise<void> {
  let written = 0;
  while (written < data.byteLength) {
    const result = await file.write(data, written, data.byteLength - written, Number(offset) + written);
    if (result.bytesWritten === 0) throw new IOException('Could not write HDFS block checksum metadata');
    written += result.bytesWritten;
  }
}

function metadataLength(checksum: DataChecksum, length: bigint): bigint {
  if (checksum.getChecksumType() === ChecksumType.NULL) return BigInt(headerSize);
  const chunkSize = BigInt(checksum.getBytesPerChecksum());
  return BigInt(headerSize) + (length + chunkSize - 1n) / chunkSize * 4n;
}

function minBigInt(left: bigint, right: bigint): bigint { return left < right ? left : right; }
