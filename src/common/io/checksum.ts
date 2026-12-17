import { ChecksumException, IOException } from './errors.js';

export enum ChecksumType {
  NULL = 0,
  CRC32 = 1,
  CRC32C = 2,
}

const crc32Table = createCrcTable(0xedb88320);
const crc32cTable = createCrcTable(0x82f63b78);

/** Incremental CRC32 used by Hadoop's IFile intermediate segments. */
export class CRC32 {
  #state = 0xffff_ffff;

  update(data: Uint8Array, offset = 0, length = data.byteLength - offset): this {
    validateRange(data.byteLength, offset, length);
    this.#state = updateCrc(crc32Table, this.#state, data, offset, offset + length);
    return this;
  }

  digest(): number {
    return (this.#state ^ 0xffff_ffff) >>> 0;
  }
}

/** Incremental CRC32C used by Hadoop data checksums. */
export class CRC32C {
  #state = 0xffff_ffff;

  update(data: Uint8Array, offset = 0, length = data.byteLength - offset): this {
    validateRange(data.byteLength, offset, length);
    this.#state = updateCrc(crc32cTable, this.#state, data, offset, offset + length);
    return this;
  }

  digest(): number { return (this.#state ^ 0xffff_ffff) >>> 0; }
}

/** Combine two finalized CRCs as if their input bytes had been concatenated. */
export function combineCrc32(first: number, second: number, secondLength: bigint, type: ChecksumType): number {
  if (secondLength < 0n) throw new RangeError('CRC length must not be negative');
  if (type !== ChecksumType.CRC32 && type !== ChecksumType.CRC32C) throw new RangeError('A CRC type is required');
  if (secondLength === 0n) return first >>> 0;
  const odd = new Uint32Array(32);
  const even = new Uint32Array(32);
  odd[0] = type === ChecksumType.CRC32 ? 0xedb88320 : 0x82f63b78;
  let row = 1;
  for (let index = 1; index < 32; index += 1) {
    odd[index] = row;
    row = (row << 1) >>> 0;
  }
  const times = (matrix: Uint32Array, value: number): number => {
    let result = 0;
    let index = 0;
    for (let bits = value >>> 0; bits !== 0; bits >>>= 1) {
      if ((bits & 1) !== 0) result ^= matrix[index]!;
      index += 1;
    }
    return result >>> 0;
  };
  const square = (out: Uint32Array, matrix: Uint32Array): void => {
    for (let index = 0; index < 32; index += 1) out[index] = times(matrix, matrix[index]!);
  };
  square(even, odd);
  square(odd, even);
  let crc = first >>> 0;
  let length = secondLength;
  do {
    square(even, odd);
    if ((length & 1n) !== 0n) crc = times(even, crc);
    length >>= 1n;
    if (length === 0n) break;
    square(odd, even);
    if ((length & 1n) !== 0n) crc = times(odd, crc);
    length >>= 1n;
  } while (length !== 0n);
  return (crc ^ second) >>> 0;
}

/** Hadoop's chunked block checksum format. */
export class DataChecksum {
  readonly #type: ChecksumType;
  readonly #bytesPerChecksum: number;

  constructor(type: ChecksumType, bytesPerChecksum: number) {
    if (type !== ChecksumType.NULL && type !== ChecksumType.CRC32 && type !== ChecksumType.CRC32C) {
      throw new RangeError(`Unknown Hadoop checksum type: ${type}`);
    }
    if (!Number.isSafeInteger(bytesPerChecksum) || bytesPerChecksum < 1 || bytesPerChecksum > 0x7fffffff) {
      throw new RangeError(`Invalid bytes-per-checksum value: ${bytesPerChecksum}`);
    }
    this.#type = type;
    this.#bytesPerChecksum = bytesPerChecksum;
  }

  getChecksumType(): ChecksumType {
    return this.#type;
  }

  getBytesPerChecksum(): number {
    return this.#bytesPerChecksum;
  }

  getChecksumSize(): number {
    return this.#type === ChecksumType.NULL ? 0 : 4;
  }

  getChecksumSizeForData(dataLength: number): number {
    validateLength(dataLength);
    if (dataLength === 0 || this.#type === ChecksumType.NULL) return 0;
    return Math.ceil(dataLength / this.#bytesPerChecksum) * 4;
  }

  computeChunkedSums(data: Uint8Array): Buffer {
    const checksumSize = this.getChecksumSizeForData(data.byteLength);
    const checksums = Buffer.allocUnsafe(checksumSize);
    if (this.#type === ChecksumType.NULL) return checksums;
    const table = this.#type === ChecksumType.CRC32 ? crc32Table : crc32cTable;
    let checksumOffset = 0;
    for (let offset = 0; offset < data.byteLength; offset += this.#bytesPerChecksum) {
      const end = Math.min(offset + this.#bytesPerChecksum, data.byteLength);
      const value = computeCrc(table, data, offset, end);
      checksums.writeUInt32BE(value, checksumOffset);
      checksumOffset += 4;
    }
    return checksums;
  }

  verifyChunkedSums(data: Uint8Array, checksums: Uint8Array, baseOffset: number | bigint = 0n): void {
    const expectedLength = this.getChecksumSizeForData(data.byteLength);
    if (checksums.byteLength !== expectedLength) {
      throw new IOException(`Invalid checksum data length: expected ${expectedLength}, received ${checksums.byteLength}`);
    }
    if (this.#type === ChecksumType.NULL) return;
    if (typeof baseOffset === 'number' && !Number.isSafeInteger(baseOffset)) {
      throw new RangeError(`Checksum base offset must be a safe integer or bigint: ${baseOffset}`);
    }
    const table = this.#type === ChecksumType.CRC32 ? crc32Table : crc32cTable;
    const absoluteBase = typeof baseOffset === 'bigint' ? baseOffset : BigInt(baseOffset);
    if (absoluteBase < 0n) throw new RangeError(`Checksum base offset must not be negative: ${absoluteBase}`);
    const checksumBuffer = Buffer.from(checksums);
    let checksumOffset = 0;
    for (let offset = 0; offset < data.byteLength; offset += this.#bytesPerChecksum) {
      const end = Math.min(offset + this.#bytesPerChecksum, data.byteLength);
      const expected = checksumBuffer.readUInt32BE(checksumOffset);
      const actual = computeCrc(table, data, offset, end);
      if (actual !== expected) {
        throw new ChecksumException(`Checksum mismatch at block offset ${absoluteBase + BigInt(offset)}`, absoluteBase + BigInt(offset));
      }
      checksumOffset += 4;
    }
  }
}

function createCrcTable(polynomial: number): Uint32Array {
  const table = new Uint32Array(256);
  for (let index = 0; index < table.length; index += 1) {
    let value = index;
    for (let bit = 0; bit < 8; bit += 1) {
      value = (value & 1) === 0 ? value >>> 1 : (value >>> 1) ^ polynomial;
    }
    table[index] = value >>> 0;
  }
  return table;
}

function computeCrc(table: Uint32Array, data: Uint8Array, start: number, end: number): number {
  return (updateCrc(table, 0xffff_ffff, data, start, end) ^ 0xffff_ffff) >>> 0;
}

function updateCrc(table: Uint32Array, initial: number, data: Uint8Array, start: number, end: number): number {
  let checksum = initial;
  for (let index = start; index < end; index += 1) {
    checksum = table[(checksum ^ data[index]!) & 0xff]! ^ (checksum >>> 8);
  }
  return checksum >>> 0;
}

export function computeCrc32(data: Uint8Array): number {
  return computeCrc(crc32Table, data, 0, data.byteLength);
}

function validateRange(size: number, offset: number, length: number): void {
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length)
    || offset < 0 || length < 0 || offset + length > size) {
    throw new RangeError(`Invalid byte range: offset=${offset}, length=${length}, size=${size}`);
  }
}

function validateLength(value: number): void {
  if (!Number.isSafeInteger(value) || value < 0) throw new RangeError(`Invalid data length: ${value}`);
}
