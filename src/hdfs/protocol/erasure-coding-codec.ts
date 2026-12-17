import { UnsupportedOperationException } from '../../common/fs/errors.js';
import {
  validateHdfsErasureCodingPolicy,
  type HdfsErasureCodingPolicy,
} from './erasure-coding-policy.js';

const gf256FieldSize = 256;
const gf256Order = gf256FieldSize - 1;
const gf256PrimitivePolynomial = 0x11d;
const maximumUInt64 = 0xffff_ffff_ffff_ffffn;
const stripedBlockTypeMask = 0x8000_0000_0000_0000n;
const blockGroupIndexMask = 0xfn;

/** Coder names advertised by the TypeScript NameNode. */
export const HDFS_ERASURE_CODING_CODERS: Readonly<Record<string, string>> = Object.freeze({
  rs: 'rs_typescript',
  'rs-legacy': 'rs-legacy_typescript',
  xor: 'xor_typescript',
});

export interface HdfsEncodedErasureCodingStripe {
  readonly dataShards: readonly Buffer[];
  readonly parityShards: readonly Buffer[];
  readonly parityLength: number;
}

export interface HdfsStripedLogicalOffset {
  readonly dataShardIndex: number;
  readonly internalBlockOffset: bigint;
  readonly stripeIndex: bigint;
  readonly offsetWithinCell: number;
}

/** Calculates the weighted transfer count reported for an EC reconstruction. */
export function getHdfsErasureCodingReconstructionXmits(
  dataSize: bigint, policy: HdfsErasureCodingPolicy, targetCount: number, weight: number,
): number {
  policy = validateHdfsErasureCodingPolicy(policy);
  if (dataSize < 0n || !Number.isSafeInteger(targetCount) || targetCount < 0
    || !Number.isFinite(weight) || weight < 0) {
    throw new RangeError('Invalid HDFS erasure coding transfer count');
  }
  const cells = dataSize === 0n ? 0n : (dataSize - 1n) / BigInt(policy.cellSize) + 1n;
  const sources = Number(cells < BigInt(policy.schema.dataUnits) ? cells : BigInt(policy.schema.dataUnits));
  return Math.max(1, Math.min(0x7fffffff, Math.floor(Math.max(sources, targetCount) * weight)));
}

export function encodeHdfsErasureCodingStripe(
  policyValue: HdfsErasureCodingPolicy,
  dataShards: readonly Uint8Array[],
): HdfsEncodedErasureCodingStripe {
  const policy = validateCodecPolicy(policyValue);
  if (dataShards.length !== policy.schema.dataUnits) {
    throw new RangeError(
      `HDFS erasure coding policy ${policy.name} requires ${policy.schema.dataUnits} data shards, received ${dataShards.length}`,
    );
  }
  const shardLength = dataShards.reduce((maximum, shard) => Math.max(maximum, shard.byteLength), 0);
  const paddedData = dataShards.map((shard) => {
    const padded = Buffer.alloc(shardLength);
    Buffer.from(shard).copy(padded);
    return padded;
  });
  const codingMatrix = createCodingMatrix(policy);
  const parityShards = encodeRows(
    codingMatrix,
    policy.schema.dataUnits,
    policy.schema.dataUnits,
    policy.schema.parityUnits,
    paddedData,
    shardLength,
  );
  return {
    dataShards: dataShards.map((shard) => Buffer.from(shard)),
    parityShards,
    parityLength: shardLength,
  };
}

export function reconstructHdfsErasureCodingShards(
  policyValue: HdfsErasureCodingPolicy,
  shards: readonly (Uint8Array | undefined)[],
): readonly Buffer[] {
  const policy = validateCodecPolicy(policyValue);
  const dataUnits = policy.schema.dataUnits;
  const allUnits = dataUnits + policy.schema.parityUnits;
  if (shards.length !== allUnits) {
    throw new RangeError(`HDFS erasure coding policy ${policy.name} requires ${allUnits} total shards, received ${shards.length}`);
  }
  const validIndexes: number[] = [];
  let shardLength = 0;
  for (let index = 0; index < shards.length; index += 1) {
    const shard = shards[index];
    if (shard === undefined) continue;
    validIndexes.push(index);
    shardLength = Math.max(shardLength, shard.byteLength);
  }
  if (validIndexes.length < dataUnits) {
    throw new RangeError(
      `Cannot reconstruct HDFS erasure coding stripe with ${validIndexes.length} available shards; ${dataUnits} are required`,
    );
  }

  const codingMatrix = createCodingMatrix(policy);
  const selectedIndexes = validIndexes.slice(0, dataUnits);
  const decodeMatrix = new Uint8Array(dataUnits * dataUnits);
  for (let row = 0; row < dataUnits; row += 1) {
    const sourceRow = selectedIndexes[row]! * dataUnits;
    decodeMatrix.set(codingMatrix.subarray(sourceRow, sourceRow + dataUnits), row * dataUnits);
  }
  const inverse = invertMatrix(decodeMatrix, dataUnits);
  const recoveredData = encodeRows(
    inverse,
    dataUnits,
    0,
    dataUnits,
    selectedIndexes.map((index) => shards[index]!),
    shardLength,
  );

  const result: Buffer[] = shards.map((shard) => Buffer.from(shard ?? Buffer.alloc(0)));
  for (let index = 0; index < allUnits; index += 1) {
    if (shards[index] !== undefined) continue;
    if (index < dataUnits) {
      result[index] = recoveredData[index]!;
    } else {
      const parity = encodeRows(
        codingMatrix,
        dataUnits,
        index,
        1,
        recoveredData,
        shardLength,
      );
      result[index] = parity[0]!;
    }
  }
  return result;
}

export function getHdfsStripedInternalBlockLength(
  dataSize: bigint,
  policyValue: HdfsErasureCodingPolicy,
  internalBlockIndex: number,
): bigint {
  const policy = validateHdfsErasureCodingPolicy(policyValue);
  const dataUnits = BigInt(policy.schema.dataUnits);
  const cellSize = BigInt(policy.cellSize);
  const totalUnits = policy.schema.dataUnits + policy.schema.parityUnits;
  if (dataSize < 0n) throw new RangeError(`Invalid HDFS striped block group length: ${dataSize}`);
  if (!Number.isInteger(internalBlockIndex) || internalBlockIndex < 0 || internalBlockIndex >= totalUnits) {
    throw new RangeError(`Invalid HDFS striped block index: ${internalBlockIndex}`);
  }
  const stripeSize = cellSize * dataUnits;
  if (dataSize === 0n || dataSize % stripeSize === 0n) return dataSize / dataUnits;

  const stripeCount = (dataSize - 1n) / stripeSize + 1n;
  const lastStripeDataLength = dataSize % stripeSize;
  let lastCellLength = lastStripeDataLength;
  if (internalBlockIndex < policy.schema.dataUnits) {
    lastCellLength -= BigInt(internalBlockIndex) * cellSize;
    if (lastCellLength < 0n) lastCellLength = 0n;
  }
  if (lastCellLength > cellSize) lastCellLength = cellSize;
  return (stripeCount - 1n) * cellSize + lastCellLength;
}

export function getHdfsStripedLogicalOffset(
  policyValue: HdfsErasureCodingPolicy,
  internalBlockIndex: number,
  internalBlockOffset: bigint,
): bigint {
  const policy = validateHdfsErasureCodingPolicy(policyValue);
  const allUnits = policy.schema.dataUnits + policy.schema.parityUnits;
  if (!Number.isInteger(internalBlockIndex) || internalBlockIndex < 0 || internalBlockIndex >= allUnits) {
    throw new RangeError(`Invalid HDFS striped block index: ${internalBlockIndex}`);
  }
  if (internalBlockOffset < 0n) throw new RangeError(`Invalid internal block offset: ${internalBlockOffset}`);
  const cellSize = BigInt(policy.cellSize);
  const stripeSize = cellSize * BigInt(policy.schema.dataUnits);
  const stripeIndex = internalBlockOffset / cellSize;
  const offsetWithinCell = internalBlockOffset % cellSize;
  return stripeIndex * stripeSize
    + BigInt(internalBlockIndex) * cellSize
    + offsetWithinCell;
}

export function mapHdfsStripedLogicalOffset(
  policyValue: HdfsErasureCodingPolicy,
  logicalOffset: bigint,
): HdfsStripedLogicalOffset {
  const policy = validateHdfsErasureCodingPolicy(policyValue);
  if (logicalOffset < 0n) throw new RangeError(`Invalid HDFS logical file offset: ${logicalOffset}`);
  const cellSize = BigInt(policy.cellSize);
  const stripeSize = cellSize * BigInt(policy.schema.dataUnits);
  const stripeIndex = logicalOffset / stripeSize;
  const offsetWithinStripe = logicalOffset % stripeSize;
  const dataShardIndex = Number(offsetWithinStripe / cellSize);
  const offsetWithinCell = Number(offsetWithinStripe % cellSize);
  return {
    dataShardIndex,
    internalBlockOffset: stripeIndex * cellSize + BigInt(offsetWithinCell),
    stripeIndex,
    offsetWithinCell,
  };
}

export function getHdfsStripedInternalBlockId(
  blockGroupId: bigint,
  internalBlockIndex: number,
  policyValue: HdfsErasureCodingPolicy,
): bigint {
  const policy = validateHdfsErasureCodingPolicy(policyValue);
  const allUnits = policy.schema.dataUnits + policy.schema.parityUnits;
  if (blockGroupId < 0n || blockGroupId > maximumUInt64) {
    throw new RangeError(`Invalid HDFS block group ID: ${blockGroupId}`);
  }
  if ((blockGroupId & stripedBlockTypeMask) === 0n || (blockGroupId & blockGroupIndexMask) !== 0n) {
    throw new RangeError(`HDFS block group ID has an invalid striped layout: ${blockGroupId}`);
  }
  if (!Number.isInteger(internalBlockIndex) || internalBlockIndex < 0 || internalBlockIndex >= allUnits) {
    throw new RangeError(`Invalid HDFS striped block index: ${internalBlockIndex}`);
  }
  const internalBlockId = blockGroupId + BigInt(internalBlockIndex);
  if (internalBlockId > maximumUInt64) throw new RangeError('HDFS internal block ID exceeds the unsigned 64-bit range');
  return internalBlockId;
}

function validateCodecPolicy(policyValue: HdfsErasureCodingPolicy): HdfsErasureCodingPolicy {
  const policy = validateHdfsErasureCodingPolicy(policyValue);
  if (policy.schema.codecName === 'rs' || policy.schema.codecName === 'rs-legacy') {
    if (policy.schema.dataUnits + policy.schema.parityUnits >= gf256FieldSize) {
      throw new RangeError(`HDFS ${policy.schema.codecName} policy ${policy.name} exceeds the GF(256) unit limit`);
    }
    return policy;
  }
  if (policy.schema.codecName === 'xor') {
    if (policy.schema.parityUnits !== 1) {
      throw new RangeError('HDFS XOR erasure coding requires one parity shard');
    }
    return policy;
  }
  throw new UnsupportedOperationException(`HDFS erasure coding codec is not supported: ${policy.schema.codecName}`);
}

function createCodingMatrix(policy: HdfsErasureCodingPolicy): Uint8Array {
  const dataUnits = policy.schema.dataUnits;
  const totalUnits = dataUnits + policy.schema.parityUnits;
  if (policy.schema.codecName === 'rs-legacy') {
    return createLegacyRSCodingMatrix(dataUnits, policy.schema.parityUnits);
  }
  const matrix = new Uint8Array(totalUnits * dataUnits);
  for (let index = 0; index < dataUnits; index += 1) matrix[index * dataUnits + index] = 1;
  if (policy.schema.codecName === 'xor') {
    matrix.fill(1, dataUnits * dataUnits, totalUnits * dataUnits);
    return matrix;
  }
  for (let row = dataUnits; row < totalUnits; row += 1) {
    for (let column = 0; column < dataUnits; column += 1) {
      matrix[row * dataUnits + column] = gf256Inverse(row ^ column);
    }
  }
  return matrix;
}

function createLegacyRSCodingMatrix(dataUnits: number, parityUnits: number): Uint8Array {
  const totalUnits = dataUnits + parityUnits;
  const matrix = new Uint8Array(totalUnits * dataUnits);
  for (let index = 0; index < dataUnits; index += 1) matrix[index * dataUnits + index] = 1;

  let generator = new Uint8Array([1]);
  for (let index = 0; index < parityUnits; index += 1) {
    const root = gf256Exponents[index]!;
    const next = new Uint8Array(generator.byteLength + 1);
    for (let coefficient = 0; coefficient < generator.byteLength; coefficient += 1) {
      const value = generator[coefficient]!;
      next[coefficient] = next[coefficient]! ^ gf256Multiply(value, root);
      next[coefficient + 1] = next[coefficient + 1]! ^ value;
    }
    generator = next;
  }

  const leadingCoefficient = generator[parityUnits]!;
  for (let dataIndex = 0; dataIndex < dataUnits; dataIndex += 1) {
    const dividend = new Uint8Array(totalUnits);
    dividend[parityUnits + dataIndex] = 1;
    for (let offset = totalUnits - generator.byteLength; offset >= 0; offset -= 1) {
      const leadingIndex = offset + parityUnits;
      const ratio = gf256Divide(dividend[leadingIndex]!, leadingCoefficient);
      if (ratio === 0) continue;
      for (let coefficient = 0; coefficient < generator.byteLength; coefficient += 1) {
        const index = offset + coefficient;
        dividend[index] = dividend[index]! ^ gf256Multiply(ratio, generator[coefficient]!);
      }
    }
    for (let parityIndex = 0; parityIndex < parityUnits; parityIndex += 1) {
      matrix[(dataUnits + parityIndex) * dataUnits + dataIndex] = dividend[parityIndex]!;
    }
  }
  return matrix;
}

function encodeRows(
  matrix: Uint8Array,
  dataUnits: number,
  firstRow: number,
  rowCount: number,
  dataShards: readonly Uint8Array[],
  shardLength: number,
): Buffer[] {
  const output = Array.from({ length: rowCount }, () => Buffer.alloc(shardLength));
  for (let rowOffset = 0; rowOffset < rowCount; rowOffset += 1) {
    const row = firstRow + rowOffset;
    const target = output[rowOffset]!;
    for (let column = 0; column < dataUnits; column += 1) {
      const coefficient = matrix[row * dataUnits + column]!;
      if (coefficient === 0) continue;
      const source = dataShards[column]!;
      const length = Math.min(source.byteLength, shardLength);
      if (coefficient === 1) {
        for (let offset = 0; offset < length; offset += 1) {
          target[offset] = target[offset]! ^ source[offset]!;
        }
      } else {
        for (let offset = 0; offset < length; offset += 1) {
          target[offset] = target[offset]! ^ gf256Multiply(coefficient, source[offset]!);
        }
      }
    }
  }
  return output;
}

function invertMatrix(matrix: Uint8Array, size: number): Uint8Array {
  const width = size * 2;
  const augmented = new Uint8Array(size * width);
  for (let row = 0; row < size; row += 1) {
    augmented.set(matrix.subarray(row * size, row * size + size), row * width);
    augmented[row * width + size + row] = 1;
  }
  for (let column = 0; column < size; column += 1) {
    let pivot = column;
    while (pivot < size && augmented[pivot * width + column] === 0) pivot += 1;
    if (pivot === size) throw new RangeError('Available HDFS erasure coding shards do not form a decodable matrix');
    if (pivot !== column) swapRows(augmented, width, pivot, column);
    const pivotOffset = column * width;
    const scale = gf256Inverse(augmented[pivotOffset + column]!);
    for (let index = 0; index < width; index += 1) {
      augmented[pivotOffset + index] = gf256Multiply(augmented[pivotOffset + index]!, scale);
    }
    for (let row = 0; row < size; row += 1) {
      if (row === column) continue;
      const rowOffset = row * width;
      const factor = augmented[rowOffset + column]!;
      if (factor === 0) continue;
      for (let index = 0; index < width; index += 1) {
        augmented[rowOffset + index] = augmented[rowOffset + index]!
          ^ gf256Multiply(factor, augmented[pivotOffset + index]!);
      }
    }
  }
  const inverse = new Uint8Array(size * size);
  for (let row = 0; row < size; row += 1) {
    inverse.set(augmented.subarray(row * width + size, row * width + width), row * size);
  }
  return inverse;
}

function swapRows(matrix: Uint8Array, width: number, left: number, right: number): void {
  for (let column = 0; column < width; column += 1) {
    const leftIndex = left * width + column;
    const rightIndex = right * width + column;
    const value = matrix[leftIndex]!;
    matrix[leftIndex] = matrix[rightIndex]!;
    matrix[rightIndex] = value;
  }
}

const gf256Exponents = new Uint8Array(gf256Order * 2);
const gf256Logarithms = new Int16Array(gf256FieldSize);
gf256Logarithms.fill(-1);
let gf256Value = 1;
for (let exponent = 0; exponent < gf256Order; exponent += 1) {
  gf256Exponents[exponent] = gf256Value;
  gf256Logarithms[gf256Value] = exponent;
  gf256Value <<= 1;
  if ((gf256Value & gf256FieldSize) !== 0) gf256Value ^= gf256PrimitivePolynomial;
}
for (let exponent = gf256Order; exponent < gf256Exponents.length; exponent += 1) {
  gf256Exponents[exponent] = gf256Exponents[exponent - gf256Order]!;
}

function gf256Multiply(left: number, right: number): number {
  if (left === 0 || right === 0) return 0;
  return gf256Exponents[gf256Logarithms[left]! + gf256Logarithms[right]!]!;
}

function gf256Inverse(value: number): number {
  if (value === 0) throw new RangeError('Zero has no inverse in GF(256)');
  return gf256Exponents[gf256Order - gf256Logarithms[value]!]!;
}

function gf256Divide(left: number, right: number): number {
  if (right === 0) throw new RangeError('Cannot divide by zero in GF(256)');
  if (left === 0) return 0;
  return gf256Multiply(left, gf256Inverse(right));
}
