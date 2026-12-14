import { createHash } from 'node:crypto';
import { IOException } from './errors.js';
import type { DataInput, DataOutput } from './data.js';
import type { WritableComparable } from './writable.js';

export class MD5Hash implements WritableComparable<MD5Hash> {
  static readonly MD5_LEN = 16;
  #digest: Buffer;

  constructor(value?: string | Uint8Array) {
    if (value === undefined) {
      this.#digest = Buffer.alloc(MD5Hash.MD5_LEN);
    } else if (typeof value === 'string') {
      this.#digest = parseDigest(value);
    } else {
      this.#digest = copyDigest(value);
    }
  }

  set(value: MD5Hash): void {
    value.#digest.copy(this.#digest);
  }

  getDigest(): Buffer {
    return this.#digest;
  }

  setDigest(value: string): void {
    this.#digest = parseDigest(value);
  }

  readFields(input: DataInput): void {
    input.readFully(this.#digest);
  }

  write(output: DataOutput): void {
    output.write(this.#digest);
  }

  compareTo(other: MD5Hash): number {
    for (let index = 0; index < MD5Hash.MD5_LEN; index += 1) {
      const difference = this.#digest[index]! - other.#digest[index]!;
      if (difference !== 0) return difference;
    }
    return 0;
  }

  equals(other: unknown): boolean {
    return other instanceof MD5Hash && this.#digest.equals(other.#digest);
  }

  hashCode(): number {
    return this.#digest.readInt32BE(0);
  }

  halfDigest(): bigint {
    return this.#digest.readBigInt64BE(0);
  }

  quarterDigest(): number {
    return this.hashCode();
  }

  toString(): string {
    return this.#digest.toString('hex');
  }

  static digest(data: Uint8Array | string): MD5Hash {
    const bytes = typeof data === 'string' ? Buffer.from(data, 'utf8') : data;
    return new MD5Hash(createHash('md5').update(bytes).digest());
  }

  static read(input: DataInput): MD5Hash {
    const value = new MD5Hash();
    value.readFields(input);
    return value;
  }
}

function parseDigest(value: string): Buffer {
  if (!/^[0-9a-fA-F]{32}$/.test(value)) {
    throw new IOException(`Invalid MD5 digest: expected ${MD5Hash.MD5_LEN * 2} hexadecimal characters`);
  }
  return Buffer.from(value, 'hex');
}

function copyDigest(value: Uint8Array): Buffer {
  if (value.byteLength !== MD5Hash.MD5_LEN) {
    throw new RangeError(`MD5 digest must be ${MD5Hash.MD5_LEN} bytes, got ${value.byteLength}`);
  }
  return Buffer.from(value);
}
