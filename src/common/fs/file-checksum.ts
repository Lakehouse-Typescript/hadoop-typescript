/** A filesystem checksum in the algorithm and byte format supplied by the filesystem. */
export class FileChecksum {
  readonly #algorithm: string;
  readonly #bytes: Buffer;

  constructor(algorithm: string, bytes: Uint8Array) {
    this.#algorithm = algorithm;
    this.#bytes = Buffer.from(bytes);
  }

  getAlgorithmName(): string { return this.#algorithm; }
  getLength(): number { return this.#bytes.byteLength; }
  getBytes(): Buffer { return Buffer.from(this.#bytes); }

  equals(other: unknown): boolean {
    return other instanceof FileChecksum && this.#algorithm === other.#algorithm && this.#bytes.equals(other.#bytes);
  }

  toString(): string { return `${this.#algorithm}:${this.#bytes.toString('hex')}`; }
}
