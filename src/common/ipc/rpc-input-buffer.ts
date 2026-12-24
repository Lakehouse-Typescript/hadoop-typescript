const maximumMergedLength = 64 * 1024;

/** Queues received RPC bytes, so that a large frame isn't copied again for every chunk that arrives. */
export class RpcInputBuffer {
  readonly #chunks: Buffer[] = [];
  #length = 0;

  get length(): number {
    return this.#length;
  }

  push(data: Buffer): void {
    if (data.byteLength === 0) return;
    this.#length += data.byteLength;
    let chunk = data;
    // Merging chunks of similar size keeps many tiny ones from costing more memory than their data.
    for (let last = this.#chunks.at(-1); last !== undefined; last = this.#chunks.at(-1)) {
      if (last.byteLength > chunk.byteLength || last.byteLength + chunk.byteLength > maximumMergedLength) break;
      this.#chunks.pop();
      chunk = Buffer.concat([last, chunk]);
    }
    this.#chunks.push(chunk);
  }

  /** Returns the next four bytes as a signed integer without removing them, once they have all arrived. */
  peekInt32(): number | undefined {
    if (this.#length < 4) return undefined;
    let value = 0;
    let remaining = 4;
    for (const chunk of this.#chunks) {
      for (let index = 0; index < chunk.byteLength && remaining > 0; index += 1) {
        value = (value << 8) | chunk[index]!;
        remaining -= 1;
      }
      if (remaining === 0) break;
    }
    return value;
  }

  /** Removes and returns a copy of the next bytes. */
  read(length: number): Buffer {
    if (length > this.#length) throw new RangeError(`Cannot read ${length} of ${this.#length} buffered RPC bytes`);
    const result = Buffer.allocUnsafe(length);
    let offset = 0;
    let used = 0;
    while (offset < length) {
      const chunk = this.#chunks[used]!;
      const copied = chunk.copy(result, offset);
      offset += copied;
      if (copied < chunk.byteLength) this.#chunks[used] = chunk.subarray(copied);
      else used += 1;
    }
    this.#chunks.splice(0, used);
    this.#length -= length;
    return result;
  }
}
