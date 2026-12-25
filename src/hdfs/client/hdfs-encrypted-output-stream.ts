import type { createCipheriv } from 'node:crypto';
import type { FSDataOutputBackend } from '../../common/fs/streams.js';
import { IOException } from '../../common/io/index.js';
import type { HdfsSyncFlag } from '../protocol/sync-flag.js';
import type { HdfsOutputStream } from './hdfs-output-stream.js';
import type { HdfsStripedOutputStream } from './hdfs-striped-output-stream.js';

/** Encrypts file bytes before they enter the HDFS write pipeline. */
export class HdfsEncryptedOutputStream implements FSDataOutputBackend {
  readonly #output: HdfsOutputStream | HdfsStripedOutputStream;
  readonly #cipher: ReturnType<typeof createCipheriv>;
  #tail: Promise<void> = Promise.resolve();
  #closing: Promise<void> | undefined;
  #failure: Error | undefined;

  constructor(output: HdfsOutputStream | HdfsStripedOutputStream, cipher: ReturnType<typeof createCipheriv>) {
    this.#output = output;
    this.#cipher = cipher;
  }

  getPos(): bigint {
    return this.#output.getPos();
  }

  hasCapability(capability: string): boolean {
    return this.#output.hasCapability(capability);
  }

  write(data: Uint8Array | string, offset = 0, length?: number): Promise<void> {
    const bytes = typeof data === 'string' ? Buffer.from(data, 'utf8') : data;
    const count = length ?? bytes.byteLength - offset;
    if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(count)
      || offset < 0 || count < 0 || offset + count > bytes.byteLength) {
      throw new RangeError('Invalid HDFS encrypted output buffer range');
    }
    return this.enqueue(async () => {
      if (count === 0) return;
      const encrypted = this.#cipher.update(bytes.subarray(offset, offset + count));
      await this.#output.write(encrypted);
    });
  }

  flush(): Promise<void> {
    return this.enqueue(() => this.#output.flush());
  }

  hflush(): Promise<void> {
    return this.enqueue(() => this.#output.hflush());
  }

  hsync(flags: Iterable<HdfsSyncFlag> = []): Promise<void> {
    const requested = [...flags];
    return this.enqueue(() => this.#output.hsync(requested));
  }

  close(): Promise<void> {
    if (this.#closing !== undefined) return this.#closing;
    this.#closing = this.#tail.then(async () => {
      const remaining = this.#cipher.final();
      if (remaining.byteLength !== 0) await this.#output.write(remaining);
      await this.#output.close();
      if (this.#failure !== undefined) throw this.#failure;
    });
    return this.#closing;
  }

  abort(): Promise<void> {
    if (this.#closing !== undefined) return this.#closing;
    this.#closing = this.#tail.then(async () => {
      this.#cipher.final();
      await this.#output.abort();
    });
    return this.#closing;
  }

  private enqueue(operation: () => Promise<void>): Promise<void> {
    if (this.#closing !== undefined) return Promise.reject(new IOException('HDFS encrypted output stream is closed'));
    const result = this.#tail.then(async () => {
      if (this.#failure !== undefined) throw this.#failure;
      try {
        await operation();
      } catch (error) {
        this.#failure = error instanceof Error ? error : new IOException(String(error));
        throw this.#failure;
      }
    });
    this.#tail = result.then(() => undefined, () => undefined);
    return result;
  }
}
