import type { Socket } from 'node:net';
import type { Duplex } from 'node:stream';
import { EOFException, IOException } from '../../common/io/index.js';

export class DataNodeSocketReader {
  readonly #iterator: AsyncIterator<Buffer>;
  readonly #chunks: Buffer[] = [];
  #headIndex = 0;
  #headOffset = 0;
  #bufferedLength = 0;

  constructor(socket: Duplex) {
    this.#iterator = socket[Symbol.asyncIterator]();
  }

  async readSome(maximumLength: number): Promise<Buffer | undefined> {
    if (!Number.isSafeInteger(maximumLength) || maximumLength < 1) throw new RangeError('Invalid network read limit');
    while (this.#bufferedLength === 0) {
      const next = await this.#iterator.next();
      if (next.done) return undefined;
      if (next.value.byteLength !== 0) {
        this.#chunks.push(next.value);
        this.#bufferedLength += next.value.byteLength;
      }
    }
    return this.readExactly(Math.min(maximumLength, this.#bufferedLength));
  }

  async readExactly(length: number): Promise<Buffer> {
    if (!Number.isSafeInteger(length) || length < 0) throw new RangeError(`Invalid network read length: ${length}`);
    while (this.#bufferedLength < length) {
      const next = await this.#iterator.next();
      if (next.done) {
        throw new EOFException(`DataNode closed the connection with ${length - this.#bufferedLength} bytes still expected`);
      }
      if (next.value.byteLength === 0) continue;
      this.#chunks.push(next.value);
      this.#bufferedLength += next.value.byteLength;
    }
    const result = Buffer.allocUnsafe(length);
    let copied = 0;
    while (copied < length) {
      const chunk = this.#chunks[this.#headIndex]!;
      const count = Math.min(length - copied, chunk.byteLength - this.#headOffset);
      chunk.copy(result, copied, this.#headOffset, this.#headOffset + count);
      copied += count;
      this.#headOffset += count;
      this.#bufferedLength -= count;
      if (this.#headOffset === chunk.byteLength) {
        this.#headIndex += 1;
        this.#headOffset = 0;
      }
    }
    if (this.#headIndex >= 128) {
      this.#chunks.splice(0, this.#headIndex);
      this.#headIndex = 0;
    }
    return result;
  }

  async readDelimitedMessage(maximumLength: number): Promise<Buffer> {
    const message = await this.readOptionalDelimitedMessage(maximumLength);
    if (message === undefined) throw new EOFException('DataNode closed the connection before sending a message');
    return message;
  }

  async readOptionalDelimitedMessage(maximumLength: number): Promise<Buffer | undefined> {
    if (!Number.isSafeInteger(maximumLength) || maximumLength < 0) {
      throw new RangeError(`Invalid delimited-message limit: ${maximumLength}`);
    }
    let length = 0n;
    for (let index = 0; index < 5; index += 1) {
      let byte: number;
      try {
        byte = (await this.readExactly(1))[0]!;
      } catch (error) {
        if (index === 0 && error instanceof EOFException) return undefined;
        throw error;
      }
      if (index === 4 && byte > 0x0f) throw new IOException('Delimited DataNode message length exceeds uint32');
      length |= BigInt(byte & 0x7f) << BigInt(index * 7);
      if ((byte & 0x80) === 0) {
        if (length > BigInt(maximumLength)) {
          throw new IOException(`DataNode message length ${length} exceeds limit ${maximumLength}`);
        }
        return this.readExactly(Number(length));
      }
    }
    throw new IOException('Malformed delimited DataNode message length');
  }
}

export function readDataNodeTransferResponse(
  input: DataNodeSocketReader, maximumResponseLength: number,
): Promise<Buffer | undefined> {
  const response = input.readOptionalDelimitedMessage(maximumResponseLength);
  void response.catch(() => undefined);
  return response;
}

export async function finishDataNodeTransfer(
  socket: Duplex, response: Promise<Buffer | undefined>,
): Promise<Buffer | undefined> {
  socket.end();
  return response;
}

export function writeDataNodeSocket(socket: Duplex, data: Uint8Array): Promise<void> {
  return new Promise((resolve, reject) => {
    socket.write(data, (error) => {
      if (error) reject(new IOException('Could not write to DataNode', { cause: error }));
      else resolve();
    });
  });
}

export function connectDataNodeSocket(socket: Socket, timeoutMs: number): Promise<void> {
  return new Promise((resolve, reject) => {
    let timer: NodeJS.Timeout | undefined;
    const cleanup = (): void => {
      socket.off('connect', onConnect);
      socket.off('error', onError);
      if (timer !== undefined) clearTimeout(timer);
    };
    const onConnect = (): void => {
      cleanup();
      resolve();
    };
    const onError = (error: Error): void => {
      cleanup();
      reject(new IOException('Could not connect to DataNode', { cause: error }));
    };
    socket.once('connect', onConnect);
    socket.once('error', onError);
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        cleanup();
        socket.destroy();
        reject(new IOException(`DataNode connection timed out after ${timeoutMs} ms`));
      }, timeoutMs);
    }
  });
}

export function validateDataNodeTimeout(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0) throw new RangeError(`Invalid ${name}: ${value}`);
}
