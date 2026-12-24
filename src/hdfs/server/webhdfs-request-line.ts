import type { Server as HttpServer } from 'node:http';
import type { Server as HttpsServer } from 'node:https';
import type { Socket } from 'node:net';
import { Duplex } from 'node:stream';

const maximumLineLength = 64 * 1024;

type RequestPart = 'request-line' | 'headers' | 'body' | 'chunk-size' | 'chunk-end' | 'trailers' | 'unknown';

/**
 * Percent-encodes the raw bytes that Hadoop's Java client puts into request lines, which the parser of Node rejects.
 * It follows the message framing to tell request lines from bodies. As soon as the framing is not entirely plain,
 * it leaves the rest of the connection as it is, so that a body can never be changed.
 */
export class HttpRequestLineEncoder {
  #part: RequestPart = 'request-line';
  #line = '';
  #remaining = 0;
  #contentLength: number | undefined;
  #chunked = false;

  encode(data: Buffer): Buffer {
    const output: Buffer[] = [];
    let offset = 0;
    while (offset < data.byteLength && this.#part !== 'unknown') {
      if (this.#part === 'body') {
        const count = Math.min(this.#remaining, data.byteLength - offset);
        output.push(data.subarray(offset, offset + count));
        offset += count;
        this.#remaining -= count;
        if (this.#remaining === 0) this.#part = this.#chunked ? 'chunk-end' : 'request-line';
        continue;
      }
      const lineEnd = data.indexOf(0x0a, offset);
      const end = lineEnd < 0 ? data.byteLength : lineEnd + 1;
      const bytes = data.subarray(offset, end);
      output.push(this.#part === 'request-line' ? encodeRawBytes(bytes) : bytes);
      offset = end;
      this.#line += bytes.toString('latin1');
      if (this.#line.length > maximumLineLength) this.#part = 'unknown';
      else if (lineEnd >= 0) {
        const line = this.#line;
        this.#line = '';
        this.#part = line.indexOf('\r') === line.length - 2 ? this.nextPart(this.#part, line.slice(0, -2)) : 'unknown';
      }
    }
    if (offset < data.byteLength) output.push(data.subarray(offset));
    return output.length === 1 ? output[0]! : Buffer.concat(output);
  }

  private nextPart(part: Exclude<RequestPart, 'body' | 'unknown'>, line: string): RequestPart {
    switch (part) {
      case 'request-line':
        if (line.length === 0) return 'request-line';
        this.#contentLength = undefined;
        this.#chunked = false;
        return line.endsWith(' HTTP/1.1') && !line.startsWith('CONNECT ') ? 'headers' : 'unknown';
      case 'headers':
        return line.length === 0 ? this.startBody() : this.readHeader(line);
      case 'chunk-size': {
        const size = /^([0-9a-fA-F]{1,12})(?:;|$)/.exec(line)?.[1];
        if (size === undefined) return 'unknown';
        this.#remaining = Number.parseInt(size, 16);
        return this.#remaining === 0 ? 'trailers' : 'body';
      }
      case 'chunk-end':
        return line.length === 0 ? 'chunk-size' : 'unknown';
      case 'trailers':
        return line.length === 0 ? 'request-line' : 'trailers';
    }
  }

  private readHeader(line: string): RequestPart {
    const separator = line.indexOf(':');
    const name = line.slice(0, Math.max(separator, 0)).toLowerCase();
    if (!/^[!#$%&'*+.^_`|~0-9a-z-]+$/.test(name)) return 'unknown';
    const value = line.slice(separator + 1).trim();
    if (name === 'upgrade') return 'unknown';
    if (name === 'content-length') {
      if (this.#contentLength !== undefined || !/^[0-9]{1,15}$/.test(value)) return 'unknown';
      this.#contentLength = Number(value);
    } else if (name === 'transfer-encoding') {
      if (this.#chunked || value.toLowerCase() !== 'chunked') return 'unknown';
      this.#chunked = true;
    }
    return 'headers';
  }

  private startBody(): RequestPart {
    if (this.#chunked) return this.#contentLength === undefined ? 'chunk-size' : 'unknown';
    this.#remaining = this.#contentLength ?? 0;
    return this.#remaining === 0 ? 'request-line' : 'body';
  }
}

function encodeRawBytes(bytes: Buffer): Buffer {
  if (!bytes.some((byte) => byte >= 0x80)) return bytes;
  return Buffer.from(bytes.toString('latin1').replace(/[\x80-\xff]/g, (character) => (
    `%${character.charCodeAt(0).toString(16).toUpperCase()}`
  )), 'latin1');
}

/** Presents a client connection to the HTTP server with its request lines encoded. */
class RequestLineConnection extends Duplex {
  readonly #socket: Socket;

  constructor(socket: Socket) {
    super();
    this.#socket = socket;
    const encoder = new HttpRequestLineEncoder();
    socket.on('data', (data: Buffer) => { if (!this.push(encoder.encode(data))) socket.pause(); });
    socket.on('end', () => this.push(null));
    socket.on('timeout', () => this.emit('timeout'));
    socket.on('error', (error) => this.destroy(error));
    socket.on('close', () => this.destroy());
  }

  get encrypted(): boolean { return 'encrypted' in this.#socket && this.#socket.encrypted === true; }
  get localAddress(): string | undefined { return this.#socket.localAddress; }
  get remoteAddress(): string | undefined { return this.#socket.remoteAddress; }

  setTimeout(timeoutMs: number): this {
    this.#socket.setTimeout(timeoutMs);
    return this;
  }

  /** Called by the HTTP server after the last response of a connection. */
  destroySoon(): void {
    this.end(() => this.destroy());
  }

  override _read(): void {
    this.#socket.resume();
  }

  override _write(data: Buffer, _encoding: BufferEncoding, callback: (error?: Error | null) => void): void {
    this.#socket.write(data, callback);
  }

  override _writev(chunks: { chunk: Buffer; encoding: BufferEncoding }[], callback: (error?: Error | null) => void): void {
    this.#socket.write(Buffer.concat(chunks.map(({ chunk }) => chunk)), callback);
  }

  override _final(callback: (error?: Error | null) => void): void {
    this.#socket.end(() => callback());
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    this.#socket.destroy();
    callback(error);
  }
}

/** Makes an HTTP server accept request lines with raw bytes. */
export function acceptRawRequestLines(server: HttpServer | HttpsServer, connectionEvent: 'connection' | 'secureConnection'): void {
  const listeners = server.listeners(connectionEvent);
  server.removeAllListeners(connectionEvent);
  server.on(connectionEvent, (socket: Socket) => {
    const connection = new RequestLineConnection(socket);
    for (const listener of listeners) listener.call(server, connection);
  });
}
