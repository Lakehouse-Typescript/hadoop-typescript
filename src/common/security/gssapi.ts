import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { IOException } from '../io/index.js';

export interface HadoopGssStep {
  readonly data: Buffer;
  readonly complete: boolean;
  readonly identity?: string;
}

export interface HadoopGssMessage {
  readonly data: Buffer;
  readonly encrypted: boolean;
}

/** A Kerberos GSS security context. Operations are serialized by the caller. */
export interface HadoopGssContext {
  step(token: Uint8Array): Promise<HadoopGssStep>;
  wrap(data: Uint8Array, confidential: boolean): Promise<Buffer>;
  unwrap(token: Uint8Array): Promise<HadoopGssMessage>;
  wrapSizeLimit(maximumTokenSize: number, confidential: boolean): Promise<number>;
  close(): void;
}

export interface HadoopGssApi {
  createInitiator(serverPrincipal: string, credentialCache?: string): HadoopGssContext;
  createAcceptor(serverPrincipal: string, keytab?: string): HadoopGssContext;
  getDefaultRealm?(): string | undefined;
}

interface NativeResult extends HadoopGssMessage {
  readonly complete: boolean;
  readonly sizeLimit: number;
  readonly identity?: string;
}

interface NativeGssApi {
  create(acceptor: boolean, principal: string, store?: string): object;
  run(context: object, operation: number, input: Buffer, confidential: boolean): Promise<NativeResult>;
  close(context: object): void;
  defaultRealm(): string | undefined;
}

let nativeProvider: HadoopGssApi | undefined;

/** Loads the optional system GSSAPI bridge built by the build:gssapi script. */
export function loadHadoopGssApi(): HadoopGssApi {
  if (nativeProvider !== undefined) return nativeProvider;
  let binding: NativeGssApi;
  try {
    const require = createRequire(import.meta.url);
    binding = require(fileURLToPath(new URL('../../native/gssapi.node', import.meta.url))) as NativeGssApi;
  } catch (error) {
    throw new IOException('The optional GSSAPI bridge is unavailable. Build it with npm run build:gssapi or provide a GSSAPI provider', { cause: error });
  }
  nativeProvider = {
    createInitiator: (principal, cache) => new NativeGssContext(binding, false, principal, cache),
    createAcceptor: (principal, keytab) => new NativeGssContext(binding, true, principal, keytab),
    getDefaultRealm: () => binding.defaultRealm(),
  };
  return nativeProvider;
}

class NativeGssContext implements HadoopGssContext {
  readonly #binding: NativeGssApi;
  readonly #handle: object;
  #tail: Promise<void> = Promise.resolve();
  #closed = false;

  constructor(binding: NativeGssApi, acceptor: boolean, principal: string, store?: string) {
    this.#binding = binding;
    this.#handle = binding.create(acceptor, principal, store);
  }

  async step(token: Uint8Array): Promise<HadoopGssStep> {
    const result = await this.run(0, token);
    return { data: result.data, complete: result.complete, ...(result.identity === undefined ? {} : { identity: result.identity }) };
  }

  async wrap(data: Uint8Array, confidential: boolean): Promise<Buffer> {
    return (await this.run(1, data, confidential)).data;
  }

  async unwrap(token: Uint8Array): Promise<HadoopGssMessage> {
    const result = await this.run(2, token);
    return { data: result.data, encrypted: result.encrypted };
  }

  async wrapSizeLimit(maximumTokenSize: number, confidential: boolean): Promise<number> {
    if (!Number.isInteger(maximumTokenSize) || maximumTokenSize < 1 || maximumTokenSize > 0xffff_ffff) {
      throw new RangeError(`Invalid GSSAPI token size: ${maximumTokenSize}`);
    }
    const input = Buffer.allocUnsafe(4);
    input.writeUInt32BE(maximumTokenSize);
    return (await this.run(3, input, confidential)).sizeLimit;
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    void this.#tail.then(() => this.#binding.close(this.#handle));
  }

  private run(operation: number, input: Uint8Array, confidential = false): Promise<NativeResult> {
    if (this.#closed) return Promise.reject(new IOException('GSSAPI context is closed'));
    const bytes = Buffer.from(input);
    const result = this.#tail.then(() => this.#binding.run(this.#handle, operation, bytes, confidential));
    this.#tail = result.then(() => undefined, () => undefined);
    return result;
  }
}
