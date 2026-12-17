import { hostname as localHostname } from 'node:os';
import { TextDecoder } from 'node:util';
import { IOException } from '../io/index.js';
import { loadHadoopGssApi, type HadoopGssApi, type HadoopGssContext } from '../security/gssapi.js';

export type HadoopRpcQop = 'authentication' | 'integrity' | 'privacy';

export interface HadoopRpcKerberosClientOptions {
  readonly serverPrincipal: string;
  readonly credentialCache?: string;
  readonly qop?: readonly HadoopRpcQop[];
  readonly gssApi?: HadoopGssApi;
}

export interface HadoopRpcKerberosServerOptions {
  readonly principal: string;
  readonly keytab?: string;
  readonly qop?: readonly HadoopRpcQop[];
  readonly gssApi?: HadoopGssApi;
}

const qopBits: Readonly<Record<HadoopRpcQop, number>> = { authentication: 1, integrity: 2, privacy: 4 };
const maximumSaslBuffer = 65_536;
const utf8 = new TextDecoder('utf-8', { fatal: true });

export function parseHadoopRpcQop(value: string): readonly HadoopRpcQop[] {
  const result: HadoopRpcQop[] = [];
  for (const entry of value.split(',').map((part) => part.trim().toLowerCase())) {
    if (entry !== 'authentication' && entry !== 'integrity' && entry !== 'privacy') {
      throw new RangeError(`Unsupported Hadoop RPC protection: ${entry}`);
    }
    if (!result.includes(entry)) result.push(entry);
  }
  return result;
}

export function resolveHadoopKerberosPrincipal(principal: string, host: string): string {
  const name = host === '0.0.0.0' || host === '::' || host.length === 0 ? localHostname() : host.replace(/^\[|\]$/g, '');
  return principal.replace(/_HOST/g, name.toLowerCase());
}

export function splitHadoopKerberosPrincipal(principal: string): { readonly service: string; readonly host: string } {
  const match = /^([^/@\s]+)\/([^/@\s]+)(?:@[^@\s]+)?$/.exec(principal);
  if (match === null || principal.includes('\0')) throw new RangeError('A Kerberos service principal must contain a service and host');
  return { service: match[1]!, host: match[2]! };
}

function protectionList(qop: readonly HadoopRpcQop[] | undefined): readonly HadoopRpcQop[] {
  const selected = qop ?? ['authentication'];
  if (selected.length === 0 || selected.some((value) => !(value in qopBits))) throw new RangeError('Invalid Hadoop RPC protection list');
  return selected;
}

/** RFC 4752 negotiation over a Kerberos GSS context. */
export class HadoopKerberosSaslClient {
  readonly #context: HadoopGssContext;
  readonly #qop: readonly HadoopRpcQop[];
  #established = false;
  #complete = false;
  #identity: string | undefined;
  #layer: HadoopKerberosSecurityLayer | undefined;

  constructor(options: HadoopRpcKerberosClientOptions) {
    splitHadoopKerberosPrincipal(options.serverPrincipal);
    this.#qop = protectionList(options.qop);
    this.#context = new SerializedGssContext(
      (options.gssApi ?? loadHadoopGssApi()).createInitiator(options.serverPrincipal, options.credentialCache),
    );
  }

  get layer(): HadoopKerberosSecurityLayer | undefined { return this.#layer; }
  get complete(): boolean { return this.#complete; }
  get identity(): string | undefined { return this.#identity; }

  async evaluate(challenge: Uint8Array): Promise<Buffer> {
    if (this.#complete) throw new IOException('Kerberos SASL negotiation is already complete');
    if (!this.#established) {
      const result = await this.#context.step(challenge);
      this.#established = result.complete;
      if (result.complete) this.#identity = result.identity;
      return result.data;
    }
    if (challenge.byteLength === 0) return Buffer.alloc(0);
    const offer = await this.#context.unwrap(challenge);
    if (offer.encrypted || offer.data.length !== 4) throw new IOException('Invalid Kerberos SASL protection offer');
    const selected = this.#qop.find((qop) => (offer.data[0]! & qopBits[qop]) !== 0);
    if (selected === undefined) throw new IOException('No common Kerberos SASL protection level');
    const peerMaximum = offer.data.readUIntBE(1, 3);
    if (selected !== 'authentication') {
      this.#layer = await HadoopKerberosSecurityLayer.create(this.#context, selected, peerMaximum);
    }
    const response = Buffer.alloc(4);
    response[0] = qopBits[selected];
    if (selected !== 'authentication') response.writeUIntBE(maximumSaslBuffer, 1, 3);
    const token = await this.#context.wrap(response, false);
    this.#complete = true;
    if (this.#layer === undefined) this.#context.close();
    return token;
  }

  close(): void { this.#context.close(); }
}

export class HadoopKerberosSaslServer {
  readonly #context: HadoopGssContext;
  readonly #qop: readonly HadoopRpcQop[];
  #stage: 'context' | 'empty' | 'layer' | 'complete' = 'context';
  #identity: string | undefined;
  #layer: HadoopKerberosSecurityLayer | undefined;

  constructor(options: HadoopRpcKerberosServerOptions) {
    splitHadoopKerberosPrincipal(options.principal);
    this.#qop = protectionList(options.qop);
    this.#context = new SerializedGssContext(
      (options.gssApi ?? loadHadoopGssApi()).createAcceptor(options.principal, options.keytab),
    );
  }

  get complete(): boolean { return this.#stage === 'complete'; }
  get identity(): string | undefined { return this.#identity; }
  get layer(): HadoopKerberosSecurityLayer | undefined { return this.#layer; }

  async evaluate(token: Uint8Array): Promise<Buffer | undefined> {
    switch (this.#stage) {
      case 'context': {
        const result = await this.#context.step(token);
        if (!result.complete) return result.data;
        if (result.identity === undefined || result.identity.length === 0) throw new IOException('Kerberos did not identify the client');
        this.#identity = result.identity;
        this.#stage = 'empty';
        return result.data.length === 0 ? this.offer() : result.data;
      }
      case 'empty':
        if (token.byteLength !== 0) throw new IOException('Unexpected Kerberos SASL context response');
        return this.offer();
      case 'layer': {
        const response = await this.#context.unwrap(token);
        if (response.encrypted || response.data.length < 4) throw new IOException('Invalid Kerberos SASL protection response');
        const selected = this.#qop.find((qop) => qopBits[qop] === response.data[0]);
        if (selected === undefined) throw new IOException('Unsupported Kerberos SASL protection level');
        const authorizationId = utf8.decode(response.data.subarray(4));
        if (authorizationId.length > 0 && authorizationId !== this.#identity) {
          throw new IOException('Kerberos SASL authorization ID does not match the authenticated identity');
        }
        if (selected !== 'authentication') {
          this.#layer = await HadoopKerberosSecurityLayer.create(this.#context, selected, response.data.readUIntBE(1, 3));
        } else this.#context.close();
        this.#stage = 'complete';
        return undefined;
      }
      case 'complete': throw new IOException('Kerberos SASL negotiation is already complete');
    }
  }

  close(): void { this.#context.close(); }

  private async offer(): Promise<Buffer> {
    const data = Buffer.alloc(4);
    for (const qop of this.#qop) data[0] = data[0]! | qopBits[qop];
    if ((data[0]! & 6) !== 0) data.writeUIntBE(maximumSaslBuffer, 1, 3);
    this.#stage = 'layer';
    return this.#context.wrap(data, false);
  }
}

export class HadoopKerberosSecurityLayer {
  readonly #context: HadoopGssContext;
  readonly #confidential: boolean;
  readonly #peerMaximum: number;
  readonly #rawMaximum: number;

  private constructor(context: HadoopGssContext, confidential: boolean, peerMaximum: number, rawMaximum: number) {
    this.#context = context;
    this.#confidential = confidential;
    this.#peerMaximum = peerMaximum;
    this.#rawMaximum = rawMaximum;
  }

  static async create(context: HadoopGssContext, qop: HadoopRpcQop, peerMaximum: number): Promise<HadoopKerberosSecurityLayer> {
    if (peerMaximum < 1 || peerMaximum > 0xffffff) throw new IOException('Invalid Kerberos SASL receive buffer size');
    const confidential = qop === 'privacy';
    const rawMaximum = await context.wrapSizeLimit(peerMaximum, confidential);
    if (rawMaximum < 1) throw new IOException('Kerberos SASL receive buffer is too small');
    return new HadoopKerberosSecurityLayer(context, confidential, peerMaximum, rawMaximum);
  }

  async wrap(data: Uint8Array, write: (token: Buffer) => void | Promise<void>): Promise<void> {
    for (let offset = 0; offset < data.byteLength; offset += this.#rawMaximum) {
      const token = await this.#context.wrap(data.subarray(offset, offset + this.#rawMaximum), this.#confidential);
      if (token.length > this.#peerMaximum) throw new IOException('GSSAPI produced an oversized SASL token');
      await write(token);
    }
  }

  async unwrap(token: Uint8Array): Promise<Buffer> {
    if (token.byteLength === 0 || token.byteLength > maximumSaslBuffer) throw new IOException('Invalid wrapped Hadoop RPC token size');
    const result = await this.#context.unwrap(token);
    if (result.encrypted !== this.#confidential) throw new IOException('Hadoop RPC protection level does not match negotiation');
    return result.data;
  }

  close(): void { this.#context.close(); }
}

export class HadoopRpcUnwrappedFrames {
  #buffer = Buffer.alloc(0);
  readonly #maximum: number;

  constructor(maximum: number) { this.#maximum = maximum; }

  push(data: Buffer): Buffer[] {
    const combined = this.#buffer.length === 0 ? data : Buffer.concat([this.#buffer, data]);
    const frames: Buffer[] = [];
    let offset = 0;
    while (combined.length - offset >= 4) {
      const length = combined.readInt32BE(offset);
      if (length < 1 || length > this.#maximum) throw new IOException(`Invalid unwrapped Hadoop RPC frame length: ${length}`);
      if (combined.length - offset < length + 4) break;
      frames.push(Buffer.from(combined.subarray(offset + 4, offset + 4 + length)));
      offset += length + 4;
    }
    this.#buffer = Buffer.from(combined.subarray(offset));
    if (this.#buffer.length > this.#maximum + 3) throw new IOException('Unwrapped Hadoop RPC frame exceeds its limit');
    return frames;
  }
}

class SerializedGssContext implements HadoopGssContext {
  readonly #context: HadoopGssContext;
  #tail: Promise<void> = Promise.resolve();
  #closed = false;

  constructor(context: HadoopGssContext) { this.#context = context; }

  step(token: Uint8Array): ReturnType<HadoopGssContext['step']> { return this.run(() => this.#context.step(token)); }
  wrap(data: Uint8Array, confidential: boolean): Promise<Buffer> { return this.run(() => this.#context.wrap(data, confidential)); }
  unwrap(token: Uint8Array): ReturnType<HadoopGssContext['unwrap']> { return this.run(() => this.#context.unwrap(token)); }
  wrapSizeLimit(maximum: number, confidential: boolean): Promise<number> {
    return this.run(() => this.#context.wrapSizeLimit(maximum, confidential));
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    void this.#tail.then(() => this.#context.close());
  }

  private run<T>(operation: () => Promise<T>): Promise<T> {
    if (this.#closed) return Promise.reject(new IOException('Kerberos GSS context is closed'));
    const result = this.#tail.then(operation);
    this.#tail = result.then(() => undefined, () => undefined);
    return result;
  }
}
