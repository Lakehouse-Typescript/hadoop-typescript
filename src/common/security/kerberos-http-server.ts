import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { readFileSync } from 'node:fs';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { Socket } from 'node:net';
import type { Configuration } from '../config/index.js';
import { loadHadoopGssApi, type HadoopGssApi, type HadoopGssContext } from './gssapi.js';
import type { HadoopUserNameMapper } from './kerberos-name.js';

export interface HadoopKerberosHttpServerOptions {
  readonly principal: string;
  readonly keytab?: string;
  readonly gssApi?: HadoopGssApi;
  readonly cookieSecret?: Uint8Array;
  readonly mapUserName: HadoopUserNameMapper;
}

interface PendingNegotiation {
  readonly context: HadoopGssContext;
  readonly expires: number;
  readonly close: () => void;
  exchanges: number;
}

/** Accepts SPNEGO requests and issues signed Hadoop authentication cookies. */
export class HadoopKerberosHttpServerAuthenticator {
  readonly #options: HadoopKerberosHttpServerOptions;
  readonly #gss: HadoopGssApi;
  readonly #secret: Buffer;
  readonly #validityMs: number;
  readonly #pending = new WeakMap<Socket, PendingNegotiation>();

  constructor(configuration: Configuration, options: HadoopKerberosHttpServerOptions) {
    this.#options = options;
    this.#gss = options.gssApi ?? loadHadoopGssApi();
    const secretFile = configuration.getTrimmed('hadoop.http.authentication.signature.secret.file', '');
    this.#secret = options.cookieSecret !== undefined ? Buffer.from(options.cookieSecret)
      : secretFile.length > 0 ? readFileSync(secretFile) : randomBytes(32);
    if (this.#secret.length === 0) throw new RangeError('The Hadoop HTTP authentication cookie secret must not be empty');
    const seconds = configuration.getInt('hadoop.http.authentication.token.validity', 36_000);
    if (!Number.isSafeInteger(seconds) || seconds < 1 || !Number.isSafeInteger(seconds * 1000)) {
      throw new RangeError('Invalid Hadoop HTTP authentication cookie validity');
    }
    this.#validityMs = seconds * 1000;
  }

  async authenticate(
    request: IncomingMessage, response: ServerResponse, secureTransport: boolean,
  ): Promise<string | undefined> {
    return this.readCookie(request) ?? await this.negotiate(request, response, secureTransport);
  }

  private readCookie(request: IncomingMessage): string | undefined {
    const cookie = request.headers.cookie?.split(';').map((part) => part.trim())
      .find((part) => part.startsWith('hadoop.auth='))?.slice('hadoop.auth='.length).replace(/^"|"$/g, '');
    if (cookie === undefined || cookie.length > 16_384) return undefined;
    const separator = cookie.lastIndexOf('&s=');
    if (separator < 0) return undefined;
    const value = cookie.slice(0, separator);
    const supplied = Buffer.from(cookie.slice(separator + 3));
    const expected = Buffer.from(this.sign(value));
    if (supplied.length !== expected.length || !timingSafeEqual(supplied, expected)) return undefined;
    const fields = new Map(value.split('&').map((part) => {
      const index = part.indexOf('=');
      return index < 1 ? ['', ''] : [part.slice(0, index), part.slice(index + 1)];
    }));
    const expiry = Number(fields.get('e'));
    const principal = fields.get('p');
    if (fields.get('t') !== 'kerberos' || !fields.get('u') || !principal || !isCookieIdentity(principal)
      || !Number.isSafeInteger(expiry) || expiry <= Date.now()) return undefined;
    return principal;
  }

  private async negotiate(
    request: IncomingMessage, response: ServerResponse, secureTransport: boolean,
  ): Promise<string | undefined> {
    const header = request.headers.authorization;
    const match = header === undefined ? null : /^Negotiate\s+([A-Za-z0-9+/]+={0,2})$/i.exec(header);
    const challenge = (): undefined => {
      response.writeHead(401, { 'WWW-Authenticate': 'Negotiate' });
      response.end();
      return undefined;
    };
    if (match === null) return challenge();
    let pending = this.#pending.get(request.socket);
    if (pending !== undefined && pending.expires < Date.now()) {
      pending.close();
      this.#pending.delete(request.socket);
      pending = undefined;
    }
    try {
      if (pending === undefined) {
        const context = this.#gss.createAcceptor(this.#options.principal, this.#options.keytab);
        const socket = request.socket;
        let closed = false;
        const close = (): void => {
          if (closed) return;
          closed = true;
          socket.off('close', close);
          context.close();
        };
        pending = { context, close, expires: Date.now() + 30_000, exchanges: 0 };
        this.#pending.set(request.socket, pending);
        socket.once('close', close);
      }
      if (++pending.exchanges > 16) throw new Error('Too many Kerberos exchanges');
      const step = await pending.context.step(Buffer.from(match[1]!, 'base64'));
      if (!step.complete) {
        response.writeHead(401, { 'WWW-Authenticate': `Negotiate ${step.data.toString('base64')}` });
        response.end();
        return undefined;
      }
      this.#pending.delete(request.socket);
      pending.close();
      pending = undefined;
      if (step.identity === undefined || !isCookieIdentity(step.identity)) return challenge();
      const user = this.#options.mapUserName(step.identity);
      if (!isCookieIdentity(user)) return challenge();
      const value = `u=${user}&p=${step.identity}&t=kerberos&e=${Date.now() + this.#validityMs}`;
      response.setHeader('Set-Cookie', `hadoop.auth="${value}&s=${this.sign(value)}"; Path=/; HttpOnly${secureTransport ? '; Secure' : ''}`);
      if (step.data.length > 0) response.setHeader('WWW-Authenticate', `Negotiate ${step.data.toString('base64')}`);
      return step.identity;
    } catch {
      pending?.close();
      this.#pending.delete(request.socket);
      return challenge();
    }
  }

  private sign(value: string): string {
    return createHmac('sha256', this.#secret).update(value, 'utf8').digest('base64');
  }
}

function isCookieIdentity(value: string): boolean {
  return value.length > 0 && value.length <= 1024 && !/[\x00-\x1f\x7f&;"=]/.test(value);
}
