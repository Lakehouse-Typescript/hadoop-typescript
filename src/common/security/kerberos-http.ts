import type { Configuration } from '../config/index.js';
import { IOException } from '../io/index.js';
import { loadHadoopGssApi, type HadoopGssApi } from './gssapi.js';
import { createHadoopUserNameMapper, type HadoopUserNameMapper } from './kerberos-name.js';

interface AuthCookie {
  readonly value: string;
  readonly path: string;
  readonly secure: boolean;
  readonly expires: number;
  readonly user: string;
  readonly mapUser: HadoopUserNameMapper;
}

export interface HadoopKerberosHttpOptions {
  readonly gssApi?: HadoopGssApi;
  readonly credentialCache?: string;
}

export class HadoopKerberosHttpAuthenticationException extends IOException {}

class HadoopKerberosHttpTransportException extends IOException {}

/** Authenticates Hadoop HTTP requests with Kerberos and origin-scoped cookies. */
export class HadoopKerberosHttpAuthenticator {
  readonly #configuration: Configuration;
  readonly #options: HadoopKerberosHttpOptions;
  readonly #cookies = new Map<string, AuthCookie>();
  readonly #pending = new Map<string, Promise<AuthCookie>>();

  constructor(configuration: Configuration, options: HadoopKerberosHttpOptions = {}) {
    this.#configuration = configuration;
    this.#options = options;
  }

  getUser(url: URL): string | undefined {
    const cookie = this.#cookies.get(url.origin);
    return cookie !== undefined && cookie.expires > Date.now() ? cookie.user : undefined;
  }

  async fetch(url: URL, options: RequestInit, effectiveUser?: string, proxyParameter = 'doAs'): Promise<Response> {
    if ((url.protocol !== 'http:' && url.protocol !== 'https:') || url.username || url.password) {
      throw new IOException('Invalid Hadoop HTTP authentication endpoint');
    }
    const redirect = options.redirect ?? 'manual';
    if (redirect === 'follow') throw new IOException('Hadoop Kerberos HTTP requests require explicit redirects');
    const cookie = await this.authenticate(url, options.signal ?? undefined);
    const target = new URL(url);
    target.searchParams.delete('user.name');
    target.searchParams.delete('doas');
    target.searchParams.delete('doAs');
    const requestedUser = effectiveUser === undefined || effectiveUser.length === 0 ? undefined : cookie.mapUser(effectiveUser);
    if (requestedUser !== undefined && requestedUser !== cookie.user) {
      target.searchParams.set(proxyParameter, requestedUser);
    }
    const headers = new Headers(options.headers);
    headers.set('Cookie', cookie.value);
    const response = await fetch(target, { ...options, headers, redirect });
    if (response.status === 401 || response.status === 403) this.#cookies.delete(url.origin);
    return response;
  }

  private authenticate(url: URL, signal?: AbortSignal): Promise<AuthCookie> {
    const cookie = this.#cookies.get(url.origin);
    if (cookie !== undefined && cookie.expires > Date.now() && (!cookie.secure || url.protocol === 'https:')
      && cookiePathMatches(cookie.path, url.pathname)) return Promise.resolve(cookie);
    const key = url.origin + url.pathname;
    let pending = this.#pending.get(key);
    if (pending === undefined) {
      pending = this.negotiate(url, signal).catch((error: unknown) => {
        if (signal?.aborted || error instanceof HadoopKerberosHttpTransportException) throw error;
        throw new HadoopKerberosHttpAuthenticationException(
          error instanceof Error ? error.message : 'Hadoop HTTP Kerberos authentication failed', { cause: error },
        );
      }).then((value) => {
        this.#cookies.set(url.origin, value);
        return value;
      }).finally(() => this.#pending.delete(key));
      this.#pending.set(key, pending);
    }
    return pending;
  }

  private async negotiate(url: URL, signal?: AbortSignal): Promise<AuthCookie> {
    const endpoint = new URL(url);
    endpoint.searchParams.delete('user.name');
    endpoint.searchParams.delete('doas');
    endpoint.searchParams.delete('doAs');
    const request = async (token?: Buffer): Promise<Response> => {
      try {
        return await fetch(endpoint, {
          method: 'OPTIONS', redirect: 'manual',
          ...(signal === undefined ? {} : { signal }),
          ...(token === undefined ? {} : { headers: { Authorization: 'Negotiate ' + token.toString('base64') } }),
        });
      } catch (error) {
        if (signal?.aborted) throw signal.reason;
        throw new HadoopKerberosHttpTransportException('Could not contact the Hadoop HTTP endpoint', { cause: error });
      }
    };
    let response = await request();
    try {
      if (response.status !== 401 || negotiateToken(response.headers) === undefined) {
        throw new IOException(`Hadoop HTTP Kerberos negotiation failed with HTTP ${response.status}`);
      }
      await response.body?.cancel();
      const provider = this.#options.gssApi ?? loadHadoopGssApi();
      const hostname = url.hostname.replace(/^\[|\]$/g, '').toLowerCase();
      const context = provider.createInitiator('HTTP/' + hostname, this.#options.credentialCache);
      try {
        let step = await context.step(Buffer.alloc(0));
        let identity = step.identity;
        for (let exchange = 0; exchange < 16; exchange += 1) {
          if (step.data.length === 0) throw new IOException('Kerberos HTTP negotiation produced no response token');
          response = await request(step.data);
          if (response.status !== 200 && response.status !== 401) {
            throw new IOException(`Hadoop HTTP Kerberos negotiation failed with HTTP ${response.status}`);
          }
          const token = negotiateToken(response.headers);
          if (!step.complete) {
            if (token === undefined || token.length === 0) throw new IOException('Hadoop HTTP server omitted its Kerberos proof');
            step = await context.step(token);
            identity = step.identity ?? identity;
          } else if (token !== undefined && token.length > 0) {
            throw new IOException('Hadoop HTTP server sent an unexpected Kerberos token');
          }
          if (step.complete && step.data.length === 0 && response.status === 200) {
            if (identity === undefined) throw new IOException('Kerberos HTTP did not identify the caller');
            const cookie = readAuthCookie(response.headers, url);
            if (cookie === undefined) throw new IOException('Hadoop HTTP server omitted its Kerberos authentication cookie');
            const realm = provider.getDefaultRealm?.() ?? identity.match(/@([^@/]+)$/)?.[1];
            const mapUser = createHadoopUserNameMapper(this.#configuration, true, realm);
            return { ...cookie, user: mapUser(identity), mapUser };
          }
          await response.body?.cancel();
        }
        throw new IOException('Hadoop HTTP Kerberos negotiation exceeded the exchange limit');
      } finally {
        context.close();
      }
    } finally {
      await response.body?.cancel().catch(() => {});
    }
  }
}

const authenticators = new WeakMap<Configuration, HadoopKerberosHttpAuthenticator>();

export function getHadoopKerberosHttpAuthenticator(configuration: Configuration): HadoopKerberosHttpAuthenticator {
  let authenticator = authenticators.get(configuration);
  if (authenticator === undefined) {
    authenticator = new HadoopKerberosHttpAuthenticator(configuration);
    authenticators.set(configuration, authenticator);
  }
  return authenticator;
}

function negotiateToken(headers: Headers): Buffer | undefined {
  const header = headers.get('www-authenticate');
  if (header === null) return undefined;
  const match = /(?:^|,)\s*Negotiate(?:\s+([A-Za-z0-9+/=]+))?\s*(?=,|$)/i.exec(header);
  if (match === null) return undefined;
  return match[1] === undefined ? Buffer.alloc(0) : Buffer.from(match[1], 'base64');
}

function readAuthCookie(headers: Headers, url: URL): Omit<AuthCookie, 'mapUser'> | undefined {
  for (const header of headers.getSetCookie()) {
    if (header.length > 16_384) continue;
    const parts = header.split(';');
    const value = parts[0]?.trim();
    if (value === undefined || !value.startsWith('hadoop.auth=')) continue;
    const raw = value.slice('hadoop.auth='.length).replace(/^"|"$/g, '');
    const fields = new URLSearchParams(raw);
    const type = fields.get('t');
    if (type !== 'kerberos' && type !== 'kerberos-dt') continue;
    const user = fields.get('u');
    if (!user) continue;
    const attributes = parts.slice(1).map((part) => part.trim());
    const path = attributes.find((part) => /^path=/i.test(part))?.slice(5) ?? defaultCookiePath(url.pathname);
    const secure = attributes.some((part) => /^secure$/i.test(part));
    if (!path.startsWith('/') || !cookiePathMatches(path, url.pathname) || (secure && url.protocol !== 'https:')) continue;
    const expiry = Number(fields.get('e'));
    const maxAge = attributes.find((part) => /^max-age=/i.test(part))?.slice(8);
    const expires = Math.min(
      Date.now() + 1_800_000,
      Number.isFinite(expiry) && expiry > 0 ? expiry : Infinity,
      maxAge !== undefined && /^\d+$/.test(maxAge) ? Date.now() + Number(maxAge) * 1000 : Infinity,
    );
    if (expires <= Date.now()) continue;
    return { value, path, secure, expires, user };
  }
  return undefined;
}

function defaultCookiePath(path: string): string {
  const separator = path.lastIndexOf('/');
  return separator <= 0 ? '/' : path.slice(0, separator);
}

function cookiePathMatches(path: string, requestPath: string): boolean {
  return requestPath === path || (requestPath.startsWith(path) && (path.endsWith('/') || requestPath[path.length] === '/'));
}
