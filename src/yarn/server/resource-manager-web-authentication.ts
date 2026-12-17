import type { IncomingMessage, ServerResponse } from 'node:http';
import type { YarnConfiguration } from '../../common/config/index.js';
import { AccessControlException } from '../../common/fs/errors.js';
import {
  isHadoopRpcSecurityEnabled, resolveHadoopKerberosPrincipal,
  type HadoopRpcKerberosServerOptions,
} from '../../common/ipc/index.js';
import { HadoopKerberosHttpServerAuthenticator } from '../../common/security/kerberos-http-server.js';
import type { HadoopGssApi } from '../../common/security/gssapi.js';
import type { HadoopUserNameMapper } from '../../common/security/kerberos-name.js';

export interface YarnWebIdentity {
  readonly user: string;
  readonly realUser?: string;
}

export interface YarnWebAuthenticationPolicy {
  readonly mapUserName: HadoopUserNameMapper;
  readonly authorizeProxyUser: (real: string, effective: string, address: string | undefined) => boolean | Promise<boolean>;
}

export interface YarnWebAuthenticationOptions {
  readonly kerberos?: HadoopRpcKerberosServerOptions;
  readonly gssApi?: HadoopGssApi;
  readonly cookieSecret?: Uint8Array;
}

/** Resolves HTTP callers using Hadoop's simple or Kerberos authentication. */
export class YarnResourceManagerWebAuthenticator {
  readonly #policy: YarnWebAuthenticationPolicy;
  readonly #configuration: YarnConfiguration;
  readonly #kerberos: HadoopKerberosHttpServerAuthenticator | undefined;
  readonly #secure: boolean;

  constructor(
    configuration: YarnConfiguration, policy: YarnWebAuthenticationPolicy, hostname: string,
    options: YarnWebAuthenticationOptions = {},
  ) {
    this.#policy = policy;
    this.#configuration = configuration;
    const type = configuration.getTrimmed('hadoop.http.authentication.type', 'simple').toLowerCase();
    if (type !== 'simple' && type !== 'kerberos') throw new RangeError(`Unsupported Hadoop HTTP authentication type: ${type}`);
    const configuredPrincipal = configuration.getTrimmed('yarn.resourcemanager.webapp.spnego-principal', '');
    this.#secure = type === 'kerberos' || isHadoopRpcSecurityEnabled(configuration)
      || options.kerberos !== undefined || configuredPrincipal.length > 0;
    if (this.#secure) {
      const principal = options.kerberos?.principal ?? (configuredPrincipal
        || (type === 'kerberos' ? configuration.getTrimmed('hadoop.http.authentication.kerberos.principal', '') : ''));
      if (principal.length > 0 && principal !== '*') {
        const keytab = options.kerberos?.keytab
          ?? (configuration.getTrimmed('yarn.resourcemanager.webapp.spnego-keytab-file', '')
            || configuration.getTrimmed('hadoop.http.authentication.kerberos.keytab', ''));
        const gssApi = options.kerberos?.gssApi ?? options.gssApi;
        this.#kerberos = new HadoopKerberosHttpServerAuthenticator(configuration, {
          principal: resolveHadoopKerberosPrincipal(principal, hostname),
          ...(keytab.length === 0 ? {} : { keytab }),
          ...(gssApi === undefined ? {} : { gssApi }),
          ...(options.cookieSecret === undefined ? {} : { cookieSecret: options.cookieSecret }),
          mapUserName: policy.mapUserName,
        });
      }
    }
  }

  async authenticate(
    request: IncomingMessage, response: ServerResponse, url: URL,
  ): Promise<YarnWebIdentity | null | undefined> {
    let principal: string | undefined;
    if (this.#secure) {
      if (this.#kerberos === undefined) return null;
      const secureTransport = 'encrypted' in request.socket && request.socket.encrypted === true;
      principal = await this.#kerberos.authenticate(request, response, secureTransport);
      if (principal === undefined) return undefined;
    } else {
      principal = url.searchParams.get('user.name') ?? undefined;
      if ((principal === undefined || principal.length === 0)
        && !this.#configuration.getBoolean('hadoop.http.authentication.simple.anonymous.allowed', true)) {
        response.writeHead(401, { 'www-authenticate': 'PseudoAuth' }).end();
        return undefined;
      }
    }
    if (principal === undefined || principal.length === 0) return null;
    if (principal.length > 1024 || /[\x00-\x1f\x7f]/.test(principal)) {
      throw new AccessControlException('Invalid Hadoop HTTP user');
    }
    const proxy = url.searchParams.get('doAs') ?? url.searchParams.get('doas');
    if (proxy !== null && proxy !== principal) {
      if (proxy.length === 0 || proxy.length > 1024 || /[\x00-\x1f\x7f]/.test(proxy)
        || !await this.#policy.authorizeProxyUser(
          principal, proxy, request.socket.remoteAddress?.replace(/^::ffff:(\d+\.\d+\.\d+\.\d+)$/i, '$1'),
        )) throw new AccessControlException('The requested Hadoop HTTP proxy user is not authorized');
      return { user: this.#policy.mapUserName(proxy), realUser: this.#policy.mapUserName(principal) };
    }
    return { user: this.#policy.mapUserName(principal) };
  }
}
