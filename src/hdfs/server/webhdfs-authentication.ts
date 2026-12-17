import { timingSafeEqual } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { HdfsConfiguration } from '../../common/config/index.js';
import { AccessControlException } from '../../common/fs/errors.js';
import {
  isHadoopRpcSecurityEnabled, resolveHadoopKerberosPrincipal,
  type HadoopRpcKerberosServerOptions, type HadoopRpcTokenResolver,
} from '../../common/ipc/index.js';
import { HadoopKerberosHttpServerAuthenticator } from '../../common/security/kerberos-http-server.js';
import type { HadoopUserNameMapper } from '../../common/security/kerberos-name.js';
import { decodeHdfsDelegationTokenUrl } from '../protocol/delegation-token.js';

export interface HdfsWebHdfsIdentity {
  readonly effectiveUser: string;
  readonly shortUserName: string;
  readonly realUser?: string;
  readonly shortRealUserName?: string;
  readonly tokenIdentifier?: Buffer;
}

export interface HdfsWebHdfsAuthenticationOptions {
  readonly kerberos?: HadoopRpcKerberosServerOptions;
  readonly cookieSecret?: Uint8Array;
}

export interface HdfsWebHdfsAuthenticationPolicy {
  readonly mapUserName: HadoopUserNameMapper;
  readonly authorizeProxyUser: (real: string, effective: string, address: string | undefined) => boolean | Promise<boolean>;
  readonly authorizeConnection?: (
    protocol: string, user: string | undefined, real: string | undefined, address: string | undefined,
  ) => boolean | Promise<boolean>;
}

/** Authenticates WebHDFS requests and applies Hadoop proxy and service authorization. */
export class HdfsWebHdfsAuthenticator {
  readonly #configuration: HdfsConfiguration;
  readonly #policy: HdfsWebHdfsAuthenticationPolicy;
  readonly #tokenResolver: HadoopRpcTokenResolver;
  readonly #secure: boolean;
  readonly #kerberosHttp: HadoopKerberosHttpServerAuthenticator | undefined;

  constructor(
    configuration: HdfsConfiguration, policy: HdfsWebHdfsAuthenticationPolicy, tokenResolver: HadoopRpcTokenResolver,
    hostname: string, options: HdfsWebHdfsAuthenticationOptions = {},
  ) {
    this.#configuration = configuration;
    this.#policy = policy;
    this.#tokenResolver = tokenResolver;
    this.#secure = isHadoopRpcSecurityEnabled(configuration) || options.kerberos !== undefined;
    if (this.#secure) {
      const principal = options.kerberos?.principal
        ?? configuration.getTrimmed('dfs.web.authentication.kerberos.principal', '');
      if (principal.length === 0 || principal === '*') {
        throw new RangeError('WebHDFS Kerberos requires an HTTP service principal');
      }
      const keytab = options.kerberos?.keytab
        ?? configuration.getTrimmed('dfs.web.authentication.kerberos.keytab', '');
      this.#kerberosHttp = new HadoopKerberosHttpServerAuthenticator(configuration, {
        principal: resolveHadoopKerberosPrincipal(principal, hostname),
        ...(keytab.length === 0 ? {} : { keytab }),
        ...(options.kerberos?.gssApi === undefined ? {} : { gssApi: options.kerberos.gssApi }),
        ...(options.cookieSecret === undefined ? {} : { cookieSecret: options.cookieSecret }),
        mapUserName: policy.mapUserName,
      });
    }
  }

  get isSecure(): boolean { return this.#secure; }

  async authenticate(
    request: IncomingMessage, response: ServerResponse, url: URL, operation: string, secureTransport: boolean,
  ): Promise<HdfsWebHdfsIdentity | undefined> {
    const address = request.socket.remoteAddress?.replace(/^::ffff:(\d+\.\d+\.\d+\.\d+)$/i, '$1');
    let effective: string;
    let real: string | undefined;
    let tokenIdentifier: Buffer | undefined;
    const delegation = url.searchParams.get('delegation');
    if (this.#secure && delegation !== null) {
      if (['GETDELEGATIONTOKEN', 'RENEWDELEGATIONTOKEN', 'CANCELDELEGATIONTOKEN'].includes(operation)
        || (operation === 'GETFILECHECKSUM' && url.searchParams.get('__data') !== '1')) {
        throw new AccessControlException('Kerberos authentication is required for this operation');
      }
      try {
        const token = decodeHdfsDelegationTokenUrl(delegation);
        if (token.kind !== 'WEBHDFS delegation' && token.kind !== 'SWEBHDFS delegation'
          && token.kind !== 'HDFS_DELEGATION_TOKEN') throw new Error('Invalid token kind');
        const credentials = this.#tokenResolver(token.identifier);
        const expected = credentials === undefined ? undefined : Buffer.from(credentials.password);
        if (credentials?.effectiveUser === undefined || expected === undefined || expected.length !== token.password.length
          || !timingSafeEqual(expected, token.password)) throw new Error('Invalid token');
        effective = credentials.effectiveUser;
        real = credentials.realUser;
        tokenIdentifier = token.identifier;
      } catch {
        throw new AccessControlException('Invalid HDFS delegation token');
      }
    } else {
      let principal: string | undefined;
      if (this.#secure) {
        principal = await this.#kerberosHttp!.authenticate(request, response, secureTransport);
        if (principal === undefined) return undefined;
      } else {
        principal = url.searchParams.get('user.name') ?? undefined;
        if (principal === undefined) {
          if (!this.#configuration.getBoolean('dfs.web.authentication.simple.anonymous.allowed', true)) {
            throw new AccessControlException('A WebHDFS user is required');
          }
          principal = this.#configuration.getTrimmed('hadoop.http.staticuser.user', 'webuser');
        }
      }
      const proxy = url.searchParams.get('doas') ?? url.searchParams.get('doAs');
      effective = principal;
      if (proxy !== null && proxy !== principal) {
        if (!await this.#policy.authorizeProxyUser(principal, proxy, address)) {
          throw new AccessControlException(`User ${principal} is not allowed to impersonate ${proxy}`);
        }
        real = principal;
        effective = proxy;
      }
    }
    const shortUserName = this.#policy.mapUserName(effective);
    const shortRealUserName = real === undefined ? undefined : this.#policy.mapUserName(real);
    if (this.#policy.authorizeConnection !== undefined
      && !await this.#policy.authorizeConnection('org.apache.hadoop.hdfs.protocol.ClientProtocol', effective, real, address)) {
      throw new AccessControlException(`User ${shortUserName} is not authorized for the HDFS service`);
    }
    return {
      effectiveUser: effective, shortUserName,
      ...(real === undefined ? {} : { realUser: real, shortRealUserName: shortRealUserName! }),
      ...(tokenIdentifier === undefined ? {} : { tokenIdentifier }),
    };
  }

}
