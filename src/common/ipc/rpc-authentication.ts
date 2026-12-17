import {
  parseHadoopRpcQop, resolveHadoopKerberosPrincipal,
  type HadoopRpcKerberosClientOptions, type HadoopRpcKerberosServerOptions,
} from './kerberos-sasl.js';
import type { Configuration } from '../config/index.js';
import { IOException } from '../io/index.js';
import { loadHadoopGssApi } from '../security/gssapi.js';
import { HadoopGroups } from '../security/groups.js';
import { createHadoopUserNameMapper } from '../security/kerberos-name.js';
import { createHadoopRpcProxyUserAuthorizer, type HadoopRpcProxyUserAuthorizer } from './rpc-proxy-user.js';
import { createHadoopRpcConnectionAuthorizer, type HadoopRpcConnectionAuthorizer } from './rpc-service-authorization.js';
export { createHadoopRpcProxyUserAuthorizer } from './rpc-proxy-user.js';

/** Builds the identity and authorization policy shared by Hadoop RPC endpoints. */
export function createHadoopRpcSecurityPolicy(
  configuration: Configuration, kerberos?: HadoopRpcKerberosServerOptions, groups = new HadoopGroups(configuration),
) {
  const secure = isHadoopRpcSecurityEnabled(configuration) || kerberos !== undefined;
  const provider = kerberos === undefined ? undefined : kerberos.gssApi ?? loadHadoopGssApi();
  const principalRealm = kerberos?.principal.match(/@([^@/]+)$/)?.[1];
  const realm = provider?.getDefaultRealm?.() ?? principalRealm;
  const mapUserName = createHadoopUserNameMapper(configuration, secure, realm);
  let proxyAuthorizer = createHadoopRpcProxyUserAuthorizer(configuration, groups, mapUserName);
  let connectionAuthorizer = createHadoopRpcConnectionAuthorizer(configuration, mapUserName, groups);
  const serviceAuthorizationEnabled = connectionAuthorizer !== undefined;
  const authorizeProxyUser: HadoopRpcProxyUserAuthorizer = (...args) => proxyAuthorizer(...args);
  const authorizeConnection: HadoopRpcConnectionAuthorizer | undefined = serviceAuthorizationEnabled
    ? (...args) => connectionAuthorizer!(...args)
    : undefined;
  return {
    mapUserName, authorizeProxyUser,
    ...(authorizeConnection === undefined ? {} : { authorizeConnection }),
    refreshProxyUserConfiguration: (next: Configuration = configuration.reloaded()) => {
      proxyAuthorizer = createHadoopRpcProxyUserAuthorizer(next, groups, mapUserName);
    },
    refreshServiceAcls: (next: Configuration = configuration.reloaded()) => {
      if (!serviceAuthorizationEnabled) throw new IOException('Hadoop service authorization is disabled');
      const policy = next.clone().setBoolean('hadoop.security.authorization', true);
      connectionAuthorizer = createHadoopRpcConnectionAuthorizer(policy, mapUserName, groups);
    },
  };
}

export interface HadoopRpcSecurityConfiguration {
  getTrimmed(name: string, defaultValue: string): string;
}

/** Returns whether the Hadoop RPC endpoint must authenticate its callers. */
export function isHadoopRpcSecurityEnabled(configuration: HadoopRpcSecurityConfiguration): boolean {
  const authentication = configuration.getTrimmed('hadoop.security.authentication', 'simple').toLowerCase();
  if (authentication === 'simple') return false;
  if (authentication === 'kerberos') return true;
  throw new RangeError(`Unsupported Hadoop RPC authentication method: ${authentication}`);
}
export function getHadoopRpcKerberosServerOptions(
  configuration: HadoopRpcSecurityConfiguration, principalKey: string, keytabKey: string, host: string,
): HadoopRpcKerberosServerOptions | undefined {
  if (!isHadoopRpcSecurityEnabled(configuration)) return undefined;
  const principal = configuration.getTrimmed(principalKey, '');
  if (principal.length === 0) throw new Error(`Kerberos RPC requires ${principalKey}`);
  const keytab = configuration.getTrimmed(keytabKey, '');
  return {
    principal: resolveHadoopKerberosPrincipal(principal, host),
    qop: parseHadoopRpcQop(configuration.getTrimmed('hadoop.rpc.protection', 'authentication')),
    ...(keytab.length === 0 ? {} : { keytab }),
  };
}

export function getHadoopRpcKerberosClientOptions(
  configuration: HadoopRpcSecurityConfiguration, protocol: string, host: string,
): HadoopRpcKerberosClientOptions | undefined {
  const principalKey = kerberosPrincipalKey(protocol);
  if (principalKey === undefined) return undefined;
  const principal = configuration.getTrimmed(principalKey, '');
  if (principal.length === 0) return undefined;
  return {
    serverPrincipal: resolveHadoopKerberosPrincipal(principal, host),
    qop: parseHadoopRpcQop(configuration.getTrimmed('hadoop.rpc.protection', 'authentication')),
  };
}

function kerberosPrincipalKey(protocol: string): string | undefined {
  switch (protocol) {
    case 'org.apache.hadoop.hdfs.protocol.ClientProtocol':
    case 'org.apache.hadoop.hdfs.server.protocol.NamenodeProtocol':
    case 'org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol':
    case 'org.apache.hadoop.hdfs.server.protocol.DatanodeLifelineProtocol':
      return 'dfs.namenode.kerberos.principal';
    case 'org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol':
    case 'org.apache.hadoop.hdfs.server.protocol.InterDatanodeProtocol':
      return 'dfs.datanode.kerberos.principal';
    case 'org.apache.hadoop.hdfs.protocolPB.RouterAdminProtocol':
      return 'dfs.federation.router.kerberos.principal';
    case 'org.apache.hadoop.ha.HAServiceProtocol':
      return 'hadoop.security.service.user.name.key';
    case 'org.apache.hadoop.yarn.api.ApplicationClientProtocolPB':
    case 'org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB':
    case 'org.apache.hadoop.yarn.server.api.ResourceTrackerPB':
    case 'org.apache.hadoop.yarn.server.api.ResourceManagerAdministrationProtocolPB':
      return 'yarn.resourcemanager.principal';
    case 'org.apache.hadoop.yarn.api.ContainerManagementProtocolPB':
      return 'yarn.nodemanager.principal';
    default: return undefined;
  }
}
