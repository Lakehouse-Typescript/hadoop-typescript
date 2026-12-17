import { reverse } from 'node:dns/promises';
import type { Configuration } from '../config/index.js';
import { HadoopGroups } from '../security/groups.js';
import type { HadoopUserNameMapper } from '../security/kerberos-name.js';
import { resolveHadoopKerberosPrincipal } from './kerberos-sasl.js';
import { HadoopRpcHostList } from './rpc-proxy-user.js';

export type HadoopRpcConnectionAuthorizer = (
  protocol: string, user: string | undefined, realUser: string | undefined, remoteAddress: string | undefined,
) => boolean | Promise<boolean>;

const serviceKeys: Readonly<Record<string, string>> = {
  'org.apache.hadoop.hdfs.protocol.ClientProtocol': 'security.client.protocol.acl',
  'org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol': 'security.client.datanode.protocol.acl',
  'org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol': 'security.datanode.protocol.acl',
  'org.apache.hadoop.hdfs.server.protocol.DatanodeLifelineProtocol': 'security.datanode.lifeline.protocol.acl',
  'org.apache.hadoop.hdfs.server.protocol.InterDatanodeProtocol': 'security.inter.datanode.protocol.acl',
  'org.apache.hadoop.hdfs.server.protocol.NamenodeProtocol': 'security.namenode.protocol.acl',
  'org.apache.hadoop.ha.HAServiceProtocol': 'security.ha.service.protocol.acl',
  'org.apache.hadoop.hdfs.protocolPB.RouterAdminProtocol': 'security.router.admin.protocol.acl',
  'org.apache.hadoop.yarn.api.ApplicationClientProtocolPB': 'security.applicationclient.protocol.acl',
  'org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB': 'security.applicationmaster.protocol.acl',
  'org.apache.hadoop.yarn.server.api.ResourceTrackerPB': 'security.resourcetracker.protocol.acl',
  'org.apache.hadoop.yarn.api.ContainerManagementProtocolPB': 'security.containermanagement.protocol.acl',
  'org.apache.hadoop.yarn.server.api.ResourceManagerAdministrationProtocolPB': 'security.resourcemanager-administration.protocol.acl',
};

/** Creates the service-level ACL and host checks used by Hadoop RPC. */
export function createHadoopRpcConnectionAuthorizer(
  configuration: Configuration, mapUser: HadoopUserNameMapper, groups = new HadoopGroups(configuration),
): HadoopRpcConnectionAuthorizer | undefined {
  if (!configuration.getBoolean('hadoop.security.authorization', false)) return undefined;
  const policy = configuration.clone().addOptionalResource(configuration.getTrimmed('hadoop.policy.file', 'hadoop-policy.xml'));
  const hosts = new HadoopRpcHostList();
  return async (protocol, user, realUser, remoteAddress) => {
    const key = serviceKeys[protocol];
    if (key === undefined || user === undefined || remoteAddress === undefined) return false;
    const short = mapUser(user);
    const shortReal = realUser === undefined ? undefined : mapUser(realUser);
    const defaultAcl = policy.get('security.service.authorization.default.acl', '*');
    const defaultBlocked = policy.get('security.service.authorization.default.acl.blocked', '');
    if (!await matchesAcl(policy.get(key, defaultAcl), short, shortReal, groups)
      || await matchesAcl(policy.get(key + '.blocked', defaultBlocked), short, shortReal, groups)) return false;
    const hostKey = key.slice(0, key.lastIndexOf('.')) + '.hosts';
    const allowedHosts = policy.get(hostKey, policy.get('security.service.authorization.default.hosts', '*'));
    const blockedHosts = policy.get(hostKey + '.blocked', policy.get('security.service.authorization.default.hosts.blocked', ''));
    if (!await hosts.includes(allowedHosts, remoteAddress) || await hosts.includes(blockedHosts, remoteAddress)) return false;
    if (configuration.getTrimmed('hadoop.security.authentication', 'simple').toLowerCase() === 'kerberos'
      && (protocol === 'org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol'
        || protocol === 'org.apache.hadoop.hdfs.server.protocol.DatanodeLifelineProtocol'
        || protocol === 'org.apache.hadoop.hdfs.server.protocol.InterDatanodeProtocol')) {
      const principal = configuration.getTrimmed('dfs.datanode.kerberos.principal', '');
      if (principal.length === 0) return true;
      let host = remoteAddress.replace(/^::ffff:(\d+\.\d+\.\d+\.\d+)$/i, '$1');
      if (principal.includes('_HOST')) {
        const names = await reverse(host).catch(() => []);
        const name = names[0];
        if (name === undefined || !await hosts.includes(name, host)) return false;
        host = name;
      }
      return user === resolveHadoopKerberosPrincipal(principal, host);
    }
    return true;
  };
}

async function matchesAcl(acl: string, user: string, realUser: string | undefined, groups: HadoopGroups): Promise<boolean> {
  const split = acl.indexOf(' ');
  const users = split < 0 ? acl : acl.slice(0, split);
  const groupNames = split < 0 ? '' : acl.slice(split + 1);
  const list = (value: string): string[] => value.split(',').map((part) => part.trim()).filter(Boolean);
  const allowedUsers = list(users);
  const allowedGroups = list(groupNames);
  if (users.trim() === '*' || groupNames.trim() === '*' || allowedUsers.includes(user)
    || (realUser !== undefined && allowedUsers.includes('~' + realUser))) return true;
  if (allowedGroups.length === 0) return false;
  return (await groups.getGroups(user)).some((group) => allowedGroups.includes(group));
}
