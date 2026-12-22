import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import {
  createHadoopRpcSecurityPolicy, getHadoopRpcKerberosClientOptions, getHadoopRpcKerberosServerOptions,
  isHadoopRpcSecurityEnabled,
} from '../src/common/ipc/rpc-authentication.js';

it('resolves service principals and protection from Hadoop configuration', () => {
  const config = new Configuration({ loadDefaults: false });
  expect(isHadoopRpcSecurityEnabled(config)).toBe(false);
  expect(getHadoopRpcKerberosServerOptions(config, 'service.principal', 'service.keytab', 'localhost')).toBeUndefined();
  config.set('hadoop.security.authentication', 'kerberos');
  expect(() => getHadoopRpcKerberosServerOptions(config, 'service.principal', 'service.keytab', 'localhost')).toThrow(/principal/);
  config.set('service.principal', 'nn/_HOST@REALM');
  config.set('service.keytab', '/tmp/fixture.keytab');
  config.set('hadoop.rpc.protection', 'privacy,authentication');
  expect(getHadoopRpcKerberosServerOptions(config, 'service.principal', 'service.keytab', 'HOST'))
    .toEqual({ principal: 'nn/host@REALM', keytab: '/tmp/fixture.keytab', qop: ['privacy', 'authentication'] });
  const mappings = [
    ['org.apache.hadoop.hdfs.protocol.ClientProtocol', 'dfs.namenode.kerberos.principal'],
    ['org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol', 'dfs.datanode.kerberos.principal'],
    ['org.apache.hadoop.hdfs.protocolPB.RouterAdminProtocol', 'dfs.federation.router.kerberos.principal'],
    ['org.apache.hadoop.ha.HAServiceProtocol', 'hadoop.security.service.user.name.key'],
    ['org.apache.hadoop.yarn.api.ApplicationClientProtocolPB', 'yarn.resourcemanager.principal'],
    ['org.apache.hadoop.yarn.api.ContainerManagementProtocolPB', 'yarn.nodemanager.principal'],
  ];
  for (const [protocol, key] of mappings) {
    config.set(key, 'service/_HOST@REALM');
    expect(getHadoopRpcKerberosClientOptions(config, protocol, 'HOST')).toEqual({
      serverPrincipal: 'service/host@REALM', qop: ['privacy', 'authentication'],
    });
  }
  expect(getHadoopRpcKerberosClientOptions(config, 'unknown', 'host')).toBeUndefined();
  config.set('hadoop.security.authentication', 'unsupported');
  expect(() => isHadoopRpcSecurityEnabled(config)).toThrow(RangeError);
});

it('refreshes proxy rules and service authorization policies', async () => {
  const config = new Configuration({ loadDefaults: false });
  const simple = createHadoopRpcSecurityPolicy(config);
  expect(simple.authorizeConnection).toBeUndefined();
  expect(() => simple.refreshServiceAcls()).toThrow(/disabled/);
  expect(await simple.authorizeProxyUser('gateway', 'user03', '127.0.0.1')).toBe(false);
  const next = config.clone().set('hadoop.proxyuser.gateway.hosts', '*').set('hadoop.proxyuser.gateway.users', 'user03');
  simple.refreshProxyUserConfiguration(next);
  expect(await simple.authorizeProxyUser('gateway', 'user03', '127.0.0.1')).toBe(true);
  config.set('hadoop.security.authorization', 'true');
  config.set('security.client.protocol.acl', 'user03');
  const secure = createHadoopRpcSecurityPolicy(config);
  const protocol = 'org.apache.hadoop.hdfs.protocol.ClientProtocol';
  expect(await secure.authorizeConnection(protocol, 'user03', undefined, '127.0.0.1')).toBe(true);
  secure.refreshServiceAcls(config.clone().set('security.client.protocol.acl', 'user06'));
  expect(await secure.authorizeConnection(protocol, 'user03', undefined, '127.0.0.1')).toBe(false);
  expect(await secure.authorizeConnection(protocol, 'user06', undefined, '127.0.0.1')).toBe(true);
});
