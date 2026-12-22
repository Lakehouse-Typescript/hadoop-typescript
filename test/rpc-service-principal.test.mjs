import { expect, it, vi } from 'vitest';

const dns = vi.hoisted(() => ({ reverse: vi.fn(), lookup: vi.fn() }));
vi.mock('node:dns/promises', async original => ({ ...await original(), reverse: dns.reverse, lookup: dns.lookup }));

import { HdfsConfiguration } from '../src/common/config/index.js';
import { createHadoopRpcConnectionAuthorizer } from '../src/common/ipc/rpc-service-authorization.js';

it('resolves configured DataNode service principals against the reported host', async () => {
  const config = new HdfsConfiguration();
  config.set('hadoop.security.authorization', 'true').set('hadoop.security.authentication', 'kerberos');
  const authorize = createHadoopRpcConnectionAuthorizer(config, name => name);
  const protocol = 'org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol';
  const address = '::ffff:192.0.2.10';
  try {
    expect(await authorize(protocol, 'dn/host@EXAMPLE', undefined, address)).toBe(true);
    dns.reverse.mockResolvedValue(['dn.example.test']);
    dns.lookup.mockResolvedValue([{ address: '192.0.2.10', family: 4 }]);
    config.set('dfs.datanode.kerberos.principal', 'dn/_HOST@EXAMPLE');
    const configured = createHadoopRpcConnectionAuthorizer(config, name => name);
    for (const name of [protocol, 'org.apache.hadoop.hdfs.server.protocol.DatanodeLifelineProtocol',
      'org.apache.hadoop.hdfs.server.protocol.InterDatanodeProtocol']) {
      expect(await configured(name, 'dn/dn.example.test@EXAMPLE', undefined, address)).toBe(true);
    }
    dns.reverse.mockRejectedValueOnce(new Error('DNS unavailable'));
    expect(await configured(protocol, 'dn/dn.example.test@EXAMPLE', undefined, address)).toBe(false);
    expect(dns.reverse).toHaveBeenCalledWith('192.0.2.10');
  } finally { dns.reverse.mockReset(); dns.lookup.mockReset(); }
});
