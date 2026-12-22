import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsWebHdfsServer } from '../src/hdfs/server/webhdfs-server.js';

const policy = { mapUserName: name => name, authorizeProxyUser: () => false };
const makeServer = settings => {
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries(settings)) configuration.set(key, value);
  return new HdfsWebHdfsServer(configuration, policy, () => undefined,
    () => { throw new Error('Filesystem was not requested'); }, {});
};

it('uses the bind address for a configured WebHDFS listener', async () => {
  const server = makeServer({ 'dfs.namenode.http-address': 'namenode.example:0',
    'dfs.namenode.http-bind-host': '127.0.0.1' });
  try {
    await server.listen();
    expect(server.getAddresses().http).toMatchObject({ address: '127.0.0.1', family: 'IPv4' });
    expect(server.getAddresses().http.port).toBeGreaterThan(0);
  } finally { await server.close(); }
  expect(server.getAddresses()).toEqual({});
});

it('validates listener addresses and HTTP policies', async () => {
  expect(() => makeServer({ 'dfs.webhdfs.enabled': 'false' })).toThrow(/disabled/);
  expect(() => makeServer({ 'dfs.http.policy': 'invalid' })).toThrow(/policy/);
  expect(() => makeServer({ 'dfs.namenode.http-address': 'bad:address:port' })).toThrow(/address/);
  expect(() => makeServer({ 'dfs.namenode.http-address': 'localhost:65536' })).toThrow(/address/);
  expect(() => makeServer({ 'dfs.http.policy': 'HTTPS_ONLY', 'dfs.namenode.https-address': '[::1]:9871' }))
    .toThrow(/TLS/);
  const ipv6 = makeServer({ 'dfs.namenode.http-address': '[::1]' });
  await ipv6.close();
});
