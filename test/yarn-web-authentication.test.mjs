import { once } from 'node:events';
import { createServer } from 'node:http';
import { expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { HadoopKerberosHttpAuthenticator } from '../src/common/security/kerberos-http.js';
import { createHadoopUserNameMapper } from '../src/common/security/kerberos-name.js';
import { YarnResourceManagerWebAuthenticator } from '../src/yarn/server/resource-manager-web-authentication.js';
import { gssTestProvider } from './helpers/gss-test-provider.mjs';

it('resolves simple HTTP identities and authorizes proxy users', async () => {
  const configuration = new YarnConfiguration();
  const authorizeProxyUser = vi.fn(async (real, effective, address) => real === 'user03' && effective === 'user06' && address === '127.0.0.1');
  const policy = { mapUserName: name => name.toLowerCase(), authorizeProxyUser };
  const auth = new YarnResourceManagerWebAuthenticator(configuration, policy, 'localhost');
  const request = { socket: { remoteAddress: '::ffff:127.0.0.1' } };
  const response = { writeHead: vi.fn().mockReturnThis(), end: vi.fn() };
  const url = query => new URL('http://localhost/?' + query);
  expect(await auth.authenticate(request, response, url(''))).toBeNull();
  expect(await auth.authenticate(request, response, url('user.name=User03'))).toEqual({ user: 'user03' });
  expect(await auth.authenticate(request, response, url('user.name=user03&doAs=user06')))
    .toEqual({ user: 'user06', realUser: 'user03' });
  expect(authorizeProxyUser).toHaveBeenCalledWith('user03', 'user06', '127.0.0.1');
  await expect(auth.authenticate(request, response, url('user.name=user03&doas=carol'))).rejects.toThrow(/proxy user/);
  await expect(auth.authenticate(request, response, url('user.name=bad%0Aname'))).rejects.toThrow(/Invalid/);
  configuration.setBoolean('hadoop.http.authentication.simple.anonymous.allowed', false);
  expect(await auth.authenticate(request, response, url(''))).toBeUndefined();
  expect(response.writeHead).toHaveBeenCalledWith(401, { 'www-authenticate': 'PseudoAuth' });

  configuration.set('hadoop.http.authentication.type', 'kerberos');
  const missingPrincipal = new YarnResourceManagerWebAuthenticator(configuration, policy, 'localhost', { kerberos: { principal: '*' } });
  expect(await missingPrincipal.authenticate(request, response, url('user.name=user03'))).toBeNull();
  configuration.set('hadoop.http.authentication.type', 'unknown');
  expect(() => new YarnResourceManagerWebAuthenticator(configuration, policy, 'localhost')).toThrow(/Unsupported/);
});

it('maps a negotiated HTTP identity and its authorized proxy', async () => {
  const configuration = new YarnConfiguration();
  configuration.set('hadoop.http.authentication.type', 'kerberos');
  configuration.set('hadoop.http.authentication.kerberos.principal', 'HTTP/_HOST@REALM');
  const gssApi = gssTestProvider();
  const auth = new YarnResourceManagerWebAuthenticator(configuration, {
    mapUserName: createHadoopUserNameMapper(configuration, true, 'REALM'),
    authorizeProxyUser: async (real, user) => real === 'user03@REALM' && user === 'user06',
  }, '127.0.0.1', { gssApi, cookieSecret: Buffer.from('local test cookie') });
  const server = createServer(async (request, response) => {
    try {
      const identity = await auth.authenticate(request, response, new URL(request.url, 'http://localhost'));
      if (identity !== undefined) response.end(JSON.stringify(identity));
    } catch { response.writeHead(403).end(); }
  });
  server.listen(0, '127.0.0.1'); await once(server, 'listening');
  try {
    const url = new URL(`http://127.0.0.1:${server.address().port}/`);
    const client = new HadoopKerberosHttpAuthenticator(configuration, { gssApi });
    const response = await client.fetch(url, { method: 'GET' }, 'user06', 'doAs');
    expect(await response.json()).toEqual({ user: 'user06', realUser: 'user03' });
    expect(await (await client.fetch(url, { method: 'GET' }, 'user03')).json()).toEqual({ user: 'user03' });
  } finally { server.closeAllConnections(); server.close(); await once(server, 'close'); }
}, 30_000);
