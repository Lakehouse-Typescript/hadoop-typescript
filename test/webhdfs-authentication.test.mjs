import { once } from 'node:events';
import { createServer } from 'node:http';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { encodeHdfsDelegationTokenUrl } from '../src/hdfs/protocol/delegation-token.js';
import { HdfsWebHdfsAuthenticator } from '../src/hdfs/server/webhdfs-authentication.js';

const policy = { mapUserName: name => name.split('@')[0], authorizeProxyUser: (real, effective) => real.split('@')[0] === 'user03' && effective === 'user06' };
const token = { identifier: Buffer.from('test-id'), password: Buffer.from('test-password'), kind: 'WEBHDFS delegation', service: '' };
const resolver = id => id.equals(token.identifier) ? { password: token.password, effectiveUser: 'user03@REALM', realUser: 'service@REALM' } : undefined;

async function serve(auth, run) {
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, 'http://localhost');
    try {
      const identity = await auth.authenticate(request, response, url, url.searchParams.get('op') ?? 'GETFILESTATUS', false);
      if (identity !== undefined) response.end(JSON.stringify(identity));
    } catch (error) {
      response.writeHead(403); response.end(error.message);
    }
  });
  server.listen(0, '127.0.0.1'); await once(server, 'listening');
  try { await run('http://127.0.0.1:' + server.address().port); }
  finally { server.closeAllConnections(); server.close(); await once(server, 'close'); }
}

it('resolves simple users and authorized proxies and enforces service access', async () => {
  const config = new HdfsConfiguration();
  config.set('hadoop.http.staticuser.user', 'anonymous');
  const auth = new HdfsWebHdfsAuthenticator(config, { ...policy,
    authorizeConnection: (_protocol, user) => user !== 'restricted' }, resolver, 'localhost');
  expect(auth.isSecure).toBe(false);
  await serve(auth, async base => {
    expect(await (await fetch(base)).json()).toMatchObject({ effectiveUser: 'anonymous', shortUserName: 'anonymous' });
    expect(await (await fetch(base + '/?user.name=user03&doAs=user06')).json())
      .toMatchObject({ effectiveUser: 'user06', realUser: 'user03', shortRealUserName: 'user03' });
    expect((await fetch(base + '/?user.name=user03&doas=other')).status).toBe(403);
    expect((await fetch(base + '/?user.name=restricted')).status).toBe(403);
    config.set('dfs.web.authentication.simple.anonymous.allowed', 'false');
    expect((await fetch(base)).status).toBe(403);
  });
});

it('uses Kerberos identities and delegation tokens for permitted operations', async () => {
  const gssApi = { createAcceptor() { return { async step() {
    return { data: Buffer.alloc(0), complete: true, identity: 'user03@REALM' };
  }, close() {} }; } };
  const auth = new HdfsWebHdfsAuthenticator(new HdfsConfiguration(), policy, resolver, 'localhost',
    { kerberos: { principal: 'HTTP/localhost@REALM', gssApi }, cookieSecret: Buffer.from('fixture secret') });
  expect(auth.isSecure).toBe(true);
  await serve(auth, async base => {
    const challenge = await fetch(base);
    expect(challenge.status).toBe(401);
    const response = await fetch(base + '/?doas=user06', { headers: { Authorization: 'Negotiate Y2xpZW50' } });
    expect(await response.json()).toMatchObject({ effectiveUser: 'user06', realUser: 'user03@REALM' });
    const cookie = response.headers.get('set-cookie').split(';')[0];
    expect(await (await fetch(base, { headers: { Cookie: cookie } })).json()).toMatchObject({ shortUserName: 'user03' });
    const url = base + '/?delegation=' + encodeHdfsDelegationTokenUrl(token);
    expect(await (await fetch(url)).json()).toMatchObject({ effectiveUser: 'user03@REALM', realUser: 'service@REALM' });
    expect((await fetch(url + '&op=GETDELEGATIONTOKEN')).status).toBe(403);
    expect((await fetch(base + '/?delegation=invalid')).status).toBe(403);
  });
});
