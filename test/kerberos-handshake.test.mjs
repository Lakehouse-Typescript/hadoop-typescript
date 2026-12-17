import { createServer } from 'node:http';
import { once } from 'node:events';
import { expect, it, vi } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { HadoopKerberosHttpAuthenticator, getHadoopKerberosHttpAuthenticator } from '../src/common/security/kerberos-http.js';
import { HadoopKerberosHttpServerAuthenticator } from '../src/common/security/kerberos-http-server.js';
import { createHadoopUserNameMapper } from '../src/common/security/kerberos-name.js';
import { HadoopKerberosSaslClient, HadoopKerberosSaslServer, HadoopRpcUnwrappedFrames } from '../src/common/ipc/kerberos-sasl.js';

function gssProvider() {
  const closed = [];
  const context = role => {
    let step = 0;
    return {
      async step(token) {
        if (role === 'client' && step++ === 0) return { data: Buffer.from('client'), complete: false };
        if (role === 'client' && Buffer.from(token).toString() === 'server') {
          return { data: Buffer.alloc(0), complete: true, identity: 'alice@REALM' };
        }
        if (role === 'server' && Buffer.from(token).toString() === 'client') {
          return { data: Buffer.from('server'), complete: true, identity: 'alice@REALM' };
        }
        throw new Error('Unexpected handshake step');
      },
      async wrap(data, confidential) { return Buffer.concat([Buffer.from([confidential ? 1 : 0]), Buffer.from(data)]); },
      async unwrap(token) { return { encrypted: token[0] === 1, data: Buffer.from(token.subarray(1)) }; },
      async wrapSizeLimit(maximum) { return maximum - 1; },
      close() { closed.push(role); },
    };
  };
  return { closed, getDefaultRealm: () => 'REALM', createInitiator: () => context('client'), createAcceptor: () => context('server') };
}

it.each(['authentication', 'integrity', 'privacy'])('negotiates %s RPC protection with a GSS context', async qop => {
  const gssApi = gssProvider();
  const client = new HadoopKerberosSaslClient({ serverPrincipal: 'nn/localhost@REALM', qop: [qop], gssApi });
  const server = new HadoopKerberosSaslServer({ principal: 'nn/localhost@REALM', qop: [qop], gssApi });
  try {
    const initial = await client.evaluate(Buffer.alloc(0));
    const proof = await server.evaluate(initial);
    const empty = await client.evaluate(proof);
    const offer = await server.evaluate(empty);
    const response = await client.evaluate(offer);
    expect(await server.evaluate(response)).toBeUndefined();
    expect(client.complete).toBe(true); expect(server.complete).toBe(true);
    expect(client.identity).toBe('alice@REALM'); expect(server.identity).toBe('alice@REALM');
    if (qop === 'authentication') { expect(client.layer).toBeUndefined(); expect(server.layer).toBeUndefined(); }
    else {
      const tokens = []; const data = Buffer.from('a'.repeat(80_000));
      await client.layer.wrap(data, token => tokens.push(token));
      expect(tokens.length).toBeGreaterThan(1);
      const plain = []; for (const token of tokens) plain.push(await server.layer.unwrap(token));
      expect(Buffer.concat(plain)).toEqual(data);
    }
  } finally { client.close(); server.close(); }
});

it('assembles fragmented RPC frames', () => {
  const frame = data => { const header = Buffer.alloc(4); header.writeInt32BE(data.length); return Buffer.concat([header, data]); };
  const frames = new HadoopRpcUnwrappedFrames(10);
  const input = Buffer.concat([frame(Buffer.from('one')), frame(Buffer.from('two'))]);
  expect(frames.push(input.subarray(0, 5))).toEqual([]);
  expect(frames.push(input.subarray(5)).map(b => b.toString())).toEqual(['one', 'two']);
  expect(() => frames.push(Buffer.from([0, 0, 0, 11]))).toThrow();
});

it('negotiates HTTP authentication and reuses its origin-scoped cookie', async () => {
  const conf = new Configuration(), gssApi = gssProvider();
  const auth = new HadoopKerberosHttpAuthenticator(conf, { gssApi });
  const serverAuth = new HadoopKerberosHttpServerAuthenticator(conf, { principal: 'HTTP/127.0.0.1@REALM', gssApi,
    cookieSecret: Buffer.from('local test secret'), mapUserName: createHadoopUserNameMapper(conf, true, 'REALM') });
  let negotiations = 0;
  const server = createServer(async (request, response) => {
    if (request.method === 'OPTIONS') negotiations++;
    const identity = await serverAuth.authenticate(request, response, false);
    if (identity === undefined) return;
    response.end(JSON.stringify({ identity, url: request.url }));
  });
  server.listen(0, '127.0.0.1'); await once(server, 'listening');
  const url = new URL(`http://127.0.0.1:${server.address().port}/webhdfs/v1/file?user.name=alice`);
  try {
    const first = await auth.fetch(url, { method: 'GET' }, 'bob', 'doas');
    const result = await first.json();
    expect(result.identity).toBe('alice@REALM');
    expect(new URL(result.url, url).searchParams.get('doas')).toBe('bob');
    expect(new URL(result.url, url).searchParams.has('user.name')).toBe(false);
    expect(auth.getUser(url)).toBe('alice');
    expect((await auth.fetch(url, { method: 'GET' }, 'alice')).status).toBe(200);
    expect(negotiations).toBe(2);
    expect(getHadoopKerberosHttpAuthenticator(conf)).toBe(getHadoopKerberosHttpAuthenticator(conf));
    await expect(auth.fetch(url, { redirect: 'follow' })).rejects.toThrow();
  } finally { server.closeAllConnections(); server.close(); await once(server, 'close'); }
});
