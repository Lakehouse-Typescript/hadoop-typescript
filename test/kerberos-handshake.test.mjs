import { createServer } from 'node:http';
import { once } from 'node:events';
import { expect, it, vi } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { HadoopKerberosHttpAuthenticator, getHadoopKerberosHttpAuthenticator } from '../src/common/security/kerberos-http.js';
import { HadoopKerberosHttpServerAuthenticator } from '../src/common/security/kerberos-http-server.js';
import { createHadoopUserNameMapper } from '../src/common/security/kerberos-name.js';
import { HadoopKerberosSaslClient, HadoopKerberosSaslServer, HadoopRpcUnwrappedFrames } from '../src/common/ipc/kerberos-sasl.js';
import { gssTestProvider } from './helpers/gss-test-provider.mjs';

it.each(['authentication', 'integrity', 'privacy'])('negotiates %s RPC protection with a GSS context', async qop => {
  const gssApi = gssTestProvider();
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
    expect(client.identity).toBe('user03@REALM'); expect(server.identity).toBe('user03@REALM');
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
  const conf = new Configuration(), gssApi = gssTestProvider();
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
  const url = new URL(`http://127.0.0.1:${server.address().port}/webhdfs/v1/file?user.name=user03`);
  try {
    const first = await auth.fetch(url, { method: 'GET' }, 'user06', 'doas');
    const result = await first.json();
    expect(result.identity).toBe('user03@REALM');
    expect(new URL(result.url, url).searchParams.get('doas')).toBe('user06');
    expect(new URL(result.url, url).searchParams.has('user.name')).toBe(false);
    expect(auth.getUser(url)).toBe('user03');
    expect((await auth.fetch(url, { method: 'GET' }, 'user03')).status).toBe(200);
    expect(negotiations).toBe(2);
    expect(getHadoopKerberosHttpAuthenticator(conf)).toBe(getHadoopKerberosHttpAuthenticator(conf));
    await expect(auth.fetch(url, { redirect: 'follow' })).rejects.toThrow();
  } finally { server.closeAllConnections(); server.close(); await once(server, 'close'); }
});
