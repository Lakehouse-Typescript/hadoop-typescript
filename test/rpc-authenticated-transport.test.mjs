import { expect, it } from 'vitest';
import { HadoopRpcClient, HadoopRpcServer } from '../src/common/ipc/index.js';
import { gssTestProvider } from './helpers/gss-test-provider.mjs';

const protocolName = 'example.Transport';
const header = methodName => ({ methodName, declaringClassProtocolName: protocolName, clientProtocolVersion: 1n });
const principal = 'nn/localhost@REALM';

it.each(['authentication', 'integrity', 'privacy'])('runs RPC calls with %s Kerberos protection', async protection => {
  const gssApi = gssTestProvider();
  const server = new HadoopRpcServer({ host: '127.0.0.1', port: 0, requireSaslAuthentication: true,
    kerberos: { principal, qop: [protection], gssApi }, mapUserName: name => name.split('@')[0] });
  server.registerProtocol({ protocolName, protocolVersion: 1n, methods: {
    echo: request => request,
    identity: (_request, context) => Buffer.from(JSON.stringify({ user: context.authenticatedUser, short: context.shortUserName })),
  } });
  let client;
  try {
    await server.listen();
    client = await HadoopRpcClient.connect({ host: '127.0.0.1', port: server.getAddress().port, protocolName,
      kerberos: { serverPrincipal: principal, qop: [protection], gssApi },
      userInfo: { effectiveUser: 'user03' }, connectRetries: 0 });
    const identity = await client.callProtobuf(header('identity'), Buffer.alloc(0));
    expect(JSON.parse(identity.payload.toString())).toEqual({ user: 'user03@REALM', short: 'user03' });
    const data = Buffer.alloc(150_000, 0x61);
    const responses = await Promise.all([data, Buffer.from('second')].map(value => client.callProtobuf(header('echo'), value)));
    expect(responses.map(response => response.payload)).toEqual([data, Buffer.from('second')]);
  } finally { client?.close(); await server.close(); }
});

it.each(['authentication', 'integrity', 'privacy'])('runs RPC calls with %s token protection', async protection => {
  const identifier = Buffer.from('fixture-id');
  const password = Buffer.from('fixture-password');
  const server = new HadoopRpcServer({ host: '127.0.0.1', port: 0, requireSaslAuthentication: true,
    protection: [protection], tokenResolver: value => value.equals(identifier) ? { password, effectiveUser: 'user03' } : undefined });
  server.registerProtocol({ protocolName, protocolVersion: 1n, methods: {
    echo: request => request,
    identity: (_request, context) => Buffer.from(JSON.stringify({ user: context.authenticatedUser,
      identifier: context.authenticatedTokenIdentifier.toString() })),
  } });
  let client;
  try {
    await server.listen();
    client = await HadoopRpcClient.connect({ host: '127.0.0.1', port: server.getAddress().port, protocolName,
      token: { identifier, password, effectiveUser: 'user03' }, protection: [protection], connectRetries: 0 });
    const identity = await client.callProtobuf(header('identity'), Buffer.alloc(0));
    expect(JSON.parse(identity.payload.toString())).toEqual({ user: 'user03', identifier: 'fixture-id' });
    const data = Buffer.alloc(150_000, 0x62);
    expect((await client.callProtobuf(header('echo'), data)).payload).toEqual(data);
  } finally { client?.close(); await server.close(); }
});
