import { connect } from 'node:net';
import { once } from 'node:events';
import { afterEach, expect, it, vi } from 'vitest';
import { encodeDelimitedMessage } from '../src/common/io/index.js';
import {
  CONNECTION_CONTEXT_CALL_ID, HadoopRpcServer, RpcAuthProtocol, RpcKindProto, RpcOperationProto, RpcSaslStateProto,
  RpcStatusProto, SASL_CALL_ID, decodeRpcResponseFrame, encodeIpcConnectionContextFrame, encodeProtobufRpcCallFrame,
  encodeRpcCallFrame, encodeRpcConnectionPreamble, encodeRpcSaslProto,
} from '../src/common/ipc/index.js';

const protocol = 'example.Fatal';
const clientId = Buffer.alloc(16, 1);
const header = callId => ({ rpcKind: RpcKindProto.RPC_PROTOCOL_BUFFER, rpcOp: RpcOperationProto.RPC_FINAL_PACKET,
  callId, clientId, retryCount: -1 });
const context = userInfo => encodeIpcConnectionContextFrame(header(CONNECTION_CONTEXT_CALL_ID), { protocol, userInfo });
const call = callId => encodeProtobufRpcCallFrame(header(callId),
  { methodName: 'run', declaringClassProtocolName: protocol, clientProtocolVersion: 1n }, Buffer.alloc(0));
const sasl = message => encodeRpcCallFrame(header(SASL_CALL_ID), encodeDelimitedMessage(encodeRpcSaslProto(message)));

const cleanups = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0)) await cleanup(); });

async function start(options, run = () => Buffer.alloc(0)) {
  const method = vi.fn(run);
  const server = new HadoopRpcServer({ host: '127.0.0.1', port: 0, ...options });
  server.registerProtocol({ protocolName: protocol, protocolVersion: 1n, methods: { run: method } });
  await server.listen();
  cleanups.push(() => server.close());
  const socket = connect(server.getAddress().port, '127.0.0.1');
  cleanups.push(() => socket.destroy());
  await once(socket, 'connect');
  let received = Buffer.alloc(0);
  socket.on('data', data => { received = Buffer.concat([received, data]); });
  const responses = () => {
    const headers = [];
    for (let offset = 0; offset < received.length;) {
      const { header: response, bytesRead } = decodeRpcResponseFrame(received.subarray(offset));
      headers.push(response);
      offset += bytesRead;
    }
    return headers;
  };
  return { socket, method, responses, ended: once(socket, 'end') };
}

function kerberosOptions(identity) {
  const gss = {
    step: async () => ({ data: Buffer.alloc(0), complete: true, identity }),
    unwrap: async token => ({ data: Buffer.from(token), encrypted: false }),
    wrap: async data => Buffer.from(data),
    close() {},
  };
  return { requireSaslAuthentication: true,
    kerberos: { principal: 'nn/host@R', gssApi: { createAcceptor: () => gss, createInitiator: () => gss } } };
}
async function authenticate({ socket, responses }) {
  const auth = { method: 'KERBEROS', mechanism: 'GSSAPI', protocol: 'nn', serverId: 'host' };
  socket.write(encodeRpcConnectionPreamble(0, RpcAuthProtocol.SASL));
  socket.write(sasl({ state: RpcSaslStateProto.NEGOTIATE }));
  await vi.waitFor(() => expect(responses()).toHaveLength(1));
  socket.write(sasl({ state: RpcSaslStateProto.INITIATE, auths: [auth], token: Buffer.from('token') }));
  await vi.waitFor(() => expect(responses()).toHaveLength(2));
  socket.write(sasl({ state: RpcSaslStateProto.RESPONSE, token: Buffer.from([1, 0, 0, 0]) }));
  await vi.waitFor(() => expect(responses()).toHaveLength(3));
}

it('does not let a refused proxy user impersonate another one', async () => {
  // The gateway may only act for the scheduler, which may act for anyone but may not use this protocol.
  const authorizeProxyUser = vi.fn(async (real, effective) => (
    real === 'gateway@R' ? effective === 'scheduler' : real === 'scheduler'
  ));
  const connection = await start({ ...kerberosOptions('gateway@R'), authorizeProxyUser,
    authorizeConnection: async (_protocol, user) => user !== 'scheduler' });
  await authenticate(connection);
  connection.socket.write(Buffer.concat([
    context({ effectiveUser: 'scheduler' }), context({ effectiveUser: 'hdfs' }), call(0),
  ]));
  await connection.ended;
  expect(authorizeProxyUser.mock.calls.map(([real, effective]) => [real, effective])).toEqual([['gateway@R', 'scheduler']]);
  expect(connection.method).not.toHaveBeenCalled();
  expect(connection.responses().slice(3).map(response => response.status)).toEqual([RpcStatusProto.FATAL]);
});

it('gives handlers the proxied identity after every check has passed', async () => {
  const connection = await start({ ...kerberosOptions('gateway@R'), authorizeProxyUser: async () => true,
    authorizeConnection: async () => true, mapUserName: name => name.split('@')[0] });
  await authenticate(connection);
  connection.socket.write(Buffer.concat([context({ effectiveUser: 'alice' }), call(0)]));
  await vi.waitFor(() => expect(connection.responses()).toHaveLength(4));
  expect(connection.method.mock.calls[0][1]).toMatchObject({ authenticatedUser: 'alice', shortUserName: 'alice',
    shortRealUserName: 'gateway', userInfo: { effectiveUser: 'alice', realUser: 'gateway@R' } });
});

it('ignores frames that arrive after a fatal failure', async () => {
  const authorizeConnection = vi.fn(async (_protocol, user) => user === 'alice');
  const connection = await start({ authorizeConnection });
  connection.socket.write(Buffer.concat([encodeRpcConnectionPreamble(), context({ effectiveUser: 'mallory' }),
    context({ effectiveUser: 'alice' }), call(0)]));
  await connection.ended;
  expect(authorizeConnection).toHaveBeenCalledTimes(1);
  expect(connection.method).not.toHaveBeenCalled();
  expect(connection.responses().map(response => response.status)).toEqual([RpcStatusProto.FATAL]);
});

it('does not continue SASL negotiation after it has failed', async () => {
  const connection = await start({ tokenResolver: () => undefined });
  connection.socket.write(encodeRpcConnectionPreamble(0, RpcAuthProtocol.SASL));
  connection.socket.write(sasl({ state: RpcSaslStateProto.NEGOTIATE }));
  await vi.waitFor(() => expect(connection.responses()).toHaveLength(1));
  connection.socket.write(Buffer.concat([
    sasl({ state: RpcSaslStateProto.INITIATE, auths: [{ method: 'UNKNOWN', mechanism: '' }] }),
    sasl({ state: RpcSaslStateProto.INITIATE, auths: [{ method: 'SIMPLE', mechanism: '' }] }),
    context({ effectiveUser: 'alice' }), call(0),
  ]));
  await connection.ended;
  expect(connection.method).not.toHaveBeenCalled();
  expect(connection.responses().slice(1).map(response => response.status)).toEqual([RpcStatusProto.FATAL]);
});

it('delivers a fatal response while an earlier call is still running', async () => {
  let finish;
  const connection = await start({}, () => new Promise(resolve => { finish = resolve; }));
  const unsupported = encodeRpcCallFrame({ ...header(1), rpcKind: RpcKindProto.RPC_WRITABLE }, Buffer.alloc(0));
  connection.socket.write(Buffer.concat([encodeRpcConnectionPreamble(), context({ effectiveUser: 'alice' }), call(0)]));
  await vi.waitFor(() => expect(connection.method).toHaveBeenCalledTimes(1));
  connection.socket.write(Buffer.concat([unsupported, call(2)]));
  await connection.ended;
  finish(Buffer.alloc(0));
  expect(connection.method).toHaveBeenCalledTimes(1);
  expect(connection.responses().map(response => [response.callId, response.status])).toEqual([[1, RpcStatusProto.FATAL]]);
});
