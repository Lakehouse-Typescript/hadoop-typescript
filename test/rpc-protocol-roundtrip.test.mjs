import { expect, it } from 'vitest';
import { ProtobufWriter, encodeDelimitedMessage } from '../src/common/io/index.js';
import {
  CONNECTION_CONTEXT_CALL_ID, RpcAuthProtocol, RpcErrorCodeProto, RpcKindProto, RpcOperationProto, RpcSaslStateProto,
  RpcStatusProto, decodeIpcConnectionContextProto, decodeProtobufRpcRequestHeaderProto, decodeRpcCallFrame,
  decodeRpcFrame, decodeRpcRequestHeaderProto, decodeRpcResponseFrame, decodeRpcResponseHeaderProto, decodeRpcSaslProto,
  encodeIpcConnectionContextFrame, encodeIpcConnectionContextProto, encodeProtobufRpcCallFrame,
  encodeProtobufRpcRequestHeaderProto, encodeRpcCallFrame, encodeRpcConnectionPreamble, encodeRpcFrame,
  encodeRpcRequestHeaderProto, encodeRpcResponseFrame, encodeRpcResponseHeaderProto, encodeRpcSaslProto,
} from '../src/common/ipc/rpc-protocol.js';

const requestHeader = { rpcKind: RpcKindProto.RPC_PROTOCOL_BUFFER, rpcOp: RpcOperationProto.RPC_FINAL_PACKET,
  callId: 42, clientId: Buffer.alloc(16, 7), retryCount: -1,
  traceInfo: { traceId: 123n, parentId: 12n, spanContext: Buffer.from('span') },
  callerContext: { context: 'example', signature: Buffer.from('signature') },
  stateId: 100n, routerFederatedState: Buffer.from('state'), authorizationHeader: Buffer.from('header') };
const unknown = new ProtobufWriter().writeString(100, 'future field').toBuffer();

it('preserves request and response header metadata across frames', () => {
  const requestBytes = Buffer.concat([encodeRpcRequestHeaderProto(requestHeader), unknown]);
  expect(decodeRpcRequestHeaderProto(requestBytes)).toEqual(requestHeader);
  const responseHeader = { callId: CONNECTION_CONTEXT_CALL_ID, status: RpcStatusProto.ERROR, serverIpcVersionNum: 9,
    exceptionClassName: 'java.io.IOException', errorMsg: 'example error', errorDetail: RpcErrorCodeProto.ERROR_APPLICATION,
    clientId: requestHeader.clientId, retryCount: -1, stateId: 101n, routerFederatedState: Buffer.from('next') };
  expect(decodeRpcResponseHeaderProto(Buffer.concat([encodeRpcResponseHeaderProto(responseHeader), unknown])))
    .toEqual(responseHeader);
  const payload = Buffer.from('payload');
  const callFrame = encodeRpcCallFrame(requestHeader, payload);
  const responseFrame = encodeRpcResponseFrame(responseHeader, payload);
  expect(decodeRpcCallFrame(Buffer.concat([callFrame, responseFrame])))
    .toEqual({ header: requestHeader, encodedRequest: payload, bytesRead: callFrame.length });
  expect(decodeRpcResponseFrame(responseFrame)).toEqual({ header: responseHeader, payload, bytesRead: responseFrame.length });
});

it('frames protocol requests and connection contexts', () => {
  const header = { methodName: 'getFileInfo', declaringClassProtocolName: 'example.Protocol', clientProtocolVersion: 1n };
  const body = Buffer.from([8, 1]);
  expect(decodeProtobufRpcRequestHeaderProto(Buffer.concat([encodeProtobufRpcRequestHeaderProto(header), unknown])))
    .toEqual(header);
  const frame = encodeProtobufRpcCallFrame(requestHeader, header, body);
  expect(decodeRpcCallFrame(frame).encodedRequest).toEqual(Buffer.concat([
    encodeDelimitedMessage(encodeProtobufRpcRequestHeaderProto(header)), encodeDelimitedMessage(body),
  ]));
  const context = { userInfo: { effectiveUser: 'user03', realUser: 'service' }, protocol: 'example.Protocol' };
  expect(decodeIpcConnectionContextProto(Buffer.concat([encodeIpcConnectionContextProto(context), unknown]))).toEqual(context);
  const contextFrame = decodeRpcCallFrame(encodeIpcConnectionContextFrame(requestHeader, context));
  expect(contextFrame.header).toEqual(requestHeader);
  expect(contextFrame.encodedRequest).toEqual(encodeDelimitedMessage(encodeIpcConnectionContextProto(context)));
  expect(encodeRpcConnectionPreamble(2, RpcAuthProtocol.SASL)).toEqual(Buffer.from([0x68, 0x72, 0x70, 0x63, 9, 2, 223]));
});

it('preserves negotiation messages and optional authentication metadata', () => {
  const message = { version: 1, state: RpcSaslStateProto.NEGOTIATE, token: Buffer.from('token'),
    auths: [{ method: 'KERBEROS', mechanism: 'GSSAPI', protocol: 'hadoop', serverId: 'default',
      challenge: Buffer.from('challenge') }] };
  expect(decodeRpcSaslProto(Buffer.concat([encodeRpcSaslProto(message), unknown]))).toEqual(message);
  expect(decodeRpcSaslProto(encodeRpcSaslProto({ state: RpcSaslStateProto.SUCCESS })))
    .toEqual({ state: RpcSaslStateProto.SUCCESS });
});

it('reports incomplete messages and truncated frames', () => {
  for (const decode of [decodeRpcRequestHeaderProto, decodeRpcResponseHeaderProto, decodeProtobufRpcRequestHeaderProto]) {
    expect(() => decode(Buffer.alloc(0))).toThrow(/required fields/);
  }
  const requestWithoutContext = new ProtobufWriter().writeSInt32(3, 1).writeBytes(4, Buffer.alloc(16))
    .writeMessage(7, Buffer.alloc(0)).toBuffer();
  expect(() => decodeRpcRequestHeaderProto(requestWithoutContext)).toThrow(/context/);
  expect(() => decodeRpcSaslProto(new ProtobufWriter().writeEnum(2, 99).toBuffer())).toThrow(/valid required state/);
  expect(() => decodeRpcSaslProto(new ProtobufWriter().writeEnum(2, RpcSaslStateProto.NEGOTIATE)
    .writeMessage(4, new ProtobufWriter().writeString(1, 'KERBEROS').toBuffer()).toBuffer())).toThrow(/required fields/);
  expect(() => encodeRpcConnectionPreamble(256)).toThrow(/service class/);
  expect(() => encodeRpcResponseHeaderProto({ callId: 2 ** 31, status: RpcStatusProto.SUCCESS })).toThrow(/call ID/);
  expect(() => encodeRpcFrame(Buffer.alloc(0))).toThrow(/length/);
  const frame = encodeRpcFrame(Buffer.from('hello'));
  expect(decodeRpcFrame(frame)).toEqual({ body: Buffer.from('hello'), bytesRead: 9 });
  expect(() => decodeRpcFrame(frame.subarray(0, 3))).toThrow(/Truncated/);
  expect(() => decodeRpcFrame(frame.subarray(0, 6))).toThrow(/Truncated/);
  expect(() => decodeRpcFrame(frame, 4)).toThrow(/exceeds limit/);
  expect(() => decodeRpcFrame(frame, 0)).toThrow(/maximum/);
  expect(() => decodeRpcFrame(Buffer.alloc(4))).toThrow(/invalid length/);
});
