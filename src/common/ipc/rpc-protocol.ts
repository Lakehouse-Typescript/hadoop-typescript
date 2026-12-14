import {
  EOFException,
  IOException,
  ProtobufReader,
  ProtobufWriter,
  encodeDelimitedMessage,
} from '../io/index.js';

export enum RpcKindProto {
  RPC_BUILTIN = 0,
  RPC_WRITABLE = 1,
  RPC_PROTOCOL_BUFFER = 2,
}

export enum RpcOperationProto {
  RPC_FINAL_PACKET = 0,
  RPC_CONTINUATION_PACKET = 1,
  RPC_CLOSE_CONNECTION = 2,
}

export enum RpcStatusProto {
  SUCCESS = 0,
  ERROR = 1,
  FATAL = 2,
}

export enum RpcErrorCodeProto {
  ERROR_APPLICATION = 1,
  ERROR_NO_SUCH_METHOD = 2,
  ERROR_NO_SUCH_PROTOCOL = 3,
  ERROR_RPC_SERVER = 4,
  ERROR_SERIALIZING_RESPONSE = 5,
  ERROR_RPC_VERSION_MISMATCH = 6,
  FATAL_UNKNOWN = 10,
  FATAL_UNSUPPORTED_SERIALIZATION = 11,
  FATAL_INVALID_RPC_HEADER = 12,
  FATAL_DESERIALIZING_REQUEST = 13,
  FATAL_VERSION_MISMATCH = 14,
  FATAL_UNAUTHORIZED = 15,
}

export enum RpcAuthProtocol {
  NONE = 0,
  SASL = -33,
}

export enum RpcSaslStateProto {
  SUCCESS = 0,
  NEGOTIATE = 1,
  INITIATE = 2,
  CHALLENGE = 3,
  RESPONSE = 4,
  WRAP = 5,
}

export const RPC_PROTOCOL_VERSION = 9;
export const CONNECTION_CONTEXT_CALL_ID = -3;
export const PING_CALL_ID = -4;
export const SASL_CALL_ID = -33;
export const INVALID_RETRY_COUNT = -1;

export interface RpcTraceInfo {
  readonly traceId?: bigint;
  readonly parentId?: bigint;
  readonly spanContext?: Uint8Array;
}

export interface RpcCallerContext {
  readonly context: string;
  readonly signature?: Uint8Array;
}

export interface RpcRequestHeader {
  readonly rpcKind?: RpcKindProto;
  readonly rpcOp?: RpcOperationProto;
  readonly callId: number;
  readonly clientId: Uint8Array;
  readonly retryCount?: number;
  readonly traceInfo?: RpcTraceInfo;
  readonly callerContext?: RpcCallerContext;
  readonly stateId?: bigint;
  readonly routerFederatedState?: Uint8Array;
  readonly authorizationHeader?: Uint8Array;
}

export interface RpcResponseHeader {
  readonly callId: number;
  readonly status: RpcStatusProto;
  readonly serverIpcVersionNum?: number;
  readonly exceptionClassName?: string;
  readonly errorMsg?: string;
  readonly errorDetail?: RpcErrorCodeProto;
  readonly clientId?: Uint8Array;
  readonly retryCount?: number;
  readonly stateId?: bigint;
  readonly routerFederatedState?: Uint8Array;
}

export interface ProtobufRpcRequestHeader {
  readonly methodName: string;
  readonly declaringClassProtocolName: string;
  readonly clientProtocolVersion: number | bigint;
}

export interface UserInformation {
  readonly effectiveUser?: string;
  readonly realUser?: string;
}

export interface IpcConnectionContext {
  readonly userInfo?: UserInformation;
  readonly protocol?: string;
}

export interface RpcSaslAuth {
  readonly method: string;
  readonly mechanism: string;
  readonly protocol?: string;
  readonly serverId?: string;
  readonly challenge?: Uint8Array;
}

export interface RpcSaslProto {
  readonly version?: number;
  readonly state: RpcSaslStateProto;
  readonly token?: Uint8Array;
  readonly auths?: readonly RpcSaslAuth[];
}

export function encodeRpcRequestHeaderProto(header: RpcRequestHeader): Buffer {
  const writer = new ProtobufWriter();
  if (header.rpcKind !== undefined) writer.writeEnum(1, header.rpcKind);
  if (header.rpcOp !== undefined) writer.writeEnum(2, header.rpcOp);
  writer.writeSInt32(3, header.callId);
  writer.writeBytes(4, header.clientId);
  if (header.retryCount !== undefined) writer.writeSInt32(5, header.retryCount);
  if (header.traceInfo !== undefined) writer.writeMessage(6, encodeRpcTraceInfoProto(header.traceInfo));
  if (header.callerContext !== undefined) writer.writeMessage(7, encodeRpcCallerContextProto(header.callerContext));
  if (header.stateId !== undefined) writer.writeInt64(8, header.stateId);
  if (header.routerFederatedState !== undefined) writer.writeBytes(9, header.routerFederatedState);
  if (header.authorizationHeader !== undefined) writer.writeBytes(10, header.authorizationHeader);
  return writer.toBuffer();
}

export function decodeRpcRequestHeaderProto(data: Uint8Array): RpcRequestHeader {
  const reader = new ProtobufReader(data);
  const header: { -readonly [K in keyof RpcRequestHeader]: RpcRequestHeader[K] } = {
    callId: 0,
    clientId: Buffer.alloc(0),
  };
  let hasCallId = false;
  let hasClientId = false;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: header.rpcKind = reader.readEnum(field) as RpcKindProto; break;
      case 2: header.rpcOp = reader.readEnum(field) as RpcOperationProto; break;
      case 3: header.callId = reader.readSInt32(field); hasCallId = true; break;
      case 4: header.clientId = reader.readBytes(field); hasClientId = true; break;
      case 5: header.retryCount = reader.readSInt32(field); break;
      case 6: header.traceInfo = decodeRpcTraceInfoProto(reader.readMessage(field)); break;
      case 7: header.callerContext = decodeRpcCallerContextProto(reader.readMessage(field)); break;
      case 8: header.stateId = reader.readInt64(field); break;
      case 9: header.routerFederatedState = reader.readBytes(field); break;
      case 10: header.authorizationHeader = reader.readBytes(field); break;
      default: reader.skipField(field);
    }
  }
  if (!hasCallId || !hasClientId) throw new IOException('RpcRequestHeaderProto is missing required fields');
  return header;
}

export function encodeRpcResponseHeaderProto(header: RpcResponseHeader): Buffer {
  const writer = new ProtobufWriter();
  writer.writeUInt32(1, toUInt32Bits(header.callId));
  writer.writeEnum(2, header.status);
  if (header.serverIpcVersionNum !== undefined) writer.writeUInt32(3, header.serverIpcVersionNum);
  if (header.exceptionClassName !== undefined) writer.writeString(4, header.exceptionClassName);
  if (header.errorMsg !== undefined) writer.writeString(5, header.errorMsg);
  if (header.errorDetail !== undefined) writer.writeEnum(6, header.errorDetail);
  if (header.clientId !== undefined) writer.writeBytes(7, header.clientId);
  if (header.retryCount !== undefined) writer.writeSInt32(8, header.retryCount);
  if (header.stateId !== undefined) writer.writeInt64(9, header.stateId);
  if (header.routerFederatedState !== undefined) writer.writeBytes(10, header.routerFederatedState);
  return writer.toBuffer();
}

export function decodeRpcResponseHeaderProto(data: Uint8Array): RpcResponseHeader {
  const reader = new ProtobufReader(data);
  const header: { -readonly [K in keyof RpcResponseHeader]: RpcResponseHeader[K] } = { callId: 0, status: RpcStatusProto.SUCCESS };
  let hasCallId = false;
  let hasStatus = false;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: header.callId = reader.readInt32(field); hasCallId = true; break;
      case 2: header.status = reader.readEnum(field) as RpcStatusProto; hasStatus = true; break;
      case 3: header.serverIpcVersionNum = reader.readUInt32(field); break;
      case 4: header.exceptionClassName = reader.readString(field); break;
      case 5: header.errorMsg = reader.readString(field); break;
      case 6: header.errorDetail = reader.readEnum(field) as RpcErrorCodeProto; break;
      case 7: header.clientId = reader.readBytes(field); break;
      case 8: header.retryCount = reader.readSInt32(field); break;
      case 9: header.stateId = reader.readInt64(field); break;
      case 10: header.routerFederatedState = reader.readBytes(field); break;
      default: reader.skipField(field);
    }
  }
  if (!hasCallId || !hasStatus) throw new IOException('RpcResponseHeaderProto is missing required fields');
  return header;
}

export function encodeProtobufRpcRequestHeaderProto(header: ProtobufRpcRequestHeader): Buffer {
  const writer = new ProtobufWriter();
  writer.writeString(1, header.methodName);
  writer.writeString(2, header.declaringClassProtocolName);
  writer.writeUInt64(3, header.clientProtocolVersion);
  return writer.toBuffer();
}

export function decodeProtobufRpcRequestHeaderProto(data: Uint8Array): ProtobufRpcRequestHeader {
  const reader = new ProtobufReader(data);
  let methodName: string | undefined;
  let declaringClassProtocolName: string | undefined;
  let clientProtocolVersion: bigint | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: methodName = reader.readString(field); break;
      case 2: declaringClassProtocolName = reader.readString(field); break;
      case 3: clientProtocolVersion = reader.readUInt64(field); break;
      default: reader.skipField(field);
    }
  }
  if (methodName === undefined || declaringClassProtocolName === undefined || clientProtocolVersion === undefined) {
    throw new IOException('ProtobufRpcEngine2 RequestHeaderProto is missing required fields');
  }
  return { methodName, declaringClassProtocolName, clientProtocolVersion };
}

export function encodeIpcConnectionContextProto(context: IpcConnectionContext): Buffer {
  const writer = new ProtobufWriter();
  if (context.userInfo !== undefined) writer.writeMessage(2, encodeUserInformationProto(context.userInfo));
  if (context.protocol !== undefined) writer.writeString(3, context.protocol);
  return writer.toBuffer();
}

export function decodeIpcConnectionContextProto(data: Uint8Array): IpcConnectionContext {
  const reader = new ProtobufReader(data);
  const context: { -readonly [K in keyof IpcConnectionContext]: IpcConnectionContext[K] } = {};
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 2: context.userInfo = decodeUserInformationProto(reader.readMessage(field)); break;
      case 3: context.protocol = reader.readString(field); break;
      default: reader.skipField(field);
    }
  }
  return context;
}

export function encodeRpcSaslProto(message: RpcSaslProto): Buffer {
  const writer = new ProtobufWriter();
  if (message.version !== undefined) writer.writeUInt32(1, message.version);
  writer.writeEnum(2, message.state);
  if (message.token !== undefined) writer.writeBytes(3, message.token);
  for (const auth of message.auths ?? []) writer.writeMessage(4, encodeRpcSaslAuthProto(auth));
  return writer.toBuffer();
}

export function decodeRpcSaslProto(data: Uint8Array): RpcSaslProto {
  const reader = new ProtobufReader(data);
  let version: number | undefined;
  let state: RpcSaslStateProto | undefined;
  let token: Buffer | undefined;
  const auths: RpcSaslAuth[] = [];
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: version = reader.readUInt32(field); break;
      case 2: state = reader.readEnum(field) as RpcSaslStateProto; break;
      case 3: token = reader.readBytes(field); break;
      case 4: auths.push(decodeRpcSaslAuthProto(reader.readMessage(field))); break;
      default: reader.skipField(field);
    }
  }
  if (state === undefined || !Object.values(RpcSaslStateProto).includes(state)) {
    throw new IOException('RpcSaslProto is missing a valid required state');
  }
  return {
    ...(version === undefined ? {} : { version }),
    state,
    ...(token === undefined ? {} : { token }),
    ...(auths.length === 0 ? {} : { auths }),
  };
}

export function encodeRpcCallFrame(header: RpcRequestHeader, encodedRequest: Uint8Array): Buffer {
  const body = Buffer.concat([
    encodeDelimitedMessage(encodeRpcRequestHeaderProto(header)),
    Buffer.from(encodedRequest),
  ]);
  return encodeRpcFrame(body);
}

export function encodeProtobufRpcCallFrame(
  header: RpcRequestHeader,
  requestHeader: ProtobufRpcRequestHeader,
  requestMessage: Uint8Array,
): Buffer {
  const encodedRequest = Buffer.concat([
    encodeDelimitedMessage(encodeProtobufRpcRequestHeaderProto(requestHeader)),
    encodeDelimitedMessage(requestMessage),
  ]);
  return encodeRpcCallFrame(header, encodedRequest);
}

export function encodeIpcConnectionContextFrame(
  header: RpcRequestHeader,
  context: IpcConnectionContext,
): Buffer {
  const body = Buffer.concat([
    encodeDelimitedMessage(encodeRpcRequestHeaderProto(header)),
    encodeDelimitedMessage(encodeIpcConnectionContextProto(context)),
  ]);
  return encodeRpcFrame(body);
}

export function decodeRpcCallFrame(data: Uint8Array, maximumLength = 0x7fffffff): {
  header: RpcRequestHeader;
  encodedRequest: Buffer;
  bytesRead: number;
} {
  const frame = decodeRpcFrame(data, maximumLength);
  const reader = new ProtobufReader(frame.body);
  const header = decodeRpcRequestHeaderProto(reader.readDelimitedMessage().readRemainingBytes());
  return { header, encodedRequest: reader.readRemainingBytes(), bytesRead: frame.bytesRead };
}

export function decodeRpcResponseFrame(data: Uint8Array, maximumLength = 0x7fffffff): {
  header: RpcResponseHeader;
  payload: Buffer;
  bytesRead: number;
} {
  const frame = decodeRpcFrame(data, maximumLength);
  const reader = new ProtobufReader(frame.body);
  const header = decodeRpcResponseHeaderProto(reader.readDelimitedMessage().readRemainingBytes());
  return { header, payload: reader.readRemainingBytes(), bytesRead: frame.bytesRead };
}

export function encodeRpcResponseFrame(header: RpcResponseHeader, payload: Uint8Array = Buffer.alloc(0)): Buffer {
  const body = Buffer.concat([
    encodeDelimitedMessage(encodeRpcResponseHeaderProto(header)),
    Buffer.from(payload),
  ]);
  return encodeRpcFrame(body);
}

export function encodeRpcFrame(body: Uint8Array): Buffer {
  if (body.byteLength < 1 || body.byteLength > 0x7fffffff) {
    throw new RangeError(`Hadoop RPC frame length is out of range: ${body.byteLength}`);
  }
  const frame = Buffer.allocUnsafe(body.byteLength + 4);
  frame.writeUInt32BE(body.byteLength, 0);
  Buffer.from(body).copy(frame, 4);
  return frame;
}

export function decodeRpcFrame(data: Uint8Array, maximumLength = 0x7fffffff): { body: Buffer; bytesRead: number } {
  const input = Buffer.from(data);
  if (input.byteLength < 4) throw new EOFException('Truncated Hadoop RPC frame length');
  const length = input.readInt32BE(0);
  if (length <= 0) throw new IOException(`Hadoop RPC frame has invalid length: ${length}`);
  if (!Number.isSafeInteger(maximumLength) || maximumLength < 1) {
    throw new RangeError(`Invalid maximum Hadoop RPC frame length: ${maximumLength}`);
  }
  if (length > maximumLength) throw new IOException(`Hadoop RPC frame length ${length} exceeds limit ${maximumLength}`);
  if (length + 4 > input.byteLength) throw new EOFException(`Truncated Hadoop RPC frame: ${length} bytes requested, ${input.byteLength - 4} available`);
  return { body: Buffer.from(input.subarray(4, length + 4)), bytesRead: length + 4 };
}

export function encodeRpcConnectionPreamble(serviceClass = 0, authProtocol: RpcAuthProtocol = RpcAuthProtocol.NONE): Buffer {
  validateByte(serviceClass, 'service class');
  const header = Buffer.allocUnsafe(7);
  header.write('hrpc', 0, 'ascii');
  header[4] = RPC_PROTOCOL_VERSION;
  header[5] = serviceClass;
  header[6] = authProtocol & 0xff;
  return header;
}

function encodeRpcTraceInfoProto(traceInfo: RpcTraceInfo): Buffer {
  const writer = new ProtobufWriter();
  if (traceInfo.traceId !== undefined) writer.writeInt64(1, traceInfo.traceId);
  if (traceInfo.parentId !== undefined) writer.writeInt64(2, traceInfo.parentId);
  if (traceInfo.spanContext !== undefined) writer.writeBytes(3, traceInfo.spanContext);
  return writer.toBuffer();
}

function decodeRpcTraceInfoProto(reader: ProtobufReader): RpcTraceInfo {
  const result: { -readonly [K in keyof RpcTraceInfo]: RpcTraceInfo[K] } = {};
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: result.traceId = reader.readInt64(field); break;
      case 2: result.parentId = reader.readInt64(field); break;
      case 3: result.spanContext = reader.readBytes(field); break;
      default: reader.skipField(field);
    }
  }
  return result;
}

function encodeRpcCallerContextProto(context: RpcCallerContext): Buffer {
  const writer = new ProtobufWriter();
  writer.writeString(1, context.context);
  if (context.signature !== undefined) writer.writeBytes(2, context.signature);
  return writer.toBuffer();
}

function decodeRpcCallerContextProto(reader: ProtobufReader): RpcCallerContext {
  let context: string | undefined;
  let signature: Buffer | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: context = reader.readString(field); break;
      case 2: signature = reader.readBytes(field); break;
      default: reader.skipField(field);
    }
  }
  if (context === undefined) throw new IOException('RPCCallerContextProto is missing required field context');
  return signature === undefined ? { context } : { context, signature };
}

function encodeUserInformationProto(userInfo: UserInformation): Buffer {
  const writer = new ProtobufWriter();
  if (userInfo.effectiveUser !== undefined) writer.writeString(1, userInfo.effectiveUser);
  if (userInfo.realUser !== undefined) writer.writeString(2, userInfo.realUser);
  return writer.toBuffer();
}

function decodeUserInformationProto(reader: ProtobufReader): UserInformation {
  const userInfo: { -readonly [K in keyof UserInformation]: UserInformation[K] } = {};
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: userInfo.effectiveUser = reader.readString(field); break;
      case 2: userInfo.realUser = reader.readString(field); break;
      default: reader.skipField(field);
    }
  }
  return userInfo;
}

function encodeRpcSaslAuthProto(auth: RpcSaslAuth): Buffer {
  const writer = new ProtobufWriter();
  writer.writeString(1, auth.method);
  writer.writeString(2, auth.mechanism);
  if (auth.protocol !== undefined) writer.writeString(3, auth.protocol);
  if (auth.serverId !== undefined) writer.writeString(4, auth.serverId);
  if (auth.challenge !== undefined) writer.writeBytes(5, auth.challenge);
  return writer.toBuffer();
}

function decodeRpcSaslAuthProto(reader: ProtobufReader): RpcSaslAuth {
  let method: string | undefined;
  let mechanism: string | undefined;
  let protocol: string | undefined;
  let serverId: string | undefined;
  let challenge: Buffer | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    switch (field.fieldNumber) {
      case 1: method = reader.readString(field); break;
      case 2: mechanism = reader.readString(field); break;
      case 3: protocol = reader.readString(field); break;
      case 4: serverId = reader.readString(field); break;
      case 5: challenge = reader.readBytes(field); break;
      default: reader.skipField(field);
    }
  }
  if (method === undefined || mechanism === undefined) {
    throw new IOException('RpcSaslProto.SaslAuth is missing required fields');
  }
  return {
    method,
    mechanism,
    ...(protocol === undefined ? {} : { protocol }),
    ...(serverId === undefined ? {} : { serverId }),
    ...(challenge === undefined ? {} : { challenge }),
  };
}

function validateByte(value: number, label: string): void {
  if (!Number.isInteger(value) || value < 0 || value > 0xff) {
    throw new RangeError(`Hadoop RPC ${label} must be a byte: ${value}`);
  }
}

function toUInt32Bits(value: number): number {
  if (!Number.isInteger(value) || value < -0x80000000 || value > 0x7fffffff) {
    throw new RangeError(`Hadoop RPC call ID is outside the signed 32-bit range: ${value}`);
  }
  return value >>> 0;
}
