import { randomBytes } from 'node:crypto';
import { createConnection, type Socket } from 'node:net';
import { userInfo as getSystemUserInfo } from 'node:os';
import { encodeDelimitedMessage, EOFException, IOException, ProtobufReader } from '../io/index.js';
import {
  continueDigestMd5Client,
  createDigestMd5ClientResponse,
  isDigestMd5Mechanism,
  type DigestMd5ClientState,
  type HadoopRpcToken,
} from './rpc-sasl.js';
import {
  CONNECTION_CONTEXT_CALL_ID,
  INVALID_RETRY_COUNT,
  SASL_CALL_ID,
  RpcAuthProtocol,
  RpcKindProto,
  RpcOperationProto,
  RpcSaslStateProto,
  RpcStatusProto,
  decodeRpcSaslProto,
  decodeRpcResponseFrame,
  encodeIpcConnectionContextFrame,
  encodeProtobufRpcCallFrame,
  encodeRpcCallFrame,
  encodeRpcConnectionPreamble,
  encodeRpcSaslProto,
  type RpcSaslAuth,
  type RpcSaslProto,
  type IpcConnectionContext,
  type ProtobufRpcRequestHeader,
  type RpcRequestHeader,
  type RpcResponseHeader,
  type UserInformation,
} from './rpc-protocol.js';

const defaultConnectTimeoutMs = 20_000;
const defaultRequestTimeoutMs = 120_000;
const defaultMaximumResponseLength = 128 * 1024 * 1024;
const maximumCallId = 0x7fffffff;

export interface HadoopRpcClientOptions {
  readonly host: string;
  readonly port: number;
  readonly protocolName: string;
  readonly userInfo?: UserInformation;
  readonly token?: HadoopRpcToken;
  readonly clientId?: Uint8Array;
  readonly serviceClass?: number;
  readonly connectTimeoutMs?: number;
  readonly requestTimeoutMs?: number;
  readonly maximumResponseLength?: number;
}

export interface RpcCallOptions {
  readonly operation?: RpcOperationProto;
  readonly retryCount?: number;
  readonly timeoutMs?: number;
}

export interface RpcResponse {
  readonly header: RpcResponseHeader;
  readonly payload: Buffer;
}

interface PendingCall {
  readonly resolve: (response: RpcResponse) => void;
  readonly reject: (error: Error) => void;
  timer: NodeJS.Timeout | undefined;
}

interface PendingSaslResponse {
  readonly resolve: (message: RpcSaslProto) => void;
  readonly reject: (error: Error) => void;
  timer: NodeJS.Timeout | undefined;
}

export class RemoteRpcException extends IOException {
  readonly remoteClassName: string;
  readonly errorDetail: RpcResponseHeader['errorDetail'];

  constructor(header: RpcResponseHeader) {
    const remoteClassName = header.exceptionClassName ?? 'ServerDidNotSetExceptionClassName';
    const message = header.errorMsg ?? 'ServerDidNotSetErrorMsg';
    super(`${remoteClassName}: ${message}`);
    this.remoteClassName = remoteClassName;
    this.errorDetail = header.errorDetail;
  }
}

/** A multiplexed Hadoop IPC client with simple and DIGEST-MD5 token authentication. */
export class HadoopRpcClient {
  readonly #socket: Socket;
  readonly #clientId: Buffer;
  #initialConnectionData: Buffer;
  readonly #maximumResponseLength: number;
  readonly #requestTimeoutMs: number;
  readonly #pending = new Map<number, PendingCall>();
  #incoming = Buffer.alloc(0);
  #nextCallId = 0;
  #contextSent = false;
  #closed = false;
  #saslPending: PendingSaslResponse | undefined;

  private constructor(socket: Socket, clientId: Buffer, initialConnectionData: Buffer, options: HadoopRpcClientOptions) {
    this.#socket = socket;
    this.#clientId = clientId;
    this.#initialConnectionData = initialConnectionData;
    this.#maximumResponseLength = options.maximumResponseLength ?? defaultMaximumResponseLength;
    this.#requestTimeoutMs = options.requestTimeoutMs ?? defaultRequestTimeoutMs;
    socket.on('data', (chunk: Buffer) => this.#onData(chunk));
    socket.on('error', (error: Error) => this.#fail(new IOException('Hadoop RPC socket failed', { cause: error })));
    socket.on('close', () => this.#fail(new EOFException('Hadoop RPC socket closed')));
  }

  static async connect(options: HadoopRpcClientOptions): Promise<HadoopRpcClient> {
    validateClientOptions(options);
    const clientId = options.clientId === undefined ? createClientId() : Buffer.from(options.clientId);
    const connectionHeader: RpcRequestHeader = {
      rpcKind: RpcKindProto.RPC_PROTOCOL_BUFFER,
      rpcOp: RpcOperationProto.RPC_FINAL_PACKET,
      callId: CONNECTION_CONTEXT_CALL_ID,
      clientId,
      retryCount: INVALID_RETRY_COUNT,
    };
    const context: IpcConnectionContext = {
      ...(options.userInfo === undefined
        ? options.token === undefined
          ? { userInfo: { effectiveUser: getSystemUserInfo().username } }
          : options.token.effectiveUser === undefined
            ? {}
            : { userInfo: { effectiveUser: options.token.effectiveUser } }
        : { userInfo: options.userInfo }),
      protocol: options.protocolName,
    };
    const connectionContextFrame = encodeIpcConnectionContextFrame(connectionHeader, context);
    const initialConnectionData = options.token === undefined
      ? Buffer.concat([
        encodeRpcConnectionPreamble(options.serviceClass ?? 0, RpcAuthProtocol.NONE),
        connectionContextFrame,
      ])
      : encodeRpcConnectionPreamble(options.serviceClass ?? 0, RpcAuthProtocol.SASL);
    const socket = createConnection({ host: options.host, port: options.port });
    socket.setNoDelay(true);
    socket.setKeepAlive(true);
    const client = new HadoopRpcClient(socket, clientId, initialConnectionData, options);
    try {
      await connectSocket(socket, options.connectTimeoutMs ?? defaultConnectTimeoutMs);
      if (options.token !== undefined) {
        await client.#write(initialConnectionData);
        await client.#negotiateTokenSasl(options.token);
        client.#initialConnectionData = connectionContextFrame;
      }
    } catch (error) {
      client.close();
      throw error;
    }
    return client;
  }

  get clientId(): Buffer {
    return Buffer.from(this.#clientId);
  }

  get isClosed(): boolean {
    return this.#closed;
  }

  call(encodedRequest: Uint8Array, rpcKind: RpcKindProto, options: RpcCallOptions = {}): Promise<RpcResponse> {
    return this.#sendCall(rpcKind, options, (header) => encodeRpcCallFrame(header, encodedRequest));
  }

  async callProtobuf(
    requestHeader: ProtobufRpcRequestHeader,
    requestMessage: Uint8Array,
    options: RpcCallOptions = {},
  ): Promise<RpcResponse> {
    const response = await this.#sendCall(
      RpcKindProto.RPC_PROTOCOL_BUFFER,
      options,
      (header) => encodeProtobufRpcCallFrame(header, requestHeader, requestMessage),
    );
    const reader = new ProtobufReader(response.payload);
    const payload = reader.readDelimitedMessage().readRemainingBytes();
    if (!reader.isAtEnd) throw new IOException('Protobuf RPC response contains trailing bytes');
    return { header: response.header, payload };
  }

  close(): void {
    this.#fail(new IOException('Hadoop RPC client closed'));
  }

  #sendCall(
    rpcKind: RpcKindProto,
    options: RpcCallOptions,
    encodeFrame: (header: RpcRequestHeader) => Buffer,
  ): Promise<RpcResponse> {
    if (this.#closed) return Promise.reject(new IOException('Hadoop RPC client is closed'));
    const timeoutMs = options.timeoutMs ?? this.#requestTimeoutMs;
    validateTimeout(timeoutMs, 'request timeout');
    const callId = this.#allocateCallId();
    const header: RpcRequestHeader = {
      rpcKind,
      rpcOp: options.operation ?? RpcOperationProto.RPC_FINAL_PACKET,
      callId,
      clientId: this.#clientId,
      retryCount: options.retryCount ?? 0,
    };
    const frame = encodeFrame(header);
    let resolve!: (response: RpcResponse) => void;
    let reject!: (error: Error) => void;
    const result = new Promise<RpcResponse>((resolvePromise, rejectPromise) => {
      resolve = resolvePromise;
      reject = rejectPromise;
    });
    const pending: PendingCall = { resolve, reject, timer: undefined };
    this.#pending.set(callId, pending);
    if (timeoutMs > 0) {
      pending.timer = setTimeout(() => {
        this.#fail(new IOException(`Hadoop RPC call ${callId} timed out after ${timeoutMs} ms`));
      }, timeoutMs);
    }

    const output = this.#contextSent ? frame : Buffer.concat([this.#initialConnectionData, frame]);
    this.#contextSent = true;
    this.#socket.write(output, (error) => {
      if (error !== undefined) this.#fail(new IOException('Could not write Hadoop RPC request', { cause: error }));
    });
    return result;
  }

  #allocateCallId(): number {
    for (let attempts = 0; attempts <= this.#pending.size; attempts += 1) {
      const callId = this.#nextCallId;
      this.#nextCallId = (this.#nextCallId + 1) % (maximumCallId + 1);
      if (!this.#pending.has(callId)) return callId;
    }
    throw new IOException('No Hadoop RPC call IDs are available');
  }

  #onData(chunk: Buffer): void {
    if (this.#closed) return;
    const data = this.#incoming.byteLength === 0 ? Buffer.from(chunk) : Buffer.concat([this.#incoming, chunk]);
    let offset = 0;
    try {
      while (data.byteLength - offset >= 4) {
        const length = data.readInt32BE(offset);
        if (length === -1) throw new IOException('Hadoop server sent a legacy pre-v9 error response');
        if (length <= 0) throw new IOException(`Hadoop RPC response has invalid length: ${length}`);
        if (length > this.#maximumResponseLength) {
          throw new IOException(`Hadoop RPC response length ${length} exceeds limit ${this.#maximumResponseLength}`);
        }
        const frameLength = length + 4;
        if (data.byteLength - offset < frameLength) break;
        const response = decodeRpcResponseFrame(data.subarray(offset, offset + frameLength), this.#maximumResponseLength);
        offset += frameLength;
        this.#handleResponse(response.header, response.payload);
        if (this.#closed) return;
      }
      this.#incoming = Buffer.from(data.subarray(offset));
      if (this.#incoming.byteLength > this.#maximumResponseLength + 3) {
        throw new IOException('Buffered Hadoop RPC response exceeds the configured maximum');
      }
    } catch (error) {
      this.#fail(asIOException(error, 'Could not decode Hadoop RPC response'));
    }
  }

  #handleResponse(header: RpcResponseHeader, payload: Buffer): void {
    if (header.callId === SASL_CALL_ID) {
      this.#handleSaslResponse(header, payload);
      return;
    }
    if (header.clientId !== undefined && header.clientId.byteLength > 0
      && !Buffer.from(header.clientId).equals(this.#clientId)) {
      throw new IOException('Hadoop RPC response client ID does not match this connection');
    }
    const pending = this.#pending.get(header.callId);
    if (header.status === RpcStatusProto.FATAL) throw new RemoteRpcException(header);
    if (header.status !== RpcStatusProto.SUCCESS && header.status !== RpcStatusProto.ERROR) {
      throw new IOException(`Hadoop RPC response has unknown status ${header.status}`);
    }
    if (pending === undefined) {
      throw header.status === RpcStatusProto.ERROR
        ? new RemoteRpcException(header)
        : new IOException(`Hadoop RPC response has unknown call ID ${header.callId}`);
    }
    this.#pending.delete(header.callId);
    this.#clearTimer(pending);
    if (header.status === RpcStatusProto.SUCCESS) {
      pending.resolve({ header, payload });
    } else {
      pending.reject(new RemoteRpcException(header));
    }
  }

  #fail(error: Error): void {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#saslPending !== undefined) {
      if (this.#saslPending.timer !== undefined) clearTimeout(this.#saslPending.timer);
      this.#saslPending.reject(error);
      this.#saslPending = undefined;
    }
    for (const pending of this.#pending.values()) {
      this.#clearTimer(pending);
      pending.reject(error);
    }
    this.#pending.clear();
    this.#socket.destroy();
  }

  #clearTimer(pending: PendingCall): void {
    if (pending.timer !== undefined) clearTimeout(pending.timer);
    pending.timer = undefined;
  }

  async #negotiateTokenSasl(token: HadoopRpcToken): Promise<void> {
    const negotiation = await this.#sendSaslMessage({ state: RpcSaslStateProto.NEGOTIATE });
    if (negotiation.state !== RpcSaslStateProto.NEGOTIATE) {
      throw new IOException(`Hadoop RPC server did not negotiate token authentication (state ${negotiation.state})`);
    }
    const auth = negotiation.auths?.find((candidate) => candidate.method === 'TOKEN'
      && isDigestMd5Mechanism(candidate.mechanism));
    if (auth === undefined) throw new IOException('Hadoop RPC server does not offer DIGEST-MD5 token authentication');

    let clientState: DigestMd5ClientState | undefined;
    let initialResponse: Buffer = Buffer.alloc(0);
    if (auth.challenge !== undefined) {
      const initial = createDigestMd5ClientResponse(auth.challenge, token, auth.protocol ?? '', auth.serverId ?? '');
      clientState = initial.state;
      initialResponse = initial.responseToken;
    }
    const selectedAuth: RpcSaslAuth = {
      method: auth.method,
      mechanism: auth.mechanism,
      ...(auth.protocol === undefined ? {} : { protocol: auth.protocol }),
      ...(auth.serverId === undefined ? {} : { serverId: auth.serverId }),
    };
    let response = await this.#sendSaslMessage({
      state: RpcSaslStateProto.INITIATE,
      token: initialResponse,
      auths: [selectedAuth],
    });
    let serverProofVerified = false;
    for (let exchange = 0; exchange < 4; exchange += 1) {
      if (response.state === RpcSaslStateProto.SUCCESS) {
        if (response.token !== undefined) {
          if (clientState === undefined || serverProofVerified) {
            throw new IOException('Hadoop token SASL server sent an unexpected proof token');
          }
          continueDigestMd5Client(clientState, response.token);
          serverProofVerified = true;
        }
        if (!serverProofVerified) throw new IOException('Hadoop token SASL server did not prove possession of the shared secret');
        return;
      }
      if (response.state !== RpcSaslStateProto.CHALLENGE || response.token === undefined) {
        throw new IOException(`Unexpected Hadoop token SASL state: ${response.state}`);
      }
      let responseToken: Buffer;
      if (clientState === undefined) {
        const initial = createDigestMd5ClientResponse(
          response.token,
          token,
          auth.protocol ?? '',
          auth.serverId ?? '',
        );
        clientState = initial.state;
        responseToken = initial.responseToken;
      } else {
        responseToken = continueDigestMd5Client(clientState, response.token);
        serverProofVerified = true;
      }
      response = await this.#sendSaslMessage({ state: RpcSaslStateProto.RESPONSE, token: responseToken });
    }
    throw new IOException('Hadoop token SASL negotiation exceeded the supported exchange count');
  }

  async #sendSaslMessage(message: RpcSaslProto): Promise<RpcSaslProto> {
    if (this.#closed) throw new IOException('Hadoop RPC client is closed');
    if (this.#saslPending !== undefined) throw new IOException('Hadoop token SASL request is already in flight');
    const callHeader: RpcRequestHeader = {
      rpcKind: RpcKindProto.RPC_PROTOCOL_BUFFER,
      rpcOp: RpcOperationProto.RPC_FINAL_PACKET,
      callId: SASL_CALL_ID,
      clientId: Buffer.alloc(16),
      retryCount: INVALID_RETRY_COUNT,
    };
    const frame = encodeRpcCallFrame(callHeader, encodeDelimitedMessage(encodeRpcSaslProto(message)));
    let resolve!: (value: RpcSaslProto) => void;
    let reject!: (error: Error) => void;
    const response = new Promise<RpcSaslProto>((resolvePromise, rejectPromise) => {
      resolve = resolvePromise;
      reject = rejectPromise;
    });
    const pending: PendingSaslResponse = { resolve, reject, timer: undefined };
    this.#saslPending = pending;
    if (this.#requestTimeoutMs > 0) {
      pending.timer = setTimeout(() => {
        this.#fail(new IOException(`Hadoop token SASL negotiation timed out after ${this.#requestTimeoutMs} ms`));
      }, this.#requestTimeoutMs);
    }
    try {
      await this.#write(frame);
    } catch (error) {
      this.#fail(asIOException(error, 'Could not write Hadoop token SASL request'));
    }
    return response;
  }

  #handleSaslResponse(header: RpcResponseHeader, payload: Buffer): void {
    const pending = this.#saslPending;
    if (pending === undefined) throw new IOException('Hadoop RPC server sent an unsolicited SASL response');
    this.#saslPending = undefined;
    if (pending.timer !== undefined) clearTimeout(pending.timer);
    if (header.status !== RpcStatusProto.SUCCESS) {
      pending.reject(new RemoteRpcException(header));
      return;
    }
    try {
      const reader = new ProtobufReader(payload);
      const message = decodeRpcSaslProto(reader.readDelimitedMessage().readRemainingBytes());
      if (!reader.isAtEnd) throw new IOException('Hadoop SASL response contains trailing bytes');
      pending.resolve(message);
    } catch (error) {
      pending.reject(asIOException(error, 'Could not decode Hadoop SASL response'));
    }
  }

  #write(data: Uint8Array): Promise<void> {
    return new Promise((resolve, reject) => {
      this.#socket.write(data, (error) => {
        if (error !== undefined) reject(new IOException('Could not write Hadoop RPC data', { cause: error }));
        else resolve();
      });
    });
  }
}

function validateClientOptions(options: HadoopRpcClientOptions): void {
  if (options.host.length === 0) throw new RangeError('Hadoop RPC host must not be empty');
  if (!Number.isInteger(options.port) || options.port < 1 || options.port > 0xffff) {
    throw new RangeError(`Hadoop RPC port is invalid: ${options.port}`);
  }
  if (options.protocolName.length === 0) throw new RangeError('Hadoop RPC protocol name must not be empty');
  if (options.clientId !== undefined && options.clientId.byteLength !== 16) {
    throw new RangeError(`Hadoop RPC client ID must contain 16 bytes: ${options.clientId.byteLength}`);
  }
  if (options.serviceClass !== undefined
    && (!Number.isInteger(options.serviceClass) || options.serviceClass < 0 || options.serviceClass > 0xff)) {
    throw new RangeError(`Hadoop RPC service class must be a byte: ${options.serviceClass}`);
  }
  const maximumResponseLength = options.maximumResponseLength ?? defaultMaximumResponseLength;
  if (!Number.isSafeInteger(maximumResponseLength) || maximumResponseLength < 1 || maximumResponseLength > 0x7fffffff) {
    throw new RangeError(`Invalid maximum Hadoop RPC response length: ${maximumResponseLength}`);
  }
  validateTimeout(options.connectTimeoutMs ?? defaultConnectTimeoutMs, 'connect timeout');
  validateTimeout(options.requestTimeoutMs ?? defaultRequestTimeoutMs, 'request timeout');
}

function validateTimeout(timeoutMs: number, label: string): void {
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0) throw new RangeError(`Invalid ${label}: ${timeoutMs}`);
}

function connectSocket(socket: Socket, timeoutMs: number): Promise<void> {
  return new Promise((resolve, reject) => {
    let timer: NodeJS.Timeout | undefined;
    const cleanup = (): void => {
      socket.off('connect', onConnect);
      socket.off('error', onError);
      if (timer !== undefined) clearTimeout(timer);
    };
    const onConnect = (): void => {
      cleanup();
      resolve();
    };
    const onError = (error: Error): void => {
      cleanup();
      reject(new IOException('Could not connect to Hadoop RPC server', { cause: error }));
    };
    socket.once('connect', onConnect);
    socket.once('error', onError);
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        cleanup();
        const error = new IOException(`Hadoop RPC connection timed out after ${timeoutMs} ms`);
        socket.destroy();
        reject(error);
      }, timeoutMs);
    }
  });
}

function createClientId(): Buffer {
  const clientId = randomBytes(16);
  clientId[6] = (clientId[6]! & 0x0f) | 0x40;
  clientId[8] = (clientId[8]! & 0x3f) | 0x80;
  return clientId;
}

function asIOException(error: unknown, message: string): IOException {
  return error instanceof IOException ? error : new IOException(message, { cause: error });
}
