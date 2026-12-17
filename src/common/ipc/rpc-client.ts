import { randomBytes } from 'node:crypto';
import { createConnection, type Socket } from 'node:net';
import { userInfo as getSystemUserInfo } from 'node:os';
import { performance } from 'node:perf_hooks';
import { encodeDelimitedMessage, EOFException, IOException, ProtobufReader } from '../io/index.js';
import { createHadoopUserNameMapper } from '../security/kerberos-name.js';
import { getHadoopRpcKerberosClientOptions, isHadoopRpcSecurityEnabled, type HadoopRpcSecurityConfiguration } from './rpc-authentication.js';
import {
  HadoopKerberosSaslClient, HadoopRpcUnwrappedFrames, parseHadoopRpcQop, splitHadoopKerberosPrincipal,
  type HadoopRpcKerberosClientOptions, type HadoopRpcQop,
} from './kerberos-sasl.js';
import { HadoopDigestRpcSecurityLayer, type HadoopRpcSecurityLayer } from './rpc-security-layer.js';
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
  PING_CALL_ID,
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
  encodeRpcFrame,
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
const defaultMaximumConnectRetries = 10;
const defaultMaximumConnectTimeoutRetries = 45;
const defaultConnectRetryIntervalMs = 1_000;
const defaultPingIntervalMs = 60_000;
const maximumCallId = 0x7fffffff;

export interface HadoopRpcClientConfiguration {
  getInt(name: string, defaultValue: number): number;
  getBoolean?(name: string, defaultValue: boolean): boolean;
  getTrimmed?: HadoopRpcSecurityConfiguration['getTrimmed'];
}

export interface HadoopRpcClientOptions {
  readonly host: string;
  readonly port: number;
  readonly protocolName: string;
  readonly configuration?: HadoopRpcClientConfiguration;
  readonly userInfo?: UserInformation;
  readonly token?: HadoopRpcToken;
  readonly kerberos?: HadoopRpcKerberosClientOptions;
  readonly protection?: readonly HadoopRpcQop[];
  readonly clientId?: Uint8Array;
  readonly serviceClass?: number;
  readonly connectTimeoutMs?: number;
  readonly connectRetries?: number;
  readonly connectTimeoutRetries?: number;
  readonly connectRetryIntervalMs?: number;
  readonly requestTimeoutMs?: number;
  readonly maximumResponseLength?: number;
}

export interface RpcCallOptions {
  readonly operation?: RpcOperationProto;
  readonly callId?: number;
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
  readonly remoteMessage: string;
  readonly errorDetail: RpcResponseHeader['errorDetail'];

  constructor(header: RpcResponseHeader) {
    const remoteClassName = header.exceptionClassName ?? 'ServerDidNotSetExceptionClassName';
    const message = header.errorMsg ?? 'ServerDidNotSetErrorMsg';
    super(`${remoteClassName}: ${message}`);
    this.remoteClassName = remoteClassName;
    this.remoteMessage = message;
    this.errorDetail = header.errorDetail;
  }
}

export class HadoopRpcAuthenticationException extends IOException {}

/** A multiplexed Hadoop IPC client with simple, token, and Kerberos authentication. */
export class HadoopRpcClient {
  readonly #socket: Socket;
  readonly #clientId: Buffer;
  #initialConnectionData: Buffer;
  readonly #maximumResponseLength: number;
  readonly #requestTimeoutMs: number;
  readonly #pingEnabled: boolean;
  readonly #pingIntervalMs: number;
  readonly #pending = new Map<number, PendingCall>();
  #incoming = Buffer.alloc(0);
  #nextCallId = 0;
  #effectiveUser: string | undefined;
  #contextSent = false;
  #closed = false;
  #saslPending: PendingSaslResponse | undefined;
  #kerberosSasl: HadoopKerberosSaslClient | undefined;
  #securityLayer: HadoopRpcSecurityLayer | undefined;
  #unwrappedFrames: HadoopRpcUnwrappedFrames | undefined;
  #sendQueue: Promise<void> = Promise.resolve();
  readonly #protection: readonly HadoopRpcQop[];
  #pingTimer: NodeJS.Timeout | undefined;
  #lastActivityAtMs = performance.now();

  private constructor(socket: Socket, clientId: Buffer, initialConnectionData: Buffer, options: HadoopRpcClientOptions) {
    this.#socket = socket;
    this.#clientId = clientId;
    this.#effectiveUser = options.userInfo?.effectiveUser ?? options.token?.effectiveUser;
    this.#initialConnectionData = initialConnectionData;
    this.#maximumResponseLength = options.maximumResponseLength ?? defaultMaximumResponseLength;
    this.#requestTimeoutMs = options.requestTimeoutMs ?? defaultRequestTimeoutMs;
    this.#pingEnabled = options.configuration?.getBoolean?.('ipc.client.ping', true) ?? true;
    this.#pingIntervalMs = options.configuration?.getInt('ipc.ping.interval', defaultPingIntervalMs)
      ?? defaultPingIntervalMs;
    this.#protection = options.protection ?? ['authentication'];
    socket.on('data', (chunk: Buffer) => {
      socket.pause();
      void this.#onData(chunk).finally(() => { if (!socket.destroyed) socket.resume(); });
    });
    socket.on('error', (error: Error) => this.#fail(new IOException('Hadoop RPC socket failed', { cause: error })));
    socket.on('close', () => this.#fail(new EOFException('Hadoop RPC socket closed')));
  }

  static async connect(options: HadoopRpcClientOptions): Promise<HadoopRpcClient> {
    const configuration = options.configuration;
    const securityConfiguration = configuration?.getTrimmed === undefined ? undefined
      : { getTrimmed: configuration.getTrimmed.bind(configuration) };
    const secure = securityConfiguration !== undefined && isHadoopRpcSecurityEnabled(securityConfiguration);
    const kerberos = options.kerberos ?? (secure && securityConfiguration !== undefined
      ? getHadoopRpcKerberosClientOptions(securityConfiguration, options.protocolName, options.host) : undefined);
    const protection = parseHadoopRpcQop((options.protection ?? parseHadoopRpcQop(
      securityConfiguration?.getTrimmed('hadoop.rpc.protection', 'authentication') ?? 'authentication',
    )).join(','));
    if (secure && options.token === undefined && kerberos === undefined) {
      throw new HadoopRpcAuthenticationException('Secure Hadoop RPC requires a delegation token or Kerberos credentials');
    }
    const connectTimeoutMs = options.connectTimeoutMs
      ?? configuration?.getInt('ipc.client.connect.timeout', defaultConnectTimeoutMs)
      ?? defaultConnectTimeoutMs;
    const connectRetries = options.connectRetries
      ?? configuration?.getInt('ipc.client.connect.max.retries', defaultMaximumConnectRetries)
      ?? defaultMaximumConnectRetries;
    const connectTimeoutRetries = options.connectTimeoutRetries
      ?? configuration?.getInt('ipc.client.connect.max.retries.on.timeouts', defaultMaximumConnectTimeoutRetries)
      ?? defaultMaximumConnectTimeoutRetries;
    const connectRetryIntervalMs = options.connectRetryIntervalMs
      ?? configuration?.getInt('ipc.client.connect.retry.interval', defaultConnectRetryIntervalMs)
      ?? defaultConnectRetryIntervalMs;
    const configuredRequestTimeoutMs = options.requestTimeoutMs
      ?? configuration?.getInt('ipc.client.rpc-timeout.ms', defaultRequestTimeoutMs)
      ?? defaultRequestTimeoutMs;
    const requestTimeoutMs = options.requestTimeoutMs === undefined
      ? Math.max(0, configuredRequestTimeoutMs)
      : configuredRequestTimeoutMs;
    const configuredMaximumResponseLength = options.maximumResponseLength
      ?? configuration?.getInt('ipc.maximum.response.length', defaultMaximumResponseLength)
      ?? defaultMaximumResponseLength;
    const maximumResponseLength = options.maximumResponseLength === undefined
      ? Math.max(0, configuredMaximumResponseLength)
      : configuredMaximumResponseLength;
    const pingIntervalMs = configuration?.getInt('ipc.ping.interval', defaultPingIntervalMs)
      ?? defaultPingIntervalMs;
    validateClientOptions(options, {
      connectTimeoutMs,
      connectRetries,
      connectTimeoutRetries,
      connectRetryIntervalMs,
      requestTimeoutMs,
      maximumResponseLength,
      pingIntervalMs,
    });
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
        ? options.token === undefined && kerberos === undefined
          ? { userInfo: { effectiveUser: getSystemUserInfo().username } }
          : options.token?.effectiveUser === undefined
            ? {}
            : { userInfo: { effectiveUser: options.token.effectiveUser } }
        : { userInfo: options.userInfo }),
      protocol: options.protocolName,
    };
    let connectionContextFrame = encodeIpcConnectionContextFrame(connectionHeader, context);
    const initialConnectionData = options.token === undefined && kerberos === undefined
      ? Buffer.concat([
        encodeRpcConnectionPreamble(options.serviceClass ?? 0, RpcAuthProtocol.NONE),
        connectionContextFrame,
      ])
      : encodeRpcConnectionPreamble(options.serviceClass ?? 0, RpcAuthProtocol.SASL);
    let connectionRetries = 0;
    let timeoutRetries = 0;
    while (true) {
      const socket = createConnection({ host: options.host, port: options.port });
      socket.setNoDelay(true);
      socket.setKeepAlive(true);
      const client = new HadoopRpcClient(socket, clientId, initialConnectionData, {
        ...options,
        protection,
        requestTimeoutMs,
        maximumResponseLength,
      });
      let stage: 'connect' | 'sasl' = 'connect';
      try {
        await connectSocket(socket, connectTimeoutMs);
        if (options.token !== undefined || kerberos !== undefined) {
          stage = 'sasl';
          await client.#write(initialConnectionData);
          if (options.token !== undefined) await client.#negotiateTokenSasl(options.token);
          else {
            const identity = await client.#negotiateKerberosSasl({ ...kerberos!, qop: kerberos!.qop ?? protection });
            const requested = options.userInfo?.effectiveUser;
            if (requested !== undefined) {
              const nameConfig = securityConfiguration ?? { getTrimmed: (_name: string, fallback: string) => fallback };
              const realm = kerberos?.gssApi?.getDefaultRealm?.() ?? identity.match(/@([^@/]+)$/)?.[1];
              const mapped = createHadoopUserNameMapper(nameConfig, true, realm)(identity);
              const effectiveUser = requested === mapped ? identity : requested;
              connectionContextFrame = encodeIpcConnectionContextFrame(connectionHeader, {
                protocol: options.protocolName, userInfo: { effectiveUser },
              });
              client.#effectiveUser = effectiveUser;
            }
          }
          client.#initialConnectionData = connectionContextFrame;
        }
        return client;
      } catch (error) {
        client.close();
        const failure = asIOException(error, 'Could not connect to Hadoop RPC server');
        if (stage === 'sasl') {
          if (failure instanceof RemoteRpcException) throw failure;
          throw new HadoopRpcAuthenticationException(failure.message, { cause: failure });
        }
        if (failure instanceof RemoteRpcException) throw failure;

        let maximumRetries: number;
        if (failure instanceof HadoopRpcConnectTimeoutException) {
          maximumRetries = connectTimeoutRetries;
          if (timeoutRetries >= maximumRetries) throw failure;
          timeoutRetries += 1;
        } else {
          maximumRetries = connectRetries;
          if (connectionRetries >= maximumRetries) throw failure;
          connectionRetries += 1;
        }

        if (connectRetryIntervalMs > 0) await delay(connectRetryIntervalMs);
      }
    }
  }

  get clientId(): Buffer {
    return Buffer.from(this.#clientId);
  }

  get effectiveUser(): string | undefined { return this.#effectiveUser; }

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
    const callId = options.callId ?? this.#allocateCallId();
    if (!Number.isInteger(callId) || callId < 0 || callId > maximumCallId) {
      return Promise.reject(new RangeError(`Invalid Hadoop RPC call ID: ${callId}`));
    }
    if (this.#pending.has(callId)) {
      return Promise.reject(new IOException(`Hadoop RPC call ID ${callId} is already in use`));
    }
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
    this.#lastActivityAtMs = performance.now();
    void this.#sendFrame(output).catch((error: unknown) => this.#fail(asIOException(error, 'Could not write Hadoop RPC request')));
    this.#startPingMonitor();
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

  async #onData(chunk: Buffer): Promise<void> {
    if (this.#closed) return;
    this.#lastActivityAtMs = performance.now();
    const data = this.#incoming.byteLength === 0 ? Buffer.from(chunk) : Buffer.concat([this.#incoming, chunk]);
    let offset = 0;
    try {
      while (data.byteLength - offset >= 4) {
        const length = data.readInt32BE(offset);
        if (length === -1) throw new IOException('Hadoop server sent a legacy pre-v9 error response');
        if (length <= 0) throw new IOException(`Hadoop RPC response has invalid length: ${length}`);
        if (this.#maximumResponseLength > 0 && length > this.#maximumResponseLength) {
          throw new IOException(`Hadoop RPC response length ${length} exceeds limit ${this.#maximumResponseLength}`);
        }
        const frameLength = length + 4;
        if (data.byteLength - offset < frameLength) break;
        const maximumFrameLength = this.#maximumResponseLength === 0
          ? 0x7fffffff
          : this.#maximumResponseLength;
        const response = decodeRpcResponseFrame(data.subarray(offset, offset + frameLength), maximumFrameLength);
        offset += frameLength;
        if (this.#securityLayer !== undefined) {
          if (response.header.callId !== SASL_CALL_ID || response.header.status !== RpcStatusProto.SUCCESS) {
            throw new IOException('Hadoop RPC requires a protected SASL response');
          }
          const reader = new ProtobufReader(response.payload);
          const message = decodeRpcSaslProto(reader.readDelimitedMessage().readRemainingBytes());
          if (!reader.isAtEnd || message.state !== RpcSaslStateProto.WRAP || message.token === undefined) {
            throw new IOException('Invalid Hadoop RPC protected SASL response');
          }
          const unwrapped = await this.#securityLayer.unwrap(message.token);
          for (const body of this.#unwrappedFrames!.push(unwrapped)) {
            const inner = decodeRpcResponseFrame(encodeRpcFrame(body), maximumFrameLength);
            if (inner.header.callId === SASL_CALL_ID) throw new IOException('Nested Hadoop RPC SASL response');
            this.#handleResponse(inner.header, inner.payload);
          }
        } else this.#handleResponse(response.header, response.payload);
        if (this.#closed) return;
      }
      this.#incoming = Buffer.from(data.subarray(offset));
      if (this.#maximumResponseLength > 0 && this.#incoming.byteLength > this.#maximumResponseLength + 3) {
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
    if (this.#pending.size === 0) this.#stopPingMonitor();
    if (header.status === RpcStatusProto.SUCCESS) {
      pending.resolve({ header, payload });
    } else {
      pending.reject(new RemoteRpcException(header));
    }
  }

  #fail(error: Error): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#stopPingMonitor();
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
    this.#kerberosSasl?.close();
    this.#securityLayer?.close();
    this.#socket.destroy();
  }

  #startPingMonitor(): void {
    if (this.#closed || this.#pending.size === 0 || !this.#pingEnabled
      || this.#pingIntervalMs === 0 || this.#pingTimer !== undefined) return;
    this.#pingTimer = setInterval(() => {
      if (this.#closed || this.#pending.size === 0) return;
      const now = performance.now();
      if (now - this.#lastActivityAtMs < this.#pingIntervalMs) return;
      this.#lastActivityAtMs = now;
      const header: RpcRequestHeader = {
        rpcKind: RpcKindProto.RPC_PROTOCOL_BUFFER,
        rpcOp: RpcOperationProto.RPC_FINAL_PACKET,
        callId: PING_CALL_ID,
        clientId: this.#clientId,
        retryCount: INVALID_RETRY_COUNT,
      };
      void this.#sendFrame(encodeRpcCallFrame(header, Buffer.alloc(0)))
        .catch((error: unknown) => this.#fail(asIOException(error, 'Could not write Hadoop RPC ping')));
    }, this.#pingIntervalMs);
    this.#pingTimer.unref();
  }

  #stopPingMonitor(): void {
    if (this.#pingTimer === undefined) return;
    clearInterval(this.#pingTimer);
    this.#pingTimer = undefined;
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
      const initial = createDigestMd5ClientResponse(auth.challenge, token, auth.protocol ?? '', auth.serverId ?? '', this.#protection);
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
        if (clientState !== undefined && clientState.parameters.qop !== 'auth') {
          this.#securityLayer = new HadoopDigestRpcSecurityLayer(clientState.parameters, true);
          this.#unwrappedFrames = new HadoopRpcUnwrappedFrames(this.#maximumResponseLength || 0x7fffffff);
        }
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
          this.#protection,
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

  async #negotiateKerberosSasl(options: HadoopRpcKerberosClientOptions): Promise<string> {
    const expected = splitHadoopKerberosPrincipal(options.serverPrincipal);
    const negotiation = await this.#sendSaslMessage({ state: RpcSaslStateProto.NEGOTIATE });
    if (negotiation.state !== RpcSaslStateProto.NEGOTIATE) throw new IOException('Hadoop RPC server did not offer Kerberos');
    const auth = negotiation.auths?.find((candidate) => candidate.method === 'KERBEROS' && candidate.mechanism === 'GSSAPI');
    if (auth === undefined || auth.protocol !== expected.service || auth.serverId?.toLowerCase() !== expected.host.toLowerCase()) {
      throw new IOException('Hadoop RPC Kerberos server principal does not match the configured principal');
    }
    const sasl = new HadoopKerberosSaslClient(options);
    this.#kerberosSasl = sasl;
    const token = await sasl.evaluate(auth.challenge ?? Buffer.alloc(0));
    const selected: RpcSaslAuth = {
      method: auth.method, mechanism: auth.mechanism,
      ...(auth.protocol === undefined ? {} : { protocol: auth.protocol }),
      ...(auth.serverId === undefined ? {} : { serverId: auth.serverId }),
    };
    let response = await this.#sendSaslMessage({ state: RpcSaslStateProto.INITIATE, token, auths: [selected] });
    for (let exchange = 0; exchange < 16; exchange += 1) {
      if (response.state === RpcSaslStateProto.SUCCESS) {
        if (!sasl.complete || (response.token?.byteLength ?? 0) !== 0) throw new IOException('Kerberos SASL completed out of sequence');
        if (sasl.identity === undefined || sasl.identity.length === 0) throw new IOException('Kerberos did not identify the client');
        this.#securityLayer = sasl.layer;
        this.#effectiveUser ??= sasl.identity;
        if (sasl.layer !== undefined) this.#unwrappedFrames = new HadoopRpcUnwrappedFrames(this.#maximumResponseLength || 0x7fffffff);
        return sasl.identity;
      }
      if (response.state !== RpcSaslStateProto.CHALLENGE || response.token === undefined) {
        throw new IOException('Unexpected Kerberos SASL response');
      }
      const reply = await sasl.evaluate(response.token);
      response = await this.#sendSaslMessage({ state: RpcSaslStateProto.RESPONSE, token: reply });
    }
    throw new IOException('Kerberos SASL negotiation exceeded the supported exchange count');
  }

  #sendFrame(frame: Buffer): Promise<void> {
    const layer = this.#securityLayer;
    if (layer === undefined) return this.#write(frame);
    const work = this.#sendQueue.then(() => layer.wrap(frame, (token) => {
      const header: RpcRequestHeader = {
        rpcKind: RpcKindProto.RPC_PROTOCOL_BUFFER, rpcOp: RpcOperationProto.RPC_FINAL_PACKET,
        callId: SASL_CALL_ID, clientId: Buffer.alloc(16), retryCount: INVALID_RETRY_COUNT,
      };
      return this.#write(encodeRpcCallFrame(header, encodeDelimitedMessage(encodeRpcSaslProto({ state: RpcSaslStateProto.WRAP, token }))));
    }));
    this.#sendQueue = work.then(() => undefined, () => undefined);
    return work;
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
        if (error) reject(new IOException('Could not write Hadoop RPC data', { cause: error }));
        else resolve();
      });
    });
  }
}

interface ResolvedConnectionOptions {
  readonly connectTimeoutMs: number;
  readonly connectRetries: number;
  readonly connectTimeoutRetries: number;
  readonly connectRetryIntervalMs: number;
  readonly requestTimeoutMs: number;
  readonly maximumResponseLength: number;
  readonly pingIntervalMs: number;
}

function validateClientOptions(options: HadoopRpcClientOptions, connection: ResolvedConnectionOptions): void {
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
  if (!Number.isSafeInteger(connection.maximumResponseLength)
    || connection.maximumResponseLength < 0
    || connection.maximumResponseLength > 0x7fffffff) {
    throw new RangeError(`Invalid maximum Hadoop RPC response length: ${connection.maximumResponseLength}`);
  }
  if (!Number.isSafeInteger(connection.requestTimeoutMs) || connection.requestTimeoutMs < 0) {
    throw new RangeError(`Invalid request timeout: ${connection.requestTimeoutMs}`);
  }
  validateTimeout(connection.pingIntervalMs, 'ping interval');
  validateTimeout(connection.connectTimeoutMs, 'connect timeout');
  validateRetryCount(connection.connectRetries, 'connection retries');
  validateRetryCount(connection.connectTimeoutRetries, 'connection timeout retries');
  validateTimeout(connection.connectRetryIntervalMs, 'connection retry interval');
}

function validateRetryCount(retries: number, label: string): void {
  if (!Number.isSafeInteger(retries) || retries < 0) throw new RangeError(`Invalid ${label}: ${retries}`);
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
      if ((error as NodeJS.ErrnoException).code === 'ETIMEDOUT') {
        reject(new HadoopRpcConnectTimeoutException('Hadoop RPC connection timed out', { cause: error }));
      } else {
        reject(new IOException('Could not connect to Hadoop RPC server', { cause: error }));
      }
    };
    socket.once('connect', onConnect);
    socket.once('error', onError);
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        cleanup();
        const error = new HadoopRpcConnectTimeoutException(`Hadoop RPC connection timed out after ${timeoutMs} ms`);
        socket.destroy();
        reject(error);
      }, timeoutMs);
    }
  });
}

class HadoopRpcConnectTimeoutException extends IOException {}

function delay(delayMs: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, delayMs));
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
