import { createServer, type AddressInfo, type Server, type Socket } from 'node:net';
import { encodeDelimitedMessage, IOException, ProtobufReader } from '../io/index.js';
import {
  createDigestMd5ServerChallenge,
  createDigestMd5ServerProofChallenge,
  isDigestMd5Mechanism,
  verifyDigestMd5ServerResponse,
  type HadoopRpcTokenResolver,
} from './rpc-sasl.js';
import {
  CONNECTION_CONTEXT_CALL_ID,
  INVALID_RETRY_COUNT,
  PING_CALL_ID,
  RPC_PROTOCOL_VERSION,
  SASL_CALL_ID,
  RpcAuthProtocol,
  RpcErrorCodeProto,
  RpcKindProto,
  RpcOperationProto,
  RpcSaslStateProto,
  RpcStatusProto,
  decodeIpcConnectionContextProto,
  decodeProtobufRpcRequestHeaderProto,
  decodeRpcRequestHeaderProto,
  decodeRpcSaslProto,
  encodeRpcResponseFrame,
  encodeRpcSaslProto,
  type IpcConnectionContext,
  type ProtobufRpcRequestHeader,
  type RpcRequestHeader,
  type RpcSaslAuth,
  type RpcSaslProto,
} from './rpc-protocol.js';

const connectionPreambleLength = 7;

export interface HadoopRpcCallContext {
  readonly protocolName: string;
  readonly userInfo?: IpcConnectionContext['userInfo'];
  readonly clientId: Buffer;
  readonly callId: number;
  readonly retryCount: number;
  readonly remoteAddress: string | undefined;
  readonly authenticatedUser?: string;
}

export type HadoopRpcMethodHandler = (
  request: Buffer,
  context: HadoopRpcCallContext,
) => Uint8Array | Promise<Uint8Array>;

export interface HadoopRpcProtocol {
  readonly protocolName: string;
  readonly protocolVersion: number | bigint;
  readonly methods: Readonly<Record<string, HadoopRpcMethodHandler>>;
}

export interface HadoopRpcServerOptions {
  readonly host?: string;
  readonly port: number;
  readonly maximumRequestLength?: number;
  readonly tokenResolver?: HadoopRpcTokenResolver;
}

interface RegisteredProtocol {
  readonly protocolVersion: bigint;
  readonly methods: ReadonlyMap<string, HadoopRpcMethodHandler>;
}

interface RpcConnection {
  readonly socket: Socket;
  incoming: Buffer;
  preambleRead: boolean;
  authProtocol: RpcAuthProtocol;
  saslCompleted: boolean;
  saslNegotiationStarted: boolean;
  saslAuths: readonly RpcSaslAuth[] | undefined;
  tokenSaslNonce: string | undefined;
  clientId: Buffer | undefined;
  connectionContext: IpcConnectionContext | undefined;
  authenticatedUser: string | undefined;
}

/** Hadoop IPC server for simple and token-authenticated protocol-buffer services. */
export class HadoopRpcServer {
  readonly #options: HadoopRpcServerOptions;
  readonly #server: Server;
  readonly #protocols = new Map<string, RegisteredProtocol>();
  readonly #connections = new Set<RpcConnection>();
  #listening = false;
  #closed = false;

  constructor(options: HadoopRpcServerOptions) {
    const maximumRequestLength = options.maximumRequestLength ?? 128 * 1024 * 1024;
    if (!Number.isInteger(options.port) || options.port < 0 || options.port > 0xffff) {
      throw new RangeError(`Invalid Hadoop RPC server port: ${options.port}`);
    }
    if (!Number.isSafeInteger(maximumRequestLength) || maximumRequestLength < 1 || maximumRequestLength > 0x7fffffff) {
      throw new RangeError(`Invalid maximum Hadoop RPC request length: ${maximumRequestLength}`);
    }
    this.#options = { ...options, maximumRequestLength };
    this.#server = createServer((socket) => this.accept(socket));
  }

  registerProtocol(protocol: HadoopRpcProtocol): void {
    if (this.#listening) throw new IOException('Hadoop RPC protocols must be registered before the server starts');
    if (protocol.protocolName.length === 0) throw new RangeError('Hadoop RPC protocol name must not be empty');
    const protocolVersion = typeof protocol.protocolVersion === 'bigint'
      ? protocol.protocolVersion
      : Number.isSafeInteger(protocol.protocolVersion)
        ? BigInt(protocol.protocolVersion)
        : -1n;
    if (protocolVersion < 0n) throw new RangeError(`Invalid Hadoop RPC protocol version: ${protocol.protocolVersion}`);
    if (this.#protocols.has(protocol.protocolName)) {
      throw new IOException(`Hadoop RPC protocol is already registered: ${protocol.protocolName}`);
    }
    this.#protocols.set(protocol.protocolName, {
      protocolVersion,
      methods: new Map(Object.entries(protocol.methods)),
    });
  }

  async listen(): Promise<void> {
    if (this.#closed) throw new IOException('Hadoop RPC server is closed');
    if (this.#listening) return;
    await new Promise<void>((resolve, reject) => {
      const onError = (error: Error): void => {
        this.#server.off('listening', onListening);
        reject(new IOException('Could not start Hadoop RPC server', { cause: error }));
      };
      const onListening = (): void => {
        this.#server.off('error', onError);
        this.#listening = true;
        resolve();
      };
      this.#server.once('error', onError);
      this.#server.once('listening', onListening);
      this.#server.listen(this.#options.port, this.#options.host ?? '127.0.0.1');
    });
  }

  getAddress(): AddressInfo {
    const address = this.#server.address();
    if (address === null || typeof address === 'string') throw new IOException('Hadoop RPC server is not listening');
    return address;
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    for (const connection of this.#connections) connection.socket.destroy();
    if (!this.#listening) return;
    await new Promise<void>((resolve, reject) => {
      this.#server.close((error) => {
        if (error !== undefined) reject(new IOException('Could not close Hadoop RPC server', { cause: error }));
        else resolve();
      });
    });
    this.#listening = false;
  }

  private accept(socket: Socket): void {
    if (this.#closed) {
      socket.destroy();
      return;
    }
    socket.setNoDelay(true);
    const connection: RpcConnection = {
      socket,
      incoming: Buffer.alloc(0),
      preambleRead: false,
      authProtocol: RpcAuthProtocol.NONE,
      saslCompleted: false,
      saslNegotiationStarted: false,
      saslAuths: undefined,
      tokenSaslNonce: undefined,
      clientId: undefined,
      connectionContext: undefined,
      authenticatedUser: undefined,
    };
    this.#connections.add(connection);
    socket.on('data', (chunk: Buffer) => this.receive(connection, chunk));
    socket.on('close', () => this.#connections.delete(connection));
    socket.on('error', () => socket.destroy());
  }

  private receive(connection: RpcConnection, chunk: Buffer): void {
    try {
      connection.incoming = connection.incoming.byteLength === 0
        ? Buffer.from(chunk)
        : Buffer.concat([connection.incoming, chunk]);
      if (!connection.preambleRead) {
        if (connection.incoming.byteLength < connectionPreambleLength) return;
        const preamble = connection.incoming.subarray(0, connectionPreambleLength);
        if (preamble.toString('ascii', 0, 4) !== 'hrpc') throw new IOException('Invalid Hadoop RPC connection preamble');
        if (preamble[4] !== RPC_PROTOCOL_VERSION) {
          throw new IOException(`Unsupported Hadoop RPC protocol version: ${preamble[4]}`);
        }
        if (preamble[6] !== (RpcAuthProtocol.NONE & 0xff)
          && preamble[6] !== (RpcAuthProtocol.SASL & 0xff)) {
          throw new IOException(`Unsupported Hadoop RPC authentication protocol: ${preamble[6]}`);
        }
        connection.authProtocol = preamble[6] === (RpcAuthProtocol.SASL & 0xff)
          ? RpcAuthProtocol.SASL
          : RpcAuthProtocol.NONE;
        connection.saslCompleted = connection.authProtocol === RpcAuthProtocol.NONE;
        connection.incoming = Buffer.from(connection.incoming.subarray(connectionPreambleLength));
        connection.preambleRead = true;
      }

      const maximumRequestLength = this.#options.maximumRequestLength!;
      while (connection.incoming.byteLength >= 4) {
        const frameLength = connection.incoming.readInt32BE(0);
        if (frameLength <= 0) throw new IOException(`Hadoop RPC request has invalid length: ${frameLength}`);
        if (frameLength > maximumRequestLength) {
          throw new IOException(`Hadoop RPC request length ${frameLength} exceeds limit ${maximumRequestLength}`);
        }
        const totalLength = frameLength + 4;
        if (connection.incoming.byteLength < totalLength) break;
        const frame = Buffer.from(connection.incoming.subarray(4, totalLength));
        connection.incoming = Buffer.from(connection.incoming.subarray(totalLength));
        this.processFrame(connection, frame);
        if (connection.socket.destroyed) return;
      }
      if (connection.incoming.byteLength > maximumRequestLength + 3) {
        throw new IOException('Buffered Hadoop RPC request exceeds the configured maximum');
      }
    } catch {
      connection.socket.destroy();
    }
  }

  private processFrame(connection: RpcConnection, frame: Buffer): void {
    const reader = new ProtobufReader(frame);
    const headerBytes = reader.readDelimitedMessage().readRemainingBytes();
    const header = decodeRpcRequestHeaderProto(headerBytes);
    if (header.rpcOp !== RpcOperationProto.RPC_FINAL_PACKET) {
      if (header.rpcOp === RpcOperationProto.RPC_CLOSE_CONNECTION) connection.socket.end();
      else connection.socket.destroy();
      return;
    }
    if (connection.authProtocol === RpcAuthProtocol.SASL && !connection.saslCompleted) {
      if (header.callId !== SASL_CALL_ID) throw new IOException('Hadoop RPC SASL negotiation must finish before the connection context');
      if (header.rpcKind !== RpcKindProto.RPC_PROTOCOL_BUFFER) throw new IOException('Hadoop RPC SASL requires protocol-buffer messages');
      const saslMessage = decodeRpcSaslProto(reader.readDelimitedMessage().readRemainingBytes());
      if (!reader.isAtEnd) throw new IOException('Hadoop RPC SASL frame has trailing bytes');
      this.processSaslMessage(connection, header, saslMessage);
      return;
    }
    if (header.callId === CONNECTION_CONTEXT_CALL_ID) {
      if (connection.connectionContext !== undefined) throw new IOException('Hadoop RPC connection context was already established');
      const contextBytes = reader.readDelimitedMessage().readRemainingBytes();
      if (!reader.isAtEnd) throw new IOException('Hadoop RPC connection context frame has trailing bytes');
      let context = decodeIpcConnectionContextProto(contextBytes);
      if (context.protocol === undefined || context.protocol.length === 0) {
        throw new IOException('Hadoop RPC connection context is missing a protocol name');
      }
      if (connection.authenticatedUser !== undefined) {
        const claimedUser = context.userInfo?.effectiveUser;
        if (claimedUser !== undefined && claimedUser !== connection.authenticatedUser) {
          throw new IOException(`Authenticated token user ${connection.authenticatedUser} does not match connection user ${claimedUser}`);
        }
        if (claimedUser === undefined) {
          context = {
            ...context,
            userInfo: {
              ...(context.userInfo?.realUser === undefined ? {} : { realUser: context.userInfo.realUser }),
              effectiveUser: connection.authenticatedUser,
            },
          };
        }
      }
      connection.clientId = Buffer.from(header.clientId);
      connection.connectionContext = context;
      return;
    }
    if (header.callId === PING_CALL_ID) return;
    if (header.callId < 0) throw new IOException(`Unknown Hadoop RPC out-of-band call ID: ${header.callId}`);
    if (connection.connectionContext === undefined || connection.clientId === undefined) {
      throw new IOException('Hadoop RPC request arrived before the connection context');
    }
    if (!Buffer.from(header.clientId).equals(connection.clientId)) {
      throw new IOException('Hadoop RPC request client ID does not match the connection context');
    }
    if (header.rpcKind !== RpcKindProto.RPC_PROTOCOL_BUFFER) {
      this.sendFailure(connection, header, RpcErrorCodeProto.FATAL_UNSUPPORTED_SERIALIZATION,
        'org.apache.hadoop.ipc.RpcServerException', 'Only protocol-buffer RPC calls are supported', true);
      return;
    }

    const requestHeaderBytes = reader.readDelimitedMessage().readRemainingBytes();
    const requestHeader = decodeProtobufRpcRequestHeaderProto(requestHeaderBytes);
    const request = reader.readDelimitedMessage().readRemainingBytes();
    if (!reader.isAtEnd) throw new IOException('Hadoop RPC request frame has trailing bytes');
    void this.dispatch(connection, header, requestHeader, request);
  }

  private async dispatch(
    connection: RpcConnection,
    rpcHeader: RpcRequestHeader,
    requestHeader: ProtobufRpcRequestHeader,
    request: Buffer,
  ): Promise<void> {
    const connectionContext = connection.connectionContext!;
    const protocolName = requestHeader.declaringClassProtocolName;
    const protocol = this.#protocols.get(protocolName);
    if (protocol === undefined || protocolName !== connectionContext.protocol) {
      this.sendFailure(connection, rpcHeader, RpcErrorCodeProto.ERROR_NO_SUCH_PROTOCOL,
        'org.apache.hadoop.ipc.RpcServerException', `Unknown Hadoop RPC protocol: ${protocolName}`);
      return;
    }
    if (requestHeader.clientProtocolVersion !== protocol.protocolVersion) {
      this.sendFailure(connection, rpcHeader, RpcErrorCodeProto.ERROR_RPC_VERSION_MISMATCH,
        'org.apache.hadoop.ipc.RPC$VersionMismatch',
        `Protocol ${protocolName} version ${requestHeader.clientProtocolVersion} does not match server version ${protocol.protocolVersion}`);
      return;
    }
    const handler = protocol.methods.get(requestHeader.methodName);
    if (handler === undefined) {
      this.sendFailure(connection, rpcHeader, RpcErrorCodeProto.ERROR_NO_SUCH_METHOD,
        'org.apache.hadoop.ipc.RpcServerException', `Unknown method ${requestHeader.methodName} on ${protocolName}`);
      return;
    }
    try {
      const response = await handler(request, {
        protocolName,
        ...(connectionContext.userInfo === undefined ? {} : { userInfo: connectionContext.userInfo }),
        clientId: connection.clientId!,
        callId: rpcHeader.callId,
        retryCount: rpcHeader.retryCount ?? INVALID_RETRY_COUNT,
        remoteAddress: connection.socket.remoteAddress,
        ...(connection.authenticatedUser === undefined ? {} : { authenticatedUser: connection.authenticatedUser }),
      });
      if (connection.socket.destroyed) return;
      const payload = encodeDelimitedMessage(response);
      connection.socket.write(encodeRpcResponseFrame({
        callId: rpcHeader.callId,
        status: RpcStatusProto.SUCCESS,
        serverIpcVersionNum: RPC_PROTOCOL_VERSION,
        clientId: connection.clientId!,
        retryCount: rpcHeader.retryCount ?? INVALID_RETRY_COUNT,
      }, payload));
    } catch (error) {
      this.sendFailure(connection, rpcHeader, RpcErrorCodeProto.ERROR_APPLICATION,
        error instanceof Error ? error.name : 'Error',
        error instanceof Error ? error.message : String(error));
    }
  }

  private sendFailure(
    connection: RpcConnection,
    requestHeader: RpcRequestHeader,
    errorDetail: RpcErrorCodeProto,
    exceptionClassName: string,
    errorMsg: string,
    fatal = false,
  ): void {
    if (connection.socket.destroyed) return;
    connection.socket.write(encodeRpcResponseFrame({
      callId: requestHeader.callId,
      status: fatal ? RpcStatusProto.FATAL : RpcStatusProto.ERROR,
      serverIpcVersionNum: RPC_PROTOCOL_VERSION,
      exceptionClassName,
      errorMsg,
      errorDetail,
      ...(connection.clientId === undefined ? {} : { clientId: connection.clientId }),
      retryCount: requestHeader.retryCount ?? INVALID_RETRY_COUNT,
    }));
    if (fatal) connection.socket.end();
  }

  private processSaslMessage(connection: RpcConnection, requestHeader: RpcRequestHeader, message: RpcSaslProto): void {
    try {
      switch (message.state) {
        case RpcSaslStateProto.NEGOTIATE: {
          if (connection.saslNegotiationStarted) throw new IOException('Hadoop RPC SASL negotiation already started');
          connection.saslNegotiationStarted = true;
          if (this.#options.tokenResolver === undefined) {
            connection.authProtocol = RpcAuthProtocol.NONE;
            connection.saslCompleted = true;
            this.sendSaslResponse(connection, requestHeader, { state: RpcSaslStateProto.SUCCESS });
            return;
          }
          const challenge = createDigestMd5ServerChallenge();
          connection.tokenSaslNonce = challenge.nonce;
          const tokenAuth: RpcSaslAuth = {
            method: 'TOKEN',
            mechanism: 'DIGEST-MD5',
            protocol: '',
            serverId: 'default',
          };
          const simpleAuth: RpcSaslAuth = { method: 'SIMPLE', mechanism: '' };
          connection.saslAuths = [tokenAuth, simpleAuth];
          this.sendSaslResponse(connection, requestHeader, {
            state: RpcSaslStateProto.NEGOTIATE,
            auths: [{ ...tokenAuth, challenge: challenge.token }, simpleAuth],
          });
          return;
        }
        case RpcSaslStateProto.INITIATE: {
          const selectedAuth = message.auths?.length === 1 ? message.auths[0] : undefined;
          if (selectedAuth === undefined || connection.saslAuths === undefined) {
            throw new IOException('Hadoop RPC SASL client selected an unadvertised authentication method');
          }
          const advertisedAuth = connection.saslAuths.find((auth) => sameSaslAuth(auth, selectedAuth));
          if (advertisedAuth === undefined) throw new IOException('Hadoop RPC SASL client selected an unadvertised authentication method');
          if (advertisedAuth.method === 'SIMPLE') {
            connection.authProtocol = RpcAuthProtocol.NONE;
            connection.saslCompleted = true;
            return;
          }
          if (advertisedAuth.method !== 'TOKEN' || !isDigestMd5Mechanism(advertisedAuth.mechanism)) {
            throw new IOException(`Unsupported Hadoop RPC SASL authentication method: ${advertisedAuth.method}`);
          }
          if (message.token === undefined || connection.tokenSaslNonce === undefined || this.#options.tokenResolver === undefined) {
            throw new IOException('Hadoop RPC token SASL request is missing its token or server state');
          }
          const authenticated = verifyDigestMd5ServerResponse(
            message.token,
            connection.tokenSaslNonce,
            this.#options.tokenResolver,
          );
          connection.authenticatedUser = authenticated.effectiveUser;
          connection.saslCompleted = true;
          this.sendSaslResponse(connection, requestHeader, {
            state: RpcSaslStateProto.SUCCESS,
            token: createDigestMd5ServerProofChallenge(authenticated.serverProof),
          });
          return;
        }
        default:
          throw new IOException(`Unsupported Hadoop RPC SASL state: ${message.state}`);
      }
    } catch (error) {
      if (connection.socket.destroyed) return;
      const failure = error instanceof Error ? error : new Error(String(error));
      connection.socket.write(encodeRpcResponseFrame({
        callId: requestHeader.callId,
        status: RpcStatusProto.FATAL,
        serverIpcVersionNum: RPC_PROTOCOL_VERSION,
        exceptionClassName: failure.name,
        errorMsg: failure.message,
        errorDetail: RpcErrorCodeProto.FATAL_UNAUTHORIZED,
        clientId: requestHeader.clientId,
        retryCount: requestHeader.retryCount ?? INVALID_RETRY_COUNT,
      }), () => connection.socket.end());
    }
  }

  private sendSaslResponse(connection: RpcConnection, requestHeader: RpcRequestHeader, message: RpcSaslProto): void {
    if (connection.socket.destroyed) return;
    connection.socket.write(encodeRpcResponseFrame({
      callId: requestHeader.callId,
      status: RpcStatusProto.SUCCESS,
      serverIpcVersionNum: RPC_PROTOCOL_VERSION,
      clientId: requestHeader.clientId,
      retryCount: requestHeader.retryCount ?? INVALID_RETRY_COUNT,
    }, encodeDelimitedMessage(encodeRpcSaslProto(message))));
  }
}

function sameSaslAuth(left: RpcSaslAuth, right: RpcSaslAuth): boolean {
  return left.method === right.method
    && left.mechanism === right.mechanism
    && left.protocol === right.protocol
    && left.serverId === right.serverId
    && left.challenge === undefined
    && right.challenge === undefined;
}
