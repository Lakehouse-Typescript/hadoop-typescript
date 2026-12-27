import { createServer, type AddressInfo, type Server, type Socket } from 'node:net';
import { encodeDelimitedMessage, IOException, ProtobufReader } from '../io/index.js';
import { AccessControlException } from '../fs/errors.js';
import { loadHadoopGssApi } from '../security/gssapi.js';
import {
  HadoopKerberosSaslServer, HadoopRpcUnwrappedFrames, parseHadoopRpcQop, splitHadoopKerberosPrincipal,
  type HadoopRpcKerberosServerOptions, type HadoopRpcQop,
} from './kerberos-sasl.js';
import { RpcInputBuffer } from './rpc-input-buffer.js';
import { HadoopDigestRpcSecurityLayer, type HadoopRpcSecurityLayer } from './rpc-security-layer.js';
import type { HadoopRpcProxyUserAuthorizer } from './rpc-proxy-user.js';
import type { HadoopRpcConnectionAuthorizer } from './rpc-service-authorization.js';
import type { HadoopUserNameMapper } from '../security/kerberos-name.js';
export type { HadoopRpcProxyUserAuthorizer } from './rpc-proxy-user.js';
export type { HadoopRpcConnectionAuthorizer } from './rpc-service-authorization.js';
import { getHadoopRpcExceptionClassName } from './rpc-exception.js';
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
  readonly authenticatedTokenIdentifier?: Buffer;
  readonly shortUserName?: string;
  readonly shortRealUserName?: string;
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
  readonly requireSaslAuthentication?: boolean;
  readonly kerberos?: HadoopRpcKerberosServerOptions;
  readonly protection?: readonly HadoopRpcQop[];
  readonly authorizeProxyUser?: HadoopRpcProxyUserAuthorizer;
  readonly authorizeConnection?: HadoopRpcConnectionAuthorizer;
  readonly mapUserName?: HadoopUserNameMapper;
}

interface RegisteredProtocol {
  readonly protocolVersion: bigint;
  readonly methods: ReadonlyMap<string, HadoopRpcMethodHandler>;
}

interface RpcConnection {
  readonly socket: Socket;
  readonly incoming: RpcInputBuffer;
  /** Set once the server has decided to end the connection; nothing more may be processed or answered on it. */
  closing: boolean;
  preambleRead: boolean;
  authProtocol: RpcAuthProtocol;
  saslCompleted: boolean;
  saslNegotiationStarted: boolean;
  saslAuths: readonly RpcSaslAuth[] | undefined;
  tokenSaslNonce: string | undefined;
  clientId: Buffer | undefined;
  connectionContext: IpcConnectionContext | undefined;
  authenticatedUser: string | undefined;
  authenticatedRealUser: string | undefined;
  shortUserName: string | undefined;
  shortRealUserName: string | undefined;
  authenticatedTokenIdentifier: Buffer | undefined;
  kerberosSasl: HadoopKerberosSaslServer | undefined;
  securityLayer: HadoopRpcSecurityLayer | undefined;
  unwrappedFrames: HadoopRpcUnwrappedFrames | undefined;
  sendQueue: Promise<void>;
}

/** Hadoop IPC server for simple and token-authenticated protocol-buffer services. */
export class HadoopRpcServer {
  readonly #options: HadoopRpcServerOptions;
  readonly #server: Server;
  readonly #protocols = new Map<string, RegisteredProtocol>();
  readonly #connections = new Set<RpcConnection>();
  #starting: Promise<void> | undefined;
  #closing: Promise<void> | undefined;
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
    const protection = parseHadoopRpcQop((options.protection ?? options.kerberos?.qop ?? ['authentication']).join(','));
    let kerberos = options.kerberos;
    if (kerberos !== undefined) {
      splitHadoopKerberosPrincipal(kerberos.principal);
      kerberos = { ...kerberos, qop: kerberos.qop ?? protection, gssApi: kerberos.gssApi ?? loadHadoopGssApi() };
    }
    this.#options = { ...options, maximumRequestLength, protection, ...(kerberos === undefined ? {} : { kerberos }) };
    this.#server = createServer((socket) => this.accept(socket));
  }

  registerProtocol(protocol: HadoopRpcProtocol): void {
    if (this.#listening || this.#starting !== undefined || this.#closed) {
      throw new IOException('Hadoop RPC protocols must be registered before the server starts');
    }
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
    if (this.#starting !== undefined) return this.#starting;
    const starting = new Promise<void>((resolve, reject) => {
      const onError = (error: Error): void => {
        this.#server.off('listening', onListening);
        reject(new IOException('Could not start Hadoop RPC server', { cause: error }));
      };
      const onListening = (): void => {
        this.#server.off('error', onError);
        this.#listening = true;
        if (this.#closed) reject(new IOException('Hadoop RPC server is closed'));
        else resolve();
      };
      this.#server.once('error', onError);
      this.#server.once('listening', onListening);
      try {
        this.#server.listen(this.#options.port, this.#options.host ?? '127.0.0.1');
      } catch (error) {
        this.#server.off('error', onError);
        this.#server.off('listening', onListening);
        reject(new IOException('Could not start Hadoop RPC server', { cause: error }));
      }
    });
    this.#starting = starting;
    try { await starting; }
    finally { if (this.#starting === starting) this.#starting = undefined; }
  }

  getAddress(): AddressInfo {
    const address = this.#server.address();
    if (address === null || typeof address === 'string') throw new IOException('Hadoop RPC server is not listening');
    return address;
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    if (this.#closing !== undefined) return this.#closing;
    this.#closed = true;
    this.#closing = this.#closeServer();
    return this.#closing;
  }

  async #closeServer(): Promise<void> {
    for (const connection of this.#connections) connection.socket.destroy();
    await this.#starting?.catch(() => undefined);
    if (!this.#listening) return;
    await new Promise<void>((resolve, reject) => {
      this.#server.close((error) => {
        if (error) reject(new IOException('Could not close Hadoop RPC server', { cause: error }));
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
      incoming: new RpcInputBuffer(),
      closing: false,
      preambleRead: false,
      authProtocol: RpcAuthProtocol.NONE,
      saslCompleted: false,
      saslNegotiationStarted: false,
      saslAuths: undefined,
      tokenSaslNonce: undefined,
      clientId: undefined,
      connectionContext: undefined,
      authenticatedUser: undefined,
      authenticatedRealUser: undefined,
      shortUserName: undefined,
      shortRealUserName: undefined,
      authenticatedTokenIdentifier: undefined,
      kerberosSasl: undefined,
      securityLayer: undefined,
      unwrappedFrames: undefined,
      sendQueue: Promise.resolve(),
    };
    this.#connections.add(connection);
    socket.on('data', (chunk: Buffer) => {
      socket.pause();
      void this.receive(connection, chunk).finally(() => { if (!socket.destroyed) socket.resume(); });
    });
    socket.on('close', () => {
      connection.kerberosSasl?.close();
      connection.securityLayer?.close();
      this.#connections.delete(connection);
    });
    socket.on('error', () => socket.destroy());
  }

  private async receive(connection: RpcConnection, chunk: Buffer): Promise<void> {
    if (connection.closing) return;
    try {
      connection.incoming.push(chunk);
      if (!connection.preambleRead) {
        if (connection.incoming.length < connectionPreambleLength) return;
        const preamble = connection.incoming.read(connectionPreambleLength);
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
        if (connection.authProtocol === RpcAuthProtocol.NONE && this.#options.requireSaslAuthentication) {
          throw new IOException('Hadoop RPC requires authenticated SASL connections');
        }
        connection.saslCompleted = connection.authProtocol === RpcAuthProtocol.NONE;
        connection.preambleRead = true;
      }

      const maximumRequestLength = this.#options.maximumRequestLength!;
      for (let frameLength = connection.incoming.peekInt32(); frameLength !== undefined;
        frameLength = connection.incoming.peekInt32()) {
        if (frameLength <= 0) throw new IOException(`Hadoop RPC request has invalid length: ${frameLength}`);
        if (frameLength > maximumRequestLength) {
          throw new IOException(`Hadoop RPC request length ${frameLength} exceeds limit ${maximumRequestLength}`);
        }
        const totalLength = frameLength + 4;
        if (connection.incoming.length < totalLength) break;
        await this.processFrame(connection, connection.incoming.read(totalLength).subarray(4));
        if (connection.socket.destroyed || connection.closing) return;
      }
      if (connection.incoming.length > maximumRequestLength + 3) {
        throw new IOException('Buffered Hadoop RPC request exceeds the configured maximum');
      }
    } catch {
      connection.socket.destroy();
    }
  }

  private async processFrame(connection: RpcConnection, frame: Buffer, unwrapped = false): Promise<void> {
    const reader = new ProtobufReader(frame);
    const headerBytes = reader.readDelimitedMessage().readRemainingBytes();
    const header = decodeRpcRequestHeaderProto(headerBytes);
    if (connection.securityLayer !== undefined && !unwrapped) {
      if (header.callId !== SASL_CALL_ID || header.rpcKind !== RpcKindProto.RPC_PROTOCOL_BUFFER) {
        throw new IOException('Hadoop RPC requires a protected SASL frame');
      }
      const message = decodeRpcSaslProto(reader.readDelimitedMessage().readRemainingBytes());
      if (!reader.isAtEnd || message.state !== RpcSaslStateProto.WRAP || message.token === undefined) {
        throw new IOException('Invalid Hadoop RPC protected SASL frame');
      }
      const data = await connection.securityLayer.unwrap(message.token);
      for (const inner of connection.unwrappedFrames!.push(data)) {
        await this.processFrame(connection, inner, true);
        if (connection.socket.destroyed || connection.closing) return;
      }
      return;
    }
    if (unwrapped && header.callId === SASL_CALL_ID) throw new IOException('Nested Hadoop RPC SASL frame');
    if (header.rpcOp !== RpcOperationProto.RPC_FINAL_PACKET) {
      connection.closing = true;
      if (header.rpcOp === RpcOperationProto.RPC_CLOSE_CONNECTION) connection.socket.end();
      else connection.socket.destroy();
      return;
    }
    if (connection.authProtocol === RpcAuthProtocol.SASL && !connection.saslCompleted) {
      if (header.callId !== SASL_CALL_ID) throw new IOException('Hadoop RPC SASL negotiation must finish before the connection context');
      if (header.rpcKind !== RpcKindProto.RPC_PROTOCOL_BUFFER) throw new IOException('Hadoop RPC SASL requires protocol-buffer messages');
      const saslMessage = decodeRpcSaslProto(reader.readDelimitedMessage().readRemainingBytes());
      if (!reader.isAtEnd) throw new IOException('Hadoop RPC SASL frame has trailing bytes');
      await this.processSaslMessage(connection, header, saslMessage);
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
      try {
        const authenticated = connection.authenticatedUser;
        let effectiveUser = context.userInfo?.effectiveUser;
        let realUser = context.userInfo?.realUser;
        if (authenticated !== undefined) {
          if (effectiveUser !== undefined && effectiveUser.length === 0) throw new AccessControlException('Empty Hadoop RPC user');
          if (effectiveUser !== undefined && effectiveUser !== authenticated) {
            if (connection.authenticatedTokenIdentifier !== undefined) {
              throw new AccessControlException('Token authentication cannot impersonate another user');
            }
            await this.authorizeProxyUser(authenticated, effectiveUser, connection.socket.remoteAddress);
            realUser = authenticated;
          } else {
            effectiveUser = authenticated;
            realUser = connection.authenticatedRealUser;
          }
          context = {
            ...context,
            userInfo: { effectiveUser, ...(realUser === undefined ? {} : { realUser }) },
          };
        } else if (realUser !== undefined && effectiveUser !== undefined) {
          await this.authorizeProxyUser(realUser, effectiveUser, connection.socket.remoteAddress);
        }
        const mapUser = this.#options.mapUserName;
        const shortUserName = effectiveUser === undefined ? undefined : mapUser?.(effectiveUser) ?? effectiveUser;
        const shortRealUserName = realUser === undefined ? undefined : mapUser?.(realUser) ?? realUser;
        if (this.#options.authorizeConnection !== undefined
          && !await this.#options.authorizeConnection(context.protocol!, effectiveUser, realUser, connection.socket.remoteAddress)) {
          throw new AccessControlException(`User ${effectiveUser ?? 'unknown'} is not authorized for ${context.protocol}`);
        }
        // The connection takes on an identity only after every check has accepted it.
        if (authenticated !== undefined) {
          connection.authenticatedUser = effectiveUser;
          connection.authenticatedRealUser = realUser;
        }
        connection.shortUserName = shortUserName;
        connection.shortRealUserName = shortRealUserName;
      } catch (error) {
        this.sendFailure(connection, header, RpcErrorCodeProto.FATAL_UNAUTHORIZED,
          'org.apache.hadoop.security.authorize.AuthorizationException',
          error instanceof Error ? error.message : 'Hadoop RPC proxy authorization failed', true);
        return;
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

  private async authorizeProxyUser(realUser: string, effectiveUser: string, remoteAddress: string | undefined): Promise<void> {
    if (this.#options.authorizeProxyUser === undefined
      || !await this.#options.authorizeProxyUser(realUser, effectiveUser, remoteAddress)) {
      throw new AccessControlException(`User ${realUser} is not allowed to impersonate ${effectiveUser}`);
    }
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
        'org.apache.hadoop.ipc.RpcNoSuchProtocolException', `Unknown protocol: ${protocolName}`);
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
        'org.apache.hadoop.ipc.RpcNoSuchMethodException',
        `Unknown method ${requestHeader.methodName} called on ${protocolName} protocol.`);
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
        ...(connection.shortUserName === undefined ? {} : { shortUserName: connection.shortUserName }),
        ...(connection.shortRealUserName === undefined ? {} : { shortRealUserName: connection.shortRealUserName }),
        ...(connection.authenticatedTokenIdentifier === undefined ? {} : {
          authenticatedTokenIdentifier: Buffer.from(connection.authenticatedTokenIdentifier),
        }),
      });
      if (connection.socket.destroyed) return;
      const payload = encodeDelimitedMessage(response);
      this.sendFrame(connection, encodeRpcResponseFrame({
        callId: rpcHeader.callId,
        status: RpcStatusProto.SUCCESS,
        serverIpcVersionNum: RPC_PROTOCOL_VERSION,
        clientId: connection.clientId!,
        retryCount: rpcHeader.retryCount ?? INVALID_RETRY_COUNT,
      }, payload));
    } catch (error) {
      this.sendFailure(connection, rpcHeader, RpcErrorCodeProto.ERROR_APPLICATION,
        getHadoopRpcExceptionClassName(error),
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
    this.sendFrame(connection, encodeRpcResponseFrame({
      callId: requestHeader.callId,
      status: fatal ? RpcStatusProto.FATAL : RpcStatusProto.ERROR,
      serverIpcVersionNum: RPC_PROTOCOL_VERSION,
      exceptionClassName,
      errorMsg,
      errorDetail,
      ...(connection.clientId === undefined ? {} : { clientId: connection.clientId }),
      retryCount: requestHeader.retryCount ?? INVALID_RETRY_COUNT,
    }), fatal);
  }

  private sendFrame(connection: RpcConnection, frame: Buffer, end = false): void {
    if (connection.socket.destroyed || connection.closing) return;
    connection.closing = end;
    if (connection.securityLayer === undefined) {
      if (end) connection.socket.end(frame);
      else connection.socket.write(frame);
      return;
    }
    const layer = connection.securityLayer;
    connection.sendQueue = connection.sendQueue.then(async () => {
      if (connection.socket.destroyed) return;
      await layer.wrap(frame, (token) => {
        if (connection.socket.destroyed) throw new IOException('Hadoop RPC connection closed');
        const message = encodeRpcSaslProto({ state: RpcSaslStateProto.WRAP, token });
        connection.socket.write(encodeRpcResponseFrame({ callId: SASL_CALL_ID, status: RpcStatusProto.SUCCESS },
          encodeDelimitedMessage(message)));
      });
      if (end) connection.socket.end();
    }).catch(() => { connection.socket.destroy(); });
  }

  private async processSaslMessage(connection: RpcConnection, requestHeader: RpcRequestHeader, message: RpcSaslProto): Promise<void> {
    try {
      switch (message.state) {
        case RpcSaslStateProto.NEGOTIATE: {
          if (connection.saslNegotiationStarted) throw new IOException('Hadoop RPC SASL negotiation already started');
          connection.saslNegotiationStarted = true;
          if (this.#options.tokenResolver === undefined && this.#options.kerberos === undefined) {
            if (this.#options.requireSaslAuthentication) throw new IOException('Hadoop RPC has no authenticated SASL mechanism configured');
            connection.authProtocol = RpcAuthProtocol.NONE;
            connection.saslCompleted = true;
            this.sendSaslResponse(connection, requestHeader, { state: RpcSaslStateProto.SUCCESS });
            return;
          }
          const auths: RpcSaslAuth[] = [];
          if (this.#options.tokenResolver !== undefined) {
            const challenge = createDigestMd5ServerChallenge(this.#options.protection);
            connection.tokenSaslNonce = challenge.nonce;
            auths.push({ method: 'TOKEN', mechanism: 'DIGEST-MD5', protocol: '', serverId: 'default', challenge: challenge.token });
          }
          if (this.#options.kerberos !== undefined) {
            const { service, host } = splitHadoopKerberosPrincipal(this.#options.kerberos.principal);
            auths.push({ method: 'KERBEROS', mechanism: 'GSSAPI', protocol: service, serverId: host });
          }
          if (!this.#options.requireSaslAuthentication) auths.push({ method: 'SIMPLE', mechanism: '' });
          connection.saslAuths = auths.map(({ challenge: _challenge, ...auth }) => auth);
          this.sendSaslResponse(connection, requestHeader, {
            state: RpcSaslStateProto.NEGOTIATE,
            auths,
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
          if (advertisedAuth.method === 'KERBEROS' && advertisedAuth.mechanism === 'GSSAPI') {
            if (this.#options.kerberos === undefined) throw new IOException('Kerberos is unavailable');
            connection.kerberosSasl = new HadoopKerberosSaslServer(this.#options.kerberos);
            await this.processKerberosSasl(connection, requestHeader, message.token ?? Buffer.alloc(0));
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
            this.#options.protection,
          );
          if (authenticated.effectiveUser === undefined || authenticated.effectiveUser.length === 0) {
            throw new IOException('Hadoop token SASL did not identify the caller');
          }
          connection.authenticatedUser = authenticated.effectiveUser;
          connection.authenticatedRealUser = authenticated.realUser;
          connection.authenticatedTokenIdentifier = authenticated.identifier;
          if (authenticated.parameters.qop !== 'auth') {
            connection.securityLayer = new HadoopDigestRpcSecurityLayer(authenticated.parameters, false);
            connection.unwrappedFrames = new HadoopRpcUnwrappedFrames(this.#options.maximumRequestLength!);
          }
          connection.saslCompleted = true;
          this.sendSaslResponse(connection, requestHeader, {
            state: RpcSaslStateProto.SUCCESS,
            token: createDigestMd5ServerProofChallenge(authenticated.serverProof),
          });
          return;
        }
        case RpcSaslStateProto.RESPONSE:
          if (connection.kerberosSasl === undefined || message.token === undefined) {
            throw new IOException('Unexpected Hadoop RPC SASL response');
          }
          await this.processKerberosSasl(connection, requestHeader, message.token);
          return;
        default:
          throw new IOException(`Unsupported Hadoop RPC SASL state: ${message.state}`);
      }
    } catch (error) {
      if (connection.socket.destroyed) return;
      connection.closing = true;
      const failure = error instanceof Error ? error : new Error(String(error));
      connection.socket.write(encodeRpcResponseFrame({
        callId: requestHeader.callId,
        status: RpcStatusProto.FATAL,
        serverIpcVersionNum: RPC_PROTOCOL_VERSION,
        exceptionClassName: getHadoopRpcExceptionClassName(failure),
        errorMsg: failure.message,
        errorDetail: RpcErrorCodeProto.FATAL_UNAUTHORIZED,
        clientId: requestHeader.clientId,
        retryCount: requestHeader.retryCount ?? INVALID_RETRY_COUNT,
      }), () => connection.socket.end());
    }
  }

  private async processKerberosSasl(connection: RpcConnection, header: RpcRequestHeader, token: Uint8Array): Promise<void> {
    const sasl = connection.kerberosSasl!;
    const response = await sasl.evaluate(token);
    if (!sasl.complete) {
      this.sendSaslResponse(connection, header, { state: RpcSaslStateProto.CHALLENGE, token: response ?? Buffer.alloc(0) });
      return;
    }
    if (sasl.identity === undefined) throw new IOException('Kerberos did not identify the caller');
    connection.authenticatedUser = sasl.identity;
    connection.securityLayer = sasl.layer;
    if (sasl.layer !== undefined) connection.unwrappedFrames = new HadoopRpcUnwrappedFrames(this.#options.maximumRequestLength!);
    connection.saslCompleted = true;
    this.sendSaslResponse(connection, header, { state: RpcSaslStateProto.SUCCESS, ...(response === undefined ? {} : { token: response }) });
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
