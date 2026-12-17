import { createCipheriv, createDecipheriv, randomBytes, timingSafeEqual } from 'node:crypto';
import { createConnection } from 'node:net';
import { Duplex, Readable, Writable } from 'node:stream';
import type { HdfsConfiguration } from '../../common/config/index.js';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import type { HdfsBlockToken } from './block-locations.js';
import { decodeHdfsBlockTokenHandshake, type HdfsBlockTokenManager, type HdfsDataTransferEncryptionKey } from './block-token.js';
import { connectDataNodeSocket, DataNodeSocketReader, validateDataNodeTimeout, writeDataNodeSocket } from './data-node-transport.js';
import {
  createHdfsDigestChallenge, createHdfsDigestResponse, HdfsDigestSecurityLayer, verifyHdfsDigestProof,
  verifyHdfsDigestResponse, type HdfsSaslQop,
} from './digest-md5.js';

const magic = Buffer.from([0xde, 0xad, 0xbe, 0xef]);
const maximumHandshakeMessage = 1024 * 1024;
const maximumSaslFrame = 65_536;

export type HdfsTransferCipherSuite = 'AES/CTR/NoPadding' | 'SM4/CTR/NoPadding';

export interface HdfsDataTransferProtection {
  readonly encrypted: boolean;
  readonly qops: readonly HdfsSaslQop[];
  readonly cipher?: string;
  readonly cipherSuite?: HdfsTransferCipherSuite;
  readonly cipherKeyBytes: number;
  readonly encryptionKey?: (refresh?: boolean) => Promise<HdfsDataTransferEncryptionKey>;
}

export interface HdfsDataTransferConnection {
  readonly socket: Duplex;
  readonly input: DataNodeSocketReader;
}

export class HdfsInvalidTransferKeyException extends IOException {}

export interface HdfsDataTransferConnectOptions {
  readonly host: string;
  readonly port: number;
  readonly connectTimeoutMs: number;
  readonly socketTimeoutMs: number;
  readonly signal?: AbortSignal;
}

/** Resolves the Hadoop DataTransferProtocol protection settings. */
export function resolveHdfsDataTransferProtection(
  configuration: HdfsConfiguration, encrypted: boolean,
  encryptionKey?: (refresh?: boolean) => Promise<HdfsDataTransferEncryptionKey>,
): HdfsDataTransferProtection | undefined {
  const configuredQops = configuration.getTrimmed('dfs.data.transfer.protection');
  if (!encrypted && !configuredQops) return undefined;
  const names: Record<string, HdfsSaslQop> = {
    authentication: 'auth', integrity: 'auth-int', privacy: 'auth-conf',
  };
  const qops = encrypted ? ['auth-conf' as const] : configuredQops!.split(',').map((name) => {
    const qop = names[name.trim().toLowerCase()];
    if (qop === undefined) throw new IOException('Unknown HDFS data transfer protection: ' + name);
    return qop;
  });
  if (qops.length === 0) throw new IOException('HDFS data transfer protection is empty');
  const cipher = configuration.getTrimmed('dfs.encrypt.data.transfer.algorithm') || undefined;
  const suite = configuration.getTrimmed('dfs.encrypt.data.transfer.cipher.suites') || undefined;
  if (suite !== undefined && suite !== 'AES/CTR/NoPadding' && suite !== 'SM4/CTR/NoPadding') {
    throw new IOException('Unsupported HDFS transfer cipher suite: ' + suite);
  }
  const bits = configuration.getInt('dfs.encrypt.data.transfer.cipher.key.bitlength', 128);
  if (![128, 192, 256].includes(bits)) throw new RangeError('Invalid HDFS transfer cipher key length: ' + bits);
  return { encrypted, qops, cipherKeyBytes: bits / 8,
    ...(cipher === undefined ? {} : { cipher }), ...(suite === undefined ? {} : { cipherSuite: suite }),
    ...(encryptionKey === undefined ? {} : { encryptionKey }) };
}

/** Opens a DataNode connection and refreshes a rejected transfer key once. */
export async function openHdfsDataTransfer(
  options: HdfsDataTransferConnectOptions, token: HdfsBlockToken, protection?: HdfsDataTransferProtection,
): Promise<HdfsDataTransferConnection> {
  validateDataNodeTimeout(options.connectTimeoutMs, 'DataNode connect timeout');
  validateDataNodeTimeout(options.socketTimeoutMs, 'DataNode socket timeout');
  for (let attempt = 0; ; attempt += 1) {
    const socket = createConnection({ host: options.host, port: options.port, signal: options.signal });
    socket.setNoDelay(true);
    try {
      await connectDataNodeSocket(socket, options.connectTimeoutMs);
      if (options.socketTimeoutMs > 0) {
        socket.setTimeout(options.socketTimeoutMs, () => socket.destroy(new IOException(`DataNode transfer timed out after ${options.socketTimeoutMs} ms`)));
      }
      return await connectHdfsDataTransfer(socket, token, protection, attempt > 0);
    } catch (error) {
      socket.destroy();
      if (attempt === 0 && protection?.encrypted === true && error instanceof HdfsInvalidTransferKeyException) continue;
      throw error;
    }
  }
}

/** Negotiates Hadoop's SASL transport while preserving bytes already read from the socket. */
export async function connectHdfsDataTransfer(
  socket: Duplex, token: HdfsBlockToken, protection?: HdfsDataTransferProtection, refreshKey = false,
): Promise<HdfsDataTransferConnection> {
  const input = new DataNodeSocketReader(socket);
  if (protection === undefined) return { socket, input };
  let username: string;
  let password: string;
  let cipher = protection.cipher;
  if (protection.encrypted) {
    if (protection.encryptionKey === undefined) throw new IOException('HDFS transfer encryption key is unavailable');
    const key = await protection.encryptionKey(refreshKey);
    cipher = key.encryptionAlgorithm;
    username = `${key.keyId} ${key.blockPoolId} ${key.nonce.toString('base64')}`;
    password = key.encryptionKey.toString('base64');
  } else {
    username = Buffer.from(token.identifier).toString('base64');
    password = Buffer.from(token.password).toString('base64');
    if (!username || !password) throw new IOException('HDFS block token is required for SASL protection');
  }
  await writeDataNodeSocket(socket, magic);
  await sendMessage(socket, Buffer.alloc(0), [], decodeHdfsBlockTokenHandshake(token.identifier));
  const challenge = await readMessage(input);
  const response = createHdfsDigestResponse(challenge.payload, username, password, protection.qops, cipher);
  const proposedSuite = response.parameters.qop === 'auth-conf' ? protection.cipherSuite : undefined;
  await sendMessage(socket, response.payload, proposedSuite === undefined ? [] : [{ suite: proposedSuite }]);
  const result = await readMessage(input);
  verifyHdfsDigestProof(result.payload, response.proof);
  if (response.parameters.qop === 'auth') {
    if (result.options.length !== 0) throw new IOException('Unexpected HDFS transfer cipher option');
    return { socket, input };
  }
  const layer = new HdfsDigestSecurityLayer(response.parameters, true);
  if (result.options.length > 1) throw new IOException('Multiple HDFS transfer cipher options');
  const option = result.options[0];
  if (option !== undefined) {
    if (proposedSuite === undefined || option.suite !== proposedSuite) throw new IOException('Unexpected HDFS transfer cipher suite');
    const keys = unwrapCipherOption(option, layer);
    return createCipherConnection(socket, input, keys, true);
  }
  return createSaslConnection(socket, input, layer);
}

/** Accepts the SASL transport required by a DataNode's configuration. */
export async function acceptHdfsDataTransfer(
  socket: Duplex, input: DataNodeSocketReader, protection: HdfsDataTransferProtection,
  tokens: HdfsBlockTokenManager,
): Promise<HdfsDataTransferConnection> {
  if (!(await input.readExactly(4)).equals(magic)) throw new IOException('Invalid HDFS SASL transfer magic');
  let unknownKey = false;
  let invalidToken = false;
  try {
    const first = await readMessage(input);
    if (first.payload.length !== 0 || first.options.length !== 0) throw new IOException('Invalid initial HDFS SASL message');
    let qops = protection.qops;
    if (first.handshake !== undefined && !protection.encrypted) {
      qops = parseHandshakeQops(first.handshake.secret);
    }
    const challenge = createHdfsDigestChallenge(qops, protection.cipher);
    await sendMessage(socket, challenge.payload);
    const response = await readMessage(input);
    const verified = verifyHdfsDigestResponse(challenge, response.payload, (username) => {
      if (protection.encrypted) {
        const parts = username.split(' ');
        if (parts.length !== 3 || !/^\d+$/.test(parts[0]!) || !isBase64(parts[2]!)) { unknownKey = true; return undefined; }
        const keyId = Number(parts[0]);
        const nonce = Buffer.from(parts[2]!, 'base64');
        const key = Number.isSafeInteger(keyId) ? tokens.retrieveDataEncryptionKey(keyId, nonce, parts[1]!) : undefined;
        if (key === undefined) { unknownKey = true; return undefined; }
        return key.toString('base64');
      }
      if (!isBase64(username)) { invalidToken = true; return undefined; }
      const identifier = Buffer.from(username, 'base64');
      const credentials = tokens.resolvePassword(identifier);
      if (credentials === undefined) { invalidToken = true; return undefined; }
      if (first.handshake !== undefined) {
        const signed = tokens.getTokenHandshakeSecret(identifier);
        if (signed === undefined || signed.blockPoolId !== first.handshake.blockPoolId
          || signed.secret.length !== first.handshake.secret.length
          || !timingSafeEqual(signed.secret, first.handshake.secret)) { invalidToken = true; return undefined; }
      }
      return credentials.password.toString('base64');
    });
    const proof = Buffer.from(`rspauth=${verified.proof.toString('ascii')}`, 'utf8');
    if (verified.parameters.qop === 'auth') {
      await sendMessage(socket, proof);
      return { socket, input };
    }
    const layer = new HdfsDigestSecurityLayer(verified.parameters, false);
    const selected = verified.parameters.qop === 'auth-conf' && protection.cipherSuite !== undefined
      ? response.options.find((option) => option.suite === protection.cipherSuite) : undefined;
    if (selected !== undefined) {
      const length = selected.suite === 'SM4/CTR/NoPadding' ? 16 : protection.cipherKeyBytes;
      const keys: CipherOption = { suite: selected.suite, inKey: randomBytes(length), inIv: randomBytes(16),
        outKey: randomBytes(length), outIv: randomBytes(16) };
      const wrapped: CipherOption = { suite: keys.suite, inKey: layer.wrap(keys.inKey!), inIv: keys.inIv!,
        outKey: layer.wrap(keys.outKey!), outIv: keys.outIv! };
      await sendMessage(socket, proof, [wrapped]);
      return createCipherConnection(socket, input, keys, false);
    }
    await sendMessage(socket, proof);
    return createSaslConnection(socket, input, layer);
  } catch (error) {
    const message = unknownKey ? 'Unknown HDFS data transfer encryption key'
      : invalidToken ? 'Invalid HDFS block token' : 'HDFS data transfer SASL negotiation failed';
    const writer = new ProtobufWriter().writeEnum(1, unknownKey ? 1 : 2).writeString(3, message);
    if (invalidToken) writer.writeBool(6, true);
    await writeDataNodeSocket(socket, writer.toDelimitedBuffer()).catch(() => undefined);
    throw error;
  }
}

interface CipherOption {
  readonly suite: HdfsTransferCipherSuite;
  readonly inKey?: Buffer;
  readonly inIv?: Buffer;
  readonly outKey?: Buffer;
  readonly outIv?: Buffer;
}

interface SaslMessage {
  readonly payload: Buffer;
  readonly options: readonly CipherOption[];
  readonly handshake?: { readonly secret: Buffer; readonly blockPoolId: string };
}

async function sendMessage(
  socket: Duplex, payload: Buffer, options: readonly CipherOption[] = [],
  handshake?: { readonly secret: Buffer; readonly blockPoolId: string },
): Promise<void> {
  const writer = new ProtobufWriter().writeEnum(1, 0).writeBytes(2, payload);
  for (const option of options) {
    const nested = new ProtobufWriter().writeEnum(1, option.suite === 'AES/CTR/NoPadding' ? 2 : 3);
    if (option.inKey !== undefined) nested.writeBytes(2, option.inKey);
    if (option.inIv !== undefined) nested.writeBytes(3, option.inIv);
    if (option.outKey !== undefined) nested.writeBytes(4, option.outKey);
    if (option.outIv !== undefined) nested.writeBytes(5, option.outIv);
    writer.writeMessage(4, nested);
  }
  if (handshake !== undefined) {
    writer.writeMessage(5, new ProtobufWriter().writeBytes(1, handshake.secret).writeString(2, handshake.blockPoolId));
  }
  await writeDataNodeSocket(socket, writer.toDelimitedBuffer());
}

async function readMessage(input: DataNodeSocketReader): Promise<SaslMessage> {
  const reader = new ProtobufReader(await input.readDelimitedMessage(maximumHandshakeMessage));
  let status: number | undefined;
  let payload: Buffer = Buffer.alloc(0);
  let message: string | undefined;
  let handshake: SaslMessage['handshake'];
  const options: CipherOption[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) status = reader.readEnum(field);
    else if (field.fieldNumber === 2) payload = reader.readBytes(field);
    else if (field.fieldNumber === 3) message = reader.readString(field);
    else if (field.fieldNumber === 4) options.push(decodeCipherOption(reader.readMessage(field)));
    else if (field.fieldNumber === 5) {
      const nested = reader.readMessage(field);
      let secret: Buffer | undefined;
      let blockPoolId: string | undefined;
      for (let part = nested.nextField(); part !== null; part = nested.nextField()) {
        if (part.fieldNumber === 1) secret = nested.readBytes(part);
        else if (part.fieldNumber === 2) blockPoolId = nested.readString(part);
        else nested.skipField(part);
      }
      if (secret === undefined || blockPoolId === undefined) throw new IOException('Invalid HDFS SASL handshake secret');
      handshake = { secret, blockPoolId };
    } else reader.skipField(field);
  }
  if (status === 1) throw new HdfsInvalidTransferKeyException(message ?? 'Invalid HDFS transfer encryption key');
  if (status !== 0) throw new IOException(message ?? 'HDFS SASL negotiation failed');
  return { payload, options, ...(handshake === undefined ? {} : { handshake }) };
}

function decodeCipherOption(reader: ProtobufReader): CipherOption {
  let suite: HdfsTransferCipherSuite | undefined;
  let inKey: Buffer | undefined;
  let inIv: Buffer | undefined;
  let outKey: Buffer | undefined;
  let outIv: Buffer | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      const value = reader.readEnum(field);
      if (value !== 2 && value !== 3) throw new IOException('Unsupported HDFS transfer cipher suite');
      suite = value === 2 ? 'AES/CTR/NoPadding' : 'SM4/CTR/NoPadding';
    } else if (field.fieldNumber === 2) inKey = reader.readBytes(field);
    else if (field.fieldNumber === 3) inIv = reader.readBytes(field);
    else if (field.fieldNumber === 4) outKey = reader.readBytes(field);
    else if (field.fieldNumber === 5) outIv = reader.readBytes(field);
    else reader.skipField(field);
  }
  if (suite === undefined) throw new IOException('HDFS cipher option has no suite');
  return { suite, ...(inKey === undefined ? {} : { inKey }), ...(inIv === undefined ? {} : { inIv }),
    ...(outKey === undefined ? {} : { outKey }), ...(outIv === undefined ? {} : { outIv }) };
}

function unwrapCipherOption(option: CipherOption, layer: HdfsDigestSecurityLayer): CipherOption {
  if (option.inKey === undefined || option.inIv === undefined || option.outKey === undefined || option.outIv === undefined) {
    throw new IOException('Incomplete HDFS transfer cipher option');
  }
  return { suite: option.suite, inKey: layer.unwrap(option.inKey), inIv: option.inIv,
    outKey: layer.unwrap(option.outKey), outIv: option.outIv };
}

function createSaslConnection(socket: Duplex, input: DataNodeSocketReader, layer: HdfsDigestSecurityLayer): HdfsDataTransferConnection {
  async function* read(): AsyncGenerator<Buffer> {
    while (true) {
      const first = await input.readSome(1);
      if (first === undefined) return;
      const length = Buffer.concat([first, await input.readExactly(3)]).readUInt32BE(0);
      if (length < 1 || length > maximumSaslFrame) throw new IOException('Invalid HDFS SASL frame length');
      const message = layer.unwrap(await input.readExactly(length));
      if (message.length !== 0) yield message;
    }
  }
  const writable = new Writable({
    autoDestroy: false,
    write(chunk: Buffer, _encoding, callback) {
      const send = async () => {
        for (let offset = 0; offset < chunk.length; offset += layer.maximumPlaintext) {
          const frame = layer.wrap(chunk.subarray(offset, offset + layer.maximumPlaintext));
          const length = Buffer.allocUnsafe(4);
          length.writeUInt32BE(frame.length);
          await writeDataNodeSocket(socket, Buffer.concat([length, frame]));
        }
      };
      void send().then(() => callback(), (error: Error) => callback(error));
    },
    final(callback) { socket.end(callback); },
    destroy(error, callback) { socket.destroy(); callback(error); },
  });
  return protectStream(socket, Readable.from(read(), { objectMode: false }), writable);
}

function createCipherConnection(socket: Duplex, input: DataNodeSocketReader, option: CipherOption, client: boolean): HdfsDataTransferConnection {
  const { inKey, inIv, outKey, outIv } = option;
  if (inKey === undefined || inIv === undefined || outKey === undefined || outIv === undefined
    || inIv.length !== 16 || outIv.length !== 16
    || ![16, 24, 32].includes(inKey.length) || ![16, 24, 32].includes(outKey.length)
    || (option.suite === 'SM4/CTR/NoPadding' && (inKey.length !== 16 || outKey.length !== 16))) {
    throw new IOException('Invalid HDFS transfer cipher keys');
  }
  const outgoingKey = client ? inKey : outKey;
  const incomingKey = client ? outKey : inKey;
  const cipherName = (key: Buffer) => option.suite === 'SM4/CTR/NoPadding' ? 'sm4-ctr' : `aes-${key.length * 8}-ctr`;
  const encrypt = createCipheriv(cipherName(outgoingKey), outgoingKey, client ? inIv : outIv);
  const decrypt = createDecipheriv(cipherName(incomingKey), incomingKey, client ? outIv : inIv);
  async function* read(): AsyncGenerator<Buffer> {
    while (true) {
      const chunk = await input.readSome(64 * 1024);
      if (chunk === undefined) break;
      yield decrypt.update(chunk);
    }
    const last = decrypt.final();
    if (last.length !== 0) yield last;
  }
  const writable = new Writable({
    autoDestroy: false,
    write(chunk: Buffer, _encoding, callback) {
      try { void writeDataNodeSocket(socket, encrypt.update(chunk)).then(() => callback(), (error: Error) => callback(error)); }
      catch (error) { callback(error as Error); }
    },
    final(callback) {
      try {
        const last = encrypt.final();
        if (last.length !== 0) socket.write(last);
        socket.end(callback);
      } catch (error) { callback(error as Error); }
    },
    destroy(error, callback) { socket.destroy(); callback(error); },
  });
  return protectStream(socket, Readable.from(read(), { objectMode: false }), writable);
}

function protectStream(socket: Duplex, readable: Readable, writable: Writable): HdfsDataTransferConnection {
  const stream = Duplex.from({ readable, writable });
  stream.on('close', () => socket.destroy());
  stream.on('error', () => socket.destroy());
  socket.on('error', (error) => stream.destroy(error));
  return { socket: stream, input: new DataNodeSocketReader(stream) };
}

function parseHandshakeQops(secret: Buffer): readonly HdfsSaslQop[] {
  const values = secret.toString('utf8').split(',').map((value) => value.trim()) as HdfsSaslQop[];
  if (values.length === 0 || values.some((value) => !['auth', 'auth-int', 'auth-conf'].includes(value))) {
    throw new IOException('Invalid HDFS SASL handshake protection');
  }
  return values;
}

function isBase64(value: string): boolean {
  return value.length > 0 && /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value)
    && Buffer.from(value, 'base64').toString('base64') === value;
}
