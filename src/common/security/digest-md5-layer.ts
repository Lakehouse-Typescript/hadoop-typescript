import { createCipheriv, createDecipheriv, createHash, createHmac, timingSafeEqual } from 'node:crypto';
import { IOException } from '../io/index.js';

export type HadoopDigestQop = 'auth' | 'auth-int' | 'auth-conf';
export type HadoopDigestCipher = '3des' | 'des' | 'rc4' | 'rc4-56' | 'rc4-40';

export interface HadoopDigestParameters {
  readonly qop: HadoopDigestQop;
  readonly cipher?: HadoopDigestCipher;
  readonly maxBuffer: number;
  readonly ha1: Buffer;
}

const maximumBuffer = 65_536;
function md5(data: Uint8Array): Buffer { return createHash('md5').update(data).digest(); }

interface StreamCipher { update(data: Buffer): Buffer; }

/** The DIGEST-MD5 security layer used by Hadoop's Java SASL implementation. */
export class HadoopDigestSecurityLayer {
  readonly #qop: HadoopDigestQop;
  readonly #sendKey: Buffer;
  readonly #receiveKey: Buffer;
  readonly #encrypt: StreamCipher | undefined;
  readonly #decrypt: StreamCipher | undefined;
  readonly #blockSize: number;
  readonly maximumPlaintext: number;
  #sendSequence = 0;
  #receiveSequence = 0;

  constructor(parameters: HadoopDigestParameters, client: boolean) {
    this.#qop = parameters.qop;
    if (parameters.qop === 'auth') throw new IOException('Hadoop DIGEST-MD5 authentication has no security layer');
    const key = (suffix: string) => md5(Buffer.concat([parameters.ha1, Buffer.from(suffix, 'ascii')]));
    const clientSigning = key('Digest session key to client-to-server signing key magic constant');
    const serverSigning = key('Digest session key to server-to-client signing key magic constant');
    this.#sendKey = client ? clientSigning : serverSigning;
    this.#receiveKey = client ? serverSigning : clientSigning;
    this.maximumPlaintext = Math.min(maximumBuffer, parameters.maxBuffer) - (parameters.qop === 'auth-conf' ? 26 : 16);
    if (parameters.qop === 'auth-conf') {
      const cipher = parameters.cipher;
      if (cipher === undefined) throw new IOException('Hadoop DIGEST-MD5 privacy requires a cipher');
      const size = cipher === 'rc4-40' ? 5 : cipher === 'rc4-56' ? 7 : 16;
      const sealing = (direction: string) => md5(Buffer.concat([parameters.ha1.subarray(0, size),
        Buffer.from(`Digest H(A1) to ${direction} sealing key magic constant`, 'ascii')]));
      const clientSealing = sealing('client-to-server');
      const serverSealing = sealing('server-to-client');
      this.#encrypt = createHadoopDigestCipher(cipher, client ? clientSealing : serverSealing, true);
      this.#decrypt = createHadoopDigestCipher(cipher, client ? serverSealing : clientSealing, false);
      this.#blockSize = cipher.startsWith('rc4') ? 1 : 8;
    } else {
      this.#encrypt = this.#decrypt = undefined;
      this.#blockSize = 1;
    }
  }

  wrap(message: Buffer): Buffer {
    if (message.length === 0) return Buffer.alloc(0);
    if (message.length > this.maximumPlaintext) throw new IOException('Hadoop DIGEST-MD5 message exceeds the negotiated buffer size');
    const sequence = Buffer.allocUnsafe(4);
    sequence.writeUInt32BE(this.#sendSequence);
    this.#sendSequence = (this.#sendSequence + 1) >>> 0;
    const mac = createHmac('md5', this.#sendKey).update(sequence).update(message).digest().subarray(0, 10);
    let body: Buffer;
    if (this.#qop === 'auth-conf') {
      const padding = this.#blockSize === 1 ? 0 : this.#blockSize - ((message.length + 10) % this.#blockSize);
      body = this.#encrypt!.update(Buffer.concat([message, Buffer.alloc(padding, padding), mac]));
    } else body = Buffer.concat([message, mac]);
    return Buffer.concat([body, Buffer.from([0, 1]), sequence]);
  }

  unwrap(frame: Buffer): Buffer {
    if (frame.length < 17 || frame.length > maximumBuffer) throw new IOException('Invalid Hadoop DIGEST-MD5 frame size');
    const sequence = frame.subarray(-4);
    if (frame.readUInt16BE(frame.length - 6) !== 1 || sequence.readUInt32BE(0) !== this.#receiveSequence) {
      throw new IOException('Invalid Hadoop DIGEST-MD5 frame sequence');
    }
    let body = frame.subarray(0, -6);
    if (this.#qop === 'auth-conf') {
      if (body.length % this.#blockSize !== 0) throw new IOException('Invalid Hadoop DIGEST-MD5 encrypted frame size');
      body = this.#decrypt!.update(body);
    }
    if (body.length < 10) throw new IOException('Invalid Hadoop DIGEST-MD5 frame');
    const mac = body.subarray(-10);
    let message = body.subarray(0, -10);
    if (this.#qop === 'auth-conf' && this.#blockSize > 1) {
      const padding = message[message.length - 1] ?? 0;
      if (padding < 1 || padding > this.#blockSize || padding > message.length
        || !message.subarray(-padding).every((byte) => byte === padding)) throw new IOException('Invalid Hadoop DIGEST-MD5 frame padding');
      message = message.subarray(0, -padding);
    }
    const expected = createHmac('md5', this.#receiveKey).update(sequence).update(message).digest().subarray(0, 10);
    if (!timingSafeEqual(mac, expected)) throw new IOException('Hadoop DIGEST-MD5 frame integrity check failed');
    this.#receiveSequence = (this.#receiveSequence + 1) >>> 0;
    return message;
  }
}

function createHadoopDigestCipher(cipher: HadoopDigestCipher, key: Buffer, encrypt: boolean): StreamCipher {
  if (cipher.startsWith('rc4')) return new DigestRc4(key);
  const first = expandDesKey(key.subarray(0, 7));
  const second = cipher === '3des' ? expandDesKey(key.subarray(7, 14)) : first;
  const material = Buffer.concat([first, second, first]);
  const iv = key.subarray(8, 16);
  const instance = encrypt ? createCipheriv('des-ede3-cbc', material, iv) : createDecipheriv('des-ede3-cbc', material, iv);
  instance.setAutoPadding(false);
  return instance;
}

function expandDesKey(input: Buffer): Buffer {
  let bits = 0n;
  for (const byte of input) bits = (bits << 8n) | BigInt(byte);
  const output = Buffer.allocUnsafe(8);
  for (let index = 7; index >= 0; index -= 1) {
    let byte = Number(bits & 0x7fn) << 1;
    bits >>= 7n;
    let parity = 0;
    for (let value = byte; value !== 0; value >>>= 1) parity ^= value & 1;
    byte |= parity ^ 1;
    output[index] = byte;
  }
  return output;
}

/** RC4 is required for compatibility with Hadoop peers that select it in DIGEST-MD5. */
class DigestRc4 implements StreamCipher {
  readonly #state = Uint8Array.from({ length: 256 }, (_, index) => index);
  #i = 0;
  #j = 0;

  constructor(key: Buffer) {
    let j = 0;
    for (let i = 0; i < 256; i += 1) {
      j = (j + this.#state[i]! + key[i % key.length]!) & 255;
      const value = this.#state[i]!;
      this.#state[i] = this.#state[j]!;
      this.#state[j] = value;
    }
  }

  update(data: Buffer): Buffer {
    const output = Buffer.allocUnsafe(data.length);
    for (let offset = 0; offset < data.length; offset += 1) {
      this.#i = (this.#i + 1) & 255;
      this.#j = (this.#j + this.#state[this.#i]!) & 255;
      const value = this.#state[this.#i]!;
      this.#state[this.#i] = this.#state[this.#j]!;
      this.#state[this.#j] = value;
      output[offset] = data[offset]! ^ this.#state[(this.#state[this.#i]! + this.#state[this.#j]!) & 255]!;
    }
    return output;
  }
}
