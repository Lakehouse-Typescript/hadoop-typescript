import { HadoopDigestSecurityLayer, type HadoopDigestParameters } from '../security/digest-md5-layer.js';
import type { HadoopKerberosSecurityLayer } from './kerberos-sasl.js';

export interface HadoopRpcSecurityLayer {
  wrap(data: Uint8Array, write: (token: Buffer) => void | Promise<void>): Promise<void>;
  unwrap(token: Uint8Array): Promise<Buffer>;
  close(): void;
}

export class HadoopDigestRpcSecurityLayer implements HadoopRpcSecurityLayer {
  readonly #layer: HadoopDigestSecurityLayer;

  constructor(parameters: HadoopDigestParameters, client: boolean) {
    this.#layer = new HadoopDigestSecurityLayer(parameters, client);
  }

  async wrap(data: Uint8Array, write: (token: Buffer) => void | Promise<void>): Promise<void> {
    for (let offset = 0; offset < data.byteLength; offset += this.#layer.maximumPlaintext) {
      await write(this.#layer.wrap(Buffer.from(data.subarray(offset, offset + this.#layer.maximumPlaintext))));
    }
  }

  async unwrap(token: Uint8Array): Promise<Buffer> { return this.#layer.unwrap(Buffer.from(token)); }
  close(): void {}
}

export type { HadoopKerberosSecurityLayer };
