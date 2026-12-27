import { IOException } from '../../error-definitions.js';
export { IOException, isIOException } from '../../error-definitions.js';

export class EOFException extends IOException {}

export class UTFDataFormatException extends IOException {}

export class ChecksumException extends IOException {
  readonly position: bigint;

  constructor(message: string, position: number | bigint, options?: ErrorOptions) {
    super(message, options);
    this.position = typeof position === 'bigint' ? position : BigInt(position);
  }
}
