export class IOException extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

export class EOFException extends IOException {}

export class UTFDataFormatException extends IOException {}

export class ChecksumException extends IOException {
  readonly position: bigint;

  constructor(message: string, position: number | bigint, options?: ErrorOptions) {
    super(message, options);
    this.position = typeof position === 'bigint' ? position : BigInt(position);
  }
}
