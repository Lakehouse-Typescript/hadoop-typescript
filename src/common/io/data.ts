export interface DataOutput {
  write(bytes: Uint8Array, offset?: number, length?: number): void;
  writeBoolean(value: boolean): void;
  writeByte(value: number): void;
  writeShort(value: number): void;
  writeChar(value: number): void;
  writeInt(value: number): void;
  writeLong(value: number | bigint): void;
  writeFloat(value: number): void;
  writeDouble(value: number): void;
  writeBytes(value: string): void;
  writeChars(value: string): void;
  writeUTF(value: string): void;
}

export interface DataInput {
  readFully(target: Uint8Array, offset?: number, length?: number): void;
  skipBytes(length: number): number;
  readBoolean(): boolean;
  readByte(): number;
  readUnsignedByte(): number;
  readShort(): number;
  readUnsignedShort(): number;
  readChar(): number;
  readInt(): number;
  readLong(): bigint;
  readFloat(): number;
  readDouble(): number;
  readUTF(): string;
}
