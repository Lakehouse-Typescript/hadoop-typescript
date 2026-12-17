import {
  DataInputBuffer, DataOutputBuffer, IOException, ProtobufReader, ProtobufWriter, WritableUtils,
} from '../../common/io/index.js';

export const HDFS_DELEGATION_TOKEN_KIND = 'HDFS_DELEGATION_TOKEN';

export interface HdfsDelegationToken {
  readonly identifier: Buffer;
  readonly password: Buffer;
  readonly kind: string;
  readonly service: string;
}

export interface HdfsDelegationTokenIdentifier {
  readonly owner: string;
  readonly renewer: string;
  readonly realUser: string;
  readonly issueDate: bigint;
  readonly maxDate: bigint;
  readonly sequenceNumber: number;
  readonly masterKeyId: number;
}

export interface HdfsDelegationKey {
  readonly id: number;
  readonly expiryDate: bigint;
  readonly key?: Buffer;
}

const maximumTextLength = 1024 * 1024;
const maximumKeyLength = 1024 * 1024;

export function writeHdfsDelegationTokenIdentifier(out: DataOutputBuffer, id: HdfsDelegationTokenIdentifier): void {
  out.writeByte(0);
  WritableUtils.writeString(out, id.owner);
  WritableUtils.writeString(out, id.renewer);
  WritableUtils.writeString(out, id.realUser);
  WritableUtils.writeVLong(out, id.issueDate);
  WritableUtils.writeVLong(out, id.maxDate);
  WritableUtils.writeVInt(out, id.sequenceNumber);
  WritableUtils.writeVInt(out, id.masterKeyId);
}

export function readHdfsDelegationTokenIdentifier(input: DataInputBuffer): HdfsDelegationTokenIdentifier {
  if (input.readUnsignedByte() !== 0) throw new IOException('Unsupported HDFS delegation token version');
  return {
    owner: WritableUtils.readStringSafely(input, maximumTextLength),
    renewer: WritableUtils.readStringSafely(input, maximumTextLength),
    realUser: WritableUtils.readStringSafely(input, maximumTextLength),
    issueDate: WritableUtils.readVLong(input),
    maxDate: WritableUtils.readVLong(input),
    sequenceNumber: WritableUtils.readVInt(input),
    masterKeyId: WritableUtils.readVInt(input),
  };
}

export function encodeHdfsDelegationTokenIdentifier(id: HdfsDelegationTokenIdentifier): Buffer {
  const out = new DataOutputBuffer();
  writeHdfsDelegationTokenIdentifier(out, id);
  return out.toBuffer();
}

export function decodeHdfsDelegationTokenIdentifier(bytes: Uint8Array): HdfsDelegationTokenIdentifier {
  const input = new DataInputBuffer(bytes);
  const id = readHdfsDelegationTokenIdentifier(input);
  if (input.available() !== 0 || !encodeHdfsDelegationTokenIdentifier(id).equals(Buffer.from(bytes))) {
    throw new IOException('Invalid HDFS delegation token identifier');
  }
  return id;
}

export function writeHdfsDelegationKey(out: DataOutputBuffer, key: HdfsDelegationKey): void {
  WritableUtils.writeVInt(out, key.id);
  WritableUtils.writeVLong(out, key.expiryDate);
  WritableUtils.writeVInt(out, key.key?.length ?? -1);
  if (key.key !== undefined) out.write(key.key);
}

export function readHdfsDelegationKey(input: DataInputBuffer): HdfsDelegationKey {
  const id = WritableUtils.readVInt(input);
  const expiryDate = WritableUtils.readVLong(input);
  const length = WritableUtils.readVIntInRange(input, -1, maximumKeyLength);
  if (length === -1) return { id, expiryDate };
  const key = Buffer.alloc(length);
  input.readFully(key);
  return { id, expiryDate, key };
}

export function encodeHdfsDelegationToken(token: HdfsDelegationToken): Buffer {
  return new ProtobufWriter().writeBytes(1, token.identifier).writeBytes(2, token.password)
    .writeString(3, token.kind).writeString(4, token.service).toBuffer();
}

export function decodeHdfsDelegationToken(bytes: Uint8Array): HdfsDelegationToken {
  const reader = new ProtobufReader(bytes);
  let identifier: Buffer | undefined;
  let password: Buffer | undefined;
  let kind: string | undefined;
  let service: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    switch (field.fieldNumber) {
      case 1: identifier = reader.readBytes(field); break;
      case 2: password = reader.readBytes(field); break;
      case 3: kind = reader.readString(field); break;
      case 4: service = reader.readString(field); break;
      default: reader.skipField(field);
    }
  }
  if (identifier === undefined || password === undefined || kind === undefined || service === undefined) {
    throw new IOException('HDFS delegation token is missing required fields');
  }
  return { identifier, password, kind, service };
}

/** Encodes Hadoop's Writable token format for WebHDFS URLs. */
export function encodeHdfsDelegationTokenUrl(token: HdfsDelegationToken): string {
  const output = new DataOutputBuffer();
  WritableUtils.writeVInt(output, token.identifier.byteLength);
  output.write(token.identifier);
  WritableUtils.writeVInt(output, token.password.byteLength);
  output.write(token.password);
  WritableUtils.writeString(output, token.kind);
  WritableUtils.writeString(output, token.service);
  return output.toBuffer().toString('base64url');
}

/** Decodes a WebHDFS token and bounds each Writable field. */
export function decodeHdfsDelegationTokenUrl(value: string): HdfsDelegationToken {
  if (value.length > 6 * maximumKeyLength || !/^[A-Za-z0-9_-]+={0,2}$/.test(value)) {
    throw new IOException('Invalid HDFS delegation token URL string');
  }
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.toString('base64url') !== value.replace(/=+$/, '')) {
    throw new IOException('Invalid HDFS delegation token URL string');
  }
  const input = new DataInputBuffer(bytes);
  const readBytes = (): Buffer => {
    const result = Buffer.alloc(WritableUtils.readVIntInRange(input, 0, maximumKeyLength));
    input.readFully(result);
    return result;
  };
  const identifier = readBytes();
  const password = readBytes();
  const kind = WritableUtils.readStringSafely(input, maximumTextLength);
  const service = WritableUtils.readStringSafely(input, maximumTextLength);
  if (input.available() !== 0) throw new IOException('HDFS delegation token contains trailing bytes');
  return { identifier, password, kind, service };
}
