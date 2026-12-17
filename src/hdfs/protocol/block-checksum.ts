import { createHash } from 'node:crypto';
import { ChecksumType, CRC32, CRC32C, DataChecksum, IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';

export type HdfsBlockChecksumMode = 'MD5CRC' | 'COMPOSITE_CRC';

export interface HdfsBlockChecksum {
  readonly bytesPerCrc: number;
  readonly crcPerBlock: bigint;
  readonly crcType?: ChecksumType;
  readonly checksum: Buffer;
  readonly mode: HdfsBlockChecksumMode;
}

export function encodeHdfsBlockChecksumOptions(mode: HdfsBlockChecksumMode, stripeLength?: bigint): Buffer {
  const writer = new ProtobufWriter().writeEnum(1, mode === 'MD5CRC' ? 1 : 2);
  if (stripeLength !== undefined) writer.writeUInt64(2, stripeLength);
  return writer.toBuffer();
}

export function decodeHdfsBlockChecksumOptions(data: Uint8Array): { mode: HdfsBlockChecksumMode; stripeLength?: bigint } {
  const reader = new ProtobufReader(data);
  let type = 1;
  let stripeLength: bigint | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) type = reader.readEnum(field);
    else if (field.fieldNumber === 2) stripeLength = reader.readUInt64(field);
    else reader.skipField(field);
  }
  if (type !== 1 && type !== 2) throw new IOException(`Unknown HDFS block checksum type ${type}`);
  return { mode: type === 1 ? 'MD5CRC' : 'COMPOSITE_CRC', ...(stripeLength === undefined ? {} : { stripeLength }) };
}

export function encodeHdfsBlockChecksum(result: HdfsBlockChecksum, stripeLength?: bigint): Buffer {
  const writer = new ProtobufWriter().writeUInt32(1, result.bytesPerCrc)
    .writeUInt64(2, result.crcPerBlock).writeBytes(3, result.checksum);
  if (result.crcType !== undefined) writer.writeEnum(4, result.crcType);
  return writer.writeMessage(5, encodeHdfsBlockChecksumOptions(result.mode, stripeLength)).toBuffer();
}

export function decodeHdfsBlockChecksum(data: Uint8Array): HdfsBlockChecksum {
  const reader = new ProtobufReader(data);
  let bytesPerCrc: number | undefined;
  let crcPerBlock: bigint | undefined;
  let checksum: Buffer | undefined;
  let crcType: number | undefined;
  let mode: HdfsBlockChecksumMode = 'MD5CRC';
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) bytesPerCrc = reader.readUInt32(field);
    else if (field.fieldNumber === 2) crcPerBlock = reader.readUInt64(field);
    else if (field.fieldNumber === 3) checksum = Buffer.from(reader.readBytes(field));
    else if (field.fieldNumber === 4) crcType = reader.readEnum(field);
    else if (field.fieldNumber === 5) mode = decodeHdfsBlockChecksumOptions(reader.readBytes(field)).mode;
    else reader.skipField(field);
  }
  if (bytesPerCrc === undefined || bytesPerCrc === 0 || crcPerBlock === undefined || checksum === undefined) {
    throw new IOException('OpBlockChecksumResponseProto is missing checksum fields');
  }
  if (crcType !== undefined && crcType !== ChecksumType.NULL && crcType !== ChecksumType.CRC32 && crcType !== ChecksumType.CRC32C) {
    throw new IOException(`Unknown HDFS checksum type ${crcType}`);
  }
  return { bytesPerCrc, crcPerBlock, checksum, mode, ...(crcType === undefined ? {} : { crcType }) };
}

/** Compute a Hadoop block checksum with bounded reads, including partial blocks. */
export async function computeHdfsBlockChecksum(
  length: bigint,
  fullLength: bigint,
  checksum: DataChecksum,
  mode: HdfsBlockChecksumMode,
  stripeLength: bigint | undefined,
  read: (offset: bigint, length: number) => Promise<Uint8Array>,
): Promise<HdfsBlockChecksum> {
  if (length < 0n || length > fullLength) throw new IOException(`Invalid HDFS checksum length ${length}`);
  const crcType = checksum.getChecksumType();
  const bytesPerCrc = checksum.getBytesPerChecksum();
  const crcPerBlock = crcType === ChecksumType.NULL ? 0n : (fullLength + BigInt(bytesPerCrc) - 1n) / BigInt(bytesPerCrc);
  const md5 = createHash('md5');
  if (crcType === ChecksumType.NULL) {
    if (mode === 'COMPOSITE_CRC') throw new IOException('Composite CRC requires a CRC checksum');
    return { bytesPerCrc, crcPerBlock, crcType, mode, checksum: md5.digest() };
  }
  const unit = mode === 'MD5CRC' ? BigInt(bytesPerCrc)
    : stripeLength === undefined || stripeLength <= 0n || stripeLength > length ? length : stripeLength;
  if (mode === 'COMPOSITE_CRC' && unit > 0n && (length + unit - 1n) / unit > 262_144n) {
    throw new IOException('HDFS composite checksum contains too many stripes');
  }
  const crcs: Buffer[] = [];
  const newCrc = (): CRC32 | CRC32C => crcType === ChecksumType.CRC32 ? new CRC32() : new CRC32C();
  let crc = newCrc();
  let inUnit = 0n;
  let offset = 0n;
  while (offset < length) {
    const count = Number(length - offset > 65_536n ? 65_536n : length - offset);
    const data = await read(offset, count);
    if (data.byteLength !== count) throw new IOException('HDFS checksum read returned an unexpected length');
    let index = 0;
    while (index < count) {
      const size = Number(unit - inUnit > BigInt(count - index) ? BigInt(count - index) : unit - inUnit);
      crc.update(data, index, size);
      index += size;
      inUnit += BigInt(size);
      if (inUnit === unit || offset + BigInt(index) === length) {
        const value = Buffer.allocUnsafe(4);
        value.writeUInt32BE(crc.digest());
        if (mode === 'MD5CRC') md5.update(value);
        else crcs.push(value);
        crc = newCrc();
        inUnit = 0n;
      }
    }
    offset += BigInt(count);
  }
  return { bytesPerCrc, crcPerBlock, crcType, mode, checksum: mode === 'MD5CRC' ? md5.digest() : Buffer.concat(crcs) };
}
