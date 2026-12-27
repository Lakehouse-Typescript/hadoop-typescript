import { ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { ProtobufWireType } from '../../common/io/protobuf.js';
import { IOException } from '../../common/io/errors.js';

// Field limits follow Hadoop 3.5's ClientNamenodeProtocol and imported protos.
export const ROUTER_PATH_METHODS: Readonly<Record<string, number>> = Object.freeze({
  getBlockLocations: 3, create: 11, append: 3, setReplication: 2,
  setStoragePolicy: 2, unsetStoragePolicy: 1, getStoragePolicy: 1,
  setPermission: 2, setOwner: 3, addBlock: 7, getAdditionalDatanode: 8,
  complete: 4, truncate: 3, delete: 2, mkdirs: 4, recoverLease: 2,
  getPreferredBlockSize: 1, getFileInfo: 1, getFileLinkInfo: 1, getLocatedFileInfo: 2, getEZForPath: 1,
  getEnclosingRoot: 1,
  createEncryptionZone: 2, reencryptEncryptionZone: 2,
  getContentSummary: 1, getQuotaUsage: 1, setQuota: 4, fsync: 4, setTimes: 3,
  getLinkTarget: 1, isFileClosed: 1, modifyAclEntries: 2, removeAclEntries: 2,
  removeDefaultAcl: 1, removeAcl: 1, setAcl: 2, getAclStatus: 1,
  setXAttr: 3, getXAttrs: 2, listXAttrs: 1, removeXAttr: 2, checkAccess: 2,
  setErasureCodingPolicy: 2, unsetErasureCodingPolicy: 1, getErasureCodingPolicy: 1,
  allowSnapshot: 1, disallowSnapshot: 1, createSnapshot: 2, renameSnapshot: 3,
  deleteSnapshot: 2,
  getSnapshotListing: 1, getSnapshotDiffReport: 3, getSnapshotDiffReportListing: 4,
});

export interface RouterWireField {
  readonly number: number;
  readonly raw: Buffer;
  readonly bytes?: Buffer;
}

export function readRouterFields(data: Uint8Array, maximum = 0x1fffffff): RouterWireField[] {
  const buffer = Buffer.from(data);
  const reader = new ProtobufReader(buffer);
  const fields: RouterWireField[] = [];
  while (!reader.isAtEnd) {
    const start = reader.position;
    const field = reader.nextField()!;
    if (field.fieldNumber > maximum) throw new IOException('Unsupported protobuf field: ' + field.fieldNumber);
    let bytes: Buffer | undefined;
    if (field.wireType === ProtobufWireType.LENGTH_DELIMITED) bytes = reader.readBytes(field);
    else reader.skipField(field);
    fields.push({
      number: field.fieldNumber, raw: buffer.subarray(start, reader.position),
      ...(bytes === undefined ? {} : { bytes }),
    });
  }
  return fields;
}

export function routerField(fields: readonly RouterWireField[], number: number, required = true): RouterWireField | undefined {
  const matches = fields.filter((field) => field.number === number);
  if (matches.length > 1 || (required && matches.length === 0)) {
    throw new IOException('Invalid protobuf field count: ' + number);
  }
  return matches[0];
}

export function routerBytes(field: RouterWireField | undefined): Buffer {
  if (field?.bytes === undefined) throw new IOException('Expected a protobuf byte field');
  return field.bytes;
}

const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

export function routerText(field: RouterWireField | undefined): string {
  try {
    return utf8Decoder.decode(routerBytes(field));
  } catch (error) {
    throw new IOException('Invalid UTF-8 in router request', { cause: error });
  }
}

export function routerUInt(field: RouterWireField | undefined): bigint {
  if (field === undefined) throw new IOException('Missing protobuf integer');
  const reader = new ProtobufReader(field.raw);
  const tag = reader.nextField();
  if (tag === null) throw new IOException('Missing protobuf integer');
  const value = reader.readUInt64(tag);
  if (!reader.isAtEnd) throw new IOException('Invalid protobuf integer');
  return value;
}

export function writeRouterFields(
  fields: readonly RouterWireField[], replacements: ReadonlyMap<RouterWireField, Uint8Array | string>,
): Buffer {
  const writer = new ProtobufWriter();
  for (const field of fields) {
    const replacement = replacements.get(field);
    if (replacement === undefined) writer.writeRaw(field.raw);
    else if (typeof replacement === 'string') writer.writeString(field.number, replacement);
    else writer.writeBytes(field.number, replacement);
  }
  return writer.toBuffer();
}
