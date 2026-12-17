import { IOException } from '../../common/io/errors.js';
import { ProtobufReader, ProtobufWriter } from '../../common/io/protobuf.js';

export type HdfsSnapshotDiffType = 'CREATE' | 'MODIFY' | 'DELETE' | 'RENAME';

export interface HdfsSnapshotDiffEntry {
  readonly type: HdfsSnapshotDiffType;
  readonly sourcePath: Buffer;
  readonly targetPath?: Buffer;
}

export interface HdfsSnapshotDiffReport {
  readonly snapshotRoot: string;
  readonly fromSnapshot: string;
  readonly toSnapshot: string;
  readonly entries: readonly HdfsSnapshotDiffEntry[];
}

export interface HdfsSnapshotDiffListingEntry {
  readonly sourcePath: Buffer;
  readonly dirId: bigint;
  readonly fileId: bigint;
  readonly isReference: boolean;
  readonly targetPath?: Buffer;
}

export interface HdfsSnapshotDiffCursor {
  readonly startPath: Buffer;
  readonly index: number;
}

export interface HdfsSnapshotDiffListing {
  readonly modified: readonly HdfsSnapshotDiffListingEntry[];
  readonly created: readonly HdfsSnapshotDiffListingEntry[];
  readonly deleted: readonly HdfsSnapshotDiffListingEntry[];
  readonly isFromEarlier: boolean;
  readonly cursor: HdfsSnapshotDiffCursor;
}

const labels: Readonly<Record<HdfsSnapshotDiffType, string>> = {
  CREATE: '+', MODIFY: 'M', DELETE: '-', RENAME: 'R',
};

export function encodeSnapshotDiffCursor(cursor: HdfsSnapshotDiffCursor): Buffer {
  return new ProtobufWriter().writeBytes(1, cursor.startPath).writeInt32(2, cursor.index).toBuffer();
}

export function decodeSnapshotDiffCursor(data: Uint8Array): HdfsSnapshotDiffCursor {
  const reader = new ProtobufReader(data);
  let startPath: Buffer | undefined;
  let index: number | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) startPath = reader.readBytes(field);
    else if (field.fieldNumber === 2) index = reader.readInt32(field);
    else reader.skipField(field);
  }
  if (startPath === undefined || index === undefined || index < -1) throw new IOException('Invalid snapshot diff cursor');
  return { startPath, index };
}

export function encodeSnapshotDiffReport(report: HdfsSnapshotDiffReport): Buffer {
  const writer = new ProtobufWriter().writeString(1, report.snapshotRoot)
    .writeString(2, report.fromSnapshot).writeString(3, report.toSnapshot);
  for (const entry of report.entries) {
    const value = new ProtobufWriter().writeBytes(1, entry.sourcePath).writeString(2, labels[entry.type]);
    if (entry.type === 'RENAME') value.writeBytes(3, entry.targetPath ?? Buffer.alloc(0));
    writer.writeMessage(4, value);
  }
  return writer.toBuffer();
}

export function decodeSnapshotDiffReportResponse(data: Uint8Array): HdfsSnapshotDiffReport {
  const response = new ProtobufReader(data);
  let report: HdfsSnapshotDiffReport | undefined;
  for (let field = response.nextField(); field !== null; field = response.nextField()) {
    if (field.fieldNumber === 1) report = decodeReport(response.readBytes(field));
    else response.skipField(field);
  }
  if (report === undefined) throw new IOException('Snapshot diff response is missing its report');
  return report;
}

function decodeReport(data: Uint8Array): HdfsSnapshotDiffReport {
  const reader = new ProtobufReader(data);
  let snapshotRoot: string | undefined;
  let fromSnapshot: string | undefined;
  let toSnapshot: string | undefined;
  const entries: HdfsSnapshotDiffEntry[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) snapshotRoot = reader.readString(field);
    else if (field.fieldNumber === 2) fromSnapshot = reader.readString(field);
    else if (field.fieldNumber === 3) toSnapshot = reader.readString(field);
    else if (field.fieldNumber === 4) {
      const entry = decodeReportEntry(reader.readBytes(field));
      if (entry !== undefined) entries.push(entry);
    } else reader.skipField(field);
  }
  if (snapshotRoot === undefined || fromSnapshot === undefined || toSnapshot === undefined) {
    throw new IOException('Snapshot diff report is missing its paths');
  }
  return { snapshotRoot, fromSnapshot, toSnapshot, entries };
}

function decodeReportEntry(data: Uint8Array): HdfsSnapshotDiffEntry | undefined {
  const reader = new ProtobufReader(data);
  let sourcePath: Buffer | undefined;
  let label: string | undefined;
  let targetPath: Buffer | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) sourcePath = reader.readBytes(field);
    else if (field.fieldNumber === 2) label = reader.readString(field);
    else if (field.fieldNumber === 3) targetPath = reader.readBytes(field);
    else reader.skipField(field);
  }
  if (sourcePath === undefined || label === undefined) throw new IOException('Invalid snapshot diff entry');
  const type = (Object.keys(labels) as HdfsSnapshotDiffType[]).find((key) => labels[key] === label);
  if (type === undefined) return undefined;
  return { type, sourcePath, ...(targetPath === undefined ? {} : { targetPath }) };
}

export function encodeSnapshotDiffListing(listing: HdfsSnapshotDiffListing): Buffer {
  const writer = new ProtobufWriter();
  for (const [number, entries] of [[1, listing.modified], [2, listing.created], [3, listing.deleted]] as const) {
    for (const entry of entries) {
      const value = new ProtobufWriter().writeBytes(1, entry.sourcePath).writeUInt64(2, entry.dirId)
        .writeBool(3, entry.isReference).writeUInt64(5, entry.fileId);
      if (entry.targetPath !== undefined) value.writeBytes(4, entry.targetPath);
      writer.writeMessage(number, value);
    }
  }
  return writer.writeBool(4, listing.isFromEarlier).writeMessage(5, encodeSnapshotDiffCursor(listing.cursor)).toBuffer();
}

export function decodeSnapshotDiffListingResponse(data: Uint8Array): HdfsSnapshotDiffListing {
  const reader = new ProtobufReader(data);
  let listing: HdfsSnapshotDiffListing | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) listing = decodeListing(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (listing === undefined) throw new IOException('Snapshot diff response is missing its listing');
  return listing;
}

function decodeListing(data: Uint8Array): HdfsSnapshotDiffListing {
  const reader = new ProtobufReader(data);
  const modified: HdfsSnapshotDiffListingEntry[] = [];
  const created: HdfsSnapshotDiffListingEntry[] = [];
  const deleted: HdfsSnapshotDiffListingEntry[] = [];
  let isFromEarlier: boolean | undefined;
  let cursor: HdfsSnapshotDiffCursor = { startPath: Buffer.alloc(0), index: -1 };
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) modified.push(decodeListingEntry(reader.readBytes(field)));
    else if (field.fieldNumber === 2) created.push(decodeListingEntry(reader.readBytes(field)));
    else if (field.fieldNumber === 3) deleted.push(decodeListingEntry(reader.readBytes(field)));
    else if (field.fieldNumber === 4) isFromEarlier = reader.readBool(field);
    else if (field.fieldNumber === 5) cursor = decodeSnapshotDiffCursor(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (isFromEarlier === undefined) throw new IOException('Snapshot diff listing is missing its direction');
  return { modified, created, deleted, isFromEarlier, cursor };
}

function decodeListingEntry(data: Uint8Array): HdfsSnapshotDiffListingEntry {
  const reader = new ProtobufReader(data);
  let sourcePath: Buffer | undefined;
  let dirId: bigint | undefined;
  let fileId = 0n;
  let isReference: boolean | undefined;
  let targetPath: Buffer | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) sourcePath = reader.readBytes(field);
    else if (field.fieldNumber === 2) dirId = reader.readUInt64(field);
    else if (field.fieldNumber === 3) isReference = reader.readBool(field);
    else if (field.fieldNumber === 4) targetPath = reader.readBytes(field);
    else if (field.fieldNumber === 5) fileId = reader.readUInt64(field);
    else reader.skipField(field);
  }
  if (sourcePath === undefined || dirId === undefined || isReference === undefined) {
    throw new IOException('Invalid snapshot diff listing entry');
  }
  return { sourcePath, dirId, fileId, isReference, ...(targetPath === undefined ? {} : { targetPath }) };
}
