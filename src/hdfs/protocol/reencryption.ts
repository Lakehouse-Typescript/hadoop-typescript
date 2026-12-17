import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';

export enum HdfsReencryptAction {
  CANCEL = 1,
  START = 2,
}

export enum HdfsReencryptionState {
  SUBMITTED = 1,
  PROCESSING = 2,
  COMPLETED = 3,
}

export interface HdfsZoneReencryptionInfo {
  readonly ezKeyVersionName: string;
  readonly submissionTime: bigint;
  readonly canceled: boolean;
  readonly numReencrypted: bigint;
  readonly numFailures: bigint;
  readonly completionTime?: bigint;
  readonly lastFile?: string;
}

export interface HdfsZoneReencryptionStatus extends HdfsZoneReencryptionInfo {
  readonly id: bigint;
  readonly path: string;
  readonly state: HdfsReencryptionState;
}

export function encodeHdfsZoneReencryptionInfo(info: HdfsZoneReencryptionInfo): Buffer {
  const writer = new ProtobufWriter().writeString(1, info.ezKeyVersionName).writeUInt64(2, info.submissionTime)
    .writeBool(3, info.canceled).writeInt64(4, info.numReencrypted).writeInt64(5, info.numFailures);
  if (info.completionTime !== undefined) writer.writeUInt64(6, info.completionTime);
  if (info.lastFile !== undefined) writer.writeString(7, info.lastFile);
  return writer.toBuffer();
}

export function decodeHdfsZoneReencryptionInfo(data: Uint8Array): HdfsZoneReencryptionInfo {
  const reader = new ProtobufReader(data);
  let ezKeyVersionName: string | undefined;
  let submissionTime: bigint | undefined;
  let canceled: boolean | undefined;
  let numReencrypted: bigint | undefined;
  let numFailures: bigint | undefined;
  let completionTime: bigint | undefined;
  let lastFile: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) ezKeyVersionName = reader.readString(field);
    else if (field.fieldNumber === 2) submissionTime = reader.readUInt64(field);
    else if (field.fieldNumber === 3) canceled = reader.readBool(field);
    else if (field.fieldNumber === 4) numReencrypted = reader.readInt64(field);
    else if (field.fieldNumber === 5) numFailures = reader.readInt64(field);
    else if (field.fieldNumber === 6) completionTime = reader.readUInt64(field);
    else if (field.fieldNumber === 7) lastFile = reader.readString(field);
    else reader.skipField(field);
  }
  if (ezKeyVersionName === undefined || ezKeyVersionName.length === 0 || submissionTime === undefined
    || canceled === undefined || numReencrypted === undefined || numReencrypted < 0n
    || numFailures === undefined || numFailures < 0n) throw new IOException('Invalid HDFS re-encryption information');
  return { ezKeyVersionName, submissionTime, canceled, numReencrypted, numFailures,
    ...(completionTime === undefined ? {} : { completionTime }), ...(lastFile === undefined ? {} : { lastFile }) };
}

export function encodeHdfsZoneReencryptionStatus(status: HdfsZoneReencryptionStatus): Buffer {
  const writer = new ProtobufWriter().writeInt64(1, status.id).writeString(2, status.path).writeEnum(3, status.state)
    .writeString(4, status.ezKeyVersionName).writeInt64(5, status.submissionTime).writeBool(6, status.canceled)
    .writeInt64(7, status.numReencrypted).writeInt64(8, status.numFailures);
  if (status.completionTime !== undefined) writer.writeInt64(9, status.completionTime);
  if (status.lastFile !== undefined) writer.writeString(10, status.lastFile);
  return writer.toBuffer();
}

export function decodeHdfsZoneReencryptionStatus(data: Uint8Array): HdfsZoneReencryptionStatus {
  const reader = new ProtobufReader(data);
  let id: bigint | undefined;
  let path: string | undefined;
  let state: number | undefined;
  let ezKeyVersionName: string | undefined;
  let submissionTime: bigint | undefined;
  let canceled: boolean | undefined;
  let numReencrypted: bigint | undefined;
  let numFailures: bigint | undefined;
  let completionTime: bigint | undefined;
  let lastFile: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) id = reader.readInt64(field);
    else if (field.fieldNumber === 2) path = reader.readString(field);
    else if (field.fieldNumber === 3) state = reader.readEnum(field);
    else if (field.fieldNumber === 4) ezKeyVersionName = reader.readString(field);
    else if (field.fieldNumber === 5) submissionTime = reader.readInt64(field);
    else if (field.fieldNumber === 6) canceled = reader.readBool(field);
    else if (field.fieldNumber === 7) numReencrypted = reader.readInt64(field);
    else if (field.fieldNumber === 8) numFailures = reader.readInt64(field);
    else if (field.fieldNumber === 9) completionTime = reader.readInt64(field);
    else if (field.fieldNumber === 10) lastFile = reader.readString(field);
    else reader.skipField(field);
  }
  if (id === undefined || path === undefined || state === undefined || ![1, 2, 3].includes(state)
    || ezKeyVersionName === undefined || submissionTime === undefined || canceled === undefined
    || numReencrypted === undefined || numFailures === undefined) throw new IOException('Invalid HDFS re-encryption status');
  return { id, path, state: state as HdfsReencryptionState, ezKeyVersionName, submissionTime, canceled,
    numReencrypted, numFailures, ...(completionTime === undefined ? {} : { completionTime }),
    ...(lastFile === undefined ? {} : { lastFile }) };
}
