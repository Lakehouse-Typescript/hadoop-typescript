import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  decodeApplicationAttemptId, decodePriority, decodeResource, encodeApplicationAttemptId, encodePriority, encodeResource,
  type YarnApplicationAttemptId, type YarnResource,
} from './application-client-protocol.js';
import {
  decodeContainerId, encodeContainerId, YarnContainerState, YarnExecutionType, type YarnContainerId,
} from './scheduling-protocol.js';
import { decodeNodeId, encodeNodeId, type YarnNodeId } from './resource-tracker-protocol.js';

export enum YarnApplicationAttemptState {
  NEW = 1,
  SUBMITTED = 2,
  SCHEDULED = 3,
  ALLOCATED_SAVING = 4,
  ALLOCATED = 5,
  LAUNCHED = 6,
  FAILED = 7,
  RUNNING = 8,
  FINISHING = 9,
  FINISHED = 10,
  KILLED = 11,
}

export interface YarnApplicationAttemptReport {
  readonly attemptId: YarnApplicationAttemptId;
  readonly host: string;
  readonly rpcPort: number;
  readonly trackingUrl: string;
  readonly originalTrackingUrl: string;
  readonly diagnostics: string;
  readonly state: YarnApplicationAttemptState;
  readonly amContainerId?: YarnContainerId;
  readonly startTime: bigint;
  readonly finishTime: bigint;
}

export interface YarnContainerReport {
  readonly containerId: YarnContainerId;
  readonly resource?: YarnResource;
  readonly nodeId?: YarnNodeId;
  readonly priority: number;
  readonly creationTime: bigint;
  readonly finishTime: bigint;
  readonly diagnostics: string;
  readonly logUrl?: string;
  readonly exitStatus: number;
  readonly state: YarnContainerState;
  readonly nodeHttpAddress?: string;
  readonly executionType: YarnExecutionType;
  readonly exposedPorts?: string;
}

export function encodeApplicationAttemptReport(report: YarnApplicationAttemptReport): Buffer {
  const writer = new ProtobufWriter()
    .writeMessage(1, encodeApplicationAttemptId(report.attemptId))
    .writeString(2, report.host).writeInt32(3, report.rpcPort)
    .writeString(4, report.trackingUrl).writeString(5, report.diagnostics)
    .writeEnum(6, report.state).writeString(8, report.originalTrackingUrl)
    .writeInt64(9, report.startTime).writeInt64(10, report.finishTime);
  if (report.amContainerId !== undefined) writer.writeMessage(7, encodeContainerId(report.amContainerId));
  return writer.toBuffer();
}

export function decodeApplicationAttemptReport(bytes: Uint8Array): YarnApplicationAttemptReport {
  const reader = new ProtobufReader(bytes);
  let attemptId: YarnApplicationAttemptId | undefined;
  let amContainerId: YarnContainerId | undefined;
  let host = 'N/A', rpcPort = -1, trackingUrl = 'N/A', originalTrackingUrl = 'N/A', diagnostics = 'N/A';
  let state = YarnApplicationAttemptState.NEW, startTime = 0n, finishTime = 0n;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) attemptId = decodeApplicationAttemptId(reader.readBytes(field));
    else if (field.fieldNumber === 2) host = reader.readString(field);
    else if (field.fieldNumber === 3) rpcPort = reader.readInt32(field);
    else if (field.fieldNumber === 4) trackingUrl = reader.readString(field);
    else if (field.fieldNumber === 5) diagnostics = reader.readString(field);
    else if (field.fieldNumber === 6) state = readEnum(reader.readEnum(field), 1, 11, 'YarnApplicationAttemptStateProto');
    else if (field.fieldNumber === 7) amContainerId = decodeContainerId(reader.readBytes(field));
    else if (field.fieldNumber === 8) originalTrackingUrl = reader.readString(field);
    else if (field.fieldNumber === 9) startTime = reader.readInt64(field);
    else if (field.fieldNumber === 10) finishTime = reader.readInt64(field);
    else reader.skipField(field);
  }
  if (attemptId === undefined) throw new IOException('ApplicationAttemptReportProto is missing application_attempt_id');
  return { attemptId, host, rpcPort, trackingUrl, originalTrackingUrl, diagnostics, state, startTime, finishTime,
    ...(amContainerId === undefined ? {} : { amContainerId }) };
}

export function encodeContainerReport(report: YarnContainerReport): Buffer {
  const writer = new ProtobufWriter().writeMessage(1, encodeContainerId(report.containerId))
    .writeMessage(4, encodePriority(report.priority)).writeInt64(5, report.creationTime)
    .writeInt64(6, report.finishTime).writeString(7, report.diagnostics)
    .writeInt32(9, report.exitStatus).writeEnum(10, report.state).writeEnum(12, report.executionType);
  if (report.resource !== undefined) writer.writeMessage(2, encodeResource(report.resource));
  if (report.nodeId !== undefined) writer.writeMessage(3, encodeNodeId(report.nodeId));
  if (report.logUrl !== undefined) writer.writeString(8, report.logUrl);
  if (report.nodeHttpAddress !== undefined) writer.writeString(11, report.nodeHttpAddress);
  if (report.exposedPorts !== undefined) writer.writeString(13, report.exposedPorts);
  return writer.toBuffer();
}

export function decodeContainerReport(bytes: Uint8Array): YarnContainerReport {
  const reader = new ProtobufReader(bytes);
  let containerId: YarnContainerId | undefined, resource: YarnResource | undefined, nodeId: YarnNodeId | undefined;
  let priority = 0, creationTime = 0n, finishTime = 0n, diagnostics = 'N/A', exitStatus = 0;
  let state = YarnContainerState.NEW, executionType = YarnExecutionType.GUARANTEED;
  let logUrl: string | undefined, nodeHttpAddress: string | undefined, exposedPorts: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) containerId = decodeContainerId(reader.readBytes(field));
    else if (field.fieldNumber === 2) resource = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 3) nodeId = decodeNodeId(reader.readBytes(field));
    else if (field.fieldNumber === 4) priority = decodePriority(reader.readBytes(field));
    else if (field.fieldNumber === 5) creationTime = reader.readInt64(field);
    else if (field.fieldNumber === 6) finishTime = reader.readInt64(field);
    else if (field.fieldNumber === 7) diagnostics = reader.readString(field);
    else if (field.fieldNumber === 8) logUrl = reader.readString(field);
    else if (field.fieldNumber === 9) exitStatus = reader.readInt32(field);
    else if (field.fieldNumber === 10) state = readEnum(reader.readEnum(field), 1, 3, 'ContainerStateProto');
    else if (field.fieldNumber === 11) nodeHttpAddress = reader.readString(field);
    else if (field.fieldNumber === 12) executionType = readEnum(reader.readEnum(field), 1, 2, 'ExecutionTypeProto');
    else if (field.fieldNumber === 13) exposedPorts = reader.readString(field);
    else reader.skipField(field);
  }
  if (containerId === undefined) throw new IOException('ContainerReportProto is missing container_id');
  return { containerId, priority, creationTime, finishTime, diagnostics, exitStatus, state, executionType,
    ...(resource === undefined ? {} : { resource }), ...(nodeId === undefined ? {} : { nodeId }),
    ...(logUrl === undefined ? {} : { logUrl }), ...(nodeHttpAddress === undefined ? {} : { nodeHttpAddress }),
    ...(exposedPorts === undefined ? {} : { exposedPorts }) };
}

export function decodeReportResponse<T>(
  bytes: Uint8Array, decode: (value: Uint8Array) => T,
): T[] {
  const reader = new ProtobufReader(bytes);
  const reports: T[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) reports.push(decode(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return reports;
}

function readEnum(value: number, minimum: number, maximum: number, name: string): number {
  if (value < minimum || value > maximum) throw new IOException('Invalid ' + name + ': ' + value);
  return value;
}
