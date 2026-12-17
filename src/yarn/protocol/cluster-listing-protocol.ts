import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  decodeApplicationReport, decodeResource, encodeApplicationReport, encodeResource,
  YarnApplicationState, type YarnApplicationReport, type YarnResource,
} from './application-client-protocol.js';
import {
  decodeNodeId, decodeYarnResourceUtilization, encodeNodeId, encodeYarnResourceUtilization,
  YarnNodeState, type YarnNodeId, type YarnResourceUtilization,
} from './resource-tracker-protocol.js';
import { decodeYarnNodeAttribute, encodeYarnNodeAttribute, type YarnNodeAttribute } from './node-attribute-record.js';
export { decodeYarnNodeAttribute, encodeYarnNodeAttribute, type YarnNodeAttribute } from './node-attribute-record.js';

export enum YarnApplicationsRequestScope {
  ALL = 0,
  VIEWABLE = 1,
  OWN = 2,
}

export interface YarnTimeRange {
  readonly begin?: bigint;
  readonly end?: bigint;
}

export interface YarnApplicationsRequest {
  readonly applicationTypes?: readonly string[];
  readonly applicationStates?: readonly YarnApplicationState[];
  readonly users?: readonly string[];
  readonly queues?: readonly string[];
  readonly limit?: bigint;
  readonly startRange?: YarnTimeRange;
  readonly finishRange?: YarnTimeRange;
  readonly applicationTags?: readonly string[];
  readonly scope?: YarnApplicationsRequestScope;
  readonly name?: string;
}

export enum YarnNodeUpdateType {
  USABLE = 0,
  UNUSABLE = 1,
  DECOMMISSIONING = 2,
}

export interface YarnNodeReport {
  readonly nodeId: YarnNodeId;
  readonly httpAddress?: string;
  readonly rackName?: string;
  readonly used?: YarnResource;
  readonly capability?: YarnResource;
  readonly numContainers: number;
  readonly state?: YarnNodeState;
  readonly healthReport: string;
  readonly lastHealthReportTime: bigint;
  readonly nodeLabels: readonly string[];
  readonly containersUtilization?: YarnResourceUtilization;
  readonly nodeUtilization?: YarnResourceUtilization;
  readonly decommissioningTimeout?: number;
  readonly nodeUpdateType?: YarnNodeUpdateType;
  readonly nodeAttributes: readonly YarnNodeAttribute[];
}

export function encodeYarnApplicationsRequest(request: YarnApplicationsRequest): Buffer {
  validateRange(request.startRange);
  validateRange(request.finishRange);
  const writer = new ProtobufWriter();
  for (const value of request.applicationTypes ?? []) writer.writeString(1, value);
  for (const value of request.applicationStates ?? []) writer.writeEnum(2, value);
  for (const value of request.users ?? []) writer.writeString(3, value);
  for (const value of request.queues ?? []) writer.writeString(4, value);
  if (request.limit !== undefined) writer.writeInt64(5, request.limit);
  if (request.startRange?.begin !== undefined) writer.writeInt64(6, request.startRange.begin);
  if (request.startRange?.end !== undefined) writer.writeInt64(7, request.startRange.end);
  if (request.finishRange?.begin !== undefined) writer.writeInt64(8, request.finishRange.begin);
  if (request.finishRange?.end !== undefined) writer.writeInt64(9, request.finishRange.end);
  for (const value of request.applicationTags ?? []) writer.writeString(10, value);
  if (request.scope !== undefined) writer.writeEnum(11, request.scope);
  if (request.name !== undefined) writer.writeString(12, request.name);
  return writer.toBuffer();
}

export function decodeYarnApplicationsRequest(bytes: Uint8Array): YarnApplicationsRequest {
  const reader = new ProtobufReader(bytes);
  const applicationTypes: string[] = [], applicationStates: YarnApplicationState[] = [];
  const users: string[] = [], queues: string[] = [], applicationTags: string[] = [];
  let limit: bigint | undefined, startBegin: bigint | undefined, startEnd: bigint | undefined;
  let finishBegin: bigint | undefined, finishEnd: bigint | undefined;
  let scope: YarnApplicationsRequestScope | undefined, name: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) applicationTypes.push(reader.readString(field));
    else if (field.fieldNumber === 2) applicationStates.push(readEnum(reader.readEnum(field), 1, 8, 'YarnApplicationState'));
    else if (field.fieldNumber === 3) users.push(reader.readString(field));
    else if (field.fieldNumber === 4) queues.push(reader.readString(field));
    else if (field.fieldNumber === 5) limit = reader.readInt64(field);
    else if (field.fieldNumber === 6) startBegin = reader.readInt64(field);
    else if (field.fieldNumber === 7) startEnd = reader.readInt64(field);
    else if (field.fieldNumber === 8) finishBegin = reader.readInt64(field);
    else if (field.fieldNumber === 9) finishEnd = reader.readInt64(field);
    else if (field.fieldNumber === 10) applicationTags.push(reader.readString(field));
    else if (field.fieldNumber === 11) scope = readEnum(reader.readEnum(field), 0, 2, 'ApplicationsRequestScope');
    else if (field.fieldNumber === 12) name = reader.readString(field);
    else reader.skipField(field);
  }
  const startRange = timeRange(startBegin, startEnd), finishRange = timeRange(finishBegin, finishEnd);
  validateRange(startRange);
  validateRange(finishRange);
  return {
    applicationTypes, applicationStates, users, queues, applicationTags,
    ...(limit === undefined ? {} : { limit }), ...(scope === undefined ? {} : { scope }),
    ...(name === undefined ? {} : { name }),
    ...(startRange === undefined ? {} : { startRange }), ...(finishRange === undefined ? {} : { finishRange }),
  };
}

export function encodeYarnClusterNodesRequest(states: readonly YarnNodeState[] = []): Buffer {
  const writer = new ProtobufWriter();
  for (const state of states) writer.writeEnum(1, state);
  return writer.toBuffer();
}

export function decodeYarnClusterNodesRequest(bytes: Uint8Array): YarnNodeState[] {
  const reader = new ProtobufReader(bytes), states: YarnNodeState[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) states.push(readEnum(reader.readEnum(field), 1, 8, 'NodeState'));
    else reader.skipField(field);
  }
  return states;
}

export function encodeYarnNodeReport(report: YarnNodeReport): Buffer {
  const writer = new ProtobufWriter().writeMessage(1, encodeNodeId(report.nodeId))
    .writeInt32(6, report.numContainers).writeString(8, report.healthReport)
    .writeInt64(9, report.lastHealthReportTime);
  if (report.httpAddress !== undefined) writer.writeString(2, report.httpAddress);
  if (report.rackName !== undefined) writer.writeString(3, report.rackName);
  if (report.used !== undefined) writer.writeMessage(4, encodeResource(report.used));
  if (report.capability !== undefined) writer.writeMessage(5, encodeResource(report.capability));
  if (report.state !== undefined) writer.writeEnum(7, report.state);
  for (const label of report.nodeLabels) writer.writeString(10, label);
  if (report.containersUtilization !== undefined) writer.writeMessage(11, encodeYarnResourceUtilization(report.containersUtilization));
  if (report.nodeUtilization !== undefined) writer.writeMessage(12, encodeYarnResourceUtilization(report.nodeUtilization));
  if (report.decommissioningTimeout !== undefined) writer.writeUInt32(13, report.decommissioningTimeout >>> 0);
  if (report.nodeUpdateType !== undefined) writer.writeEnum(14, report.nodeUpdateType);
  for (const attribute of report.nodeAttributes) {
    writer.writeMessage(15, encodeYarnNodeAttribute(attribute));
  }
  return writer.toBuffer();
}

export function decodeYarnNodeReport(bytes: Uint8Array): YarnNodeReport {
  const reader = new ProtobufReader(bytes);
  let nodeId: YarnNodeId | undefined, httpAddress: string | undefined, rackName: string | undefined;
  let used: YarnResource | undefined, capability: YarnResource | undefined;
  let numContainers = 0, state: YarnNodeState | undefined, healthReport = '', lastHealthReportTime = 0n;
  const nodeLabels: string[] = [], nodeAttributes: YarnNodeAttribute[] = [];
  let containersUtilization: YarnResourceUtilization | undefined, nodeUtilization: YarnResourceUtilization | undefined;
  let decommissioningTimeout: number | undefined, nodeUpdateType: YarnNodeUpdateType | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) nodeId = decodeNodeId(reader.readBytes(field));
    else if (field.fieldNumber === 2) httpAddress = reader.readString(field);
    else if (field.fieldNumber === 3) rackName = reader.readString(field);
    else if (field.fieldNumber === 4) used = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 5) capability = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 6) numContainers = reader.readInt32(field);
    else if (field.fieldNumber === 7) state = readEnum(reader.readEnum(field), 1, 8, 'NodeState');
    else if (field.fieldNumber === 8) healthReport = reader.readString(field);
    else if (field.fieldNumber === 9) lastHealthReportTime = reader.readInt64(field);
    else if (field.fieldNumber === 10) nodeLabels.push(reader.readString(field));
    else if (field.fieldNumber === 11) containersUtilization = decodeYarnResourceUtilization(reader.readBytes(field));
    else if (field.fieldNumber === 12) nodeUtilization = decodeYarnResourceUtilization(reader.readBytes(field));
    else if (field.fieldNumber === 13) decommissioningTimeout = reader.readUInt32(field) | 0;
    else if (field.fieldNumber === 14) nodeUpdateType = readEnum(reader.readEnum(field), 0, 2, 'NodeUpdateType');
    else if (field.fieldNumber === 15) nodeAttributes.push(decodeYarnNodeAttribute(reader.readBytes(field)));
    else reader.skipField(field);
  }
  if (nodeId === undefined) throw new IOException('NodeReportProto is missing nodeId');
  return {
    nodeId, numContainers, healthReport, lastHealthReportTime, nodeLabels, nodeAttributes,
    ...(httpAddress === undefined ? {} : { httpAddress }), ...(rackName === undefined ? {} : { rackName }),
    ...(used === undefined ? {} : { used }), ...(capability === undefined ? {} : { capability }),
    ...(state === undefined ? {} : { state }),
    ...(containersUtilization === undefined ? {} : { containersUtilization }),
    ...(nodeUtilization === undefined ? {} : { nodeUtilization }),
    ...(decommissioningTimeout === undefined ? {} : { decommissioningTimeout }),
    ...(nodeUpdateType === undefined ? {} : { nodeUpdateType }),
  };
}

export function decodeYarnApplicationsResponse(bytes: Uint8Array): YarnApplicationReport[] {
  return decodeList(bytes, decodeApplicationReport);
}

export function decodeYarnClusterNodesResponse(bytes: Uint8Array): YarnNodeReport[] {
  return decodeList(bytes, decodeYarnNodeReport);
}

export function encodeYarnApplicationsResponse(reports: readonly YarnApplicationReport[]): Buffer {
  return encodeList(reports, encodeApplicationReport);
}

export function encodeYarnClusterNodesResponse(reports: readonly YarnNodeReport[]): Buffer {
  return encodeList(reports, encodeYarnNodeReport);
}

function decodeList<T>(bytes: Uint8Array, decode: (value: Uint8Array) => T): T[] {
  const reader = new ProtobufReader(bytes), values: T[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) values.push(decode(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return values;
}

function encodeList<T>(values: readonly T[], encode: (value: T) => Buffer): Buffer {
  const writer = new ProtobufWriter();
  for (const value of values) writer.writeMessage(1, encode(value));
  return writer.toBuffer();
}

function timeRange(begin: bigint | undefined, end: bigint | undefined): YarnTimeRange | undefined {
  return begin === undefined && end === undefined ? undefined
    : { ...(begin === undefined ? {} : { begin }), ...(end === undefined ? {} : { end }) };
}

function validateRange(range: YarnTimeRange | undefined): void {
  if (range !== undefined && (range.begin ?? 0n) > (range.end ?? 0x7fff_ffff_ffff_ffffn)) {
    throw new IOException('The beginning of a YARN application time range must precede its end');
  }
}

function readEnum<T extends number>(value: number, minimum: number, maximum: number, name: string): T {
  if (value < minimum || value > maximum) throw new IOException('Invalid ' + name + ': ' + value);
  return value as T;
}

