import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  decodeResource,
  encodeResource,
  type YarnResource,
} from './application-client-protocol.js';
import { decodeContainerId, encodeContainerId, type YarnContainerId } from './scheduling-protocol.js';
import {
  decodeNodeLabelsProto,
  encodeNodeLabelsProto,
  type YarnNodeLabel,
} from './node-label-record.js';
import { decodeYarnNodeAttributes, encodeYarnNodeAttributes, type YarnNodeAttribute } from './node-attribute-record.js';

export const RESOURCE_TRACKER_PROTOCOL_NAME = 'org.apache.hadoop.yarn.server.api.ResourceTrackerPB';
export const RESOURCE_TRACKER_PROTOCOL_VERSION = 1n;
export const YARN_PROTOCOL_VERSION = '3.5.0';

export enum YarnNodeAction {
  NORMAL = 0,
  RESYNC = 1,
  SHUTDOWN = 2,
}

export enum YarnNodeState {
  NEW = 1,
  RUNNING = 2,
  UNHEALTHY = 3,
  DECOMMISSIONED = 4,
  LOST = 5,
  REBOOTED = 6,
  DECOMMISSIONING = 7,
  SHUTDOWN = 8,
}

export interface YarnNodeId {
  readonly host: string;
  readonly port: number;
}

export interface YarnMasterKey {
  readonly keyId: number;
  readonly bytes: Uint8Array;
}

export interface YarnResourceUtilization {
  readonly physicalMemoryMb: number;
  readonly virtualMemoryMb: number;
  readonly cpu: number;
  readonly customResources?: ReadonlyMap<string, number>;
}

export interface YarnNodeUtilizationReport {
  readonly containersUtilization?: YarnResourceUtilization;
  readonly nodeUtilization?: YarnResourceUtilization;
}

export interface YarnNodeStatus {
  readonly nodeId: YarnNodeId;
  readonly responseId: number;
  readonly healthy: boolean;
  readonly healthReport?: string;
  readonly lastHealthReportTime?: bigint;
  readonly containersStatuses?: readonly Uint8Array[];
  readonly containersUtilization?: YarnResourceUtilization;
  readonly nodeUtilization?: YarnResourceUtilization;
  readonly lastKnownContainerTokenMasterKey?: YarnMasterKey;
  readonly lastKnownNmTokenMasterKey?: YarnMasterKey;
  readonly nodeLabels?: readonly YarnNodeLabel[];
  readonly nodeAttributes?: readonly YarnNodeAttribute[];
}

export interface YarnNodeRegistration {
  readonly nodeId: YarnNodeId;
  readonly httpPort: number;
  readonly resource: YarnResource;
  readonly physicalResource?: YarnResource;
  readonly version?: string;
  readonly nodeLabels?: readonly YarnNodeLabel[];
  readonly nodeAttributes?: readonly YarnNodeAttribute[];
  readonly nodeStatus?: YarnNodeStatus;
}

export interface YarnNodeRegistrationResponse {
  readonly action: YarnNodeAction;
  readonly rmIdentifier?: bigint;
  readonly rmVersion?: string;
  readonly diagnosticsMessage?: string;
  readonly resource?: YarnResource;
  readonly containerTokenMasterKey?: YarnMasterKey;
  readonly nmTokenMasterKey?: YarnMasterKey;
  readonly areNodeLabelsAcceptedByRM?: boolean;
  readonly areNodeAttributesAcceptedByRM?: boolean;
}

export interface YarnNodeHeartbeatResponse {
  readonly action: YarnNodeAction;
  readonly responseId?: number;
  readonly containersToCleanup?: readonly YarnContainerId[];
  readonly resource?: YarnResource;
  readonly nextHeartbeatIntervalMs?: bigint;
  readonly diagnosticsMessage?: string;
  readonly containerTokenMasterKey?: YarnMasterKey;
  readonly nmTokenMasterKey?: YarnMasterKey;
  readonly areNodeLabelsAcceptedByRM?: boolean;
  readonly areNodeAttributesAcceptedByRM?: boolean;
}

export function encodeNodeId(nodeId: YarnNodeId): Buffer {
  return new ProtobufWriter().writeString(1, nodeId.host).writeInt32(2, nodeId.port).toBuffer();
}

export function encodeYarnResourceUtilization(utilization: YarnResourceUtilization): Buffer {
  const value = validateYarnResourceUtilization(utilization);
  const writer = new ProtobufWriter()
    .writeInt32(1, value.physicalMemoryMb)
    .writeInt32(2, value.virtualMemoryMb)
    .writeFloat(3, value.cpu);
  for (const [key, customResource] of value.customResources ?? []) {
    writer.writeMessage(4, new ProtobufWriter().writeString(1, key).writeFloat(2, customResource).toBuffer());
  }
  return writer.toBuffer();
}

export function decodeYarnResourceUtilization(bytes: Uint8Array): YarnResourceUtilization {
  const reader = new ProtobufReader(bytes);
  let physicalMemoryMb = 0;
  let virtualMemoryMb = 0;
  let cpu = 0;
  const customResources = new Map<string, number>();
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) physicalMemoryMb = reader.readInt32(field);
    else if (field.fieldNumber === 2) virtualMemoryMb = reader.readInt32(field);
    else if (field.fieldNumber === 3) cpu = reader.readFloat(field);
    else if (field.fieldNumber === 4) {
      const entry = reader.readMessage(field);
      let key: string | undefined;
      let value: number | undefined;
      for (let item = entry.nextField(); item !== null; item = entry.nextField()) {
        if (item.fieldNumber === 1) key = entry.readString(item);
        else if (item.fieldNumber === 2) value = entry.readFloat(item);
        else entry.skipField(item);
      }
      if (key === undefined || value === undefined) {
        throw new IOException('StringFloatMapProto is missing a key or value');
      }
      customResources.set(key, value);
    } else reader.skipField(field);
  }
  return validateYarnResourceUtilization({ physicalMemoryMb, virtualMemoryMb, cpu, customResources });
}

export function validateYarnResourceUtilization(utilization: YarnResourceUtilization): YarnResourceUtilization {
  if (!Number.isInteger(utilization.physicalMemoryMb)
    || utilization.physicalMemoryMb < 0 || utilization.physicalMemoryMb > 0x7fffffff) {
    throw new IOException('Resource utilization physical memory must be a non-negative int32 number of MB');
  }
  if (!Number.isInteger(utilization.virtualMemoryMb)
    || utilization.virtualMemoryMb < 0 || utilization.virtualMemoryMb > 0x7fffffff) {
    throw new IOException('Resource utilization virtual memory must be a non-negative int32 number of MB');
  }
  if (!Number.isFinite(utilization.cpu) || utilization.cpu < 0 || !Number.isFinite(Math.fround(utilization.cpu))) {
    throw new IOException('Resource utilization CPU must be a finite non-negative float');
  }
  const customResources = new Map<string, number>();
  for (const [key, value] of utilization.customResources ?? []) {
    if (key.length === 0) throw new IOException('Resource utilization custom resource name must not be empty');
    if (!Number.isFinite(value) || value < 0 || !Number.isFinite(Math.fround(value))) {
      throw new IOException(`Resource utilization for custom resource ${key} must be a finite non-negative float`);
    }
    customResources.set(key, value);
  }
  return {
    physicalMemoryMb: utilization.physicalMemoryMb,
    virtualMemoryMb: utilization.virtualMemoryMb,
    cpu: utilization.cpu,
    ...(customResources.size === 0 ? {} : { customResources }),
  };
}

export function decodeNodeId(bytes: Uint8Array): YarnNodeId {
  const reader = new ProtobufReader(bytes);
  let host: string | undefined;
  let port: number | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) host = reader.readString(field);
    else if (field.fieldNumber === 2) port = reader.readInt32(field);
    else reader.skipField(field);
  }
  if (host === undefined || port === undefined) throw new IOException('NodeIdProto is missing host or port');
  validateNodeId({ host, port });
  return { host, port };
}

export function encodeNodeRegistration(registration: YarnNodeRegistration): Buffer {
  const writer = new ProtobufWriter()
    .writeMessage(1, encodeNodeId(registration.nodeId))
    .writeInt32(3, registration.httpPort)
    .writeMessage(4, encodeResource(registration.resource));
  writer.writeString(5, registration.version ?? YARN_PROTOCOL_VERSION);
  if (registration.physicalResource !== undefined) writer.writeMessage(9, encodeResource(registration.physicalResource));
  if (registration.nodeLabels !== undefined) writer.writeMessage(8, encodeNodeLabelsProto(registration.nodeLabels));
  if (registration.nodeAttributes !== undefined) writer.writeMessage(11, encodeYarnNodeAttributes(registration.nodeAttributes));
  if (registration.nodeStatus !== undefined) writer.writeMessage(12, encodeNodeStatus(registration.nodeStatus));
  return writer.toBuffer();
}

export function decodeNodeRegistration(bytes: Uint8Array): YarnNodeRegistration & { readonly healthy?: boolean } {
  const reader = new ProtobufReader(bytes);
  let nodeId: YarnNodeId | undefined;
  let httpPort: number | undefined;
  let resource: YarnResource | undefined;
  let physicalResource: YarnResource | undefined;
  let version: string | undefined;
  let healthy: boolean | undefined;
  let nodeLabels: YarnNodeLabel[] | undefined;
  let nodeAttributes: YarnNodeAttribute[] | undefined;
  let nodeStatus: YarnNodeStatus | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) nodeId = decodeNodeId(reader.readBytes(field));
    else if (field.fieldNumber === 3) httpPort = reader.readInt32(field);
    else if (field.fieldNumber === 4) resource = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 5) version = reader.readString(field);
    else if (field.fieldNumber === 8) nodeLabels = decodeNodeLabelsProto(reader.readBytes(field));
    else if (field.fieldNumber === 9) physicalResource = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 11) nodeAttributes = decodeYarnNodeAttributes(reader.readBytes(field));
    else if (field.fieldNumber === 12) {
      nodeStatus = decodeNodeStatus(reader.readBytes(field));
      healthy = nodeStatus.healthy;
    }
    else reader.skipField(field);
  }
  if (nodeId === undefined || httpPort === undefined || resource === undefined) {
    throw new IOException('RegisterNodeManagerRequestProto is missing node_id, http_port, or resource');
  }
  validatePort(httpPort, 'NodeManager HTTP port');
  if (nodeStatus !== undefined
    && (nodeStatus.nodeId.host !== nodeId.host || nodeStatus.nodeId.port !== nodeId.port)) {
    throw new IOException('RegisterNodeManagerRequestProto node_status refers to another NodeManager');
  }
  return {
    nodeId,
    httpPort,
    resource,
    ...(physicalResource === undefined ? {} : { physicalResource }),
    ...(version === undefined ? {} : { version }),
    ...(healthy === undefined ? {} : { healthy }),
    ...(nodeLabels === undefined ? {} : { nodeLabels }),
    ...(nodeAttributes === undefined ? {} : { nodeAttributes }),
    ...(nodeStatus === undefined ? {} : { nodeStatus }),
  };
}

export function encodeNodeRegistrationResponse(response: YarnNodeRegistrationResponse): Buffer {
  const writer = new ProtobufWriter().writeEnum(3, response.action);
  if (response.containerTokenMasterKey !== undefined) {
    writer.writeMessage(1, encodeMasterKey(response.containerTokenMasterKey));
  }
  if (response.nmTokenMasterKey !== undefined) {
    writer.writeMessage(2, encodeMasterKey(response.nmTokenMasterKey));
  }
  if (response.rmIdentifier !== undefined) writer.writeInt64(4, response.rmIdentifier);
  if (response.diagnosticsMessage !== undefined) writer.writeString(5, response.diagnosticsMessage);
  if (response.rmVersion !== undefined) writer.writeString(6, response.rmVersion);
  if (response.areNodeLabelsAcceptedByRM !== undefined) {
    writer.writeBool(7, response.areNodeLabelsAcceptedByRM);
  }
  if (response.resource !== undefined) writer.writeMessage(8, encodeResource(response.resource));
  if (response.areNodeAttributesAcceptedByRM !== undefined) writer.writeBool(9, response.areNodeAttributesAcceptedByRM);
  return writer.toBuffer();
}

export function decodeNodeRegistrationResponse(bytes: Uint8Array): YarnNodeRegistrationResponse {
  const reader = new ProtobufReader(bytes);
  let action = YarnNodeAction.NORMAL;
  let rmIdentifier: bigint | undefined;
  let diagnosticsMessage: string | undefined;
  let rmVersion: string | undefined;
  let resource: YarnResource | undefined;
  let containerTokenMasterKey: YarnMasterKey | undefined;
  let nmTokenMasterKey: YarnMasterKey | undefined;
  let areNodeLabelsAcceptedByRM: boolean | undefined;
  let areNodeAttributesAcceptedByRM: boolean | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) containerTokenMasterKey = decodeMasterKey(reader.readBytes(field));
    else if (field.fieldNumber === 2) nmTokenMasterKey = decodeMasterKey(reader.readBytes(field));
    else if (field.fieldNumber === 3) action = reader.readEnum(field) as YarnNodeAction;
    else if (field.fieldNumber === 4) rmIdentifier = reader.readInt64(field);
    else if (field.fieldNumber === 5) diagnosticsMessage = reader.readString(field);
    else if (field.fieldNumber === 6) rmVersion = reader.readString(field);
    else if (field.fieldNumber === 7) areNodeLabelsAcceptedByRM = reader.readBool(field);
    else if (field.fieldNumber === 8) resource = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 9) areNodeAttributesAcceptedByRM = reader.readBool(field);
    else reader.skipField(field);
  }
  return {
    action,
    ...(rmIdentifier === undefined ? {} : { rmIdentifier }),
    ...(diagnosticsMessage === undefined ? {} : { diagnosticsMessage }),
    ...(rmVersion === undefined ? {} : { rmVersion }),
    ...(resource === undefined ? {} : { resource }),
    ...(containerTokenMasterKey === undefined ? {} : { containerTokenMasterKey }),
    ...(nmTokenMasterKey === undefined ? {} : { nmTokenMasterKey }),
    ...(areNodeLabelsAcceptedByRM === undefined ? {} : { areNodeLabelsAcceptedByRM }),
    ...(areNodeAttributesAcceptedByRM === undefined ? {} : { areNodeAttributesAcceptedByRM }),
  };
}

export function encodeNodeHeartbeat(status: YarnNodeStatus): Buffer {
  const request = new ProtobufWriter().writeMessage(1, encodeNodeStatus(status));
  if (status.lastKnownContainerTokenMasterKey !== undefined) {
    request.writeMessage(2, encodeMasterKey(status.lastKnownContainerTokenMasterKey));
  }
  if (status.lastKnownNmTokenMasterKey !== undefined) {
    request.writeMessage(3, encodeMasterKey(status.lastKnownNmTokenMasterKey));
  }
  if (status.nodeLabels !== undefined) request.writeMessage(4, encodeNodeLabelsProto(status.nodeLabels));
  if (status.nodeAttributes !== undefined) request.writeMessage(7, encodeYarnNodeAttributes(status.nodeAttributes));
  return request.toBuffer();
}

export function decodeNodeHeartbeat(bytes: Uint8Array): YarnNodeStatus {
  const reader = new ProtobufReader(bytes);
  let nodeStatus: YarnNodeStatus | undefined;
  let lastKnownContainerTokenMasterKey: YarnMasterKey | undefined;
  let lastKnownNmTokenMasterKey: YarnMasterKey | undefined;
  let nodeLabels: YarnNodeLabel[] | undefined;
  let nodeAttributes: YarnNodeAttribute[] | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) nodeStatus = decodeNodeStatus(reader.readBytes(field));
    else if (field.fieldNumber === 2) lastKnownContainerTokenMasterKey = decodeMasterKey(reader.readBytes(field));
    else if (field.fieldNumber === 3) lastKnownNmTokenMasterKey = decodeMasterKey(reader.readBytes(field));
    else if (field.fieldNumber === 4) nodeLabels = decodeNodeLabelsProto(reader.readBytes(field));
    else if (field.fieldNumber === 7) nodeAttributes = decodeYarnNodeAttributes(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (nodeStatus === undefined) throw new IOException('NodeHeartbeatRequestProto is missing node_status');
  return {
    ...nodeStatus,
    ...(lastKnownContainerTokenMasterKey === undefined ? {} : { lastKnownContainerTokenMasterKey }),
    ...(lastKnownNmTokenMasterKey === undefined ? {} : { lastKnownNmTokenMasterKey }),
    ...(nodeLabels === undefined ? {} : { nodeLabels }),
    ...(nodeAttributes === undefined ? {} : { nodeAttributes }),
  };
}

export function encodeNodeHeartbeatResponse(response: YarnNodeHeartbeatResponse): Buffer {
  const writer = new ProtobufWriter();
  if (response.responseId !== undefined) writer.writeInt32(1, response.responseId);
  if (response.containerTokenMasterKey !== undefined) {
    writer.writeMessage(2, encodeMasterKey(response.containerTokenMasterKey));
  }
  if (response.nmTokenMasterKey !== undefined) {
    writer.writeMessage(3, encodeMasterKey(response.nmTokenMasterKey));
  }
  writer.writeEnum(4, response.action);
  for (const containerId of response.containersToCleanup ?? []) {
    writer.writeMessage(5, encodeContainerId(containerId));
  }
  if (response.nextHeartbeatIntervalMs !== undefined) {
    writer.writeInt64(7, response.nextHeartbeatIntervalMs);
  }
  if (response.diagnosticsMessage !== undefined) writer.writeString(8, response.diagnosticsMessage);
  if (response.areNodeLabelsAcceptedByRM !== undefined) {
    writer.writeBool(11, response.areNodeLabelsAcceptedByRM);
  }
  if (response.areNodeAttributesAcceptedByRM !== undefined) writer.writeBool(18, response.areNodeAttributesAcceptedByRM);
  if (response.resource !== undefined) writer.writeMessage(14, encodeResource(response.resource));
  return writer.toBuffer();
}

export function decodeNodeHeartbeatResponse(bytes: Uint8Array): YarnNodeHeartbeatResponse {
  const reader = new ProtobufReader(bytes);
  let responseId: number | undefined;
  let containerTokenMasterKey: YarnMasterKey | undefined;
  let nmTokenMasterKey: YarnMasterKey | undefined;
  let action = YarnNodeAction.NORMAL;
  const containersToCleanup: YarnContainerId[] = [];
  let nextHeartbeatIntervalMs: bigint | undefined;
  let diagnosticsMessage: string | undefined;
  let areNodeLabelsAcceptedByRM: boolean | undefined;
  let areNodeAttributesAcceptedByRM: boolean | undefined;
  let resource: YarnResource | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) responseId = reader.readInt32(field);
    else if (field.fieldNumber === 2) containerTokenMasterKey = decodeMasterKey(reader.readBytes(field));
    else if (field.fieldNumber === 3) nmTokenMasterKey = decodeMasterKey(reader.readBytes(field));
    else if (field.fieldNumber === 4) action = reader.readEnum(field) as YarnNodeAction;
    else if (field.fieldNumber === 5) containersToCleanup.push(decodeContainerId(reader.readBytes(field)));
    else if (field.fieldNumber === 7) nextHeartbeatIntervalMs = reader.readInt64(field);
    else if (field.fieldNumber === 8) diagnosticsMessage = reader.readString(field);
    else if (field.fieldNumber === 11) areNodeLabelsAcceptedByRM = reader.readBool(field);
    else if (field.fieldNumber === 14) resource = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 18) areNodeAttributesAcceptedByRM = reader.readBool(field);
    else reader.skipField(field);
  }
  return {
    action,
    ...(responseId === undefined ? {} : { responseId }),
    ...(containersToCleanup.length === 0 ? {} : { containersToCleanup }),
    ...(nextHeartbeatIntervalMs === undefined ? {} : { nextHeartbeatIntervalMs }),
    ...(diagnosticsMessage === undefined ? {} : { diagnosticsMessage }),
    ...(containerTokenMasterKey === undefined ? {} : { containerTokenMasterKey }),
    ...(nmTokenMasterKey === undefined ? {} : { nmTokenMasterKey }),
    ...(areNodeLabelsAcceptedByRM === undefined ? {} : { areNodeLabelsAcceptedByRM }),
    ...(areNodeAttributesAcceptedByRM === undefined ? {} : { areNodeAttributesAcceptedByRM }),
    ...(resource === undefined ? {} : { resource }),
  };
}

export function decodeNodeIdRequest(bytes: Uint8Array): YarnNodeId {
  const reader = new ProtobufReader(bytes);
  let nodeId: YarnNodeId | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) nodeId = decodeNodeId(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (nodeId === undefined) throw new IOException('UnRegisterNodeManagerRequestProto is missing node_id');
  return nodeId;
}

export function nodeIdKey(nodeId: YarnNodeId): string {
  return `${nodeId.host}:${nodeId.port}`;
}

export function encodeMasterKey(key: YarnMasterKey): Buffer {
  validateMasterKey(key);
  return new ProtobufWriter().writeInt32(1, key.keyId).writeBytes(2, key.bytes).toBuffer();
}

export function decodeMasterKey(bytes: Uint8Array): YarnMasterKey {
  const reader = new ProtobufReader(bytes);
  let keyId: number | undefined;
  let secret: Buffer | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) keyId = reader.readInt32(field);
    else if (field.fieldNumber === 2) secret = reader.readBytes(field);
    else reader.skipField(field);
  }
  if (keyId === undefined || secret === undefined) throw new IOException('MasterKeyProto is missing key_id or bytes');
  const key = { keyId, bytes: secret };
  validateMasterKey(key);
  return key;
}

function decodeNodeStatus(bytes: Uint8Array): YarnNodeStatus {
  const reader = new ProtobufReader(bytes);
  let nodeId: YarnNodeId | undefined;
  let responseId = 0;
  let healthy = false;
  let healthReport: string | undefined;
  let lastHealthReportTime: bigint | undefined;
  const containersStatuses: Buffer[] = [];
  let containersUtilization: YarnResourceUtilization | undefined;
  let nodeUtilization: YarnResourceUtilization | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) nodeId = decodeNodeId(reader.readBytes(field));
    else if (field.fieldNumber === 2) responseId = reader.readInt32(field);
    else if (field.fieldNumber === 3) containersStatuses.push(reader.readBytes(field));
    else if (field.fieldNumber === 4) {
      const health = reader.readMessage(field);
      for (let healthField = health.nextField(); healthField !== null; healthField = health.nextField()) {
        if (healthField.fieldNumber === 1) healthy = health.readBool(healthField);
        else if (healthField.fieldNumber === 2) healthReport = health.readString(healthField);
        else if (healthField.fieldNumber === 3) lastHealthReportTime = health.readInt64(healthField);
        else health.skipField(healthField);
      }
    } else if (field.fieldNumber === 6) containersUtilization = decodeYarnResourceUtilization(reader.readBytes(field));
    else if (field.fieldNumber === 7) nodeUtilization = decodeYarnResourceUtilization(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (nodeId === undefined) throw new IOException('NodeStatusProto is missing node_id');
  return {
    nodeId,
    responseId,
    healthy,
    ...(healthReport === undefined ? {} : { healthReport }),
    ...(lastHealthReportTime === undefined ? {} : { lastHealthReportTime }),
    containersStatuses,
    ...(containersUtilization === undefined ? {} : { containersUtilization }),
    ...(nodeUtilization === undefined ? {} : { nodeUtilization }),
  };
}

function encodeNodeStatus(status: YarnNodeStatus): Buffer {
  const healthStatus = new ProtobufWriter().writeBool(1, status.healthy);
  if (status.healthReport !== undefined) healthStatus.writeString(2, status.healthReport);
  if (status.lastHealthReportTime !== undefined) healthStatus.writeInt64(3, status.lastHealthReportTime);
  const nodeStatus = new ProtobufWriter()
    .writeMessage(1, encodeNodeId(status.nodeId))
    .writeInt32(2, status.responseId);
  for (const containerStatus of status.containersStatuses ?? []) nodeStatus.writeMessage(3, containerStatus);
  nodeStatus.writeMessage(4, healthStatus);
  if (status.containersUtilization !== undefined) {
    nodeStatus.writeMessage(6, encodeYarnResourceUtilization(status.containersUtilization));
  }
  if (status.nodeUtilization !== undefined) {
    nodeStatus.writeMessage(7, encodeYarnResourceUtilization(status.nodeUtilization));
  }
  return nodeStatus.toBuffer();
}

function validateNodeId(nodeId: YarnNodeId): void {
  if (nodeId.host.length === 0) throw new IOException('NodeManager host must not be empty');
  validatePort(nodeId.port, 'NodeManager port');
}

function validatePort(port: number, label: string): void {
  if (!Number.isInteger(port) || port < 0 || port > 0xffff) throw new IOException(`Invalid ${label}: ${port}`);
}

function validateMasterKey(key: YarnMasterKey): void {
  if (!Number.isSafeInteger(key.keyId) || key.keyId < -0x80000000 || key.keyId > 0x7fffffff) {
    throw new IOException(`Invalid YARN master key ID: ${key.keyId}`);
  }
  if (key.bytes.byteLength === 0) throw new IOException('YARN master key must not be empty');
}
