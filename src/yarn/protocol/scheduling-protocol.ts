import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  decodeApplicationAttemptId,
  decodeApplicationId,
  decodePriority,
  decodeResource,
  encodeApplicationAttemptId,
  encodeApplicationId,
  encodePriority,
  encodeResource,
  parseApplicationAttemptId,
  type YarnApplicationAttemptId,
  type YarnApplicationId,
  type YarnResource,
} from './application-client-protocol.js';
import { decodeNodeId, encodeNodeId, type YarnNodeId } from './resource-tracker-protocol.js';

export interface YarnResourceRequest {
  readonly priority: number;
  readonly resourceName: string;
  readonly capability: YarnResource;
  readonly numContainers: number;
  readonly relaxLocality: boolean;
  readonly nodeLabelExpression?: string;
  readonly allocationRequestId: bigint;
}

export interface YarnContainerId {
  readonly applicationAttemptId: YarnApplicationAttemptId;
  readonly id: bigint;
}

export function formatContainerId(containerId: YarnContainerId): string {
  const applicationId = containerId.applicationAttemptId.applicationId;
  const epoch = containerId.id >> 40n;
  const sequence = containerId.id & 0xffffffffffn;
  const epochPrefix = epoch > 0n ? 'e' + epoch.toString().padStart(2, '0') + '_' : '';
  return 'container_' + epochPrefix + applicationId.clusterTimestamp + '_' + applicationId.id.toString().padStart(4, '0')
    + '_' + containerId.applicationAttemptId.attemptId.toString().padStart(2, '0')
    + '_' + sequence.toString().padStart(6, '0');
}

export function parseContainerId(value: string): YarnContainerId {
  const match = /^container_(?:e(\d+)_)?(\d+)_(\d{4,})_(\d{2,})_(\d{6,})$/u.exec(value);
  if (match === null) throw new IOException('Invalid YARN container ID: ' + value);
  const epoch = BigInt(match[1] ?? '0');
  const sequence = BigInt(match[5]!);
  if (epoch > 0x7fffffn || sequence > 0xffffffffffn) {
    throw new IOException('Invalid YARN container ID: ' + value);
  }
  const applicationAttemptId = parseApplicationAttemptId(
    'appattempt_' + match[2] + '_' + match[3] + '_' + match[4]!.padStart(6, '0'),
  );
  const result = { applicationAttemptId, id: (epoch << 40n) | sequence };
  if (formatContainerId(result) !== value) throw new IOException('Invalid YARN container ID: ' + value);
  return result;
}

export interface YarnContainer {
  readonly id: YarnContainerId;
  readonly nodeId: YarnNodeId;
  readonly nodeHttpAddress: string;
  readonly resource: YarnResource;
  readonly priority: number;
  readonly executionType?: YarnExecutionType;
  readonly allocationRequestId?: bigint;
  readonly allocationTags?: readonly string[];
  readonly containerToken?: YarnContainerToken;
}

export enum YarnExecutionType {
  GUARANTEED = 1,
  OPPORTUNISTIC = 2,
}

export enum YarnPlacementConstraintTargetType {
  NODE_ATTRIBUTE = 1,
  ALLOCATION_TAG = 2,
  SELF = 3,
}

export enum YarnNodeAttributeOpCode {
  NO_OP = 1,
  EQ = 2,
  NE = 3,
}

export enum YarnPlacementConstraintCompositeType {
  AND = 1,
  OR = 2,
  DELAYED_OR = 3,
}

export enum YarnPlacementConstraintDelayUnit {
  MILLISECONDS = 1,
  OPPORTUNITIES = 2,
}

export enum YarnSchedulingRequestRejectionReason {
  COULD_NOT_PLACE_ON_NODE = 1,
  COULD_NOT_SCHEDULE_ON_NODE = 2,
}

export interface YarnExecutionTypeRequest {
  readonly executionType: YarnExecutionType;
  readonly enforceExecutionType: boolean;
}

export interface YarnResourceSizing {
  readonly numAllocations?: number;
  readonly resources?: YarnResource;
}

export interface YarnSchedulingRequest {
  readonly allocationRequestId: bigint;
  readonly priority?: number;
  readonly executionType?: YarnExecutionTypeRequest;
  readonly allocationTags: readonly string[];
  readonly resourceSizing?: YarnResourceSizing;
  readonly placementConstraint?: YarnPlacementConstraint;
}

export interface YarnPlacementConstraintTarget {
  readonly targetType: YarnPlacementConstraintTargetType;
  readonly targetKey?: string;
  readonly targetValues: readonly string[];
}

export interface YarnSimplePlacementConstraint {
  readonly scope: string;
  readonly targetExpressions: readonly YarnPlacementConstraintTarget[];
  readonly minCardinality?: number;
  readonly maxCardinality?: number;
  readonly attributeOpCode?: YarnNodeAttributeOpCode;
}

export interface YarnTimedPlacementConstraint {
  readonly placementConstraint: YarnPlacementConstraint;
  readonly schedulingDelay: bigint;
  readonly delayUnit?: YarnPlacementConstraintDelayUnit;
}

export interface YarnCompositePlacementConstraint {
  readonly compositeType: YarnPlacementConstraintCompositeType;
  readonly childConstraints: readonly YarnPlacementConstraint[];
  readonly timedChildConstraints: readonly YarnTimedPlacementConstraint[];
}

export type YarnPlacementConstraint =
  | { readonly kind: 'simple'; readonly value: YarnSimplePlacementConstraint }
  | { readonly kind: 'composite'; readonly value: YarnCompositePlacementConstraint };

export interface YarnPlacementConstraintMapEntry {
  readonly allocationTags: readonly string[];
  readonly placementConstraint?: YarnPlacementConstraint;
}

export interface YarnRejectedSchedulingRequest {
  readonly reason: YarnSchedulingRequestRejectionReason;
  readonly request: YarnSchedulingRequest;
}

export interface YarnContainerToken {
  readonly identifier: Uint8Array;
  readonly password: Uint8Array;
  readonly kind: string;
  readonly service: string;
}

export interface YarnContainerTokenIdentifier {
  readonly containerId: YarnContainerId;
  readonly nodeAddress: string;
  readonly appSubmitter: string;
  readonly resource: YarnResource;
  readonly expiryTimeStamp: bigint;
  readonly masterKeyId: number;
  readonly rmIdentifier: bigint;
  readonly priority: number;
  readonly creationTime: bigint;
  readonly allocationRequestId: bigint;
}

export enum YarnContainerState {
  NEW = 1,
  RUNNING = 2,
  COMPLETE = 3,
}

export enum YarnContainerExitStatus {
  SUCCESS = 0,
  INVALID = -1000,
  ABORTED = -100,
  DISKS_FAILED = -101,
  PREEMPTED = -102,
  KILLED_EXCEEDED_VMEM = -103,
  KILLED_EXCEEDED_PMEM = -104,
  KILLED_BY_APPMASTER = -105,
  KILLED_BY_RESOURCEMANAGER = -106,
  KILLED_AFTER_APP_COMPLETION = -107,
  KILLED_BY_CONTAINER_SCHEDULER = -108,
  KILLED_FOR_EXCESS_LOGS = -109,
}

export interface YarnContainerStatus {
  readonly containerId: YarnContainerId;
  readonly state: YarnContainerState;
  readonly diagnostics?: string;
  readonly exitStatus?: number;
  readonly capability?: YarnResource;
}

export interface YarnResourceBlacklistRequest {
  readonly additions: readonly string[];
  readonly removals: readonly string[];
}

export function decodeResourceRequest(bytes: Uint8Array): YarnResourceRequest {
  const reader = new ProtobufReader(bytes);
  let priority = 0;
  let resourceName = '';
  let capability: YarnResource = { memory: 0n, virtualCores: 0 };
  let numContainers = 0;
  let relaxLocality = true;
  let nodeLabelExpression: string | undefined;
  let allocationRequestId = -1n;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) priority = decodePriority(reader.readBytes(field));
    else if (field.fieldNumber === 2) resourceName = reader.readString(field);
    else if (field.fieldNumber === 3) capability = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 4) numContainers = reader.readInt32(field);
    else if (field.fieldNumber === 5) relaxLocality = reader.readBool(field);
    else if (field.fieldNumber === 6) nodeLabelExpression = reader.readString(field);
    else if (field.fieldNumber === 8) allocationRequestId = reader.readInt64(field);
    else reader.skipField(field);
  }
  return {
    priority,
    resourceName,
    capability,
    numContainers,
    relaxLocality,
    ...(nodeLabelExpression === undefined ? {} : { nodeLabelExpression }),
    allocationRequestId,
  };
}

export function encodeResourceRequest(request: YarnResourceRequest): Buffer {
  const writer = new ProtobufWriter()
    .writeMessage(1, encodePriority(request.priority))
    .writeString(2, request.resourceName)
    .writeMessage(3, encodeResource(request.capability))
    .writeInt32(4, request.numContainers);
  if (!request.relaxLocality) writer.writeBool(5, false);
  if (request.nodeLabelExpression !== undefined) writer.writeString(6, request.nodeLabelExpression);
  if (request.allocationRequestId !== -1n) writer.writeInt64(8, request.allocationRequestId);
  return writer.toBuffer();
}

export function decodeContainerId(bytes: Uint8Array): YarnContainerId {
  const reader = new ProtobufReader(bytes);
  let applicationId: YarnApplicationId | undefined;
  let applicationAttemptId: YarnApplicationAttemptId | undefined;
  let id: bigint | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) applicationId = decodeApplicationId(reader.readBytes(field));
    else if (field.fieldNumber === 2) applicationAttemptId = decodeApplicationAttemptId(reader.readBytes(field));
    else if (field.fieldNumber === 3) id = reader.readInt64(field);
    else reader.skipField(field);
  }
  if (applicationAttemptId === undefined || id === undefined) {
    throw new IOException('ContainerIdProto is missing app_attempt_id or id');
  }
  if (id < 0n) throw new IOException(`ContainerIdProto has an invalid id: ${id}`);
  if (applicationId !== undefined
    && (applicationId.id !== applicationAttemptId.applicationId.id
      || applicationId.clusterTimestamp !== applicationAttemptId.applicationId.clusterTimestamp)) {
    throw new IOException('ContainerIdProto app_id does not match app_attempt_id');
  }
  return { applicationAttemptId, id };
}

export function encodeContainerId(containerId: YarnContainerId): Buffer {
  return new ProtobufWriter()
    .writeMessage(1, encodeApplicationId(containerId.applicationAttemptId.applicationId))
    .writeMessage(2, encodeApplicationAttemptId(containerId.applicationAttemptId))
    .writeInt64(3, containerId.id)
    .toBuffer();
}

export function encodeContainer(container: YarnContainer): Buffer {
  const writer = new ProtobufWriter()
    .writeMessage(1, encodeContainerId(container.id))
    .writeMessage(2, encodeNodeId(container.nodeId))
    .writeString(3, container.nodeHttpAddress)
    .writeMessage(4, encodeResource(container.resource))
    .writeMessage(5, encodePriority(container.priority));
  if (container.containerToken !== undefined) writer.writeMessage(6, encodeYarnContainerToken(container.containerToken));
  if (container.executionType !== undefined) {
    assertKnownEnum(container.executionType, [YarnExecutionType.GUARANTEED, YarnExecutionType.OPPORTUNISTIC], 'ExecutionTypeProto');
    writer.writeEnum(7, container.executionType);
  }
  if (container.allocationRequestId !== undefined) {
    writer.writeInt64(8, container.allocationRequestId);
  }
  for (const allocationTag of container.allocationTags ?? []) writer.writeString(10, allocationTag);
  return writer.toBuffer();
}

export function decodeContainer(bytes: Uint8Array): YarnContainer {
  const reader = new ProtobufReader(bytes);
  let id: YarnContainerId | undefined;
  let nodeId: YarnNodeId | undefined;
  let nodeHttpAddress: string | undefined;
  let resource: YarnResource | undefined;
  let priority = 0;
  let executionType: YarnExecutionType | undefined;
  let allocationRequestId: bigint | undefined;
  const allocationTags: string[] = [];
  let containerToken: YarnContainerToken | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) id = decodeContainerId(reader.readBytes(field));
    else if (field.fieldNumber === 2) nodeId = decodeNodeId(reader.readBytes(field));
    else if (field.fieldNumber === 3) nodeHttpAddress = reader.readString(field);
    else if (field.fieldNumber === 4) resource = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 5) priority = decodePriority(reader.readBytes(field));
    else if (field.fieldNumber === 6) containerToken = decodeYarnContainerToken(reader.readBytes(field));
    else if (field.fieldNumber === 7) executionType = readKnownEnum(reader.readEnum(field), [
      YarnExecutionType.GUARANTEED,
      YarnExecutionType.OPPORTUNISTIC,
    ], 'ExecutionTypeProto');
    else if (field.fieldNumber === 8) allocationRequestId = reader.readInt64(field);
    else if (field.fieldNumber === 10) allocationTags.push(reader.readString(field));
    else reader.skipField(field);
  }
  if (id === undefined || nodeId === undefined || nodeHttpAddress === undefined || resource === undefined) {
    throw new IOException('ContainerProto is missing id, nodeId, node_http_address, or resource');
  }
  return {
    id,
    nodeId,
    nodeHttpAddress,
    resource,
    priority,
    ...(executionType === undefined ? {} : { executionType }),
    ...(allocationRequestId === undefined ? {} : { allocationRequestId }),
    ...(allocationTags.length === 0 ? {} : { allocationTags }),
    ...(containerToken === undefined ? {} : { containerToken }),
  };
}

export function encodeYarnContainerToken(token: YarnContainerToken): Buffer {
  if (token.identifier.byteLength === 0 || token.password.byteLength === 0 || token.kind.length === 0) {
    throw new IOException('Container token is missing identifier, password, or kind');
  }
  return new ProtobufWriter()
    .writeBytes(1, token.identifier)
    .writeBytes(2, token.password)
    .writeString(3, token.kind)
    .writeString(4, token.service)
    .toBuffer();
}

export function decodeYarnContainerToken(bytes: Uint8Array): YarnContainerToken {
  const reader = new ProtobufReader(bytes);
  let identifier: Buffer | undefined;
  let password: Buffer | undefined;
  let kind: string | undefined;
  let service: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) identifier = reader.readBytes(field);
    else if (field.fieldNumber === 2) password = reader.readBytes(field);
    else if (field.fieldNumber === 3) kind = reader.readString(field);
    else if (field.fieldNumber === 4) service = reader.readString(field);
    else reader.skipField(field);
  }
  if (identifier === undefined || password === undefined || kind === undefined || service === undefined) {
    throw new IOException('TokenProto is missing identifier, password, kind, or service');
  }
  return { identifier, password, kind, service };
}

export function encodeContainerTokenIdentifier(identifier: YarnContainerTokenIdentifier): Buffer {
  return new ProtobufWriter()
    .writeMessage(1, encodeContainerId(identifier.containerId))
    .writeString(2, identifier.nodeAddress)
    .writeString(3, identifier.appSubmitter)
    .writeMessage(4, encodeResource(identifier.resource))
    .writeInt64(5, identifier.expiryTimeStamp)
    .writeInt32(6, identifier.masterKeyId)
    .writeInt64(7, identifier.rmIdentifier)
    .writeMessage(8, encodePriority(identifier.priority))
    .writeInt64(9, identifier.creationTime)
    .writeEnum(12, 2)
    .writeEnum(13, 1)
    .writeInt32(14, 0)
    .writeInt64(15, identifier.allocationRequestId)
    .toBuffer();
}

export function decodeContainerTokenIdentifier(bytes: Uint8Array): YarnContainerTokenIdentifier {
  const reader = new ProtobufReader(bytes);
  let containerId: YarnContainerId | undefined;
  let nodeAddress: string | undefined;
  let appSubmitter: string | undefined;
  let resource: YarnResource | undefined;
  let expiryTimeStamp: bigint | undefined;
  let masterKeyId: number | undefined;
  let rmIdentifier: bigint | undefined;
  let priority: number | undefined;
  let creationTime: bigint | undefined;
  let allocationRequestId = -1n;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) containerId = decodeContainerId(reader.readBytes(field));
    else if (field.fieldNumber === 2) nodeAddress = reader.readString(field);
    else if (field.fieldNumber === 3) appSubmitter = reader.readString(field);
    else if (field.fieldNumber === 4) resource = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 5) expiryTimeStamp = reader.readInt64(field);
    else if (field.fieldNumber === 6) masterKeyId = reader.readInt32(field);
    else if (field.fieldNumber === 7) rmIdentifier = reader.readInt64(field);
    else if (field.fieldNumber === 8) priority = decodePriority(reader.readBytes(field));
    else if (field.fieldNumber === 9) creationTime = reader.readInt64(field);
    else if (field.fieldNumber === 15) allocationRequestId = reader.readInt64(field);
    else reader.skipField(field);
  }
  if (containerId === undefined || nodeAddress === undefined || appSubmitter === undefined || resource === undefined
    || expiryTimeStamp === undefined || masterKeyId === undefined || rmIdentifier === undefined
    || priority === undefined || creationTime === undefined) {
    throw new IOException('ContainerTokenIdentifierProto is missing a required field');
  }
  return {
    containerId,
    nodeAddress,
    appSubmitter,
    resource,
    expiryTimeStamp,
    masterKeyId,
    rmIdentifier,
    priority,
    creationTime,
    allocationRequestId,
  };
}

export function decodeContainerStatus(bytes: Uint8Array): YarnContainerStatus {
  const reader = new ProtobufReader(bytes);
  let containerId: YarnContainerId | undefined;
  let state = YarnContainerState.NEW;
  let diagnostics: string | undefined;
  let exitStatus: number | undefined;
  let capability: YarnResource | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) containerId = decodeContainerId(reader.readBytes(field));
    else if (field.fieldNumber === 2) state = reader.readEnum(field) as YarnContainerState;
    else if (field.fieldNumber === 3) diagnostics = reader.readString(field);
    else if (field.fieldNumber === 4) exitStatus = reader.readInt32(field);
    else if (field.fieldNumber === 5) capability = decodeResource(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (containerId === undefined) throw new IOException('ContainerStatusProto is missing container_id');
  return {
    containerId,
    state,
    ...(diagnostics === undefined ? {} : { diagnostics }),
    ...(exitStatus === undefined ? {} : { exitStatus }),
    ...(capability === undefined ? {} : { capability }),
  };
}

export function encodeContainerStatus(status: YarnContainerStatus): Buffer {
  const writer = new ProtobufWriter()
    .writeMessage(1, encodeContainerId(status.containerId))
    .writeEnum(2, status.state);
  if (status.diagnostics !== undefined) writer.writeString(3, status.diagnostics);
  if (status.exitStatus !== undefined) writer.writeInt32(4, status.exitStatus);
  if (status.capability !== undefined) writer.writeMessage(5, encodeResource(status.capability));
  return writer.toBuffer();
}

export function decodeResourceBlacklistRequest(bytes: Uint8Array): YarnResourceBlacklistRequest {
  const reader = new ProtobufReader(bytes);
  const additions: string[] = [];
  const removals: string[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) additions.push(reader.readString(field));
    else if (field.fieldNumber === 2) removals.push(reader.readString(field));
    else reader.skipField(field);
  }
  return { additions, removals };
}

export function encodeSchedulingRequest(request: YarnSchedulingRequest): Buffer {
  const writer = new ProtobufWriter().writeInt64(1, request.allocationRequestId);
  if (request.priority !== undefined) writer.writeMessage(2, encodePriority(request.priority));
  if (request.executionType !== undefined) {
    writer.writeMessage(3, encodeExecutionTypeRequest(request.executionType));
  }
  for (const allocationTag of request.allocationTags) writer.writeString(4, allocationTag);
  if (request.resourceSizing !== undefined) writer.writeMessage(5, encodeResourceSizing(request.resourceSizing));
  if (request.placementConstraint !== undefined) {
    writer.writeMessage(6, encodePlacementConstraint(request.placementConstraint));
  }
  return writer.toBuffer();
}

export function decodeSchedulingRequest(bytes: Uint8Array): YarnSchedulingRequest {
  const reader = new ProtobufReader(bytes);
  let allocationRequestId = 0n;
  let priority: number | undefined;
  let executionType: YarnExecutionTypeRequest | undefined;
  const allocationTags: string[] = [];
  let resourceSizing: YarnResourceSizing | undefined;
  let placementConstraint: YarnPlacementConstraint | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) allocationRequestId = reader.readInt64(field);
    else if (field.fieldNumber === 2) priority = decodePriority(reader.readBytes(field));
    else if (field.fieldNumber === 3) executionType = decodeExecutionTypeRequest(reader.readBytes(field));
    else if (field.fieldNumber === 4) allocationTags.push(reader.readString(field));
    else if (field.fieldNumber === 5) resourceSizing = decodeResourceSizing(reader.readBytes(field));
    else if (field.fieldNumber === 6) placementConstraint = decodePlacementConstraint(reader.readBytes(field));
    else reader.skipField(field);
  }
  return {
    allocationRequestId,
    ...(priority === undefined ? {} : { priority }),
    ...(executionType === undefined ? {} : { executionType }),
    allocationTags,
    ...(resourceSizing === undefined ? {} : { resourceSizing }),
    ...(placementConstraint === undefined ? {} : { placementConstraint }),
  };
}

export function encodeExecutionTypeRequest(request: YarnExecutionTypeRequest): Buffer {
  assertKnownEnum(request.executionType, [YarnExecutionType.GUARANTEED, YarnExecutionType.OPPORTUNISTIC], 'ExecutionTypeProto');
  const writer = new ProtobufWriter().writeEnum(1, request.executionType);
  if (request.enforceExecutionType) writer.writeBool(2, true);
  return writer.toBuffer();
}

export function decodeExecutionTypeRequest(bytes: Uint8Array): YarnExecutionTypeRequest {
  const reader = new ProtobufReader(bytes);
  let executionType = YarnExecutionType.GUARANTEED;
  let enforceExecutionType = false;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      executionType = readKnownEnum(reader.readEnum(field), [
        YarnExecutionType.GUARANTEED,
        YarnExecutionType.OPPORTUNISTIC,
      ], 'ExecutionTypeProto');
    } else if (field.fieldNumber === 2) enforceExecutionType = reader.readBool(field);
    else reader.skipField(field);
  }
  return { executionType, enforceExecutionType };
}

export function encodeResourceSizing(sizing: YarnResourceSizing): Buffer {
  const writer = new ProtobufWriter();
  if (sizing.numAllocations !== undefined) writer.writeInt32(1, sizing.numAllocations);
  if (sizing.resources !== undefined) writer.writeMessage(2, encodeResource(sizing.resources));
  return writer.toBuffer();
}

export function decodeResourceSizing(bytes: Uint8Array): YarnResourceSizing {
  const reader = new ProtobufReader(bytes);
  let numAllocations: number | undefined;
  let resources: YarnResource | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) numAllocations = reader.readInt32(field);
    else if (field.fieldNumber === 2) resources = decodeResource(reader.readBytes(field));
    else reader.skipField(field);
  }
  return {
    ...(numAllocations === undefined ? {} : { numAllocations }),
    ...(resources === undefined ? {} : { resources }),
  };
}

export function encodePlacementConstraint(constraint: YarnPlacementConstraint): Buffer {
  if (constraint.kind === 'simple') {
    return new ProtobufWriter()
      .writeMessage(1, encodeSimplePlacementConstraint(constraint.value))
      .toBuffer();
  }
  if (constraint.kind === 'composite') {
    return new ProtobufWriter()
      .writeMessage(2, encodeCompositePlacementConstraint(constraint.value))
      .toBuffer();
  }
  throw new IOException('PlacementConstraintProto must contain a simple or composite constraint');
}

export function decodePlacementConstraint(bytes: Uint8Array): YarnPlacementConstraint {
  const reader = new ProtobufReader(bytes);
  let simpleConstraint: YarnSimplePlacementConstraint | undefined;
  let compositeConstraint: YarnCompositePlacementConstraint | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) simpleConstraint = decodeSimplePlacementConstraint(reader.readBytes(field));
    else if (field.fieldNumber === 2) compositeConstraint = decodeCompositePlacementConstraint(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (simpleConstraint !== undefined && compositeConstraint === undefined) {
    return { kind: 'simple', value: simpleConstraint };
  }
  if (compositeConstraint !== undefined && simpleConstraint === undefined) {
    return { kind: 'composite', value: compositeConstraint };
  }
  throw new IOException('PlacementConstraintProto must contain exactly one constraint');
}

export function encodePlacementConstraintMapEntry(entry: YarnPlacementConstraintMapEntry): Buffer {
  const writer = new ProtobufWriter();
  for (const allocationTag of entry.allocationTags) writer.writeString(1, allocationTag);
  if (entry.placementConstraint !== undefined) {
    writer.writeMessage(2, encodePlacementConstraint(entry.placementConstraint));
  }
  return writer.toBuffer();
}

export function decodePlacementConstraintMapEntry(bytes: Uint8Array): YarnPlacementConstraintMapEntry {
  const reader = new ProtobufReader(bytes);
  const allocationTags: string[] = [];
  let placementConstraint: YarnPlacementConstraint | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) allocationTags.push(reader.readString(field));
    else if (field.fieldNumber === 2) placementConstraint = decodePlacementConstraint(reader.readBytes(field));
    else reader.skipField(field);
  }
  return {
    allocationTags,
    ...(placementConstraint === undefined ? {} : { placementConstraint }),
  };
}

export function encodeRejectedSchedulingRequest(request: YarnRejectedSchedulingRequest): Buffer {
  assertKnownEnum(request.reason, [
    YarnSchedulingRequestRejectionReason.COULD_NOT_PLACE_ON_NODE,
    YarnSchedulingRequestRejectionReason.COULD_NOT_SCHEDULE_ON_NODE,
  ], 'RejectionReasonProto');
  return new ProtobufWriter()
    .writeEnum(1, request.reason)
    .writeMessage(2, encodeSchedulingRequest(request.request))
    .toBuffer();
}

export function decodeRejectedSchedulingRequest(bytes: Uint8Array): YarnRejectedSchedulingRequest {
  const reader = new ProtobufReader(bytes);
  let reason: YarnSchedulingRequestRejectionReason | undefined;
  let request: YarnSchedulingRequest | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      reason = readKnownEnum(reader.readEnum(field), [
        YarnSchedulingRequestRejectionReason.COULD_NOT_PLACE_ON_NODE,
        YarnSchedulingRequestRejectionReason.COULD_NOT_SCHEDULE_ON_NODE,
      ], 'RejectionReasonProto');
    } else if (field.fieldNumber === 2) request = decodeSchedulingRequest(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (reason === undefined || request === undefined) {
    throw new IOException('RejectedSchedulingRequestProto is missing reason or request');
  }
  return { reason, request };
}

function encodeSimplePlacementConstraint(constraint: YarnSimplePlacementConstraint): Buffer {
  assertKnownEnum(constraint.attributeOpCode, [
    YarnNodeAttributeOpCode.NO_OP,
    YarnNodeAttributeOpCode.EQ,
    YarnNodeAttributeOpCode.NE,
  ], 'NodeAttributeOpCodeProto', true);
  const writer = new ProtobufWriter().writeString(1, constraint.scope);
  for (const target of constraint.targetExpressions) writer.writeMessage(2, encodePlacementConstraintTarget(target));
  if (constraint.minCardinality !== undefined) writer.writeInt32(3, constraint.minCardinality);
  if (constraint.maxCardinality !== undefined) writer.writeInt32(4, constraint.maxCardinality);
  if (constraint.attributeOpCode !== undefined) writer.writeEnum(5, constraint.attributeOpCode);
  return writer.toBuffer();
}

function decodeSimplePlacementConstraint(bytes: Uint8Array): YarnSimplePlacementConstraint {
  const reader = new ProtobufReader(bytes);
  let scope: string | undefined;
  const targetExpressions: YarnPlacementConstraintTarget[] = [];
  let minCardinality: number | undefined;
  let maxCardinality: number | undefined;
  let attributeOpCode: YarnNodeAttributeOpCode | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) scope = reader.readString(field);
    else if (field.fieldNumber === 2) targetExpressions.push(decodePlacementConstraintTarget(reader.readBytes(field)));
    else if (field.fieldNumber === 3) minCardinality = reader.readInt32(field);
    else if (field.fieldNumber === 4) maxCardinality = reader.readInt32(field);
    else if (field.fieldNumber === 5) {
      attributeOpCode = readKnownEnum(reader.readEnum(field), [
        YarnNodeAttributeOpCode.NO_OP,
        YarnNodeAttributeOpCode.EQ,
        YarnNodeAttributeOpCode.NE,
      ], 'NodeAttributeOpCodeProto');
    } else reader.skipField(field);
  }
  if (scope === undefined) throw new IOException('SimplePlacementConstraintProto is missing scope');
  return {
    scope,
    targetExpressions,
    ...(minCardinality === undefined ? {} : { minCardinality }),
    ...(maxCardinality === undefined ? {} : { maxCardinality }),
    ...(attributeOpCode === undefined ? {} : { attributeOpCode }),
  };
}

function encodePlacementConstraintTarget(target: YarnPlacementConstraintTarget): Buffer {
  assertKnownEnum(target.targetType, [
    YarnPlacementConstraintTargetType.NODE_ATTRIBUTE,
    YarnPlacementConstraintTargetType.ALLOCATION_TAG,
    YarnPlacementConstraintTargetType.SELF,
  ], 'PlacementConstraintTargetProto.TargetType');
  const writer = new ProtobufWriter().writeEnum(1, target.targetType);
  if (target.targetKey !== undefined) writer.writeString(2, target.targetKey);
  for (const targetValue of target.targetValues) writer.writeString(3, targetValue);
  return writer.toBuffer();
}

function decodePlacementConstraintTarget(bytes: Uint8Array): YarnPlacementConstraintTarget {
  const reader = new ProtobufReader(bytes);
  let targetType: YarnPlacementConstraintTargetType | undefined;
  let targetKey: string | undefined;
  const targetValues: string[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      targetType = readKnownEnum(reader.readEnum(field), [
        YarnPlacementConstraintTargetType.NODE_ATTRIBUTE,
        YarnPlacementConstraintTargetType.ALLOCATION_TAG,
        YarnPlacementConstraintTargetType.SELF,
      ], 'PlacementConstraintTargetProto.TargetType');
    } else if (field.fieldNumber === 2) targetKey = reader.readString(field);
    else if (field.fieldNumber === 3) targetValues.push(reader.readString(field));
    else reader.skipField(field);
  }
  if (targetType === undefined) throw new IOException('PlacementConstraintTargetProto is missing targetType');
  return {
    targetType,
    ...(targetKey === undefined ? {} : { targetKey }),
    targetValues,
  };
}

function encodeCompositePlacementConstraint(constraint: YarnCompositePlacementConstraint): Buffer {
  assertKnownEnum(constraint.compositeType, [
    YarnPlacementConstraintCompositeType.AND,
    YarnPlacementConstraintCompositeType.OR,
    YarnPlacementConstraintCompositeType.DELAYED_OR,
  ], 'CompositePlacementConstraintProto.CompositeType');
  const writer = new ProtobufWriter().writeEnum(1, constraint.compositeType);
  for (const child of constraint.childConstraints) writer.writeMessage(2, encodePlacementConstraint(child));
  for (const timedChild of constraint.timedChildConstraints) {
    writer.writeMessage(3, encodeTimedPlacementConstraint(timedChild));
  }
  return writer.toBuffer();
}

function decodeCompositePlacementConstraint(bytes: Uint8Array): YarnCompositePlacementConstraint {
  const reader = new ProtobufReader(bytes);
  let compositeType: YarnPlacementConstraintCompositeType | undefined;
  const childConstraints: YarnPlacementConstraint[] = [];
  const timedChildConstraints: YarnTimedPlacementConstraint[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      compositeType = readKnownEnum(reader.readEnum(field), [
        YarnPlacementConstraintCompositeType.AND,
        YarnPlacementConstraintCompositeType.OR,
        YarnPlacementConstraintCompositeType.DELAYED_OR,
      ], 'CompositePlacementConstraintProto.CompositeType');
    } else if (field.fieldNumber === 2) childConstraints.push(decodePlacementConstraint(reader.readBytes(field)));
    else if (field.fieldNumber === 3) timedChildConstraints.push(decodeTimedPlacementConstraint(reader.readBytes(field)));
    else reader.skipField(field);
  }
  if (compositeType === undefined) throw new IOException('CompositePlacementConstraintProto is missing compositeType');
  return { compositeType, childConstraints, timedChildConstraints };
}

function encodeTimedPlacementConstraint(constraint: YarnTimedPlacementConstraint): Buffer {
  const writer = new ProtobufWriter()
    .writeMessage(1, encodePlacementConstraint(constraint.placementConstraint))
    .writeInt64(2, constraint.schedulingDelay);
  if (constraint.delayUnit !== undefined) {
    assertKnownEnum(constraint.delayUnit, [
      YarnPlacementConstraintDelayUnit.MILLISECONDS,
      YarnPlacementConstraintDelayUnit.OPPORTUNITIES,
    ], 'TimedPlacementConstraintProto.DelayUnit');
    writer.writeEnum(3, constraint.delayUnit);
  }
  return writer.toBuffer();
}

function decodeTimedPlacementConstraint(bytes: Uint8Array): YarnTimedPlacementConstraint {
  const reader = new ProtobufReader(bytes);
  let placementConstraint: YarnPlacementConstraint | undefined;
  let schedulingDelay: bigint | undefined;
  let delayUnit: YarnPlacementConstraintDelayUnit | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) placementConstraint = decodePlacementConstraint(reader.readBytes(field));
    else if (field.fieldNumber === 2) schedulingDelay = reader.readInt64(field);
    else if (field.fieldNumber === 3) {
      delayUnit = readKnownEnum(reader.readEnum(field), [
        YarnPlacementConstraintDelayUnit.MILLISECONDS,
        YarnPlacementConstraintDelayUnit.OPPORTUNITIES,
      ], 'TimedPlacementConstraintProto.DelayUnit');
    } else reader.skipField(field);
  }
  if (placementConstraint === undefined || schedulingDelay === undefined) {
    throw new IOException('TimedPlacementConstraintProto is missing placementConstraint or schedulingDelay');
  }
  return {
    placementConstraint,
    schedulingDelay,
    ...(delayUnit === undefined ? {} : { delayUnit }),
  };
}

function readKnownEnum<const T extends readonly number[]>(value: number, values: T, name: string): T[number] {
  if (!(values as readonly number[]).includes(value)) throw new IOException(`${name} has an invalid value: ${value}`);
  return value as T[number];
}

function assertKnownEnum(value: number | undefined, values: readonly number[], name: string, optional = false): void {
  if (value === undefined && optional) return;
  if (value === undefined || !values.includes(value)) throw new IOException(`${name} has an invalid value: ${value}`);
}
