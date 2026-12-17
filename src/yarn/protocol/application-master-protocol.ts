import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  decodeResource,
  encodeResource,
  type YarnResource,
} from './application-client-protocol.js';
import {
  decodePlacementConstraintMapEntry,
  encodePlacementConstraintMapEntry,
  type YarnPlacementConstraintMapEntry,
} from './scheduling-protocol.js';

export const APPLICATION_MASTER_PROTOCOL_NAME = 'org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB';
export const APPLICATION_MASTER_PROTOCOL_VERSION = 1n;

export enum YarnApplicationMasterCommand {
  RESYNC = 1,
  SHUTDOWN = 2,
}

export interface YarnApplicationMasterRegistrationRequest {
  readonly host?: string;
  readonly rpcPort?: number;
  readonly trackingUrl?: string;
  readonly placementConstraints?: readonly YarnPlacementConstraintMapEntry[];
}

export interface YarnApplicationMasterRegistrationResponse {
  readonly maximumCapability?: YarnResource;
  readonly clientToAmTokenMasterKey?: Uint8Array;
  readonly applicationAcls: readonly Uint8Array[];
  readonly containersFromPreviousAttempts: readonly Uint8Array[];
  readonly queue?: string;
  readonly nmTokensFromPreviousAttempts: readonly Uint8Array[];
  readonly schedulerResourceTypes: readonly number[];
  readonly resourceProfiles?: Uint8Array;
  readonly resourceTypes: readonly Uint8Array[];
}

export interface YarnAllocateRequest {
  readonly asks?: readonly Uint8Array[];
  readonly releases?: readonly Uint8Array[];
  readonly blacklistRequest?: Uint8Array;
  readonly responseId: number;
  readonly progress?: number;
  readonly updateRequests?: readonly Uint8Array[];
  readonly schedulingRequests?: readonly Uint8Array[];
  readonly trackingUrl?: string;
}

export interface YarnAllocateResponse {
  readonly command?: number;
  readonly responseId: number;
  readonly allocatedContainers: readonly Uint8Array[];
  readonly completedContainerStatuses: readonly Uint8Array[];
  readonly limit?: YarnResource;
  readonly updatedNodes: readonly Uint8Array[];
  readonly numClusterNodes?: number;
  readonly preemptionMessage?: Uint8Array;
  readonly nmTokens: readonly Uint8Array[];
  readonly amRmToken?: Uint8Array;
  readonly applicationPriority?: Uint8Array;
  readonly collectorInfo?: Uint8Array;
  readonly updateErrors: readonly Uint8Array[];
  readonly updatedContainers: readonly Uint8Array[];
  readonly containersFromPreviousAttempts: readonly Uint8Array[];
  readonly rejectedSchedulingRequests: readonly Uint8Array[];
  readonly enhancedHeadroom?: Uint8Array;
}

export interface YarnApplicationMasterFinishRequest {
  readonly diagnostics?: string;
  readonly trackingUrl?: string;
  readonly finalStatus?: number;
}

export interface YarnApplicationMasterFinishResponse {
  readonly isUnregistered: boolean;
}

export function encodeRegisterApplicationMasterRequest(
  request: YarnApplicationMasterRegistrationRequest,
): Buffer {
  const writer = new ProtobufWriter();
  if (request.host !== undefined) writer.writeString(1, request.host);
  if (request.rpcPort !== undefined) writer.writeInt32(2, request.rpcPort);
  if (request.trackingUrl !== undefined) writer.writeString(3, request.trackingUrl);
  for (const constraint of request.placementConstraints ?? []) {
    writer.writeMessage(4, encodePlacementConstraintMapEntry(constraint));
  }
  return writer.toBuffer();
}

export function decodeRegisterApplicationMasterRequest(
  bytes: Uint8Array,
): YarnApplicationMasterRegistrationRequest {
  const reader = new ProtobufReader(bytes);
  let host: string | undefined;
  let rpcPort: number | undefined;
  let trackingUrl: string | undefined;
  const placementConstraints: YarnPlacementConstraintMapEntry[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) host = reader.readString(field);
    else if (field.fieldNumber === 2) rpcPort = reader.readInt32(field);
    else if (field.fieldNumber === 3) trackingUrl = reader.readString(field);
    else if (field.fieldNumber === 4) placementConstraints.push(decodePlacementConstraintMapEntry(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return {
    ...(host === undefined ? {} : { host }),
    ...(rpcPort === undefined ? {} : { rpcPort }),
    ...(trackingUrl === undefined ? {} : { trackingUrl }),
    placementConstraints,
  };
}

export function encodeRegisterApplicationMasterResponse(
  response: YarnApplicationMasterRegistrationResponse,
): Buffer {
  const writer = new ProtobufWriter();
  if (response.maximumCapability !== undefined) writer.writeMessage(1, encodeResource(response.maximumCapability));
  if (response.clientToAmTokenMasterKey !== undefined) writer.writeBytes(2, response.clientToAmTokenMasterKey);
  for (const acl of response.applicationAcls) writer.writeMessage(3, acl);
  for (const container of response.containersFromPreviousAttempts) writer.writeMessage(4, container);
  if (response.queue !== undefined) writer.writeString(5, response.queue);
  for (const token of response.nmTokensFromPreviousAttempts) writer.writeMessage(6, token);
  for (const resourceType of response.schedulerResourceTypes) writer.writeEnum(7, resourceType);
  if (response.resourceProfiles !== undefined) writer.writeMessage(8, response.resourceProfiles);
  for (const resourceType of response.resourceTypes) writer.writeMessage(9, resourceType);
  return writer.toBuffer();
}

export function decodeRegisterApplicationMasterResponse(
  bytes: Uint8Array,
): YarnApplicationMasterRegistrationResponse {
  const reader = new ProtobufReader(bytes);
  let maximumCapability: YarnResource | undefined;
  let clientToAmTokenMasterKey: Buffer | undefined;
  const applicationAcls: Buffer[] = [];
  const containersFromPreviousAttempts: Buffer[] = [];
  let queue: string | undefined;
  const nmTokensFromPreviousAttempts: Buffer[] = [];
  const schedulerResourceTypes: number[] = [];
  let resourceProfiles: Buffer | undefined;
  const resourceTypes: Buffer[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) maximumCapability = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 2) clientToAmTokenMasterKey = reader.readBytes(field);
    else if (field.fieldNumber === 3) applicationAcls.push(reader.readBytes(field));
    else if (field.fieldNumber === 4) containersFromPreviousAttempts.push(reader.readBytes(field));
    else if (field.fieldNumber === 5) queue = reader.readString(field);
    else if (field.fieldNumber === 6) nmTokensFromPreviousAttempts.push(reader.readBytes(field));
    else if (field.fieldNumber === 7) schedulerResourceTypes.push(reader.readEnum(field));
    else if (field.fieldNumber === 8) resourceProfiles = reader.readBytes(field);
    else if (field.fieldNumber === 9) resourceTypes.push(reader.readBytes(field));
    else reader.skipField(field);
  }
  return {
    ...(maximumCapability === undefined ? {} : { maximumCapability }),
    ...(clientToAmTokenMasterKey === undefined ? {} : { clientToAmTokenMasterKey }),
    applicationAcls,
    containersFromPreviousAttempts,
    ...(queue === undefined ? {} : { queue }),
    nmTokensFromPreviousAttempts,
    schedulerResourceTypes,
    ...(resourceProfiles === undefined ? {} : { resourceProfiles }),
    resourceTypes,
  };
}

export function encodeAllocateRequest(request: YarnAllocateRequest): Buffer {
  const writer = new ProtobufWriter();
  for (const ask of request.asks ?? []) writer.writeMessage(1, ask);
  for (const release of request.releases ?? []) writer.writeMessage(2, release);
  if (request.blacklistRequest !== undefined) writer.writeMessage(3, request.blacklistRequest);
  writer.writeInt32(4, request.responseId);
  if (request.progress !== undefined) writer.writeFloat(5, request.progress);
  for (const update of request.updateRequests ?? []) writer.writeMessage(7, update);
  for (const schedulingRequest of request.schedulingRequests ?? []) writer.writeMessage(10, schedulingRequest);
  if (request.trackingUrl !== undefined) writer.writeString(11, request.trackingUrl);
  return writer.toBuffer();
}

export function decodeAllocateRequest(bytes: Uint8Array): YarnAllocateRequest {
  const reader = new ProtobufReader(bytes);
  const asks: Buffer[] = [];
  const releases: Buffer[] = [];
  let blacklistRequest: Buffer | undefined;
  let responseId = 0;
  let progress: number | undefined;
  const updateRequests: Buffer[] = [];
  const schedulingRequests: Buffer[] = [];
  let trackingUrl: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) asks.push(reader.readBytes(field));
    else if (field.fieldNumber === 2) releases.push(reader.readBytes(field));
    else if (field.fieldNumber === 3) blacklistRequest = reader.readBytes(field);
    else if (field.fieldNumber === 4) responseId = reader.readInt32(field);
    else if (field.fieldNumber === 5) progress = reader.readFloat(field);
    else if (field.fieldNumber === 7) updateRequests.push(reader.readBytes(field));
    else if (field.fieldNumber === 10) schedulingRequests.push(reader.readBytes(field));
    else if (field.fieldNumber === 11) trackingUrl = reader.readString(field);
    else reader.skipField(field);
  }
  return {
    asks,
    releases,
    ...(blacklistRequest === undefined ? {} : { blacklistRequest }),
    responseId,
    ...(progress === undefined ? {} : { progress }),
    updateRequests,
    schedulingRequests,
    ...(trackingUrl === undefined ? {} : { trackingUrl }),
  };
}

export function encodeAllocateResponse(response: YarnAllocateResponse): Buffer {
  const writer = new ProtobufWriter();
  if (response.command !== undefined) writer.writeEnum(1, response.command);
  writer.writeInt32(2, response.responseId);
  for (const container of response.allocatedContainers) writer.writeMessage(3, container);
  for (const status of response.completedContainerStatuses) writer.writeMessage(4, status);
  if (response.limit !== undefined) writer.writeMessage(5, encodeResource(response.limit));
  for (const node of response.updatedNodes) writer.writeMessage(6, node);
  if (response.numClusterNodes !== undefined) writer.writeInt32(7, response.numClusterNodes);
  if (response.preemptionMessage !== undefined) writer.writeMessage(8, response.preemptionMessage);
  for (const token of response.nmTokens) writer.writeMessage(9, token);
  if (response.amRmToken !== undefined) writer.writeMessage(12, response.amRmToken);
  if (response.applicationPriority !== undefined) writer.writeMessage(13, response.applicationPriority);
  if (response.collectorInfo !== undefined) writer.writeMessage(14, response.collectorInfo);
  for (const error of response.updateErrors) writer.writeMessage(15, error);
  for (const container of response.updatedContainers) writer.writeMessage(16, container);
  for (const container of response.containersFromPreviousAttempts) writer.writeMessage(17, container);
  for (const rejected of response.rejectedSchedulingRequests) writer.writeMessage(18, rejected);
  if (response.enhancedHeadroom !== undefined) writer.writeMessage(19, response.enhancedHeadroom);
  return writer.toBuffer();
}

export function decodeAllocateResponse(bytes: Uint8Array): YarnAllocateResponse {
  const reader = new ProtobufReader(bytes);
  let command: number | undefined;
  let responseId = 0;
  const allocatedContainers: Buffer[] = [];
  const completedContainerStatuses: Buffer[] = [];
  let limit: YarnResource | undefined;
  const updatedNodes: Buffer[] = [];
  let numClusterNodes: number | undefined;
  let preemptionMessage: Buffer | undefined;
  const nmTokens: Buffer[] = [];
  let amRmToken: Buffer | undefined;
  let applicationPriority: Buffer | undefined;
  let collectorInfo: Buffer | undefined;
  const updateErrors: Buffer[] = [];
  const updatedContainers: Buffer[] = [];
  const containersFromPreviousAttempts: Buffer[] = [];
  const rejectedSchedulingRequests: Buffer[] = [];
  let enhancedHeadroom: Buffer | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) command = reader.readEnum(field);
    else if (field.fieldNumber === 2) responseId = reader.readInt32(field);
    else if (field.fieldNumber === 3) allocatedContainers.push(reader.readBytes(field));
    else if (field.fieldNumber === 4) completedContainerStatuses.push(reader.readBytes(field));
    else if (field.fieldNumber === 5) limit = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 6) updatedNodes.push(reader.readBytes(field));
    else if (field.fieldNumber === 7) numClusterNodes = reader.readInt32(field);
    else if (field.fieldNumber === 8) preemptionMessage = reader.readBytes(field);
    else if (field.fieldNumber === 9) nmTokens.push(reader.readBytes(field));
    else if (field.fieldNumber === 12) amRmToken = reader.readBytes(field);
    else if (field.fieldNumber === 13) applicationPriority = reader.readBytes(field);
    else if (field.fieldNumber === 14) collectorInfo = reader.readBytes(field);
    else if (field.fieldNumber === 15) updateErrors.push(reader.readBytes(field));
    else if (field.fieldNumber === 16) updatedContainers.push(reader.readBytes(field));
    else if (field.fieldNumber === 17) containersFromPreviousAttempts.push(reader.readBytes(field));
    else if (field.fieldNumber === 18) rejectedSchedulingRequests.push(reader.readBytes(field));
    else if (field.fieldNumber === 19) enhancedHeadroom = reader.readBytes(field);
    else reader.skipField(field);
  }
  return {
    ...(command === undefined ? {} : { command }),
    responseId,
    allocatedContainers,
    completedContainerStatuses,
    ...(limit === undefined ? {} : { limit }),
    updatedNodes,
    ...(numClusterNodes === undefined ? {} : { numClusterNodes }),
    ...(preemptionMessage === undefined ? {} : { preemptionMessage }),
    nmTokens,
    ...(amRmToken === undefined ? {} : { amRmToken }),
    ...(applicationPriority === undefined ? {} : { applicationPriority }),
    ...(collectorInfo === undefined ? {} : { collectorInfo }),
    updateErrors,
    updatedContainers,
    containersFromPreviousAttempts,
    rejectedSchedulingRequests,
    ...(enhancedHeadroom === undefined ? {} : { enhancedHeadroom }),
  };
}

export function encodeFinishApplicationMasterRequest(request: YarnApplicationMasterFinishRequest): Buffer {
  const writer = new ProtobufWriter();
  if (request.diagnostics !== undefined) writer.writeString(1, request.diagnostics);
  if (request.trackingUrl !== undefined) writer.writeString(2, request.trackingUrl);
  if (request.finalStatus !== undefined) writer.writeEnum(3, request.finalStatus);
  return writer.toBuffer();
}

export function decodeFinishApplicationMasterRequest(bytes: Uint8Array): YarnApplicationMasterFinishRequest {
  const reader = new ProtobufReader(bytes);
  let diagnostics: string | undefined;
  let trackingUrl: string | undefined;
  let finalStatus: number | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) diagnostics = reader.readString(field);
    else if (field.fieldNumber === 2) trackingUrl = reader.readString(field);
    else if (field.fieldNumber === 3) finalStatus = reader.readEnum(field);
    else reader.skipField(field);
  }
  return {
    ...(diagnostics === undefined ? {} : { diagnostics }),
    ...(trackingUrl === undefined ? {} : { trackingUrl }),
    ...(finalStatus === undefined ? {} : { finalStatus }),
  };
}

export function encodeFinishApplicationMasterResponse(response: YarnApplicationMasterFinishResponse): Buffer {
  return new ProtobufWriter().writeBool(1, response.isUnregistered).toBuffer();
}

export function decodeFinishApplicationMasterResponse(bytes: Uint8Array): YarnApplicationMasterFinishResponse {
  const reader = new ProtobufReader(bytes);
  let isUnregistered = false;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) isUnregistered = reader.readBool(field);
    else reader.skipField(field);
  }
  return { isUnregistered };
}

export function requireAttemptIdentity(authenticatedUser: string | undefined): string {
  if (authenticatedUser === undefined || authenticatedUser.length === 0) {
    throw new IOException('ApplicationMaster request requires an authenticated AMRM token');
  }
  return authenticatedUser;
}
