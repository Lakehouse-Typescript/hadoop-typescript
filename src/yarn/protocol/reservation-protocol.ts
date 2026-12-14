import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { decodeResource, encodeResource, type YarnResource } from './application-client-protocol.js';
import {
  decodeReservationId,
  encodeReservationId,
  validateReservationId,
  type YarnReservationId,
} from './reservation-id.js';

export { decodeReservationId, encodeReservationId } from './reservation-id.js';
export type { YarnReservationId } from './reservation-id.js';

export enum YarnReservationRequestInterpreter {
  ANY = 0,
  ALL = 1,
  ORDER = 2,
  ORDER_NO_GAP = 3,
}

export interface YarnReservationRequest {
  readonly capability?: YarnResource;
  readonly numContainers?: number;
  readonly concurrency?: number;
  readonly duration?: bigint;
}

export interface YarnReservationRequests {
  readonly reservationResources: readonly YarnReservationRequest[];
  readonly interpreter?: YarnReservationRequestInterpreter;
}

export interface YarnReservationDefinition {
  readonly reservationRequests?: YarnReservationRequests;
  readonly arrival?: bigint;
  readonly deadline?: bigint;
  readonly reservationName?: string;
  readonly recurrenceExpression?: string;
  readonly priority?: number;
}

export interface YarnResourceAllocationRequest {
  readonly startTime?: bigint;
  readonly endTime?: bigint;
  readonly resource?: YarnResource;
}

export interface YarnReservationAllocationState {
  readonly reservationDefinition?: YarnReservationDefinition;
  readonly allocationRequests: readonly YarnResourceAllocationRequest[];
  readonly startTime?: bigint;
  readonly endTime?: bigint;
  readonly user?: string;
  readonly containsGangs?: boolean;
  readonly acceptanceTime?: bigint;
  readonly reservationId?: YarnReservationId;
}

export interface YarnReservationSubmissionRequest {
  readonly queue?: string;
  readonly reservationDefinition?: YarnReservationDefinition;
  readonly reservationId?: YarnReservationId;
}

export interface YarnReservationUpdateRequest {
  readonly reservationDefinition?: YarnReservationDefinition;
  readonly reservationId?: YarnReservationId;
}

export interface YarnReservationListRequest {
  readonly queue?: string;
  readonly reservationId?: string;
  readonly startTime?: bigint;
  readonly endTime?: bigint;
  readonly includeResourceAllocations?: boolean;
}

export function encodeGetNewReservationResponse(reservationId: YarnReservationId): Buffer {
  return new ProtobufWriter()
    .writeMessage(1, encodeReservationId(reservationId))
    .toBuffer();
}

export function decodeGetNewReservationResponse(bytes: Uint8Array): YarnReservationId {
  const reader = new ProtobufReader(bytes);
  let reservationId: YarnReservationId | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) reservationId = decodeReservationId(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (reservationId === undefined) {
    throw new IOException('GetNewReservationResponseProto is missing reservation_id');
  }
  return reservationId;
}

export function encodeReservationRequest(request: YarnReservationRequest): Buffer {
  const writer = new ProtobufWriter();
  if (request.capability !== undefined) writer.writeMessage(1, encodeResource(request.capability));
  if (request.numContainers !== undefined) writer.writeInt32(2, request.numContainers);
  if (request.concurrency !== undefined) writer.writeInt32(3, request.concurrency);
  if (request.duration !== undefined) writer.writeInt64(4, request.duration);
  return writer.toBuffer();
}

export function decodeReservationRequest(bytes: Uint8Array): YarnReservationRequest {
  const reader = new ProtobufReader(bytes);
  let capability: YarnResource | undefined;
  let numContainers = 1;
  let concurrency = 1;
  let duration = -1n;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) capability = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 2) numContainers = reader.readInt32(field);
    else if (field.fieldNumber === 3) concurrency = reader.readInt32(field);
    else if (field.fieldNumber === 4) duration = reader.readInt64(field);
    else reader.skipField(field);
  }
  return {
    ...(capability === undefined ? {} : { capability }),
    numContainers,
    concurrency,
    duration,
  };
}

export function encodeReservationRequests(requests: YarnReservationRequests): Buffer {
  const writer = new ProtobufWriter();
  for (const request of requests.reservationResources) {
    writer.writeMessage(1, encodeReservationRequest(request));
  }
  if (requests.interpreter !== undefined) {
    assertReservationRequestInterpreter(requests.interpreter);
    writer.writeEnum(2, requests.interpreter);
  }
  return writer.toBuffer();
}

export function decodeReservationRequests(bytes: Uint8Array): YarnReservationRequests {
  const reader = new ProtobufReader(bytes);
  const reservationResources: YarnReservationRequest[] = [];
  let interpreter = YarnReservationRequestInterpreter.ALL;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) reservationResources.push(decodeReservationRequest(reader.readBytes(field)));
    else if (field.fieldNumber === 2) {
      const value = reader.readEnum(field);
      if (isReservationRequestInterpreter(value)) interpreter = value;
    } else reader.skipField(field);
  }
  return { reservationResources, interpreter };
}

export function encodeReservationDefinition(definition: YarnReservationDefinition): Buffer {
  const writer = new ProtobufWriter();
  if (definition.reservationRequests !== undefined) {
    writer.writeMessage(1, encodeReservationRequests(definition.reservationRequests));
  }
  if (definition.arrival !== undefined) writer.writeInt64(2, definition.arrival);
  if (definition.deadline !== undefined) writer.writeInt64(3, definition.deadline);
  if (definition.reservationName !== undefined) writer.writeString(4, definition.reservationName);
  if (definition.recurrenceExpression !== undefined) writer.writeString(5, definition.recurrenceExpression);
  if (definition.priority !== undefined) {
    writer.writeMessage(6, new ProtobufWriter().writeInt32(1, definition.priority).toBuffer());
  }
  return writer.toBuffer();
}

export function decodeReservationDefinition(bytes: Uint8Array): YarnReservationDefinition {
  const reader = new ProtobufReader(bytes);
  let reservationRequests: YarnReservationRequests | undefined;
  let arrival: bigint | undefined;
  let deadline: bigint | undefined;
  let reservationName: string | undefined;
  let recurrenceExpression = '0';
  let priority: number | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) reservationRequests = decodeReservationRequests(reader.readBytes(field));
    else if (field.fieldNumber === 2) arrival = reader.readInt64(field);
    else if (field.fieldNumber === 3) deadline = reader.readInt64(field);
    else if (field.fieldNumber === 4) reservationName = reader.readString(field);
    else if (field.fieldNumber === 5) recurrenceExpression = reader.readString(field);
    else if (field.fieldNumber === 6) priority = decodeReservationPriority(reader.readBytes(field));
    else reader.skipField(field);
  }
  return {
    ...(reservationRequests === undefined ? {} : { reservationRequests }),
    ...(arrival === undefined ? {} : { arrival }),
    ...(deadline === undefined ? {} : { deadline }),
    ...(reservationName === undefined ? {} : { reservationName }),
    recurrenceExpression,
    ...(priority === undefined ? {} : { priority }),
  };
}

export function encodeResourceAllocationRequest(request: YarnResourceAllocationRequest): Buffer {
  const writer = new ProtobufWriter();
  if (request.startTime !== undefined) writer.writeInt64(1, request.startTime);
  if (request.endTime !== undefined) writer.writeInt64(2, request.endTime);
  if (request.resource !== undefined) writer.writeMessage(3, encodeResource(request.resource));
  return writer.toBuffer();
}

export function decodeResourceAllocationRequest(bytes: Uint8Array): YarnResourceAllocationRequest {
  const reader = new ProtobufReader(bytes);
  let startTime: bigint | undefined;
  let endTime: bigint | undefined;
  let resource: YarnResource | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) startTime = reader.readInt64(field);
    else if (field.fieldNumber === 2) endTime = reader.readInt64(field);
    else if (field.fieldNumber === 3) resource = decodeResource(reader.readBytes(field));
    else reader.skipField(field);
  }
  return {
    ...(startTime === undefined ? {} : { startTime }),
    ...(endTime === undefined ? {} : { endTime }),
    ...(resource === undefined ? {} : { resource }),
  };
}

export function encodeReservationAllocationState(state: YarnReservationAllocationState): Buffer {
  const writer = new ProtobufWriter();
  if (state.reservationDefinition !== undefined) {
    writer.writeMessage(1, encodeReservationDefinition(state.reservationDefinition));
  }
  for (const allocation of state.allocationRequests) {
    writer.writeMessage(2, encodeResourceAllocationRequest(allocation));
  }
  if (state.startTime !== undefined) writer.writeInt64(3, state.startTime);
  if (state.endTime !== undefined) writer.writeInt64(4, state.endTime);
  if (state.user !== undefined) writer.writeString(5, state.user);
  if (state.containsGangs !== undefined) writer.writeBool(6, state.containsGangs);
  if (state.acceptanceTime !== undefined) writer.writeInt64(7, state.acceptanceTime);
  if (state.reservationId !== undefined) writer.writeMessage(8, encodeReservationId(state.reservationId));
  return writer.toBuffer();
}

export function decodeReservationAllocationState(bytes: Uint8Array): YarnReservationAllocationState {
  const reader = new ProtobufReader(bytes);
  let reservationDefinition: YarnReservationDefinition | undefined;
  const allocationRequests: YarnResourceAllocationRequest[] = [];
  let startTime: bigint | undefined;
  let endTime: bigint | undefined;
  let user: string | undefined;
  let containsGangs: boolean | undefined;
  let acceptanceTime: bigint | undefined;
  let reservationId: YarnReservationId | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) reservationDefinition = decodeReservationDefinition(reader.readBytes(field));
    else if (field.fieldNumber === 2) allocationRequests.push(decodeResourceAllocationRequest(reader.readBytes(field)));
    else if (field.fieldNumber === 3) startTime = reader.readInt64(field);
    else if (field.fieldNumber === 4) endTime = reader.readInt64(field);
    else if (field.fieldNumber === 5) user = reader.readString(field);
    else if (field.fieldNumber === 6) containsGangs = reader.readBool(field);
    else if (field.fieldNumber === 7) acceptanceTime = reader.readInt64(field);
    else if (field.fieldNumber === 8) reservationId = decodeReservationId(reader.readBytes(field));
    else reader.skipField(field);
  }
  return {
    ...(reservationDefinition === undefined ? {} : { reservationDefinition }),
    allocationRequests,
    ...(startTime === undefined ? {} : { startTime }),
    ...(endTime === undefined ? {} : { endTime }),
    ...(user === undefined ? {} : { user }),
    ...(containsGangs === undefined ? {} : { containsGangs }),
    ...(acceptanceTime === undefined ? {} : { acceptanceTime }),
    ...(reservationId === undefined ? {} : { reservationId }),
  };
}

export function encodeReservationSubmissionRequest(request: YarnReservationSubmissionRequest): Buffer {
  const writer = new ProtobufWriter();
  if (request.queue !== undefined) writer.writeString(1, request.queue);
  if (request.reservationDefinition !== undefined) {
    writer.writeMessage(2, encodeReservationDefinition(request.reservationDefinition));
  }
  if (request.reservationId !== undefined) writer.writeMessage(3, encodeReservationId(request.reservationId));
  return writer.toBuffer();
}

export function decodeReservationSubmissionRequest(bytes: Uint8Array): YarnReservationSubmissionRequest {
  const reader = new ProtobufReader(bytes);
  let queue: string | undefined;
  let reservationDefinition: YarnReservationDefinition | undefined;
  let reservationId: YarnReservationId | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) queue = reader.readString(field);
    else if (field.fieldNumber === 2) reservationDefinition = decodeReservationDefinition(reader.readBytes(field));
    else if (field.fieldNumber === 3) reservationId = decodeReservationId(reader.readBytes(field));
    else reader.skipField(field);
  }
  return {
    ...(queue === undefined ? {} : { queue }),
    ...(reservationDefinition === undefined ? {} : { reservationDefinition }),
    ...(reservationId === undefined ? {} : { reservationId }),
  };
}

export function encodeReservationUpdateRequest(request: YarnReservationUpdateRequest): Buffer {
  const writer = new ProtobufWriter();
  if (request.reservationDefinition !== undefined) {
    writer.writeMessage(1, encodeReservationDefinition(request.reservationDefinition));
  }
  if (request.reservationId !== undefined) writer.writeMessage(2, encodeReservationId(request.reservationId));
  return writer.toBuffer();
}

export function decodeReservationUpdateRequest(bytes: Uint8Array): YarnReservationUpdateRequest {
  const reader = new ProtobufReader(bytes);
  let reservationDefinition: YarnReservationDefinition | undefined;
  let reservationId: YarnReservationId | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) reservationDefinition = decodeReservationDefinition(reader.readBytes(field));
    else if (field.fieldNumber === 2) reservationId = decodeReservationId(reader.readBytes(field));
    else reader.skipField(field);
  }
  return {
    ...(reservationDefinition === undefined ? {} : { reservationDefinition }),
    ...(reservationId === undefined ? {} : { reservationId }),
  };
}

export function encodeReservationDeleteRequest(reservationId: YarnReservationId): Buffer {
  return new ProtobufWriter().writeMessage(1, encodeReservationId(reservationId)).toBuffer();
}

export function decodeReservationDeleteRequest(bytes: Uint8Array): YarnReservationId | undefined {
  const reader = new ProtobufReader(bytes);
  let reservationId: YarnReservationId | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) reservationId = decodeReservationId(reader.readBytes(field));
    else reader.skipField(field);
  }
  return reservationId;
}

export function encodeReservationListRequest(request: YarnReservationListRequest): Buffer {
  const writer = new ProtobufWriter();
  if (request.queue !== undefined) writer.writeString(1, request.queue);
  if (request.reservationId !== undefined) writer.writeString(3, request.reservationId);
  if (request.startTime !== undefined) writer.writeInt64(4, request.startTime);
  if (request.endTime !== undefined) writer.writeInt64(5, request.endTime);
  if (request.includeResourceAllocations !== undefined) {
    writer.writeBool(6, request.includeResourceAllocations);
  }
  return writer.toBuffer();
}

export function decodeReservationListRequest(bytes: Uint8Array): YarnReservationListRequest {
  const reader = new ProtobufReader(bytes);
  let queue: string | undefined;
  let reservationId: string | undefined;
  let startTime: bigint | undefined;
  let endTime: bigint | undefined;
  let includeResourceAllocations: boolean | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) queue = reader.readString(field);
    else if (field.fieldNumber === 3) reservationId = reader.readString(field);
    else if (field.fieldNumber === 4) startTime = reader.readInt64(field);
    else if (field.fieldNumber === 5) endTime = reader.readInt64(field);
    else if (field.fieldNumber === 6) includeResourceAllocations = reader.readBool(field);
    else reader.skipField(field);
  }
  return {
    ...(queue === undefined ? {} : { queue }),
    ...(reservationId === undefined ? {} : { reservationId }),
    ...(startTime === undefined ? {} : { startTime }),
    ...(endTime === undefined ? {} : { endTime }),
    ...(includeResourceAllocations === undefined ? {} : { includeResourceAllocations }),
  };
}

export function encodeReservationListResponse(states: readonly YarnReservationAllocationState[]): Buffer {
  const writer = new ProtobufWriter();
  for (const state of states) writer.writeMessage(1, encodeReservationAllocationState(state));
  return writer.toBuffer();
}

export function decodeReservationListResponse(bytes: Uint8Array): readonly YarnReservationAllocationState[] {
  const reader = new ProtobufReader(bytes);
  const states: YarnReservationAllocationState[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) states.push(decodeReservationAllocationState(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return states;
}

export function formatReservationId(reservationId: YarnReservationId): string {
  validateReservationId(reservationId);
  const idMagnitude = reservationId.id < 0n ? -reservationId.id : reservationId.id;
  const formattedId = `${reservationId.id < 0n ? '-' : ''}${idMagnitude.toString().padStart(4, '0')}`;
  return `reservation_${reservationId.clusterTimestamp}_${formattedId}`;
}

export function parseReservationId(value: string): YarnReservationId {
  if (!value.startsWith('reservation_')) {
    throw new IOException(`The specified reservation ID is invalid: ${value}`);
  }
  const parts = value.split('_');
  if (parts.length !== 3 || !/^[+-]?\d+$/.test(parts[1]!) || !/^[+-]?\d+$/.test(parts[2]!)) {
    throw new IOException(`The specified reservation ID is not parseable: ${value}`);
  }
  const reservationId = {
    clusterTimestamp: BigInt(parts[1]!),
    id: BigInt(parts[2]!),
  };
  validateReservationId(reservationId);
  return reservationId;
}

function decodeReservationPriority(bytes: Uint8Array): number {
  const reader = new ProtobufReader(bytes);
  let priority = 0;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) priority = reader.readInt32(field);
    else reader.skipField(field);
  }
  return priority;
}

function assertReservationRequestInterpreter(value: YarnReservationRequestInterpreter): void {
  if (!isReservationRequestInterpreter(value)) {
    throw new RangeError(`Invalid YARN reservation request interpreter: ${value}`);
  }
}

function isReservationRequestInterpreter(value: number): value is YarnReservationRequestInterpreter {
  return value === YarnReservationRequestInterpreter.ANY
    || value === YarnReservationRequestInterpreter.ALL
    || value === YarnReservationRequestInterpreter.ORDER
    || value === YarnReservationRequestInterpreter.ORDER_NO_GAP;
}
