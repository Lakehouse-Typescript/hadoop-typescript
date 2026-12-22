import { expect, it } from 'vitest';
import { ProtobufWriter } from '../src/common/io/index.js';
import {
  decodeGetNewReservationResponse, decodeReservationAllocationState, decodeReservationDefinition,
  decodeReservationDeleteRequest, decodeReservationListRequest, decodeReservationListResponse,
  decodeReservationRequest, decodeReservationRequests, decodeReservationSubmissionRequest, decodeReservationUpdateRequest,
  decodeResourceAllocationRequest, encodeGetNewReservationResponse, encodeReservationAllocationState,
  encodeReservationDefinition, encodeReservationDeleteRequest, encodeReservationListRequest,
  encodeReservationListResponse, encodeReservationRequest, encodeReservationRequests,
  encodeReservationSubmissionRequest, encodeReservationUpdateRequest, encodeResourceAllocationRequest,
  formatReservationId, parseReservationId, YarnReservationRequestInterpreter,
} from '../src/yarn/protocol/reservation-protocol.js';

const future = new ProtobufWriter().writeUInt32(99, 42).toBuffer();
const extended = bytes => Buffer.concat([bytes, future]);
const id = { clusterTimestamp: 12345n, id: 7n };
const resource = { memory: 4096n, virtualCores: 2 };
const request = { capability: resource, numContainers: 4, concurrency: 2, duration: 1000n };
const requests = { reservationResources: [request], interpreter: YarnReservationRequestInterpreter.ORDER_NO_GAP };
const definition = { reservationRequests: requests, arrival: 100n, deadline: 5000n,
  reservationName: 'batch', recurrenceExpression: '10000', priority: 3 };
const allocation = { startTime: 100n, endTime: 1100n, resource };
const state = { reservationDefinition: definition, allocationRequests: [allocation], startTime: 100n,
  endTime: 1100n, user: 'user03', containsGangs: true, acceptanceTime: 90n, reservationId: id };

it('round trips reservation lifecycle messages with additional fields', () => {
  const cases = [
    [encodeReservationRequest, decodeReservationRequest, request],
    [encodeReservationRequests, decodeReservationRequests, requests],
    [encodeReservationDefinition, decodeReservationDefinition, definition],
    [encodeResourceAllocationRequest, decodeResourceAllocationRequest, allocation],
    [encodeReservationAllocationState, decodeReservationAllocationState, state],
    [encodeReservationSubmissionRequest, decodeReservationSubmissionRequest,
      { queue: 'root.plan', reservationDefinition: definition, reservationId: id }],
    [encodeReservationUpdateRequest, decodeReservationUpdateRequest, { reservationDefinition: definition, reservationId: id }],
    [encodeReservationListRequest, decodeReservationListRequest, { queue: 'root.plan', reservationId: formatReservationId(id),
      startTime: 100n, endTime: 1100n, includeResourceAllocations: true }],
    [encodeGetNewReservationResponse, decodeGetNewReservationResponse, id],
    [encodeReservationDeleteRequest, decodeReservationDeleteRequest, id],
  ];
  for (const [encode, decode, value] of cases) expect(decode(extended(encode(value)))).toEqual(value);
  expect(decodeReservationListResponse(extended(encodeReservationListResponse([state])))).toEqual([state]);
  expect(decodeReservationDefinition(new ProtobufWriter().writeMessage(6, extended(
    new ProtobufWriter().writeInt32(1, 4).toBuffer(),
  )).toBuffer())).toEqual({ recurrenceExpression: '0', priority: 4 });
});

it('handles reservation defaults and rejects invalid identifiers or interpreters', () => {
  expect(decodeReservationRequest(Buffer.alloc(0))).toEqual({ numContainers: 1, concurrency: 1, duration: -1n });
  expect(decodeReservationRequests(new ProtobufWriter().writeEnum(2, 99).toBuffer()))
    .toEqual({ reservationResources: [], interpreter: YarnReservationRequestInterpreter.ALL });
  expect(() => encodeReservationRequests({ reservationResources: [], interpreter: 99 })).toThrow(/interpreter/);
  expect(() => decodeGetNewReservationResponse(Buffer.alloc(0))).toThrow(/missing reservation_id/);
  expect(decodeReservationDeleteRequest(Buffer.alloc(0))).toBeUndefined();
  expect(parseReservationId(formatReservationId(id))).toEqual(id);
  const negative = { clusterTimestamp: 12345n, id: -7n };
  expect(parseReservationId(formatReservationId(negative))).toEqual(negative);
  expect(() => parseReservationId('reservation_invalid')).toThrow(/not parseable/);
  expect(() => parseReservationId('other_123_0001')).toThrow(/invalid/);
});
