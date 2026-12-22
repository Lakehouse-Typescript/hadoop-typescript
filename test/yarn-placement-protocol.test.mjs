import { expect, it } from 'vitest';
import { ProtobufWriter } from '../src/common/io/index.js';
import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';
import {
  decodeContainer, decodeContainerId, decodeContainerStatus, decodeContainerTokenIdentifier, decodeYarnContainerToken,
  decodePlacementConstraint, decodePlacementConstraintMapEntry, decodeRejectedSchedulingRequest,
  decodeResourceBlacklistRequest, decodeResourceRequest, decodeSchedulingRequest, encodeContainer, encodeContainerId,
  encodeContainerStatus, encodeContainerTokenIdentifier, encodeYarnContainerToken, encodePlacementConstraint,
  encodePlacementConstraintMapEntry, encodeRejectedSchedulingRequest, encodeResourceRequest, encodeSchedulingRequest,
  formatContainerId, parseContainerId, YarnExecutionType, YarnNodeAttributeOpCode,
  YarnPlacementConstraintCompositeType, YarnPlacementConstraintDelayUnit, YarnPlacementConstraintTargetType,
  YarnSchedulingRequestRejectionReason,
} from '../src/yarn/protocol/scheduling-protocol.js';

const resource = { memory: 1024n, virtualCores: 2 };
const simple = { kind: 'simple', value: { scope: 'node', minCardinality: 0, maxCardinality: 2,
  attributeOpCode: YarnNodeAttributeOpCode.EQ, targetExpressions: [
    { targetType: YarnPlacementConstraintTargetType.NODE_ATTRIBUTE, targetKey: 'rack', targetValues: ['r1', 'r2'] },
    { targetType: YarnPlacementConstraintTargetType.ALLOCATION_TAG, targetValues: ['service'] },
  ] } };
const composite = { kind: 'composite', value: { compositeType: YarnPlacementConstraintCompositeType.DELAYED_OR,
  childConstraints: [simple], timedChildConstraints: [{ placementConstraint: simple, schedulingDelay: 15n,
    delayUnit: YarnPlacementConstraintDelayUnit.OPPORTUNITIES }] } };

it('round trips nested placement constraints and rejected scheduling requests', () => {
  expect(decodePlacementConstraint(encodePlacementConstraint(composite))).toEqual(composite);
  const entry = { allocationTags: ['service', 'web'], placementConstraint: composite };
  expect(decodePlacementConstraintMapEntry(encodePlacementConstraintMapEntry(entry))).toEqual(entry);
  const request = { allocationRequestId: 123n, priority: 4,
    executionType: { executionType: YarnExecutionType.OPPORTUNISTIC, enforceExecutionType: true },
    allocationTags: ['service', 'web'], resourceSizing: { numAllocations: 3, resources: resource },
    placementConstraint: composite };
  expect(decodeSchedulingRequest(encodeSchedulingRequest(request))).toEqual(request);
  const rejection = { reason: YarnSchedulingRequestRejectionReason.COULD_NOT_PLACE_ON_NODE, request };
  expect(decodeRejectedSchedulingRequest(encodeRejectedSchedulingRequest(rejection))).toEqual(rejection);
  const classic = { priority: 5, resourceName: '*', capability: resource, numContainers: 2,
    relaxLocality: false, nodeLabelExpression: 'gpu', allocationRequestId: 12n };
  expect(decodeResourceRequest(addProtobufForwardFields(encodeResourceRequest(classic)))).toEqual(classic);
  const blacklist = new ProtobufWriter().writeString(1, 'bad').writeString(2, 'recovered').toBuffer();
  expect(decodeResourceBlacklistRequest(blacklist)).toEqual({ additions: ['bad'], removals: ['recovered'] });
});

it('reads future fields throughout scheduling and container messages', () => {
  const placement = {};
  const simpleConstraint = { 2: {} };
  const timedConstraint = { 1: placement };
  placement[1] = simpleConstraint;
  placement[2] = { 2: placement, 3: timedConstraint };
  const detailedResource = { ...resource, resourceValueMap: [{ name: 'example.com/gpu', value: 2n, units: '',
    type: 0, tags: ['accelerator'], attributes: [{ key: 'model', value: 'example' }] }] };
  const resourceSchema = { 3: { 6: {} } };
  const request = { allocationRequestId: 123n, priority: 4,
    executionType: { executionType: YarnExecutionType.OPPORTUNISTIC, enforceExecutionType: true },
    allocationTags: ['service'], resourceSizing: { numAllocations: 3, resources: detailedResource }, placementConstraint: composite };
  const requestSchema = { 2: {}, 3: {}, 5: { 2: resourceSchema }, 6: placement };
  const future = (encode, decode, value, schema) => {
    expect(decode(addProtobufForwardFields(encode(value), schema))).toEqual(decode(encode(value)));
  };
  future(encodeSchedulingRequest, decodeSchedulingRequest, request, requestSchema);
  future(encodePlacementConstraintMapEntry, decodePlacementConstraintMapEntry,
    { allocationTags: ['service'], placementConstraint: composite }, { 2: placement });
  future(encodeRejectedSchedulingRequest, decodeRejectedSchedulingRequest,
    { reason: YarnSchedulingRequestRejectionReason.COULD_NOT_PLACE_ON_NODE, request }, { 2: requestSchema });
  const id = { applicationAttemptId: { applicationId: { clusterTimestamp: 123n, id: 5 }, attemptId: 2 }, id: 8n };
  const idSchema = { 1: {}, 2: { 1: {} } };
  const token = { identifier: Buffer.from('identifier'), password: Buffer.from('password'), kind: 'ContainerToken', service: 'node:1' };
  const container = { id, nodeId: { host: 'node', port: 1 }, nodeHttpAddress: 'node:2', resource: detailedResource,
    priority: 4, containerToken: token, executionType: YarnExecutionType.GUARANTEED, allocationRequestId: 123n,
    allocationTags: ['service'] };
  future(encodeContainerId, decodeContainerId, id, idSchema);
  future(encodeYarnContainerToken, decodeYarnContainerToken, token, {});
  future(encodeContainer, decodeContainer, container, { 1: idSchema, 2: {}, 4: resourceSchema, 5: {}, 6: {} });
  future(encodeContainerStatus, decodeContainerStatus, { containerId: id, state: 2, diagnostics: 'running', exitStatus: 0,
    capability: resource }, { 1: idSchema, 5: {} });
  const identifier = { containerId: id, nodeAddress: 'node:1', appSubmitter: 'worker', resource: detailedResource,
    expiryTimeStamp: 1000n, masterKeyId: 1, rmIdentifier: 2n, priority: 4, creationTime: 100n, allocationRequestId: 123n };
  future(encodeContainerTokenIdentifier, decodeContainerTokenIdentifier, identifier, { 1: idSchema, 4: resourceSchema, 8: {} });
});

it('validates placement constraints and scheduling enums', () => {
  expect(() => decodePlacementConstraint(Buffer.alloc(0))).toThrow(/exactly one/);
  expect(() => decodePlacementConstraint(new ProtobufWriter().writeMessage(1, Buffer.alloc(0)).toBuffer()))
    .toThrow(/missing scope/);
  const invalidComposite = new ProtobufWriter().writeMessage(2,
    new ProtobufWriter().writeEnum(1, YarnPlacementConstraintCompositeType.DELAYED_OR)
      .writeMessage(3, Buffer.alloc(0))).toBuffer();
  expect(() => decodePlacementConstraint(invalidComposite)).toThrow(/missing placementConstraint or schedulingDelay/);
  expect(() => encodePlacementConstraint({ kind: 'composite', value: { ...composite.value, compositeType: 99 } }))
    .toThrow(/invalid value/);
  expect(() => encodePlacementConstraint({ kind: 'simple', value: { ...simple.value, attributeOpCode: 99 } }))
    .toThrow(/invalid value/);
  expect(() => decodeRejectedSchedulingRequest(Buffer.alloc(0))).toThrow(/missing reason or request/);
});

it('parses canonical container IDs with and without scheduler epochs', () => {
  for (const id of [8n, (2n << 40n) | 9n]) {
    const container = { applicationAttemptId: { applicationId: { clusterTimestamp: 123n, id: 5 }, attemptId: 2 }, id };
    expect(parseContainerId(formatContainerId(container))).toEqual(container);
  }
  for (const value of ['bad', 'container_e999999999_123_0005_02_000001',
    'container_123_0005_02_9999999999999999', 'container_e00_123_0005_02_000001']) {
    expect(() => parseContainerId(value)).toThrow(/Invalid YARN container ID/);
  }
});
