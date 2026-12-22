import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';
import { expect, it } from 'vitest';
import { ProtobufWriter } from '../src/common/io/index.js';
import {
  decodeMasterKey, decodeNodeHeartbeat, decodeNodeHeartbeatResponse, decodeNodeId, decodeNodeIdRequest,
  decodeNodeRegistration, decodeNodeRegistrationResponse, decodeYarnResourceUtilization,
  encodeMasterKey, encodeNodeHeartbeat, encodeNodeHeartbeatResponse, encodeNodeId, encodeNodeRegistration,
  encodeNodeRegistrationResponse, encodeYarnResourceUtilization, validateYarnResourceUtilization, YarnNodeAction,
} from '../src/yarn/protocol/resource-tracker-protocol.js';

const nodeId = { host: 'worker.example', port: 8041 };
const resource = { memory: 4096n, virtualCores: 4,
  resourceValueMap: [{ name: 'yarn.io/gpu', value: 2n, units: '', type: 1, tags: ['gpu'],
    attributes: [{ key: 'vendor', value: 'example' }] }] };
const key = { keyId: 12, bytes: Buffer.from('key material') };
const labels = [{ name: 'gpu', exclusive: false }];
const attributes = [{ prefix: 'rm.yarn.io', name: 'rack', value: 'r1' }];
const utilization = { physicalMemoryMb: 512, virtualMemoryMb: 1024, cpu: 0.5,
  customResources: new Map([['yarn.io/gpu', 1.5]]) };
const status = { nodeId, responseId: 4, healthy: true, healthReport: 'healthy',
  lastHealthReportTime: 123n, containersStatuses: [Buffer.from('status')],
  containersUtilization: utilization, nodeUtilization: utilization };

it('round trips registration and heartbeat details and optional node metadata', () => {
  const registration = { nodeId, httpPort: 8042, resource, physicalResource: resource,
    version: '3.5.0', nodeLabels: labels, nodeAttributes: attributes, nodeStatus: status };
  expect(decodeNodeRegistration(addProtobufForwardFields(encodeNodeRegistration(registration)))).toEqual({ ...registration, healthy: true });
  const heartbeat = { ...status, nodeLabels: labels, nodeAttributes: attributes,
    lastKnownContainerTokenMasterKey: key, lastKnownNmTokenMasterKey: { ...key, keyId: 13 } };
  expect(decodeNodeHeartbeat(addProtobufForwardFields(encodeNodeHeartbeat(heartbeat)))).toEqual(heartbeat);
  expect(decodeYarnResourceUtilization(addProtobufForwardFields(encodeYarnResourceUtilization(utilization)))).toEqual(utilization);
  expect(decodeNodeIdRequest(new ProtobufWriter().writeMessage(1, encodeNodeId(nodeId)).toBuffer())).toEqual(nodeId);
  expect(decodeMasterKey(addProtobufForwardFields(encodeMasterKey(key)))).toEqual(key);
});

it('round trips ResourceManager registration and heartbeat responses', () => {
  const registration = { action: YarnNodeAction.NORMAL, rmIdentifier: 123n, rmVersion: '3.5.0',
    diagnosticsMessage: 'ready', resource, containerTokenMasterKey: key,
    nmTokenMasterKey: { ...key, keyId: 13 }, areNodeLabelsAcceptedByRM: true,
    areNodeAttributesAcceptedByRM: false };
  expect(decodeNodeRegistrationResponse(addProtobufForwardFields(encodeNodeRegistrationResponse(registration)))).toEqual(registration);
  const heartbeat = { action: YarnNodeAction.RESYNC, responseId: 6,
    containersToCleanup: [{ applicationAttemptId: { applicationId: { clusterTimestamp: 10n, id: 1 }, attemptId: 2 }, id: 3n }],
    resource, nextHeartbeatIntervalMs: 1000n, diagnosticsMessage: 'resync',
    containerTokenMasterKey: key, nmTokenMasterKey: key,
    areNodeLabelsAcceptedByRM: false, areNodeAttributesAcceptedByRM: true };
  expect(decodeNodeHeartbeatResponse(addProtobufForwardFields(encodeNodeHeartbeatResponse(heartbeat)))).toEqual(heartbeat);
  expect(decodeNodeHeartbeatResponse(addProtobufForwardFields(encodeNodeHeartbeatResponse({ action: YarnNodeAction.NORMAL }))))
    .toEqual({ action: YarnNodeAction.NORMAL });
});

it('validates utilization, node identity and registration fields', () => {
  for (const change of [
    { physicalMemoryMb: -1 }, { physicalMemoryMb: 2 ** 31 }, { virtualMemoryMb: 1.5 },
    { virtualMemoryMb: -1 }, { cpu: NaN }, { cpu: -1 }, { cpu: 1e100 },
    { customResources: new Map([['', 1]]) }, { customResources: new Map([['gpu', -1]]) },
    { customResources: new Map([['gpu', Infinity]]) },
  ]) expect(() => validateYarnResourceUtilization({ ...utilization, ...change })).toThrow();
  expect(() => decodeYarnResourceUtilization(new ProtobufWriter().writeMessage(4, Buffer.alloc(0)).toBuffer()))
    .toThrow(/missing a key or value/);
  expect(() => decodeNodeId(encodeNodeId({ host: '', port: 10 }))).toThrow(/host/);
  expect(() => decodeNodeId(encodeNodeId({ host: 'worker', port: 65536 }))).toThrow(/port/);
  expect(() => decodeNodeId(Buffer.alloc(0))).toThrow(/missing host or port/);
  expect(() => decodeNodeIdRequest(Buffer.alloc(0))).toThrow(/missing node_id/);
  expect(() => decodeNodeHeartbeat(Buffer.alloc(0))).toThrow(/missing node_status/);
  expect(() => decodeNodeRegistration(Buffer.alloc(0))).toThrow(/missing node_id/);
  expect(() => decodeNodeRegistration(addProtobufForwardFields(encodeNodeRegistration({ nodeId, httpPort: 8042, resource,
    nodeStatus: { ...status, nodeId: { host: 'other', port: 8041 } } })))).toThrow(/another NodeManager/);
  expect(() => decodeNodeRegistration(addProtobufForwardFields(encodeNodeRegistration({ nodeId, httpPort: -1, resource })))).toThrow(/HTTP port/);
  expect(() => encodeMasterKey({ keyId: 2 ** 31, bytes: Buffer.from('a') })).toThrow(/master key ID/);
  expect(() => encodeMasterKey({ keyId: 1, bytes: Buffer.alloc(0) })).toThrow(/must not be empty/);
  expect(() => decodeMasterKey(Buffer.alloc(0))).toThrow(/missing key_id/);
});
