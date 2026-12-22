import { expect, it } from 'vitest';
import { ProtobufWriter } from '../src/common/io/index.js';
import * as attributes from '../src/yarn/protocol/node-attribute-protocol.js';
import * as attributeRecords from '../src/yarn/protocol/node-attribute-record.js';
import * as labels from '../src/yarn/protocol/node-label-protocol.js';
import * as labelRecords from '../src/yarn/protocol/node-label-record.js';
import * as resources from '../src/yarn/protocol/node-resource-protocol.js';
import * as decommission from '../src/yarn/protocol/node-decommission-protocol.js';
import * as profiles from '../src/yarn/protocol/resource-profile-protocol.js';
import * as amrm from '../src/yarn/protocol/amrm-token.js';
import * as nm from '../src/yarn/protocol/nm-token.js';
import * as groups from '../src/yarn/protocol/user-group-protocol.js';
import * as preemption from '../src/yarn/protocol/preemption-protocol.js';
import * as queues from '../src/yarn/protocol/queue-protocol.js';
import * as tracker from '../src/yarn/protocol/resource-tracker-protocol.js';
import * as containers from '../src/yarn/protocol/container-management-protocol.js';
import * as scheduling from '../src/yarn/protocol/scheduling-protocol.js';
import * as applications from '../src/yarn/protocol/application-client-protocol.js';
import * as listing from '../src/yarn/protocol/cluster-listing-protocol.js';
import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';

function checkFutureFields(encode, decode, value, nested = {}) {
  const bytes = encode(value);
  expect(decode(addProtobufForwardFields(bytes, nested))).toEqual(decode(bytes));
}

const node = { host: 'worker', port: 8041 };
const key = { prefix: 'rm.yarn.io', name: 'rack' };
const attribute = { ...key, value: 'east' };
const label = { name: 'gpu', exclusive: false };
const resource = { memory: 4096n, virtualCores: 4,
  resourceValueMap: [{ name: 'example.com/gpu', value: 2n, units: '' }] };
const resourceFields = { 3: { 6: {} } };

it('preserves node attributes when nested messages contain future fields', () => {
  const mappings = [{ node: node.host, attributes: [attribute] }];
  const attributeFields = { 1: {} };
  checkFutureFields(attributeRecords.encodeYarnNodeAttribute, attributeRecords.decodeYarnNodeAttribute,
    attribute, attributeFields);
  checkFutureFields(attributeRecords.encodeYarnNodeAttributes, attributeRecords.decodeYarnNodeAttributes,
    [attribute], { 1: attributeFields });
  checkFutureFields(attributes.encodeYarnNodeAttributeMappingRequest, attributes.decodeYarnNodeAttributeMappingRequest,
    { operation: attributes.YarnNodeAttributeMappingOperation.ADD, mappings, failOnUnknownNodes: true },
    { 2: { 2: attributeFields } });
  checkFutureFields(attributes.encodeYarnNodeAttributeKeys, attributes.decodeYarnNodeAttributeKeys, [key], { 1: {} });
  checkFutureFields(attributes.encodeYarnNodeAttributeInfos, attributes.decodeYarnNodeAttributeInfos,
    [{ ...key, type: 'STRING' }], { 1: { 1: {} } });
  checkFutureFields(attributes.encodeYarnNodeAttributeHosts, attributes.decodeYarnNodeAttributeHosts, [node.host]);
  checkFutureFields(attributes.encodeYarnNodeToAttributesResponse, attributes.decodeYarnNodeToAttributesResponse,
    mappings, { 1: { 2: attributeFields } });
  checkFutureFields(attributes.encodeYarnAttributesToNodes, attributes.decodeYarnAttributesToNodes,
    [{ attribute: key, nodes: [{ host: node.host, value: attribute.value }] }], { 1: { 1: {}, 2: {} } });
});

it('preserves node labels, resource updates, and profiles with future fields', () => {
  const mapping = [{ nodeId: node, labels: [label.name] }];
  checkFutureFields(labelRecords.encodeNodeLabel, labelRecords.decodeNodeLabel, label);
  checkFutureFields(labelRecords.encodeNodeLabelsProto, labelRecords.decodeNodeLabelsProto, [label], { 1: {} });
  checkFutureFields(labels.encodeAddToClusterNodeLabelsRequest, labels.decodeAddToClusterNodeLabelsRequest, [label], { 2: {} });
  checkFutureFields(labels.encodeRemoveFromClusterNodeLabelsRequest, labels.decodeRemoveFromClusterNodeLabelsRequest, ['gpu']);
  checkFutureFields(labels.encodeReplaceLabelsOnNodesRequest, labels.decodeReplaceLabelsOnNodesRequest, mapping, { 1: { 1: {} } });
  checkFutureFields(labels.encodeGetNodesToLabelsResponse, labels.decodeGetNodesToLabelsResponse, mapping, { 1: { 1: {} } });
  checkFutureFields(labels.encodeGetLabelsToNodesResponse, labels.decodeGetLabelsToNodesResponse,
    [{ label: 'gpu', nodeIds: [node] }], { 1: { 2: {} } });
  checkFutureFields(labels.encodeGetClusterNodeLabelsResponse, labels.decodeGetClusterNodeLabelsResponse, [label], { 2: {} });
  checkFutureFields(resources.encodeYarnNodeResourceUpdates, resources.decodeYarnNodeResourceUpdates,
    [{ nodeId: node, resource, overCommitTimeoutMs: 1000 }], { 1: { 1: {}, 2: { 1: resourceFields } } });
  checkFutureFields(decommission.encodeYarnRefreshNodesRequest, decommission.decodeYarnRefreshNodesRequest,
    { decommissionType: decommission.YarnDecommissionType.GRACEFUL, decommissionTimeoutSeconds: 60 });
  checkFutureFields(decommission.encodeYarnDecommissioningNodes, decommission.decodeYarnDecommissioningNodes, [node], { 1: {} });
  const values = new Map([['fast', resource]]);
  checkFutureFields(profiles.encodeYarnResourceProfiles, profiles.decodeYarnResourceProfiles, values, { 1: { 2: resourceFields } });
  checkFutureFields(profiles.encodeYarnResourceProfilesResponse, profiles.decodeYarnResourceProfilesResponse,
    values, { 1: { 1: { 2: resourceFields } } });
  checkFutureFields(profiles.encodeYarnResourceProfileResponse, profiles.decodeYarnResourceProfileResponse,
    resource, { 1: resourceFields });
  checkFutureFields(profiles.encodeYarnResourceTypeInfoResponse, profiles.decodeYarnResourceTypeInfoResponse,
    [{ name: 'memory-mb', units: 'Mi', type: profiles.YarnResourceType.COUNTABLE }], { 1: {} });
});

it('preserves token identifiers, preemption and container failures with future fields', () => {
  const attempt = { applicationId: { clusterTimestamp: 100n, id: 2 }, attemptId: 1 };
  const container = { applicationAttemptId: attempt, id: 3n };
  const token = { identifier: Buffer.from('id'), password: Buffer.from('fixture'), kind: 'NM', service: 'worker' };
  checkFutureFields(amrm.encodeYarnAMRMTokenIdentifier, amrm.decodeYarnAMRMTokenIdentifier,
    { applicationAttemptId: attempt, keyId: 1 }, { 1: { 1: {} } });
  checkFutureFields(nm.encodeYarnNMTokenIdentifier, nm.decodeYarnNMTokenIdentifier,
    { applicationAttemptId: attempt, nodeId: node, appSubmitter: 'user03', keyId: 1 }, { 1: { 1: {} }, 2: {} });
  checkFutureFields(nm.encodeYarnNMToken, nm.decodeYarnNMToken, { nodeId: node, token }, { 1: {}, 2: {} });
  checkFutureFields(preemption.encodeYarnStrictPreemptionMessage, preemption.decodeYarnStrictPreemptionMessage,
    [container], { 1: { 1: { 1: { 1: {}, 2: { 1: {} } } } } });
  const response = containers.encodeStopContainersResponse({ succeededRequests: [container],
    failedRequests: [{ containerId: container, exceptionClass: 'IOException', message: 'failed' }] });
  const extended = addProtobufForwardFields(response,
    { 1: { 1: {}, 2: { 1: {} } }, 2: { 1: { 1: {}, 2: { 1: {} } }, 2: {} } });
  const decoded = containers.decodeStopContainersResponse(extended);
  expect(decoded.succeededRequests).toEqual([container]);
  expect(decoded.failedRequests[0]).toMatchObject({ containerId: container, exceptionClass: 'IOException', message: 'failed' });
});

it('preserves queue, heartbeat and application metadata with future fields', () => {
  checkFutureFields(groups.encodeYarnGetGroupsForUserRequest, groups.decodeYarnGetGroupsForUserRequest, 'user03');
  checkFutureFields(groups.encodeYarnGetGroupsForUserResponse, groups.decodeYarnGetGroupsForUserResponse, ['staff']);
  checkFutureFields(profiles.encodeYarnResourceProfileRequest, profiles.decodeYarnResourceProfileRequest, 'fast');
  checkFutureFields(applications.encodeYarnApplicationTimeoutUpdates, applications.decodeYarnApplicationTimeoutUpdates,
    new Map([[applications.YarnApplicationTimeoutType.LIFETIME, '2099-01-01T00:00:00.000+0000']]), { 1: {} });
  const requestedLabels = new ProtobufWriter().writeString(1, 'gpu').toBuffer();
  expect(labels.decodeGetLabelsToNodesRequest(addProtobufForwardFields(requestedLabels))).toEqual(['gpu']);
  const blacklist = new ProtobufWriter().writeString(1, 'worker').writeString(2, 'old').toBuffer();
  expect(scheduling.decodeResourceBlacklistRequest(addProtobufForwardFields(blacklist)))
    .toEqual({ additions: ['worker'], removals: ['old'] });
  const heartbeat = { nodeId: node, responseId: 1, healthy: true, healthReport: 'ok', lastHealthReportTime: 5n };
  checkFutureFields(tracker.encodeNodeHeartbeat, tracker.decodeNodeHeartbeat, heartbeat, { 1: { 1: {}, 4: {} } });
  const queue = { queueName: 'root', childQueues: [], applications: [], accessibleNodeLabels: [],
    configurations: new Map([['gpu', { capacity: 0.5, effectiveMinCapacity: resource }]]) };
  checkFutureFields(queues.encodeYarnQueueInfo, queues.decodeYarnQueueInfo, queue,
    { 12: { 2: { 6: resourceFields } } });
  checkFutureFields(queues.encodeYarnQueueUserAclResponse, queues.decodeYarnQueueUserAclResponse,
    [{ queueName: 'root', userAcls: [queues.YarnQueueAcl.SUBMIT_APPLICATIONS] }], { 1: {} });
  const newApplication = new ProtobufWriter().writeMessage(1, applications.encodeApplicationId({ clusterTimestamp: 100n, id: 2 }))
    .writeMessage(2, applications.encodeResource(resource)).toBuffer();
  expect(applications.decodeNewApplicationResponse(addProtobufForwardFields(newApplication, { 1: {}, 2: resourceFields })))
    .toEqual(applications.decodeNewApplicationResponse(newApplication));
  expect(listing.decodeYarnApplicationsResponse(addProtobufForwardFields(Buffer.alloc(0)))).toEqual([]);
});
