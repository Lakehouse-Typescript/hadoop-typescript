import { expect, it } from 'vitest';
import { ProtobufWriter } from '../src/common/io/index.js';
import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';
import {
  decodeApplicationReport, decodeApplicationResourceUsage, decodeApplicationSubmissionContext,
  decodeClusterMetrics, decodeMoveApplicationAcrossQueuesRequest, decodeUpdateApplicationPriorityRequest,
  decodeYarnApplicationTimeoutUpdateRequest, encodeApplicationReport, encodeApplicationResourceUsage,
  encodeApplicationSubmissionContext, encodeClusterMetrics, encodeMoveApplicationAcrossQueuesRequest,
  encodeUpdateApplicationPriorityRequest, encodeYarnApplicationTimeoutUpdateRequest,
  YarnApplicationState, YarnApplicationTimeoutType, YarnFinalApplicationStatus, YarnLogAggregationStatus,
} from '../src/yarn/protocol/application-client-protocol.js';
import {
  decodeAllocateRequest, decodeAllocateResponse, decodeFinishApplicationMasterRequest,
  decodeFinishApplicationMasterResponse, decodeRegisterApplicationMasterRequest,
  decodeRegisterApplicationMasterResponse, encodeAllocateRequest, encodeAllocateResponse,
  encodeFinishApplicationMasterRequest, encodeFinishApplicationMasterResponse,
  encodeRegisterApplicationMasterRequest, encodeRegisterApplicationMasterResponse, YarnApplicationMasterCommand,
} from '../src/yarn/protocol/application-master-protocol.js';
import {
  decodeYarnApplicationsRequest, decodeYarnApplicationsResponse, decodeYarnClusterNodesRequest,
  decodeYarnClusterNodesResponse, decodeYarnNodeReport, encodeYarnApplicationsRequest,
  encodeYarnApplicationsResponse, encodeYarnClusterNodesRequest, encodeYarnClusterNodesResponse,
  encodeYarnNodeReport, YarnApplicationsRequestScope, YarnNodeUpdateType,
} from '../src/yarn/protocol/cluster-listing-protocol.js';
import {
  decodeYarnQueueInfo, decodeYarnQueueInfoRequest, decodeYarnQueueInfoResponse, decodeYarnQueueUserAclResponse,
  encodeYarnQueueInfo, encodeYarnQueueInfoRequest, encodeYarnQueueInfoResponse, encodeYarnQueueUserAclResponse,
  YarnQueueAcl, YarnQueueState,
} from '../src/yarn/protocol/queue-protocol.js';
import { YarnNodeState } from '../src/yarn/protocol/resource-tracker-protocol.js';

const applicationId = { id: 7, clusterTimestamp: 123456n };
const resource = { memory: 4096n, virtualCores: 4, resourceValueMap: [
  { name: 'yarn.io/gpu', value: 2n, units: '', type: 1, tags: ['gpu'],
    attributes: [{ key: 'vendor', value: 'example' }] },
] };
const usage = { numUsedContainers: 3, numReservedContainers: 1, used: resource,
  reserved: resource, needed: resource, resourceSeconds: new Map([['memory-mb', 100n], ['vcores', 20n], ['yarn.io/gpu', 5n]]),
  preemptedResourceSeconds: new Map([['memory-mb', 10n], ['vcores', 2n], ['yarn.io/gpu', 1n]]),
  queueUsagePercentage: 0.5, clusterUsagePercentage: 0.25 };
const report = { applicationId, user: 'user03', queue: 'root.analytics', name: 'daily',
  host: 'worker', rpcPort: 8040, state: YarnApplicationState.RUNNING, trackingUrl: 'http://worker/current',
  originalTrackingUrl: 'http://worker/original', diagnostics: 'running', startTime: 10n, finishTime: 0n,
  finalStatus: YarnFinalApplicationStatus.UNDEFINED, progress: 0.5, applicationType: 'MAPREDUCE',
  submitTime: 8n, launchTime: 9n, currentApplicationAttemptId: { applicationId, attemptId: 2 },
  amrmToken: { identifier: Buffer.from('id'), password: Buffer.from('example'), kind: 'YARN_AM_RM_TOKEN', service: 'rm' },
  applicationTags: ['daily', 'batch'], unmanagedApplication: false, priority: 4, rmClusterId: 'east',
  resourceUsage: usage, logAggregationStatus: YarnLogAggregationStatus.RUNNING,
  applicationNodeLabelExpression: 'gpu', applicationMasterNodeLabelExpression: 'default',
  applicationTimeouts: new Map([[YarnApplicationTimeoutType.LIFETIME, {
    type: YarnApplicationTimeoutType.LIFETIME, expiryTime: '2030-01-01T00:00:00Z', remainingTime: 60n,
  }]]) };

it('preserves application submission, report and resource accounting metadata', () => {
  const submission = { applicationId, reservationId: { id: 4n, clusterTimestamp: 123456n },
    applicationMasterContainerSpec: Buffer.from([8, 1]), resource, applicationName: 'daily',
    queue: 'root.analytics', applicationType: 'MAPREDUCE', unmanagedApplication: false,
    keepContainersAcrossApplicationAttempts: true, maxAppAttempts: 3, attemptFailuresValidityInterval: 500n,
    priority: 4, applicationTags: ['daily', 'batch'],
    applicationTimeouts: new Map([[YarnApplicationTimeoutType.LIFETIME, 600n]]), nodeLabelExpression: 'gpu',
    amContainerResourceRequest: { resource, nodeLabelExpression: 'default' } };
  expect(decodeApplicationSubmissionContext(encodeApplicationSubmissionContext(submission))).toEqual(submission);
  expect(decodeApplicationResourceUsage(encodeApplicationResourceUsage(usage))).toEqual(usage);
  expect(decodeApplicationReport(encodeApplicationReport(report))).toEqual(report);
  const resourceSchema = { 3: { 6: {} } };
  const usageSchema = { 3: resourceSchema, 4: resourceSchema, 5: resourceSchema, 12: {}, 13: {} };
  const submissionSchema = { 1: {}, 4: {}, 9: resourceSchema, 15: {}, 17: { 1: {}, 3: resourceSchema }, 18: {} };
  const reportSchema = { 1: {}, 14: usageSchema, 16: { 1: {} }, 19: {}, 23: {}, 26: { 2: {} } };
  expect(decodeApplicationSubmissionContext(addProtobufForwardFields(encodeApplicationSubmissionContext(submission), submissionSchema)))
    .toEqual(submission);
  expect(decodeApplicationResourceUsage(addProtobufForwardFields(encodeApplicationResourceUsage(usage), usageSchema))).toEqual(usage);
  expect(decodeApplicationReport(addProtobufForwardFields(encodeApplicationReport(report), reportSchema))).toEqual(report);
  expect(decodeYarnApplicationsResponse(encodeYarnApplicationsResponse([report]))).toEqual([report]);
  const updates = new Map([[YarnApplicationTimeoutType.LIFETIME, '2030-01-01T00:00:00Z']]);
  expect(decodeYarnApplicationTimeoutUpdateRequest(addProtobufForwardFields(encodeYarnApplicationTimeoutUpdateRequest(applicationId, updates))))
    .toEqual({ applicationId, timeouts: updates });
  expect(decodeMoveApplicationAcrossQueuesRequest(addProtobufForwardFields(encodeMoveApplicationAcrossQueuesRequest(applicationId, 'root.batch'))))
    .toEqual({ applicationId, targetQueue: 'root.batch' });
  expect(decodeUpdateApplicationPriorityRequest(addProtobufForwardFields(encodeUpdateApplicationPriorityRequest(applicationId, 8))))
    .toEqual({ applicationId, priority: 8 });
});

it('preserves application filters and validates time ranges', () => {
  const request = { applicationTypes: ['MAPREDUCE', 'SPARK'], applicationStates: [YarnApplicationState.RUNNING],
    users: ['user03'], queues: ['root.analytics'], limit: 20n, startRange: { begin: 1n, end: 8n },
    finishRange: { begin: 9n, end: 20n }, applicationTags: ['daily'], scope: YarnApplicationsRequestScope.OWN,
    name: 'daily' };
  expect(decodeYarnApplicationsRequest(addProtobufForwardFields(encodeYarnApplicationsRequest(request)))).toEqual(request);
  expect(() => encodeYarnApplicationsRequest({ startRange: { begin: 9n, end: 8n } })).toThrow(/time range/);
  const reversed = new ProtobufWriter().writeInt64(8, 9n).writeInt64(9, 8n).toBuffer();
  expect(() => decodeYarnApplicationsRequest(reversed)).toThrow(/time range/);
  expect(() => decodeYarnApplicationsRequest(new ProtobufWriter().writeEnum(11, 3).toBuffer())).toThrow(/Scope/);
});

it('preserves node reports, utilization and labels in cluster listings', () => {
  const utilization = { physicalMemoryMb: 1024, virtualMemoryMb: 2048, cpu: 0.5,
    customResources: new Map([['yarn.io/gpu', 1.5]]) };
  const node = { nodeId: { host: 'worker', port: 8041 }, httpAddress: 'worker:8042', rackName: '/rack1',
    used: resource, capability: resource, numContainers: 3, state: YarnNodeState.RUNNING,
    healthReport: 'healthy', lastHealthReportTime: 123n, nodeLabels: ['gpu'],
    containersUtilization: utilization, nodeUtilization: utilization, decommissioningTimeout: -1,
    nodeUpdateType: YarnNodeUpdateType.DECOMMISSIONING,
    nodeAttributes: [{ prefix: 'rm.yarn.io', name: 'rack', value: 'r1' }] };
  expect(decodeYarnNodeReport(addProtobufForwardFields(encodeYarnNodeReport(node)))).toEqual(node);
  expect(decodeYarnClusterNodesResponse(encodeYarnClusterNodesResponse([node]))).toEqual([node]);
  const states = [YarnNodeState.RUNNING, YarnNodeState.DECOMMISSIONING];
  expect(decodeYarnClusterNodesRequest(addProtobufForwardFields(encodeYarnClusterNodesRequest(states)))).toEqual(states);
  expect(() => decodeYarnNodeReport(Buffer.alloc(0))).toThrow(/missing nodeId/);
  expect(() => decodeYarnNodeReport(new ProtobufWriter().writeMessage(1,
    new ProtobufWriter().writeString(1, 'worker').writeInt32(2, 8041).toBuffer()).writeEnum(14, 9).toBuffer()))
    .toThrow(/NodeUpdateType/);
});

it('preserves queue configuration, statistics and access lists', () => {
  const statisticFields = [
    'numAppsSubmitted', 'numAppsRunning', 'numAppsPending', 'numAppsCompleted', 'numAppsKilled',
    'numAppsFailed', 'numActiveUsers', 'availableMemoryMB', 'allocatedMemoryMB', 'pendingMemoryMB',
    'reservedMemoryMB', 'availableVCores', 'allocatedVCores', 'pendingVCores', 'reservedVCores',
    'allocatedContainers', 'pendingContainers', 'reservedContainers',
  ];
  const statistics = Object.fromEntries(statisticFields.map((name, index) => [name, BigInt(index + 1)]));
  const configuration = { capacity: 0.5, absoluteCapacity: 0.25, maxCapacity: 1,
    absoluteMaxCapacity: 0.5, maxAMPercentage: 0.25, effectiveMinCapacity: resource,
    effectiveMaxCapacity: resource, configuredMinCapacity: resource, configuredMaxCapacity: resource };
  const child = { queueName: 'batch', childQueues: [], applications: [], accessibleNodeLabels: [], configurations: new Map() };
  const info = { queueName: 'analytics', queuePath: 'root.analytics', capacity: 0.5, maximumCapacity: 1,
    currentCapacity: 0.25, state: YarnQueueState.RUNNING, childQueues: [child], applications: [report],
    accessibleNodeLabels: ['gpu'], defaultNodeLabelExpression: 'gpu', statistics, preemptionDisabled: false,
    intraQueuePreemptionDisabled: true, configurations: new Map([['gpu', configuration]]), weight: 0.5,
    maxParallelApps: 8, schedulerType: 'capacity', minResourceVCore: 1, minResourceMemory: 1024n,
    maxResourceVCore: 4, maxResourceMemory: 4096n, reservedResourceVCore: 2, reservedResourceMemory: 2048n,
    steadyFairShareVCore: 3, steadyFairShareMemory: 3072n, subClusterId: 'east', maxRunningApp: 6 };
  expect(decodeYarnQueueInfo(addProtobufForwardFields(encodeYarnQueueInfo(info)))).toEqual(info);
  expect(decodeYarnQueueInfoResponse(addProtobufForwardFields(encodeYarnQueueInfoResponse(info)))).toEqual(info);
  expect(decodeYarnQueueInfoResponse(addProtobufForwardFields(encodeYarnQueueInfoResponse(undefined)))).toBeUndefined();
  const request = { queueName: 'root.analytics', includeApplications: true, includeChildQueues: false,
    recursive: true, subClusterId: 'east' };
  expect(decodeYarnQueueInfoRequest(addProtobufForwardFields(encodeYarnQueueInfoRequest(request)))).toEqual(request);
  const acls = [{ queueName: 'root.analytics', userAcls: [YarnQueueAcl.SUBMIT_APPLICATIONS, YarnQueueAcl.ADMINISTER_QUEUE] }];
  expect(decodeYarnQueueUserAclResponse(addProtobufForwardFields(encodeYarnQueueUserAclResponse(acls)))).toEqual(acls);
  expect(() => decodeYarnQueueInfo(new ProtobufWriter().writeEnum(5, 9).toBuffer())).toThrow(/QueueState/);
  expect(() => decodeYarnQueueInfo(new ProtobufWriter().writeMessage(12, Buffer.alloc(0)).toBuffer()))
    .toThrow(/partitionName/);
});

it('preserves registration, allocation and finish messages', () => {
  const constraint = { allocationTags: ['service'], placementConstraint: { kind: 'simple',
    value: { scope: 'node', minCardinality: 0, maxCardinality: 2, targetExpressions: [] } } };
  const registration = { host: 'worker', rpcPort: 8040, trackingUrl: 'http://worker', placementConstraints: [constraint] };
  expect(decodeRegisterApplicationMasterRequest(addProtobufForwardFields(encodeRegisterApplicationMasterRequest(registration)))).toEqual(registration);
  const bytes = Buffer.from([8, 1]);
  const registered = { maximumCapability: resource, clientToAmTokenMasterKey: bytes, applicationAcls: [bytes],
    containersFromPreviousAttempts: [bytes], queue: 'root.analytics', nmTokensFromPreviousAttempts: [bytes],
    schedulerResourceTypes: [1, 2], resourceProfiles: bytes, resourceTypes: [bytes] };
  expect(decodeRegisterApplicationMasterResponse(addProtobufForwardFields(encodeRegisterApplicationMasterResponse(registered)))).toEqual(registered);
  const allocation = { asks: [bytes], releases: [bytes], blacklistRequest: bytes, responseId: 3,
    progress: 0.5, updateRequests: [bytes], schedulingRequests: [bytes], trackingUrl: 'http://worker' };
  expect(decodeAllocateRequest(addProtobufForwardFields(encodeAllocateRequest(allocation)))).toEqual(allocation);
  const allocated = { command: YarnApplicationMasterCommand.RESYNC, responseId: 4, allocatedContainers: [bytes],
    completedContainerStatuses: [bytes], limit: resource, updatedNodes: [bytes], numClusterNodes: 3,
    preemptionMessage: bytes, nmTokens: [bytes], amRmToken: bytes, applicationPriority: bytes,
    collectorInfo: bytes, updateErrors: [bytes], updatedContainers: [bytes], containersFromPreviousAttempts: [bytes],
    rejectedSchedulingRequests: [bytes], enhancedHeadroom: bytes };
  expect(decodeAllocateResponse(addProtobufForwardFields(encodeAllocateResponse(allocated)))).toEqual(allocated);
  const finish = { diagnostics: 'finished', trackingUrl: 'http://worker', finalStatus: YarnFinalApplicationStatus.SUCCEEDED };
  expect(decodeFinishApplicationMasterRequest(addProtobufForwardFields(encodeFinishApplicationMasterRequest(finish)))).toEqual(finish);
  expect(decodeFinishApplicationMasterResponse(addProtobufForwardFields(encodeFinishApplicationMasterResponse({ isUnregistered: true }))))
    .toEqual({ isUnregistered: true });
});

it('preserves all cluster metric counters', () => {
  const metrics = { numNodeManagers: 8, numDecommissionedNodeManagers: 1, numActiveNodeManagers: 3,
    numLostNodeManagers: 1, numUnhealthyNodeManagers: 1, numRebootedNodeManagers: 0,
    numDecommissioningNodeManagers: 1, numShutdownNodeManagers: 1 };
  expect(decodeClusterMetrics(addProtobufForwardFields(encodeClusterMetrics(metrics)))).toEqual(metrics);
});
