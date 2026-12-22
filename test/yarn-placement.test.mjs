import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationMasterClient, YarnClient, YarnFinalApplicationStatus, YarnNodeManagerServer, YarnResourceManagerServer } from '../src/yarn/index.js';
import { getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import {
  decodeContainer, decodeRejectedSchedulingRequest, encodeSchedulingRequest,
  YarnExecutionType, YarnNodeAttributeOpCode, YarnPlacementConstraintTargetType, YarnSchedulingRequestRejectionReason,
} from '../src/yarn/protocol/scheduling-protocol.js';

it.each(['scheduler', 'placement-processor', 'custom'])('places tagged requests with %s', async handler => {
  const config = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '60000',
    'yarn.resourcemanager.placement-constraints.handler': handler === 'custom' ? 'placement-processor' : handler,
    'yarn.resourcemanager.placement-constraints.algorithm.iterator': 'POPULAR_TAGS',
    'yarn.resourcemanager.placement-constraints.retry-attempts': '2',
  })) config.set(key, value);
  const algorithm = { place({ requests, nodes, canPlace }) {
    if (requests.length > 0 && nodes.length > 0) {
      const request = requests[0], node = nodes[0];
      expect(canPlace('unknown', node.id, [])).toBe(false);
      expect(canPlace(request.id, 'unknown', [])).toBe(false);
      expect(canPlace(request.id, node.id, [{ requestId: 'unknown', nodeId: node.id }])).toBe(false);
      expect(canPlace(request.id, node.id, [{ requestId: request.id, nodeId: 'unknown' }])).toBe(false);
      const full = Array.from({ length: request.remainingAllocations }, () => ({ requestId: request.id, nodeId: node.id }));
      expect(canPlace(request.id, node.id, full)).toBe(false);
    }
    const planned = [];
    for (const request of requests) {
      for (let i = 0; i < request.remainingAllocations; i++) {
        const node = nodes.find(candidate => canPlace(request.id, candidate.id, planned));
        if (node) planned.push({ requestId: request.id, nodeId: node.id });
      }
    }
    return [{ requestId: 'unknown', nodeId: 'unknown' }, ...planned];
  } };
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration: config,
    ...(handler === 'custom' ? { placementAlgorithm: algorithm } : {}) });
  const nodes = [];
  let client, am, launched;
  try {
    await rm.listen();
    config.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    for (let i = 0; i < 2; i++) {
      const node = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration: config,
        resource: { memory: 8192n, virtualCores: 8 }, containerExecutor: { startContainer(input) {
          launched = input;
          let complete;
          const completion = new Promise(resolve => { complete = resolve; });
          return { completion, stop() { complete({ exitStatus: 0 }); } };
        } } });
      nodes.push(node); await node.listen();
    }
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration: config,
      userInfo: { effectiveUser: userInfo().username } });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'placement', resource: { memory: 1024n, virtualCores: 1 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['example'] }) });
    for (let i = 0; i < 50 && !launched; i++) { await Promise.all(nodes.map(n => n.heartbeat())); await sleep(20); }
    expect(launched).toBeDefined();
    am = await YarnApplicationMasterClient.connect({ host: '127.0.0.1', port: rm.getApplicationMasterAddress().port,
      configuration: config, token: getYarnAMRMTokenFromCredentials(launched.launchContextSpec.tokens) });
    await am.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 });
    const anti = { kind: 'simple', value: { scope: 'node', minCardinality: 0, maxCardinality: 0,
      attributeOpCode: YarnNodeAttributeOpCode.NO_OP,
      targetExpressions: [{ targetType: YarnPlacementConstraintTargetType.ALLOCATION_TAG, targetKey: 'self', targetValues: ['worker'] }] } };
    const request = { allocationRequestId: 1n, priority: 1, allocationTags: ['worker'], placementConstraint: anti,
      resourceSizing: { numAllocations: 3, resources: { memory: 1024n, virtualCores: 1 } } };
    let response = await am.allocate({ responseId: 0, schedulingRequests: [encodeSchedulingRequest(request)] });
    const allocated = [...response.allocatedContainers], rejected = [...response.rejectedSchedulingRequests];
    for (let i = 0; i < 15 && rejected.length === 0; i++) {
      await Promise.all(nodes.map(n => n.heartbeat()));
      response = await am.allocate({ responseId: response.responseId });
      allocated.push(...response.allocatedContainers); rejected.push(...response.rejectedSchedulingRequests);
    }
    expect(allocated.map(decodeContainer)).toHaveLength(2);
    expect(new Set(allocated.map(c => decodeContainer(c).nodeId.port)).size).toBe(2);
    expect(decodeRejectedSchedulingRequest(rejected[0]).reason).toBe(YarnSchedulingRequestRejectionReason.COULD_NOT_PLACE_ON_NODE);
    if (handler === 'placement-processor') {
      const sizing = { numAllocations: 1, resources: { memory: 1024n, virtualCores: 1 } };
      const protectedRequest = { allocationRequestId: 2n, priority: 2, allocationTags: ['protected'], resourceSizing: sizing,
        placementConstraint: { ...anti, value: { ...anti.value, targetExpressions: [{
          targetType: YarnPlacementConstraintTargetType.ALLOCATION_TAG, targetKey: 'self', targetValues: ['blocker'],
        }] } } };
      const blocker = { allocationRequestId: 3n, priority: 3, allocationTags: ['blocker'], resourceSizing: sizing };
      response = await am.allocate({ responseId: response.responseId,
        schedulingRequests: [protectedRequest, blocker].map(encodeSchedulingRequest) });
      const placed = response.allocatedContainers.map(decodeContainer);
      expect(placed).toHaveLength(2);
      expect(new Set(placed.map(container => container.nodeId.port)).size).toBe(2);
    }
    await expect(am.allocate({ responseId: response.responseId, schedulingRequests: [encodeSchedulingRequest({ ...request,
      executionType: { executionType: YarnExecutionType.OPPORTUNISTIC, enforceExecutionType: true } })] })).rejects.toThrow();
    await am.finishApplicationMaster({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED });
  } finally {
    am?.close(); client?.close(); await Promise.allSettled(nodes.map(n => n.close())); await rm.close();
  }
}, 60_000);
