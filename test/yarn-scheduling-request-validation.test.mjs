import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationMasterClient, YarnClient, YarnNodeManagerServer, YarnResourceManagerServer } from '../src/yarn/index.js';
import { getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import { encodeSchedulingRequest, YarnExecutionType, YarnNodeAttributeOpCode, YarnPlacementConstraintTargetType }
  from '../src/yarn/protocol/scheduling-protocol.js';

it('validates, updates, and cancels scheduling requests', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.resourcemanager.placement-constraints.handler', 'scheduler');
  configuration.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  let node, client, am, launched;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    node = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 8192n, virtualCores: 8 }, containerExecutor: { startContainer(input) {
        launched = input;
        let finish;
        const completion = new Promise(resolve => { finish = resolve; });
        return { completion, stop() { finish({ exitStatus: 0 }); } };
      } } });
    await node.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'validation', resource: { memory: 1024n, virtualCores: 1 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['example'] }) });
    for (let i = 0; i < 100 && !launched; i++) { await node.heartbeat(); if (!launched) await sleep(20); }
    expect(launched).toBeDefined();
    am = await YarnApplicationMasterClient.connect({ host: '127.0.0.1', port: rm.getApplicationMasterAddress().port,
      configuration, token: getYarnAMRMTokenFromCredentials(launched.launchContextSpec.tokens) });
    const placement = { kind: 'simple', value: { scope: 'node', minCardinality: 0, maxCardinality: 0,
      attributeOpCode: YarnNodeAttributeOpCode.NO_OP,
      targetExpressions: [{ targetType: YarnPlacementConstraintTargetType.ALLOCATION_TAG, targetValues: ['other'] }] } };
    await expect(am.registerApplicationMaster({ placementConstraints: [{ allocationTags: [], placementConstraint: placement }] }))
      .rejects.toThrow(/exactly one/);
    await expect(am.registerApplicationMaster({ placementConstraints: [{ allocationTags: ['other'],
      placementConstraint: { ...placement, value: { ...placement.value, minCardinality: 1, maxCardinality: 2 } } }] }))
      .rejects.toThrow(/supports node anti-affinity/);
    await am.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345,
      placementConstraints: [{ allocationTags: ['other'], placementConstraint: placement }] });
    await expect(am.registerApplicationMaster({})).rejects.toThrow(/already registered/);
    const request = { allocationRequestId: 1n, priority: 1, allocationTags: ['worker'],
      resourceSizing: { numAllocations: 1, resources: { memory: 1024n, virtualCores: 1 } } };
    const constraint = { kind: 'simple', value: { scope: 'node', minCardinality: 1, maxCardinality: 2,
      attributeOpCode: YarnNodeAttributeOpCode.NO_OP,
      targetExpressions: [{ targetType: YarnPlacementConstraintTargetType.ALLOCATION_TAG, targetValues: ['worker'] }] } };
    const invalid = [
      [{ ...request, priority: undefined }, /priority/],
      [{ ...request, allocationRequestId: -1n }, /allocation request ID/],
      [{ ...request, resourceSizing: undefined }, /resource sizing/],
      [{ ...request, resourceSizing: { ...request.resourceSizing, numAllocations: -1 } }, /resource sizing/],
      [{ ...request, executionType: { executionType: YarnExecutionType.OPPORTUNISTIC } }, /does not support/],
      [{ ...request, placementConstraint: constraint }, /supports node anti-affinity/],
    ];
    const allocate = (responseId, value) => am.allocate({ responseId, schedulingRequests: [encodeSchedulingRequest(value)] });
    await expect(am.allocate({ responseId: 0, asks: [Buffer.alloc(0)], schedulingRequests: [encodeSchedulingRequest(request)] }))
      .rejects.toThrow(/not both/);
    for (const [value, message] of invalid) await expect(allocate(0, value)).rejects.toThrow(message);
    let response = await allocate(0, request);
    expect(await allocate(0, request)).toEqual(response);
    await expect(am.allocate({ responseId: 999 })).rejects.toThrow(/Invalid responseId/);
    await expect(allocate(response.responseId, { ...request, allocationTags: ['other'] })).rejects.toThrow(/may only change numAllocations/);
    response = await allocate(response.responseId, { ...request, resourceSizing: { ...request.resourceSizing, numAllocations: 2 } });
    const base = 'http://127.0.0.1:' + rm.getWebappAddress().port + '/ws/v1/cluster';
    const metrics = async () => (await (await fetch(base + '/metrics')).json()).clusterMetrics;
    expect(await metrics()).toMatchObject({ containersPending: 2, pendingMB: 2048, pendingVirtualCores: 2 });
    const scheduler = (await (await fetch(base + '/scheduler')).json()).scheduler.schedulerInfo;
    expect(scheduler.queues.queue.find(queue => queue.queueName === 'default').pendingContainers).toBe(2);
    response = await allocate(response.responseId, { ...request, resourceSizing: { ...request.resourceSizing, numAllocations: 0 } });
    await node.heartbeat();
    expect((await am.allocate({ responseId: response.responseId })).allocatedContainers).toHaveLength(0);
    expect(await metrics()).toMatchObject({ containersPending: 0, pendingMB: 0 });
    const updated = await am.allocate({ responseId: response.responseId + 1, progress: 2, trackingUrl: 'http://worker/progress' });
    expect(updated.responseId).toBe(response.responseId + 2);
    const report = await client.getApplicationReport(applicationId);
    expect(report).toMatchObject({ trackingUrl: 'http://worker/progress', progress: 1 });
  } finally { am?.close(); client?.close(); await node?.close(); await rm.close(); }
}, 60_000);
