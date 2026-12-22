import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationMasterClient, YarnApplicationState, YarnClient, YarnFinalApplicationStatus,
  YarnNodeManagerServer, YarnResourceManagerAdminClient, YarnResourceManagerServer, formatApplicationId } from '../src/yarn/index.js';
import { getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import { decodeContainer, encodeContainerId, encodeResourceRequest } from '../src/yarn/protocol/scheduling-protocol.js';

it.each(['release', 'cancel', 'shrink'])('handles a reserved task after %s', async action => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({ 'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '60000',
    'yarn.scheduler.capacity.maximum-am-resource-percent': '1', 'yarn.scheduler.maximum-allocation-mb': '4096' })) {
    configuration.set(key, value);
  }
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  let nm, nm2, client, master, admin, launched;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    nm = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 4096n, virtualCores: 4 }, containerExecutor: { startContainer(input) {
        launched = input;
        let complete;
        const completion = new Promise(resolve => { complete = resolve; });
        return { completion, stop() { complete({ exitStatus: 0 }); } };
      } } });
    await nm.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'reservation', resource: { memory: 1024n, virtualCores: 1 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }) });
    for (let i = 0; i < 50 && !launched; i++) { await nm.heartbeat(); await sleep(10); }
    expect(launched).toBeDefined();
    master = await YarnApplicationMasterClient.connect({ host: '127.0.0.1', port: rm.getApplicationMasterAddress().port,
      configuration, token: getYarnAMRMTokenFromCredentials(launched.launchContextSpec.tokens) });
    await master.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 });
    const ask = (priority, memory, count) => encodeResourceRequest({ priority, resourceName: '*',
      capability: { memory, virtualCores: 1 }, numContainers: count, relaxLocality: true, allocationRequestId: 0n });
    let response = await master.allocate({ responseId: 0, asks: [ask(1, 2048n, 1)] });
    for (let i = 0; i < 20 && !response.allocatedContainers.length; i++) {
      await nm.heartbeat(); response = await master.allocate({ responseId: response.responseId });
    }
    expect(response.allocatedContainers).toHaveLength(1);
    const existing = decodeContainer(response.allocatedContainers[0]);
    nm2 = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 2048n, virtualCores: 2 } });
    await nm2.listen();
    response = await master.allocate({ responseId: response.responseId, asks: [ask(2, 3072n, 1)] });
    for (let i = 0; i < 3; i++) {
      await nm.heartbeat(); response = await master.allocate({ responseId: response.responseId });
      expect(response.allocatedContainers).toHaveLength(0);
    }
    const appUrl = 'http://127.0.0.1:' + rm.getWebappAddress().port + '/ws/v1/cluster/apps/' + formatApplicationId(applicationId);
    expect((await (await fetch(appUrl)).json()).app.reservedMB).toBe(3072);
    const schedulerUrl = 'http://127.0.0.1:' + rm.getWebappAddress().port + '/ws/v1/cluster/scheduler';
    const scheduler = (await (await fetch(schedulerUrl)).json()).scheduler.schedulerInfo;
    const queue = scheduler.queues.queue.find(item => item.queueName === 'default');
    expect([queue.allocatedContainers, queue.pendingContainers, queue.reservedContainers]).toEqual([2, 1, 1]);
    if (action === 'shrink') {
      admin = await YarnResourceManagerAdminClient.connect({ host: '127.0.0.1', port: rm.getAdminAddress().port,
        configuration, userInfo: { effectiveUser: userInfo().username } });
      const update = memory => admin.updateNodeResource([{ nodeId: nm.getNodeId(),
        resource: { memory, virtualCores: 4 }, overCommitTimeoutMs: -1 }]);
      await update(2048n);
      const metricsUrl = 'http://127.0.0.1:' + rm.getWebappAddress().port + '/ws/v1/cluster/metrics';
      expect((await (await fetch(metricsUrl)).json()).clusterMetrics.reservedMB).toBe(0);
      await update(4096n);
    }
    response = await master.allocate({ responseId: response.responseId, ...(action !== 'cancel'
      ? { releases: [encodeContainerId(existing.id)] }
      : { asks: [ask(2, 3072n, 0), ask(3, 1024n, 1)] }) });
    const allocated = [...response.allocatedContainers];
    for (let i = 0; i < 20 && !allocated.length; i++) {
      await nm.heartbeat(); response = await master.allocate({ responseId: response.responseId });
      allocated.push(...response.allocatedContainers);
    }
    expect(allocated).toHaveLength(1);
    expect(decodeContainer(allocated[0]).resource.memory).toBe(action === 'cancel' ? 1024n : 3072n);
    expect((await client.getApplicationReport(applicationId)).state).toBe(YarnApplicationState.RUNNING);
    await master.finishApplicationMaster({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED });
  } finally { master?.close(); admin?.close(); client?.close(); await nm2?.close(); await nm?.close(); await rm.close(); }
}, 60_000);

it.each([true, false])('continues looking on another node when configured to %s', async continueLooking => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '60000',
    'yarn.scheduler.capacity.maximum-am-resource-percent': '1',
    'yarn.scheduler.maximum-allocation-mb': '4096',
    'yarn.scheduler.capacity.reservations-continue-look-all-nodes': String(continueLooking),
  })) configuration.set(key, value);
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  let first, second, client, master, launched;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    const nodeOptions = { host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 4096n, virtualCores: 4 } };
    first = new YarnNodeManagerServer({ ...nodeOptions, containerExecutor: { startContainer(input) {
      launched = input;
      let finish;
      const completion = new Promise(resolve => { finish = resolve; });
      return { completion, stop() { finish({ exitStatus: 0 }); } };
    } } });
    await first.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'move-reservation',
      resource: { memory: 1024n, virtualCores: 1 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }) });
    for (let i = 0; i < 50 && !launched; i++) { await first.heartbeat(); await sleep(10); }
    expect(launched).toBeDefined();
    master = await YarnApplicationMasterClient.connect({ host: '127.0.0.1', port: rm.getApplicationMasterAddress().port,
      configuration, token: getYarnAMRMTokenFromCredentials(launched.launchContextSpec.tokens) });
    await master.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 });
    const ask = (priority, memory) => encodeResourceRequest({ priority, resourceName: '*',
      capability: { memory, virtualCores: 1 }, numContainers: 1, relaxLocality: true, allocationRequestId: 0n });
    let response = await master.allocate({ responseId: 0, asks: [ask(1, 2048n)] });
    for (let i = 0; i < 20 && !response.allocatedContainers.length; i++) {
      await first.heartbeat(); response = await master.allocate({ responseId: response.responseId });
    }
    expect(response.allocatedContainers).toHaveLength(1);
    const occupying = decodeContainer(response.allocatedContainers[0]);
    second = new YarnNodeManagerServer(nodeOptions);
    await second.listen();
    response = await master.allocate({ responseId: response.responseId, asks: [ask(2, 3072n)] });
    const metrics = async () => (await (await fetch('http://127.0.0.1:' + rm.getWebappAddress().port
      + '/ws/v1/cluster/metrics')).json()).clusterMetrics;
    for (let i = 0; i < 20 && (await metrics()).reservedMB !== 3072; i++) {
      await first.heartbeat(); response = await master.allocate({ responseId: response.responseId });
      expect(response.allocatedContainers).toHaveLength(0);
    }
    expect((await metrics()).reservedMB).toBe(3072);

    let allocations = [];
    for (let i = 0; i < 20 && (continueLooking ? !allocations.length : i === 0); i++) {
      await second.heartbeat(); response = await master.allocate({ responseId: response.responseId });
      allocations.push(...response.allocatedContainers);
    }
    if (continueLooking) {
      expect(allocations).toHaveLength(1);
      expect(decodeContainer(allocations[0]).nodeId.port).toBe(second.getNodeId().port);
    } else {
      expect(allocations).toHaveLength(0);
      expect((await metrics()).reservedMB).toBe(3072);
      response = await master.allocate({ responseId: response.responseId, releases: [encodeContainerId(occupying.id)] });
      allocations = [...response.allocatedContainers];
      for (let i = 0; i < 20 && !allocations.length; i++) {
        await first.heartbeat(); response = await master.allocate({ responseId: response.responseId });
        allocations.push(...response.allocatedContainers);
      }
      expect(allocations).toHaveLength(1);
      expect(decodeContainer(allocations[0]).nodeId.port).toBe(first.getNodeId().port);
    }
    expect((await metrics()).reservedMB).toBe(0);
    await master.finishApplicationMaster({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED });
  } finally { master?.close(); client?.close(); await second?.close(); await first?.close(); await rm.close(); }
}, 60_000);
