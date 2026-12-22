import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationMasterClient, YarnApplicationState, YarnClient, YarnContainerExitStatus,
  YarnFinalApplicationStatus, YarnNodeManagerServer, YarnResourceManagerAdminClient, YarnResourceManagerServer } from '../src/yarn/index.js';
import { getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import { decodeContainer, decodeContainerStatus, encodeResourceRequest } from '../src/yarn/protocol/scheduling-protocol.js';
import { decodeYarnStrictPreemptionMessage } from '../src/yarn/protocol/preemption-protocol.js';

it('requests preemption during a resource grace period and completes it on immediate reduction', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  const now = Date.now();
  configuration.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  configuration.set('yarn.scheduler.capacity.maximum-am-resource-percent', '1');
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration, clock: () => now });
  let nm, client, master, admin, launched;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    nm = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 4096n, virtualCores: 4 }, containerExecutor: { startContainer(input) {
        launched = input;
        let finish;
        const completion = new Promise(resolve => { finish = resolve; });
        return { completion, stop() { finish({ exitStatus: 0 }); } };
      } } });
    await nm.listen();
    const options = { host: '127.0.0.1', configuration, userInfo: { effectiveUser: userInfo().username } };
    client = await YarnClient.connect({ ...options, port: rm.getAddress().port });
    admin = await YarnResourceManagerAdminClient.connect({ ...options, port: rm.getAdminAddress().port });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'overcommit',
      resource: { memory: 1024n, virtualCores: 1 }, applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }) });
    for (let i = 0; i < 100 && !launched; i++) { await nm.heartbeat(); await sleep(10); }
    expect(launched).toBeDefined();
    master = await YarnApplicationMasterClient.connect({ host: '127.0.0.1', configuration, port: rm.getApplicationMasterAddress().port,
      token: getYarnAMRMTokenFromCredentials(launched.launchContextSpec.tokens) });
    await master.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 });
    const ask = encodeResourceRequest({ priority: 1, resourceName: '*', capability: { memory: 1024n, virtualCores: 1 },
      numContainers: 2, relaxLocality: true, allocationRequestId: 0n });
    let response = await master.allocate({ responseId: 0, asks: [ask] });
    const allocated = [...response.allocatedContainers];
    for (let i = 0; i < 50 && allocated.length < 2; i++) {
      await nm.heartbeat(); response = await master.allocate({ responseId: response.responseId });
      allocated.push(...response.allocatedContainers);
    }
    expect(allocated).toHaveLength(2);
    const ids = allocated.map(bytes => decodeContainer(bytes).id);
    const waiting = encodeResourceRequest({ priority: 2, resourceName: '*',
      capability: { memory: 2048n, virtualCores: 2 }, numContainers: 1, relaxLocality: true, allocationRequestId: 0n });
    response = await master.allocate({ responseId: response.responseId, asks: [waiting] });
    await nm.heartbeat();
    const base = 'http://127.0.0.1:' + rm.getWebappAddress().port + '/ws/v1/cluster';
    const metrics = (await (await fetch(base + '/metrics')).json()).clusterMetrics;
    expect([metrics.allocatedMB, metrics.pendingMB, metrics.reservedMB]).toEqual([3072, 2048, 0]);
    const scheduler = (await (await fetch(base + '/scheduler')).json()).scheduler.schedulerInfo;
    const leaf = scheduler.queues.queue.find(queue => queue.queueName === 'default');
    expect([leaf.allocatedContainers, leaf.pendingContainers, leaf.reservedContainers]).toEqual([3, 1, 0]);
    const nodeId = nm.getNodeId();
    const update = (memory, virtualCores, overCommitTimeoutMs) =>
      admin.updateNodeResource([{ nodeId, resource: { memory, virtualCores }, overCommitTimeoutMs }]);
    await update(2048n, 2, 30_000);
    response = await master.allocate({ responseId: response.responseId });
    expect(decodeYarnStrictPreemptionMessage(response.preemptionMessage)).toEqual([ids[1]]);
    await update(1024n, 1, 0);
    response = await master.allocate({ responseId: response.responseId });
    const completed = response.completedContainerStatuses.map(decodeContainerStatus);
    expect(completed.map(status => status.containerId)).toEqual(expect.arrayContaining(ids));
    expect(completed.every(status => status.exitStatus === YarnContainerExitStatus.PREEMPTED)).toBe(true);
    expect((await client.getApplicationReport(applicationId)).state).toBe(YarnApplicationState.RUNNING);
    await update(1024n, 1, 0);
    await master.finishApplicationMaster({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED });
  } finally { master?.close(); admin?.close(); client?.close(); await nm?.close(); await rm.close(); }
}, 60_000);
