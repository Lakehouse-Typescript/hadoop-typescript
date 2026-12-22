import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationMasterClient, YarnClient, YarnFinalApplicationStatus, YarnNodeManagerServer,
  YarnResourceManagerAdminClient, YarnResourceManagerServer } from '../src/yarn/index.js';
import { getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import { decodeContainer, encodeResourceRequest } from '../src/yarn/protocol/scheduling-protocol.js';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';

it('keeps a task reservation when a smaller cluster cannot satisfy its queue limit', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '60000',
    'yarn.scheduler.capacity.maximum-am-resource-percent': '1',
    'yarn.scheduler.maximum-allocation-mb': '8192',
    'yarn.scheduler.capacity.root.queues': 'alpha,beta',
    'yarn.scheduler.capacity.root.alpha.capacity': '50',
    'yarn.scheduler.capacity.root.alpha.maximum-capacity': '50',
    'yarn.scheduler.capacity.root.beta.capacity': '50',
  })) configuration.set(key, value);
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  let first, second, client, master, admin, launched;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    const node = { host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration };
    first = new YarnNodeManagerServer({ ...node, resource: { memory: 4096n, virtualCores: 4 },
      containerExecutor: { startContainer(input) {
        launched = input;
        let finish;
        const completion = new Promise(resolve => { finish = resolve; });
        return { completion, stop() { finish({ exitStatus: 0 }); } };
      } } });
    await first.listen();
    const connection = { host: '127.0.0.1', configuration, userInfo: { effectiveUser: userInfo().username } };
    client = await YarnClient.connect({ ...connection, port: rm.getAddress().port });
    admin = await YarnResourceManagerAdminClient.connect({ ...connection, port: rm.getAdminAddress().port });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'headroom', queue: 'root.alpha',
      resource: { memory: 1024n, virtualCores: 1 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }) });
    for (let i = 0; i < 50 && !launched; i++) { await first.heartbeat(); await sleep(10); }
    expect(launched).toBeDefined();
    master = await YarnApplicationMasterClient.connect({ host: '127.0.0.1',
      port: rm.getApplicationMasterAddress().port, configuration,
      token: getYarnAMRMTokenFromCredentials(launched.launchContextSpec.tokens) });
    await master.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 });
    second = new YarnNodeManagerServer({ ...node, resource: { memory: 8192n, virtualCores: 8 } });
    await second.listen();
    const ask = (priority, memory) => encodeResourceRequest({ priority, resourceName: '*',
      capability: { memory, virtualCores: 1 }, numContainers: 1, relaxLocality: true, allocationRequestId: 0n });
    let response = await master.allocate({ responseId: 0, asks: [ask(1, 2048n)] });
    for (let i = 0; i < 20 && !response.allocatedContainers.length; i++) {
      await first.heartbeat(); response = await master.allocate({ responseId: response.responseId });
    }
    expect(response.allocatedContainers).toHaveLength(1);
    expect(decodeContainer(response.allocatedContainers[0]).nodeId.port).toBe(first.getNodeId().port);
    response = await master.allocate({ responseId: response.responseId, asks: [ask(2, 3072n)] });
    const metrics = async () => (await (await fetch('http://127.0.0.1:' + rm.getWebappAddress().port
      + '/ws/v1/cluster/metrics')).json()).clusterMetrics;
    for (let i = 0; i < 20 && (await metrics()).reservedMB !== 3072; i++) {
      await first.heartbeat(); response = await master.allocate({ responseId: response.responseId });
    }
    expect((await metrics()).reservedMB).toBe(3072);
    const update = memory => admin.updateNodeResource([{ nodeId: second.getNodeId(),
      resource: { memory, virtualCores: 8 }, overCommitTimeoutMs: -1 }]);
    await update(4096n);
    for (let i = 0; i < 3; i++) {
      await first.heartbeat(); response = await master.allocate({ responseId: response.responseId });
    }
    await second.heartbeat();
    response = await master.allocate({ responseId: response.responseId });
    expect(response.allocatedContainers).toHaveLength(0);
    expect((await metrics()).reservedMB).toBe(3072);
    await update(8192n);
    const allocated = [];
    for (let i = 0; i < 20 && !allocated.length; i++) {
      await second.heartbeat(); response = await master.allocate({ responseId: response.responseId });
      allocated.push(...response.allocatedContainers);
    }
    expect(allocated).toHaveLength(1);
    expect(decodeContainer(allocated[0]).nodeId.port).toBe(second.getNodeId().port);
    expect((await metrics()).reservedMB).toBe(0);
    await master.finishApplicationMaster({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED });
  } finally {
    master?.close(); admin?.close(); client?.close(); await second?.close(); await first?.close(); await rm.close();
  }
}, 60_000);
