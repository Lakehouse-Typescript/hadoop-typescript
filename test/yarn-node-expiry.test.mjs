import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationMasterClient, YarnApplicationState, YarnClient, YarnNodeManagerServer,
  YarnNodeState, YarnResourceManagerServer } from '../src/yarn/index.js';
import { getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import { encodeResourceRequest } from '../src/yarn/protocol/scheduling-protocol.js';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';

it('releases allocations when a NodeManager expires during an application', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.nm.liveness-monitor.expiry-interval-ms', '1000');
  configuration.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  let now = Date.now(), launched;
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration, clock: () => now });
  let node, client, master;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    node = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 4096n, virtualCores: 4 }, containerExecutor: { startContainer(input) {
        launched = input;
        let finish;
        const completion = new Promise(resolve => { finish = resolve; });
        return { completion, stop() { finish({ exitStatus: 0 }); } };
      } } });
    await node.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, maxAppAttempts: 1, resource: { memory: 1024n, virtualCores: 1 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }) });
    for (let i = 0; i < 100 && !launched; i++) { await node.heartbeat(); await sleep(10); }
    expect(launched).toBeDefined();
    master = await YarnApplicationMasterClient.connect({ host: '127.0.0.1', port: rm.getApplicationMasterAddress().port,
      configuration, token: getYarnAMRMTokenFromCredentials(launched.launchContextSpec.tokens) });
    await master.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 });
    const ask = encodeResourceRequest({ priority: 1, resourceName: '*', capability: { memory: 1024n, virtualCores: 1 },
      numContainers: 1, relaxLocality: true, allocationRequestId: 0n });
    let response = await master.allocate({ responseId: 0, asks: [ask] });
    for (let i = 0; i < 30 && !response.allocatedContainers.length; i++) {
      await node.heartbeat(); response = await master.allocate({ responseId: response.responseId });
    }
    expect(response.allocatedContainers).toHaveLength(1);
    expect((await client.getClusterNodes())[0].numContainers).toBe(2);
    now += 1001;
    const [lost] = await client.getClusterNodes([YarnNodeState.LOST]);
    expect(lost).toMatchObject({ nodeId: node.getNodeId(), numContainers: 0, used: { memory: 0n, virtualCores: 0 } });
    expect((await client.getApplicationReport(applicationId)).state).toBe(YarnApplicationState.FAILED);
    expect((await node.heartbeat()).action).not.toBe(0);
  } finally { master?.close(); client?.close(); await node?.close(); await rm.close(); }
}, 60_000);
