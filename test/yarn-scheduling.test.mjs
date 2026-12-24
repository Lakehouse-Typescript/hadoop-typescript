import { connectWithNMToken, signNMToken } from './helpers/yarn-nm-client.mjs';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import assert from 'node:assert/strict';
import { userInfo } from 'node:os';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import {
  YarnApplicationMasterClient,
  YarnApplicationState,
  YarnClient,
  YarnFinalApplicationStatus,
  YarnNodeManagerServer,
  YarnResourceManagerServer,
  formatApplicationId,
  formatApplicationAttemptId,
  formatContainerId,
} from '../src/yarn/index.js';
import { getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import { decodeContainer, encodeResourceRequest } from '../src/yarn/protocol/scheduling-protocol.js';

const nmTokenMasterKey = Buffer.from('node manager token test key');

test('Managed YARN applications launch and allocate containers', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  const rm = new YarnResourceManagerServer({
    host: '127.0.0.1',
    port: 0,
    resourceTrackerPort: 0,
    schedulerPort: 0,
    adminPort: 0,
    webappPort: 0,
    configuration,
    nmTokenMasterKey,
  });
  let nm, client, am, containers, outsider, launched;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    nm = new YarnNodeManagerServer({
      host: '127.0.0.1',
      port: 0,
      nodeHost: '127.0.0.1',
      resource: { memory: 8192n, virtualCores: 8 },
      configuration,
      containerExecutor: {
        startContainer(input) {
          launched = input;
          let complete;
          const completion = new Promise((resolve) => { complete = resolve; });
          return { completion, stop() { complete({ exitStatus: 0 }); } };
        },
      },
    });
    await nm.listen();
    client = await YarnClient.connect({
      host: '127.0.0.1',
      port: rm.getAddress().port,
      configuration,
      userInfo: { effectiveUser: userInfo().username },
    });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({
      applicationId,
      applicationName: 'managed-smoke',
      resource: { memory: 1024n, virtualCores: 1 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['example'] }),
    });
    for (let i = 0; i < 15 && !launched; i++) {
      await nm.heartbeat();
      await delay(20);
    }
    assert.ok(launched);
    const token = getYarnAMRMTokenFromCredentials(launched.launchContextSpec.tokens);
    assert.ok(token);
    am = await YarnApplicationMasterClient.connect({
      host: '127.0.0.1',
      port: rm.getApplicationMasterAddress().port,
      configuration,
      token,
    });
    assert.ok((await am.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 })).maximumCapability);
    const ask = encodeResourceRequest({
      priority: 1,
      resourceName: '*',
      capability: { memory: 1024n, virtualCores: 1 },
      numContainers: 1,
      relaxLocality: true,
      allocationRequestId: 0n,
    });
    let allocation = await am.allocate({ responseId: 0, asks: [ask] });
    for (let i = 0; i < 15 && !allocation.allocatedContainers.length; i++) {
      await nm.heartbeat();
      await delay(20);
      allocation = await am.allocate({ responseId: allocation.responseId });
    }
    assert.equal(allocation.allocatedContainers.length, 1);
    const container = decodeContainer(allocation.allocatedContainers[0]);
    assert.equal(container.resource.memory, 1024n);
    assert.equal((await client.getApplicationReport(applicationId)).state, YarnApplicationState.RUNNING);
    const allocatedAttemptId = container.id.applicationAttemptId;
    assert.deepEqual((await client.getApplicationAttemptReport(allocatedAttemptId)).attemptId, allocatedAttemptId);
    assert.deepEqual((await client.getContainerReport(container.id)).containerId, container.id);
    assert.ok((await client.getContainers(allocatedAttemptId)).some(report =>
      report.containerId.id === container.id.id));
    assert.ok((await client.getQueueInfo({ queueName: 'root', includeApplications: true }))
      .applications.some(report => report.applicationId.id === applicationId.id));
    const attemptId = formatApplicationAttemptId(container.id.applicationAttemptId);
    const containerId = formatContainerId(container.id);
    const appPath = 'http://127.0.0.1:' + rm.getWebappAddress().port
      + '/ws/v1/cluster/apps/' + formatApplicationId(applicationId);
    const get = path => fetch(appPath + path + '?user.name=' + encodeURIComponent(userInfo().username));
    const attempts = await (await get('/appattempts')).json();
    assert.equal(attempts.appAttempts.appAttempt[0].appAttemptId, attemptId);
    assert.equal((await (await get('/appattempts/' + attemptId)).json()).appAttempt.appAttemptId, attemptId);
    const listedContainers = await (await get('/appattempts/' + attemptId + '/containers')).json();
    assert.ok(listedContainers.containers.container.some(item => item.containerId === containerId));
    const detail = await (await get('/appattempts/' + attemptId + '/containers/' + containerId)).json();
    assert.equal(detail.container.containerId, containerId);
    assert.equal((await get('/appattempts/invalid')).status, 400);
    assert.equal((await get('/appattempts/' + attemptId + '/containers/invalid')).status, 400);
    containers = await connectWithNMToken(allocation.nmTokens[0], configuration);
    outsider = await connectWithNMToken(signNMToken(nmTokenMasterKey, container.nodeId, { attemptId: 1,
      applicationId: { ...applicationId, id: applicationId.id + 1 } }, 'another-user'), configuration);
    const launch = { containerToken: container.containerToken,
      launchContext: encodeYarnContainerLaunchContext({ commands: ['worker'] }) };
    assert.deepEqual((await containers.startContainers([launch])).succeededRequests, [container.id]);
    const unknown = { ...container.id, id: container.id.id + 100n };
    assert.equal((await containers.getContainerStatuses([unknown])).failedRequests.length, 1);
    assert.equal((await containers.stopContainers([unknown])).failedRequests.length, 1);
    assert.equal((await outsider.getContainerStatuses([container.id])).failedRequests.length, 1);
    assert.equal((await outsider.stopContainers([container.id])).failedRequests.length, 1);
    assert.deepEqual((await containers.stopContainers([container.id])).succeededRequests, [container.id]);
    assert.equal((await containers.startContainers([launch])).failedRequests.length, 1);
    await am.finishApplicationMaster({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED });
    assert.equal((await client.getApplicationReport(applicationId)).finalStatus, YarnFinalApplicationStatus.SUCCEEDED);
  } finally {
    outsider?.close();
    containers?.close();
    am?.close();
    client?.close();
    await nm?.close();
    await rm.close();
  }
});
