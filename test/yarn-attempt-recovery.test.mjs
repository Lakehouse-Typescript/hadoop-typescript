import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import {
  YarnApplicationMasterClient, YarnClient, YarnFinalApplicationStatus,
  YarnNodeManagerServer, YarnResourceManagerServer,
} from '../src/yarn/index.js';
import { YarnContainerManagementClient } from '../src/yarn/client/container-management-client.js';
import { getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { YarnApplicationAttemptState } from '../src/yarn/protocol/application-history-protocol.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import {
  decodeContainer, encodeContainerId, encodeResourceRequest, YarnContainerState,
} from '../src/yarn/protocol/scheduling-protocol.js';

it.each([
  { keep: true, failAgain: false },
  { keep: false, failAgain: false },
  { keep: true, failAgain: true },
])('recovers an application attempt with $keep containers and failAgain=$failAgain', async ({ keep, failAgain }) => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  const executions = [];
  const masters = [];
  let nm, client, containers;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    nm = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 8192n, virtualCores: 8 }, containerExecutor: { startContainer(input) {
        let complete;
        const completion = new Promise(resolve => { complete = resolve; });
        executions.push({ input, complete });
        return { completion, stop() { complete({ exitStatus: 0 }); } };
      } } });
    await nm.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'attempt recovery',
      resource: { memory: 1024n, virtualCores: 1 }, maxAppAttempts: 2,
      keepContainersAcrossApplicationAttempts: keep,
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }) });

    async function connectMaster(index) {
      for (let i = 0; i < 60 && executions.length <= index; i++) {
        await nm.heartbeat();
        await sleep(10);
      }
      expect(executions[index]).toBeDefined();
      const token = getYarnAMRMTokenFromCredentials(executions[index].input.launchContextSpec.tokens);
      expect(token).toBeDefined();
      const master = await YarnApplicationMasterClient.connect({ host: '127.0.0.1',
        port: rm.getApplicationMasterAddress().port, configuration, token });
      masters.push(master);
      return master;
    }

    const first = await connectMaster(0);
    await first.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 });
    const ask = encodeResourceRequest({ priority: 1, resourceName: '*', capability: { memory: 1024n, virtualCores: 1 },
      numContainers: 1, relaxLocality: true, allocationRequestId: 0n });
    let allocation = await first.allocate({ responseId: 0, asks: [ask] });
    for (let i = 0; i < 30 && !allocation.allocatedContainers.length; i++) {
      await nm.heartbeat();
      allocation = await first.allocate({ responseId: allocation.responseId });
    }
    expect(allocation.allocatedContainers).toHaveLength(1);
    const worker = decodeContainer(allocation.allocatedContainers[0]);
    expect(worker.containerToken).toBeDefined();
    containers = await YarnContainerManagementClient.connect({ host: '127.0.0.1', port: nm.getAddress().port,
      configuration, userInfo: { effectiveUser: userInfo().username } });
    const launch = { containerToken: worker.containerToken,
      launchContext: encodeYarnContainerLaunchContext({ commands: ['worker'] }) };
    expect((await containers.startContainers([launch])).succeededRequests).toHaveLength(1);
    expect((await containers.startContainers([launch])).succeededRequests).toHaveLength(1);
    expect((await containers.getContainerStatuses([worker.id])).statuses[0].state).toBe(YarnContainerState.RUNNING);

    executions[0].complete({ exitStatus: 1, diagnostics: 'master failed' });
    await sleep(0);
    await nm.heartbeat();
    const second = await connectMaster(2);
    const registration = await second.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12346 });
    expect(registration.containersFromPreviousAttempts.map(decodeContainer).map(c => c.id)).toEqual(keep ? [worker.id] : []);
    expect(registration.nmTokensFromPreviousAttempts).toHaveLength(keep ? 1 : 0);
    expect((await client.getApplicationAttempts(applicationId)).map(a => a.state))
      .toEqual([YarnApplicationAttemptState.FAILED, YarnApplicationAttemptState.RUNNING]);

    if (keep) {
      const released = await second.allocate({ responseId: 0, releases: [encodeContainerId(worker.id)] });
      expect(released.responseId).toBe(1);
    }
    await nm.heartbeat();
    expect((await containers.getContainerStatuses([worker.id])).statuses[0].state).toBe(YarnContainerState.COMPLETE);

    if (failAgain) {
      executions[2].complete({ exitStatus: 1, diagnostics: 'second master failed' });
      await sleep(0);
      await nm.heartbeat();
      expect((await client.getApplicationReport(applicationId)).finalStatus).toBe(YarnFinalApplicationStatus.FAILED);
    } else {
      await second.finishApplicationMaster({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED });
      expect((await client.getApplicationReport(applicationId)).finalStatus).toBe(YarnFinalApplicationStatus.SUCCEEDED);
    }
  } finally {
    containers?.close();
    for (const master of masters) master.close();
    client?.close();
    await nm?.close();
    await rm.close();
  }
}, 60_000);
