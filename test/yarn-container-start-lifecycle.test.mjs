import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationMasterClient, YarnClient, YarnNodeManagerServer, YarnResourceManagerServer } from '../src/yarn/index.js';
import { YarnContainerManagementClient } from '../src/yarn/client/container-management-client.js';
import { getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import { decodeContainer, encodeResourceRequest, YarnContainerState } from '../src/yarn/protocol/scheduling-protocol.js';

function deferred() {
  let resolve, reject;
  const promise = new Promise((onResolve, onReject) => { resolve = onResolve; reject = onReject; });
  return { promise, resolve, reject };
}

async function waitFor(check) {
  for (let i = 0; i < 500; i++) {
    if (check()) return;
    await sleep(10);
  }
  throw new Error('Container lifecycle did not advance');
}

it('cleans up starts stopped during localization or execution and retries failed starts', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  const localizing = deferred(), starting = deferred();
  const cleaned = [], executions = [], seen = new Map();
  let localizationEntered = false, startEntered = false, nm, client, master, containers;
  const localizer = {
    async localize({ containerId, launchContext }) {
      const command = launchContext.commands[0];
      const count = (seen.get(command) ?? 0) + 1;
      seen.set(command, count);
      if (command === 'slow-localize') { localizationEntered = true; await localizing.promise; }
      if (command === 'fail-localize' && count === 1) throw new Error('localization failed');
      return { workDirectory: '/work/' + containerId.id, cleanupPath: '/work/' + containerId.id, resources: new Map() };
    },
    async cleanup(resources) { cleaned.push(resources.cleanupPath); },
  };
  const executor = {
    async startContainer(input) {
      const command = input.launchContextSpec.commands[0];
      if (command === 'slow-start') { startEntered = true; await starting.promise; }
      if (command === 'fail-start' && !executions.some(e => e.command === command)) {
        executions.push({ command });
        throw new Error('execution failed');
      }
      const completion = deferred();
      const execution = { command, input, completion, stopped: false };
      executions.push(execution);
      return { completion: completion.promise, stop() { execution.stopped = true; completion.resolve({ exitStatus: 0 }); } };
    },
  };
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    nm = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 8192n, virtualCores: 8 }, containerExecutor: executor, containerResourceLocalizer: localizer });
    await nm.listen();
    const options = { host: '127.0.0.1', configuration, userInfo: { effectiveUser: userInfo().username } };
    client = await YarnClient.connect({ ...options, port: rm.getAddress().port });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'start lifecycle', resource: { memory: 1024n, virtualCores: 1 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }) });
    for (let i = 0; i < 100 && !executions.length; i++) { await nm.heartbeat(); await sleep(10); }
    expect(executions).toHaveLength(1);
    expect(seen.get('master')).toBe(1);
    const token = getYarnAMRMTokenFromCredentials(executions[0].input.launchContextSpec.tokens);
    expect(token).toBeDefined();
    master = await YarnApplicationMasterClient.connect({ host: '127.0.0.1', port: rm.getApplicationMasterAddress().port,
      configuration, token });
    await master.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 });
    const ask = encodeResourceRequest({ priority: 1, resourceName: '*', capability: { memory: 1024n, virtualCores: 1 },
      numContainers: 4, relaxLocality: true, allocationRequestId: 0n });
    let allocation = await master.allocate({ responseId: 0, asks: [ask] });
    const workers = [...allocation.allocatedContainers];
    for (let i = 0; i < 100 && workers.length < 4; i++) {
      await nm.heartbeat();
      allocation = await master.allocate({ responseId: allocation.responseId });
      workers.push(...allocation.allocatedContainers);
    }
    expect(workers).toHaveLength(4);
    const allocated = workers.map(decodeContainer);
    containers = await YarnContainerManagementClient.connect({ ...options, port: nm.getAddress().port });
    const launch = (index, command) => ({ containerToken: allocated[index].containerToken,
      launchContext: encodeYarnContainerLaunchContext({ commands: [command] }) });

    const slowLocalize = containers.startContainers([launch(0, 'slow-localize')]);
    await waitFor(() => localizationEntered);
    expect((await containers.stopContainers([allocated[0].id])).succeededRequests).toEqual([allocated[0].id]);
    localizing.resolve();
    expect((await slowLocalize).failedRequests[0].message).toMatch(/stopped while its resources were localizing/);

    const slowStart = containers.startContainers([launch(1, 'slow-start')]);
    await waitFor(() => startEntered);
    expect((await containers.stopContainers([allocated[1].id])).succeededRequests).toEqual([allocated[1].id]);
    starting.resolve();
    expect((await slowStart).failedRequests[0].message).toMatch(/stopped while it was starting/);
    expect(executions.find(e => e.command === 'slow-start').stopped).toBe(true);

    for (const [index, command, message] of [[2, 'fail-localize', 'localization failed'], [3, 'fail-start', 'execution failed']]) {
      const request = launch(index, command);
      expect((await containers.startContainers([request])).failedRequests[0].message).toContain(message);
      expect((await containers.startContainers([request])).succeededRequests).toEqual([allocated[index].id]);
    }
    executions.find(e => e.command === 'fail-start' && e.completion).completion.reject(new Error('process failed'));
    await sleep(0);
    const status = (await containers.getContainerStatuses([allocated[3].id])).statuses[0];
    expect(status.state).toBe(YarnContainerState.COMPLETE);
    expect(status.diagnostics).toContain('process failed');
    expect(cleaned).toContain('/work/' + allocated[0].id.id);
    expect(cleaned).toContain('/work/' + allocated[1].id.id);
    expect(cleaned).toContain('/work/' + allocated[3].id.id);
  } finally {
    localizing.resolve(); starting.resolve();
    containers?.close(); master?.close(); client?.close();
    await nm?.close(); await rm.close();
  }
}, 45_000);
