import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { isolateYarnConfiguration } from './yarn-test-configuration.mjs';
import { YarnConfiguration } from '../../src/common/config/index.js';
import {
  YarnApplicationMasterClient, YarnClient, YarnNodeManagerServer, YarnResourceManagerServer, formatApplicationAttemptId,
} from '../../src/yarn/index.js';
import { getYarnAMRMTokenFromCredentials } from '../../src/yarn/protocol/amrm-token.js';
import { encodeYarnContainerLaunchContext } from '../../src/yarn/protocol/container-management-protocol.js';
import { decodeContainer, encodeResourceRequest } from '../../src/yarn/protocol/scheduling-protocol.js';

export async function waitFor(check, message = 'The YARN cluster did not reach the expected state') {
  for (let i = 0; i < 500; i++) {
    const value = await check();
    if (value) return value;
    await sleep(10);
  }
  throw new Error(message);
}

export const ask = (numContainers, { priority = 1, memory = 1024n, allocationRequestId = -1n, ...extra } = {}) =>
  encodeResourceRequest({ priority, resourceName: '*', capability: { memory, virtualCores: 1 }, numContainers,
    relaxLocality: true, allocationRequestId, ...extra });

/** Runs a test against a ResourceManager whose nodes only send the heartbeats that the test asks for. */
export async function withYarnCluster({ settings = {}, resourceManager = {} }, run) {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  for (const [key, value] of Object.entries(settings)) configuration.set(key, value);
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0, schedulerPort: 0,
    adminPort: 0, webappPort: 0, configuration, ...resourceManager });
  const cleanups = [];
  const onClose = resource => { cleanups.push(() => resource.close()); return resource; };

  /** Wraps an application master connection so that a test need not track response IDs. */
  async function connectMaster(token) {
    const client = onClose(await YarnApplicationMasterClient.connect({ host: '127.0.0.1',
      port: rm.getApplicationMasterAddress().port, configuration, token }));
    let responseId = 0;
    return {
      client,
      register: () => client.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 }),
      finish: finalStatus => client.finishApplicationMaster({ finalStatus }),
      async allocate(request = {}) {
        const response = await client.allocate({ responseId, ...request });
        responseId = response.responseId;
        return response;
      },
    };
  }

  const cluster = {
    configuration, rm, onClose,
    connectClient: async (user = userInfo().username) => onClose(await YarnClient.connect({ host: '127.0.0.1',
      port: rm.getAddress().port, configuration, userInfo: { effectiveUser: user } })),
    /** Starts a NodeManager with an executor that records each start; a test completes the processes itself. */
    async startNode({ memory = 8192n, ...options } = {}) {
      const executions = [];
      const containerExecutor = { startContainer(input) {
        let complete;
        const completion = new Promise(resolve => { complete = resolve; });
        const execution = { input, complete, stopped: false, command: input.launchContextSpec.commands[0] };
        executions.push(execution);
        return { completion, stop() { execution.stopped = true; complete({ exitStatus: 143 }); } };
      } };
      const node = onClose(new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
        resource: { memory, virtualCores: 8 }, containerExecutor, ...options }));
      await node.listen();
      return { node, executions, async waitForExecution(index) {
        return waitFor(async () => { await node.heartbeat(); return executions[index]; }, 'No container was launched');
      } };
    },
    async submitManaged(client, extra = {}) {
      const { applicationId } = await client.getNewApplication();
      await client.submitApplication({ applicationId, applicationName: 'managed', resource: { memory: 1024n, virtualCores: 1 },
        applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }), ...extra });
      return applicationId;
    },
    connectLaunchedMaster: execution => connectMaster(getYarnAMRMTokenFromCredentials(execution.input.launchContextSpec.tokens)),
    async startUnmanaged(client, extra = {}) {
      const { applicationId } = await client.getNewApplication();
      await client.submitApplication({ applicationId, applicationName: 'unmanaged', unmanagedApplication: true, ...extra });
      const report = await client.getApplicationReport(applicationId);
      const master = await connectMaster({ identifier: Buffer.from(report.amrmToken.identifier),
        password: Buffer.from(report.amrmToken.password),
        effectiveUser: formatApplicationAttemptId(report.currentApplicationAttemptId) });
      await master.register();
      return { ...master, applicationId };
    },
    async web(path) {
      const url = 'http://127.0.0.1:' + rm.getWebappAddress().port + '/ws/v1/cluster/' + path;
      return (await fetch(url)).json();
    },
    metrics: async () => (await cluster.web('metrics')).clusterMetrics,
  };
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    return await run(cluster);
  } finally {
    for (const cleanup of cleanups.reverse()) await cleanup();
    await rm.close();
  }
}

/** Asks for containers and returns them together with the NMTokens, once the node's heartbeat has placed them. */
export async function allocateContainers(master, node, asks, count) {
  const containers = [], nmTokens = [];
  const add = response => {
    containers.push(...response.allocatedContainers.map(decodeContainer));
    nmTokens.push(...response.nmTokens);
  };
  add(await master.allocate({ asks }));
  await waitFor(async () => {
    await node.heartbeat();
    add(await master.allocate());
    return containers.length >= count;
  }, 'The containers were not allocated');
  return { containers, nmTokens };
}

export const startRequest = (container, command = 'task') => ({ containerToken: container.containerToken,
  launchContext: encodeYarnContainerLaunchContext({ commands: [command] }) });
