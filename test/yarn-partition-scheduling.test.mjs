import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationMasterClient, YarnClient, YarnFinalApplicationStatus, YarnNodeManagerServer,
  YarnResourceManagerAdminClient, YarnResourceManagerServer } from '../src/yarn/index.js';
import { getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import { decodeContainer, encodeResourceRequest } from '../src/yarn/protocol/scheduling-protocol.js';

it('schedules explicit partitions and lends nonexclusive capacity to default requests', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-partitions-'));
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username, 'yarn.node-labels.enabled': 'true',
    'yarn.node-labels.fs-store.root-dir': join(root, 'labels'),
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '60000',
    'yarn.scheduler.capacity.root.accessible-node-labels': '*',
    'yarn.scheduler.capacity.root.default.accessible-node-labels': '*',
    'yarn.scheduler.capacity.root.accessible-node-labels.gpu.capacity': '100',
    'yarn.scheduler.capacity.root.accessible-node-labels.shared.capacity': '100',
    'yarn.scheduler.capacity.root.default.accessible-node-labels.gpu.capacity': '100',
    'yarn.scheduler.capacity.root.default.accessible-node-labels.shared.capacity': '100',
  })) configuration.set(key, value);
  const rmServer = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  const nodes = [];
  let client, admin, master, launched;
  try {
    await rmServer.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rmServer.getResourceTrackerAddress().port);
    for (let i = 0; i < 3; i++) {
      const node = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1',
        configuration, resource: { memory: 4096n, virtualCores: 4 }, containerExecutor: {
          startContainer(input) {
            launched = input;
            let finish;
            const completion = new Promise(resolve => { finish = resolve; });
            return { completion, stop() { finish({ exitStatus: 0 }); } };
          },
        } });
      nodes.push(node); await node.listen();
    }
    const options = { host: '127.0.0.1', configuration, userInfo: { effectiveUser: userInfo().username } };
    client = await YarnClient.connect({ ...options, port: rmServer.getAddress().port });
    admin = await YarnResourceManagerAdminClient.connect({ ...options, port: rmServer.getAdminAddress().port });
    await admin.addToClusterNodeLabels([{ name: 'gpu', exclusive: true }, { name: 'shared', exclusive: false }]);
    await admin.replaceLabelsOnNodes([
      { nodeId: nodes[1].getNodeId(), labels: ['shared'] },
      { nodeId: nodes[2].getNodeId(), labels: ['gpu'] },
    ], { failOnUnknownNodes: true });
    await Promise.all(nodes.map(node => node.heartbeat()));
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'partitions', resource: { memory: 4096n, virtualCores: 4 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }) });
    for (let i = 0; i < 50 && !launched; i++) { await nodes[0].heartbeat(); await sleep(10); }
    expect(launched).toBeDefined();
    master = await YarnApplicationMasterClient.connect({ host: '127.0.0.1', configuration, port: rmServer.getApplicationMasterAddress().port,
      token: getYarnAMRMTokenFromCredentials(launched.launchContextSpec.tokens) });
    await master.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 });
    const ask = (priority, label) => encodeResourceRequest({ priority, resourceName: '*',
      capability: { memory: 1024n, virtualCores: 1 }, numContainers: 1, relaxLocality: true, allocationRequestId: 0n,
      ...(label === undefined ? {} : { nodeLabelExpression: label }) });
    let response = await master.allocate({ responseId: 0, asks: [ask(1), ask(2, 'gpu')] });
    const allocations = [...response.allocatedContainers];
    for (let i = 0; i < 50 && allocations.length < 2; i++) {
      await Promise.all(nodes.map(node => node.heartbeat()));
      response = await master.allocate({ responseId: response.responseId });
      allocations.push(...response.allocatedContainers);
    }
    expect(allocations).toHaveLength(2);
    const byPriority = new Map(allocations.map(bytes => { const c = decodeContainer(bytes); return [c.priority, c.nodeId.port]; }));
    expect(byPriority.get(1)).toBe(nodes[1].getNodeId().port);
    expect(byPriority.get(2)).toBe(nodes[2].getNodeId().port);
    await master.finishApplicationMaster({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED });
  } finally {
    master?.close(); admin?.close(); client?.close(); await Promise.allSettled(nodes.map(node => node.close()));
    await rmServer.close(); await rm(root, { recursive: true, force: true });
  }
}, 60_000);
