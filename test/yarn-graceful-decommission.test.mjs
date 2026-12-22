import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnClient, YarnDecommissionType, YarnNodeManagerServer, YarnNodeState,
  YarnResourceManagerAdminClient, YarnResourceManagerServer } from '../src/yarn/index.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';

it.each(['finished', 'timeout'])('completes graceful node decommission after %s', async reason => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-decommission-'));
  const excluded = join(root, 'exclude');
  await writeFile(excluded, '');
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username, 'yarn.node-labels.enabled': 'true',
    'yarn.node-labels.fs-store.root-dir': join(root, 'labels'),
    'yarn.resourcemanager.nodes.exclude-path': excluded,
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '60000',
    'yarn.nm.liveness-monitor.expiry-interval-ms': '600000',
    'yarn.resource-types': 'example.com/gpu',
    'yarn.resource-types.example.com/gpu.maximum-allocation': '10',
  })) configuration.set(key, value);
  let now = Date.now(), node, client, admin, launched;
  const rmServer = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration, clock: () => now });
  try {
    await rmServer.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rmServer.getResourceTrackerAddress().port);
    node = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 8192n, virtualCores: 8, resourceValueMap: [{ name: 'example.com/gpu', value: 2n }] },
      containerExecutor: { startContainer(input) {
        launched = input;
        let finish;
        const completion = new Promise(resolve => { finish = resolve; });
        return { completion, stop() { finish({ exitStatus: 0 }); } };
      } } });
    await node.listen();
    const options = { host: '127.0.0.1', configuration, userInfo: { effectiveUser: userInfo().username } };
    client = await YarnClient.connect({ ...options, port: rmServer.getAddress().port });
    admin = await YarnResourceManagerAdminClient.connect({ ...options, port: rmServer.getAdminAddress().port });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'decommission', resource: { memory: 1024n, virtualCores: 1 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }) });
    for (let i = 0; i < 100 && !launched; i++) { await node.heartbeat(); if (!launched) await sleep(10); }
    expect(launched).toBeDefined();
    const nodeId = node.getNodeId();
    await admin.addToClusterNodeLabels([{ name: 'gpu', exclusive: true }]);
    await admin.replaceLabelsOnNodes([{ nodeId, labels: ['gpu'] }], { failOnUnknownNodes: true });
    const response = await fetch('http://127.0.0.1:' + rmServer.getWebappAddress().port + '/ws/v1/cluster/get-rm-node-labels',
      { headers: { accept: 'application/xml' } });
    const xml = await response.text();
    expect(response.status).toBe(200);
    expect(xml).toContain('<name>gpu</name>');
    expect(xml).toContain('<name>example.com/gpu</name>');
    await writeFile(excluded, nodeId.host + '\n');
    await admin.refreshNodes({ decommissionType: YarnDecommissionType.GRACEFUL, decommissionTimeoutSeconds: 2 });
    expect((await node.heartbeat()).action).toBe(0);
    expect(await admin.checkForDecommissioningNodes()).toContainEqual(nodeId);
    if (reason === 'finished') await client.forceKillApplication(applicationId, 'finished');
    else now += 2000;
    await expect(node.heartbeat()).rejects.toThrow(/decommission completed/);
    expect((await client.getClusterNodes([YarnNodeState.DECOMMISSIONED])).map(n => n.nodeId)).toContainEqual(nodeId);
  } finally {
    admin?.close(); client?.close(); await node?.close(); await rmServer.close();
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
