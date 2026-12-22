import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import {
  YarnClient, YarnDecommissionType, YarnNodeManagerServer, YarnNodeState,
  YarnResourceManagerAdminClient, YarnResourceManagerServer,
} from '../src/yarn/index.js';
import { createYarnNodeLabelsProvider } from '../src/yarn/server/node-labels-provider.js';
import { YarnResourceTrackerClient } from '../src/yarn/client/resource-tracker-client.js';
import { YarnNodeAction } from '../src/yarn/protocol/resource-tracker-protocol.js';

async function waitFor(check) {
  for (let i = 0; i < 300; i++) {
    if (await check()) return;
    await sleep(10);
  }
  throw new Error('Node lifecycle did not reach the expected state');
}

it('refreshes all active nodes using host-level delegated labels', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-label-refresh-'));
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username,
    'yarn.node-labels.enabled': 'true',
    'yarn.node-labels.configuration-type': 'delegated-centralized',
    'yarn.node-labels.fs-store.root-dir': join(root, 'labels'),
    'yarn.resourcemanager.node-labels.provider.fetch-interval-ms': '1000',
    'yarn.resourcemanager.node-labels.provider.update-newly-registered-nodes-interval-ms': '20',
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '60000',
  })) configuration.set(key, value);
  let now = Date.now(), label = 'gpu';
  const requests = [];
  const rmServer = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration, clock: () => now,
    nodeLabelsMappingProvider: { getNodeLabels(nodes) {
      requests.push(nodes.map(node => ({ ...node })));
      return [{ nodeId: { host: nodes[0].host, port: 0 }, labels: [label] }];
    } } });
  const nodes = [];
  let client, admin;
  try {
    await rmServer.listen();
    const options = { host: '127.0.0.1', configuration, userInfo: { effectiveUser: userInfo().username } };
    admin = await YarnResourceManagerAdminClient.connect({ ...options, port: rmServer.getAdminAddress().port });
    client = await YarnClient.connect({ ...options, port: rmServer.getAddress().port });
    await admin.addToClusterNodeLabels([{ name: 'gpu', exclusive: true }, { name: 'batch', exclusive: false }]);
    configuration.set('yarn.resourcemanager.resource-tracker.address', `127.0.0.1:${rmServer.getResourceTrackerAddress().port}`);
    for (let i = 0; i < 2; i++) {
      const node = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
        resource: { memory: 4096n, virtualCores: 4 }, containerExecutor: { startContainer() { throw new Error('Unexpected container'); } } });
      nodes.push(node);
      await node.listen();
    }
    const ids = nodes.map(node => node.getNodeId());
    const labelsForNodes = async () => (await client.getClusterNodes([YarnNodeState.RUNNING]))
      .filter(report => ids.some(id => id.port === report.nodeId.port)).map(report => report.nodeLabels);
    await waitFor(async () => (await labelsForNodes()).filter(labels => labels.includes('gpu')).length === 2);
    label = 'batch';
    now += 1001;
    await waitFor(() => requests.some(request => request.length === 2));
    await waitFor(async () => (await labelsForNodes()).filter(labels => labels.includes('batch')).length === 2);
    expect(requests.at(-1)).toEqual(expect.arrayContaining(ids));
    expect(rmServer.lastNodeLabelsProviderError).toBeUndefined();
    expect(await labelsForNodes()).toEqual([['batch'], ['batch']]);
  } finally {
    client?.close(); admin?.close();
    await Promise.allSettled(nodes.map(node => node.close()));
    await rmServer.close();
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);

it('refreshes delegated labels and handles graceful and forced decommission', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-node-lifecycle-'));
  const excluded = join(root, 'exclude');
  await writeFile(excluded, '');
  const config = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username,
    'yarn.node-labels.enabled': 'true',
    'yarn.node-labels.configuration-type': 'delegated-centralized',
    'yarn.node-labels.fs-store.root-dir': join(root, 'labels'),
    'yarn.resourcemanager.node-labels.provider.fetch-interval-ms': '-1',
    'yarn.resourcemanager.node-labels.provider.update-newly-registered-nodes-interval-ms': '20',
    'yarn.resourcemanager.nodes.exclude-path': excluded,
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '60000',
    'yarn.nodemanager.local-dirs': join(root, 'nm'),
  })) config.set(key, value);
  let started = false, closed = false, calls = 0;
  const rmServer = new YarnResourceManagerServer({
    host: '127.0.0.1', port: 0, resourceTrackerPort: 0, schedulerPort: 0, adminPort: 0, webappPort: 0,
    configuration: config,
    nodeLabelsMappingProvider: {
      start() { started = true; },
      getNodeLabels(nodes) {
        calls++;
        if (calls === 1) return [{ nodeId: { host: 'unrequested', port: 123 }, labels: ['gpu'] }];
        return nodes.map(nodeId => ({ nodeId, labels: ['gpu'] }));
      },
      close() { closed = true; },
    },
  });
  let nm, client, admin;
  try {
    await rmServer.listen();
    expect(started).toBe(true);
    const options = { host: '127.0.0.1', configuration: config, userInfo: { effectiveUser: userInfo().username } };
    admin = await YarnResourceManagerAdminClient.connect({ ...options, port: rmServer.getAdminAddress().port });
    client = await YarnClient.connect({ ...options, port: rmServer.getAddress().port });
    await admin.addToClusterNodeLabels([{ name: 'gpu', exclusive: true }]);
    config.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rmServer.getResourceTrackerAddress().port);
    nm = new YarnNodeManagerServer({
      host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration: config,
      resource: { memory: 4096n, virtualCores: 4 },
      containerExecutor: { startContainer() { throw new Error('Unexpected container'); } },
    });
    await nm.listen();
    const node = nm.getNodeId();
    await waitFor(async () => (await client.getNodeToLabels()).some(mapping =>
      mapping.nodeId.port === node.port && mapping.labels.includes('gpu')));
    expect(calls).toBeGreaterThanOrEqual(2);
    expect(rmServer.lastNodeLabelsProviderError).toBeUndefined();
    await writeFile(excluded, node.host + '\n');
    await admin.refreshNodes({ decommissionType: YarnDecommissionType.GRACEFUL, decommissionTimeoutSeconds: 60 });
    expect(await admin.checkForDecommissioningNodes()).toContainEqual(node);
    expect(await client.getClusterMetrics()).toMatchObject({ numDecommissioningNodeManagers: 1 });
    await writeFile(excluded, '');
    await admin.refreshNodes({ decommissionType: YarnDecommissionType.GRACEFUL });
    expect((await client.getClusterNodes([YarnNodeState.RUNNING])).map(n => n.nodeId)).toContainEqual(node);
    await writeFile(excluded, node.host + '\n');
    await admin.refreshNodes({ decommissionType: YarnDecommissionType.GRACEFUL, decommissionTimeoutSeconds: 60 });
    await admin.refreshNodes({ decommissionType: YarnDecommissionType.FORCEFUL });
    expect((await client.getClusterNodes([YarnNodeState.DECOMMISSIONED])).map(n => n.nodeId)).toContainEqual(node);
    expect(await client.getClusterMetrics()).toMatchObject({ numDecommissionedNodeManagers: 1 });
    await admin.refreshNodesResources();
    await admin.refreshSuperUserGroupsConfiguration();
    await expect(admin.refreshServiceAcls()).rejects.toThrow(/service authorization is disabled/);
    await admin.refreshAdminAcls();
  } finally {
    client?.close(); admin?.close(); await nm?.close(); await rmServer.close();
    await rm(root, { recursive: true, force: true });
  }
  expect(closed).toBe(true);
}, 60_000);

it('loads configured and scripted node partitions', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-node-partition-'));
  const config = isolateYarnConfiguration(new YarnConfiguration()), key = 'yarn.nodemanager.node-labels.provider';
  try {
    expect(createYarnNodeLabelsProvider(config)).toBeUndefined();
    config.set(key, 'config');
    const configured = createYarnNodeLabelsProvider(config);
    expect(await configured.getNodeLabels()).toEqual([]);
    config.set(key + '.configured-node-partition', 'gpu');
    expect(await configured.getNodeLabels()).toEqual([{ name: 'gpu', exclusive: true }]);
    config.set(key, 'script');
    expect(() => createYarnNodeLabelsProvider(config)).toThrow();
    const script = join(root, 'labels.mjs');
    await writeFile(script, "console.log('ignored\\nNODE_PARTITION: shared');");
    config.set(key + '.script.path', process.execPath);
    config.set(key + '.script.opts', script);
    expect(await createYarnNodeLabelsProvider(config).getNodeLabels()).toEqual([{ name: 'shared', exclusive: true }]);
    await writeFile(script, 'process.exit(1);');
    await expect(createYarnNodeLabelsProvider(config).getNodeLabels()).rejects.toThrow(/script failed/);
    config.set(key, 'unknown');
    expect(() => createYarnNodeLabelsProvider(config)).toThrow();
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('recovers node label and utilization reporting after provider errors', async () => {
  const config = isolateYarnConfiguration(new YarnConfiguration());
  config.set('yarn.nodemanager.node-labels.provider.fetch-interval-ms', '0');
  config.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration: config });
  let node, labels = [], utilization = { physicalMemoryMb: 1024, virtualMemoryMb: 2048, cpu: 1,
    customResources: new Map([['example.com/gpu', 2]]) };
  try {
    await rm.listen();
    config.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    node = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration: config,
      resource: { memory: 4096n, virtualCores: 4 },
      containerExecutor: { startContainer() { throw new Error('Unexpected container'); } },
      nodeLabelsProvider: { getNodeLabels: () => labels },
      resourceUtilizationProvider: { sample: () => ({ nodeUtilization: utilization, containersUtilization: utilization }) },
    });
    await node.listen();
    labels = [{ name: 'invalid label', exclusive: true }];
    await node.heartbeat();
    expect(node.lastHeartbeatError?.message).toMatch(/invalid label name/);
    labels = [];
    utilization = { ...utilization, physicalMemoryMb: -1 };
    await node.heartbeat();
    expect(node.lastHeartbeatError?.message).toMatch(/physical memory/);
    utilization = { ...utilization, physicalMemoryMb: 1024 };
    await node.heartbeat();
    expect(node.lastHeartbeatError).toBeUndefined();
    const metrics = await (await fetch('http://127.0.0.1:' + rm.getWebappAddress().port + '/ws/v1/cluster/metrics')).json();
    expect(metrics.clusterMetrics.utilizedMB).toBe(1024);
    const report = rm.getNodeResourceUtilization(node.getNodeId());
    expect(report.nodeUtilization.customResources.get('example.com/gpu')).toBe(2);
    report.nodeUtilization.customResources.set('example.com/gpu', 99);
    report.containersUtilization.customResources.clear();
    const fresh = rm.getNodeResourceUtilization(node.getNodeId());
    expect(fresh.nodeUtilization.customResources.get('example.com/gpu')).toBe(2);
    expect(fresh.containersUtilization.customResources.get('example.com/gpu')).toBe(2);
    expect(rm.getNodeResourceUtilization({ host: 'unknown', port: 1 })).toBeUndefined();
  } finally { await node?.close(); await rm.close(); }
}, 30_000);

it('validates provider labels and resends them after the ResourceManager accepts them', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-label-provider-'));
  const config = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username, 'yarn.node-labels.enabled': 'true',
    'yarn.node-labels.configuration-type': 'distributed', 'yarn.node-labels.fs-store.root-dir': join(root, 'labels'),
    'yarn.nodemanager.node-labels.provider.fetch-interval-ms': '0',
    'yarn.nodemanager.node-labels.resync-interval-ms': '1',
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '60000',
  })) config.set(key, value);
  const rmServer = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration: config });
  let node, admin, labels = [], now = Date.now();
  try {
    await rmServer.listen();
    config.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rmServer.getResourceTrackerAddress().port);
    node = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration: config,
      clock: () => now, resource: { memory: 4096n, virtualCores: 4 },
      containerExecutor: { startContainer() { throw new Error('Unexpected container'); } },
      nodeLabelsProvider: { getNodeLabels: () => labels } });
    await node.listen();
    for (const [value, message] of [[null, /did not return an array/],
      [[{ name: 'one', exclusive: true }, { name: 'two', exclusive: true }], /at most one/],
      [[null], /invalid label/], [[{ name: 'gpu' }], /exclusivity/]]) {
      labels = value; now += 10;
      await node.heartbeat();
      expect(node.lastHeartbeatError?.message).toMatch(message);
    }
    labels = [{ name: 'gpu', exclusive: true }]; now += 10;
    expect(await node.heartbeat()).toMatchObject({ areNodeLabelsAcceptedByRM: false });
    admin = await YarnResourceManagerAdminClient.connect({ host: '127.0.0.1', port: rmServer.getAdminAddress().port,
      configuration: config, userInfo: { effectiveUser: userInfo().username } });
    await admin.addToClusterNodeLabels(labels);
    now += 10;
    expect(await node.heartbeat()).toMatchObject({ areNodeLabelsAcceptedByRM: true });
    labels = [{ name: 'gpu', exclusive: false }]; now += 10;
    expect(await node.heartbeat()).toMatchObject({ areNodeLabelsAcceptedByRM: true });
    expect(node.lastHeartbeatError).toBeUndefined();
  } finally { admin?.close(); await node?.close(); await rmServer.close(); await rm(root, { recursive: true, force: true }); }
}, 30_000);

it('closes cleanly after rejected registrations and incomplete heartbeats', async () => {
  const config = isolateYarnConfiguration(new YarnConfiguration());
  config.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration: config });
  const createNode = () => new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1',
    configuration: config, resource: { memory: 4096n, virtualCores: 4 },
    containerExecutor: { startContainer() { throw new Error('Unexpected container'); } } });
  let node;
  try {
    await rm.listen();
    config.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    const register = vi.spyOn(YarnResourceTrackerClient.prototype, 'registerNodeManager');
    for (const [response, message] of [
      [{ action: YarnNodeAction.SHUTDOWN, diagnosticsMessage: 'registration declined' }, /registration declined/],
      [{ action: YarnNodeAction.NORMAL }, /missing rm_identifier/],
    ]) {
      register.mockResolvedValueOnce(response);
      node = createNode();
      await expect(node.listen()).rejects.toThrow(message);
      await node.close();
    }
    register.mockRestore();
    node = createNode(); await node.listen();
    const heartbeat = vi.spyOn(YarnResourceTrackerClient.prototype, 'nodeHeartbeat');
    heartbeat.mockResolvedValueOnce({ action: YarnNodeAction.NORMAL });
    await expect(node.heartbeat()).rejects.toThrow(/missing response_id/);
    heartbeat.mockResolvedValueOnce({ action: YarnNodeAction.SHUTDOWN, diagnosticsMessage: 'shutdown requested' });
    await expect(node.heartbeat()).rejects.toThrow(/shutdown requested/);
    await expect(node.heartbeat()).rejects.toThrow(/not registered/);
  } finally { vi.restoreAllMocks(); await node?.close(); await rm.close(); }
}, 30_000);
