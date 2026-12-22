import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { userInfo } from 'node:os';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnClient, YarnResourceManagerServer } from '../src/yarn/index.js';
import { YarnResourceTrackerClient } from '../src/yarn/client/resource-tracker-client.js';
import { YarnNodeAction, YarnNodeState } from '../src/yarn/protocol/resource-tracker-protocol.js';

it('registers custom resources, reconciles heartbeats, and expires nodes', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'yarn.resource-types': 'example.com/bandwidth',
    'yarn.resource-types.example.com/bandwidth.units': 'Mi',
    'yarn.resource-types.example.com/bandwidth.minimum-allocation': '1',
    'yarn.resource-types.example.com/bandwidth.maximum-allocation': '4096',
    'yarn.resource-types.example.com/bandwidth.tags': 'network,fast',
    'yarn.nm.liveness-monitor.expiry-interval-ms': '1000',
  })) configuration.set(key, value);
  let now = Date.now();
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration, clock: () => now });
  let tracker, client;
  const nodeId = { host: '127.0.0.1', port: 12345 };
  const registration = { nodeId, httpPort: 8042, resource: { memory: 8192n, virtualCores: 8,
    resourceValueMap: [{ name: 'example.com/bandwidth', value: 2n, units: 'Gi' }] } };
  const status = (responseId, healthy = true) => ({ nodeId, responseId, healthy });
  try {
    await rm.listen();
    tracker = await YarnResourceTrackerClient.connect({ host: '127.0.0.1', port: rm.getResourceTrackerAddress().port, configuration });
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const insufficient = await tracker.registerNodeManager({ ...registration, resource: { memory: 8192n, virtualCores: 8 } });
    expect(insufficient.action).toBe(YarnNodeAction.SHUTDOWN);
    expect(insufficient.diagnosticsMessage).toContain('example.com/bandwidth');
    const registered = await tracker.registerNodeManager(registration);
    expect(registered.action).toBe(YarnNodeAction.NORMAL);
    expect(await client.getClusterMetrics()).toMatchObject({ numNodeManagers: 1, numActiveNodeManagers: 1 });
    const first = await tracker.nodeHeartbeat(status(0));
    expect(first).toMatchObject({ action: YarnNodeAction.NORMAL, responseId: 1 });
    expect(await tracker.nodeHeartbeat(status(0))).toEqual(first);
    expect((await tracker.nodeHeartbeat(status(9))).action).toBe(YarnNodeAction.RESYNC);
    expect((await tracker.nodeHeartbeat(status(1, false))).responseId).toBe(2);
    expect((await client.getClusterNodes([YarnNodeState.UNHEALTHY])).map(n => n.nodeId)).toContainEqual(nodeId);
    expect(await client.getClusterMetrics()).toMatchObject({ numActiveNodeManagers: 0, numUnhealthyNodeManagers: 1 });
    expect((await tracker.nodeHeartbeat(status(2))).responseId).toBe(3);
    expect((await client.getClusterNodes([YarnNodeState.RUNNING])).map(n => n.nodeId)).toContainEqual(nodeId);
    now += 1001;
    expect((await client.getClusterNodes([YarnNodeState.LOST])).map(n => n.nodeId)).toContainEqual(nodeId);
    expect((await tracker.nodeHeartbeat(status(3))).action).toBe(YarnNodeAction.RESYNC);
    expect(await client.getClusterMetrics()).toMatchObject({ numNodeManagers: 1, numLostNodeManagers: 1 });
    expect((await tracker.registerNodeManager(registration)).action).toBe(YarnNodeAction.NORMAL);
    await tracker.unRegisterNodeManager(nodeId);
    expect(await client.getClusterMetrics()).toMatchObject({ numNodeManagers: 0, numLostNodeManagers: 0 });
    expect((await tracker.nodeHeartbeat(status(0))).action).toBe(YarnNodeAction.RESYNC);
  } finally { tracker?.close(); client?.close(); await rm.close(); }
}, 30_000);

it.each([
  [{ 'yarn.resource-types': 'memory-mb' }, /resource type name/],
  [{ 'yarn.resource-types': 'example.com/gpu,example.com/gpu' }, /more than once/],
  [{ 'yarn.resource-types': 'example.com/gpu', 'yarn.resource-types.example.com/gpu.type': 'INVALID' }, /resource type/],
  [{ 'yarn.resource-types': 'example.com/gpu', 'yarn.resource-types.example.com/gpu.minimum-allocation': '5',
    'yarn.resource-types.example.com/gpu.maximum-allocation': '2' }, /minimum or maximum/],
  [{ 'yarn.resource-types.memory-mb.minimum-allocation': '-2' }, /minimum-allocation/],
  [{ 'yarn.scheduler.maximum-allocation-vcores': '0' }, /maximum allocation/],
  [{ 'yarn.scheduler.minimum-allocation-mb': '999999' }, /minimum allocation/],
  [{ 'yarn.resourcemanager.placement-constraints.handler': 'invalid' }, /placement-constraints.handler/],
  [{ 'yarn.resourcemanager.reservation-system.enable': 'true',
    'yarn.resourcemanager.reservation-system.class': 'invalid' }, /reservation system class/],
  [{ 'yarn.http.policy': 'INVALID' }, /HTTP policy/],
])('validates ResourceManager configuration %o', (settings, message) => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries(settings)) configuration.set(key, value);
  expect(() => new YarnResourceManagerServer({ configuration })).toThrow(message);
});
