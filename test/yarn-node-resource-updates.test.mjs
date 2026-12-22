import { userInfo } from 'node:os';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnClient, YarnResourceManagerAdminClient, YarnResourceManagerServer } from '../src/yarn/index.js';
import { YarnResourceTrackerClient } from '../src/yarn/client/resource-tracker-client.js';
import { YarnNodeAction } from '../src/yarn/protocol/resource-tracker-protocol.js';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';

it('validates resource updates together and applies configured resource units', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('user.name', userInfo().username);
  configuration.set('yarn.resource-types', 'example.com/bandwidth');
  configuration.set('yarn.resource-types.example.com/bandwidth.units', 'Mi');
  configuration.set('yarn.resource-types.example.com/bandwidth.minimum-allocation', '1');
  configuration.set('yarn.resource-types.example.com/bandwidth.maximum-allocation', '8192');
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  const nodeId = { host: '127.0.0.1', port: 12345 };
  const resource = { memory: 8192n, virtualCores: 8,
    resourceValueMap: [{ name: 'example.com/bandwidth', value: 1024n, units: 'Mi' }] };
  let tracker, admin, client;
  try {
    await rm.listen();
    const options = { host: '127.0.0.1', configuration, userInfo: { effectiveUser: userInfo().username } };
    tracker = await YarnResourceTrackerClient.connect({ ...options, port: rm.getResourceTrackerAddress().port });
    admin = await YarnResourceManagerAdminClient.connect({ ...options, port: rm.getAdminAddress().port });
    client = await YarnClient.connect({ ...options, port: rm.getAddress().port });
    expect((await tracker.registerNodeManager({ nodeId, httpPort: 8042, resource })).action).toBe(YarnNodeAction.NORMAL);
    const update = (value, id = nodeId) => admin.updateNodeResource([{ nodeId: id, resource: value }]);
    const withTypes = (...resourceValueMap) => ({ ...resource, resourceValueMap });
    await expect(update(resource, { ...nodeId, port: 12346 })).rejects.toThrow(/unrecognized node/);
    for (const [value, error] of [
      [{ ...resource, memory: -1n }, /Invalid resource capacity/],
      [{ ...resource, virtualCores: -1 }, /Invalid resource capacity/],
      [withTypes({ name: 'example.com/unknown', value: 1n }), /Invalid resource type/],
      [withTypes({ name: 'vcores', value: 8n }, { name: 'vcores', value: 8n }), /Invalid resource type/],
      [withTypes({ name: 'example.com/bandwidth', value: -1n }), /Invalid resource type/],
      [withTypes({ name: 'memory-mb', value: 1n }), /Invalid resource type/],
      [withTypes({ name: 'vcores', value: 1n }), /Invalid resource type/],
      [withTypes({ name: 'example.com/bandwidth', value: 1n, units: 'unknown' }), /Invalid resource units/],
    ]) await expect(update(value)).rejects.toThrow(error);
    await expect(admin.updateNodeResource([
      { nodeId, resource: { memory: 4096n, virtualCores: 4 } },
      { nodeId: { ...nodeId, port: 12346 }, resource },
    ])).rejects.toThrow(/unrecognized node/);
    expect((await client.getClusterNodes())[0].capability.memory).toBe(8192n);
    await update({ memory: 4096n, virtualCores: 4,
      resourceValueMap: [{ name: 'example.com/bandwidth', value: 2n, units: 'Gi' }] });
    const updated = (await client.getClusterNodes())[0].capability;
    expect(updated).toMatchObject({ memory: 4096n, virtualCores: 4 });
    expect(updated.resourceValueMap.find(entry => entry.name === 'example.com/bandwidth'))
      .toMatchObject({ value: 2048n, units: 'Mi' });
  } finally { tracker?.close(); admin?.close(); client?.close(); await rm.close(); }
}, 60_000);
