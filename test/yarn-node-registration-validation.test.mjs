import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnResourceTrackerClient } from '../src/yarn/client/resource-tracker-client.js';
import { YarnNodeAction } from '../src/yarn/protocol/resource-tracker-protocol.js';
import { YarnResourceManagerServer } from '../src/yarn/server/resource-manager-server.js';

it('validates reported node resources and rack assignments before registration', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration,
    nodeRackResolver: node => node.port === 12346 ? '' : '/rack-a' });
  let tracker;
  const nodeId = { host: '127.0.0.1', port: 12345 };
  const resource = { memory: 8192n, virtualCores: 8 };
  const withTypes = (...resourceValueMap) => ({ ...resource, resourceValueMap });
  const registration = { nodeId, httpPort: 8042, resource };
  try {
    await rm.listen();
    tracker = await YarnResourceTrackerClient.connect({ host: '127.0.0.1', port: rm.getResourceTrackerAddress().port, configuration });
    const invalid = [
      [{ memory: -1n, virtualCores: 8 }, /negative resource capability/],
      [{ memory: 8192n, virtualCores: -1 }, /negative resource capability/],
      [withTypes({ name: '', value: 1n }), /empty or duplicate/],
      [withTypes({ name: 'vcores', value: 8n }, { name: 'vcores', value: 8n }), /empty or duplicate/],
      [withTypes({ name: 'vcores', value: -1n }), /negative vcores/],
      [withTypes({ name: 'memory-mb', value: 100n }), /inconsistent memory/],
      [withTypes({ name: 'vcores', value: 2n }), /inconsistent vcores/],
      [withTypes({ name: 'example.com/gpu', value: 1n }), /unconfigured resource type/],
    ];
    for (const [reported, error] of invalid) {
      await expect(tracker.registerNodeManager({ ...registration, resource: reported })).rejects.toThrow(error);
    }
    await expect(tracker.registerNodeManager({ ...registration, nodeId: { ...nodeId, port: 12346 } })).rejects.toThrow(/no rack name/);
    expect((await tracker.registerNodeManager(registration)).action).toBe(YarnNodeAction.NORMAL);
    expect((await tracker.nodeHeartbeat({ nodeId, responseId: 0, healthy: true })).action).toBe(YarnNodeAction.NORMAL);
  } finally { tracker?.close(); await rm.close(); }
}, 60_000);
