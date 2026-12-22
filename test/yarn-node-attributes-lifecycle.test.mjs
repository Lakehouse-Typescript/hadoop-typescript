import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnClient } from '../src/yarn/client/yarn-client.js';
import { YarnResourceTrackerClient } from '../src/yarn/client/resource-tracker-client.js';
import { YarnNodeAction } from '../src/yarn/protocol/resource-tracker-protocol.js';
import { YarnPlacementConstraintTargetType } from '../src/yarn/protocol/scheduling-protocol.js';
import { YarnResourceManagerServer } from '../src/yarn/server/resource-manager-server.js';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';

const antiAffinity = {
  kind: 'simple',
  value: { scope: 'node', maxCardinality: 0, targetExpressions: [
    { targetType: YarnPlacementConstraintTargetType.ALLOCATION_TAG, targetValues: ['worker'] },
  ] },
};
const affinity = { ...antiAffinity, value: { ...antiAffinity.value, minCardinality: 1, maxCardinality: 2 } };

it('manages global placement constraints according to the configured handler', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.resourcemanager.placement-constraints.handler', 'scheduler');
  const rm = new YarnResourceManagerServer({ configuration, globalPlacementConstraints: [
    { allocationTags: ['worker'], placementConstraint: antiAffinity },
  ] });
  try {
    expect(rm.getGlobalPlacementConstraint(['worker'])).toEqual(antiAffinity);
    rm.addGlobalPlacementConstraint(['worker'], { ...antiAffinity, value: { ...antiAffinity.value, scope: 'rack' } });
    expect(rm.getGlobalPlacementConstraint(['worker'])).toEqual(antiAffinity);
    const rackConstraint = { ...antiAffinity, value: { ...antiAffinity.value, scope: 'rack' } };
    rm.addGlobalPlacementConstraint(['worker'], rackConstraint, true);
    expect(rm.getGlobalPlacementConstraint(['worker'])).toEqual(rackConstraint);
    expect(() => rm.addGlobalPlacementConstraint(['worker'], affinity, true)).toThrow(/node anti-affinity/);
    expect(() => rm.getGlobalPlacementConstraint([])).toThrow(/exactly one/);
    expect(() => rm.removeGlobalPlacementConstraint(['one', 'two'])).toThrow(/exactly one/);
    rm.removeGlobalPlacementConstraint(['worker']);
    rm.removeGlobalPlacementConstraint(['worker']);
    expect(rm.getGlobalPlacementConstraint(['worker'])).toBeUndefined();
  } finally { await rm.close(); }

  const processorConfiguration = isolateYarnConfiguration(new YarnConfiguration());
  processorConfiguration.set('yarn.resourcemanager.placement-constraints.handler', 'placement-processor');
  const processor = new YarnResourceManagerServer({ configuration: processorConfiguration });
  try {
    processor.addGlobalPlacementConstraint(['worker'], affinity);
    expect(processor.getGlobalPlacementConstraint(['worker'])).toEqual(affinity);
  } finally { await processor.close(); }
});

it('updates reported attributes across nodes on the same host and retains them after rejected reports', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration,
    nodeAttributesResolver: () => ({ region: 'east' }) });
  const host = '127.0.0.1';
  const first = { host, port: 12345 }, second = { host, port: 12346 };
  const resource = { memory: 8192n, virtualCores: 8 };
  const attribute = value => ({ prefix: 'nm.yarn.io', name: 'zone', value });
  let tracker, client;
  try {
    await rm.listen();
    tracker = await YarnResourceTrackerClient.connect({ host, port: rm.getResourceTrackerAddress().port, configuration });
    client = await YarnClient.connect({ host, port: rm.getAddress().port, configuration });
    const registration = { httpPort: 8042, resource };
    expect((await tracker.registerNodeManager({ ...registration, nodeId: first, nodeAttributes: [attribute('one')] })))
      .toMatchObject({ action: YarnNodeAction.NORMAL, areNodeAttributesAcceptedByRM: true });
    await tracker.registerNodeManager({ ...registration, nodeId: second });
    const reports = async () => (await client.getClusterNodes()).filter(node => node.nodeId.host === host);
    for (const report of await reports()) expect(report.nodeAttributes).toEqual(expect.arrayContaining([
      { prefix: 'rm.yarn.io', name: 'region', value: 'east' }, attribute('one'),
    ]));
    const update = await tracker.nodeHeartbeat({ nodeId: first, responseId: 0, healthy: true, nodeAttributes: [attribute('two')] });
    expect(update).toMatchObject({ action: YarnNodeAction.NORMAL, areNodeAttributesAcceptedByRM: true });
    expect((await client.getNodesToAttributes([host]))[0]?.attributes).toEqual(expect.arrayContaining([attribute('two')]));
    const rejected = await tracker.nodeHeartbeat({ nodeId: first, responseId: update.responseId, healthy: true,
      nodeAttributes: [{ ...attribute('bad'), prefix: 'rm.yarn.io' }] });
    expect(rejected).toMatchObject({ action: YarnNodeAction.NORMAL, areNodeAttributesAcceptedByRM: false });
    expect(rejected.diagnosticsMessage).toMatch(/nm\.yarn\.io/);
    const current = await reports();
    expect(current).toHaveLength(2);
    for (const report of current) expect(report.nodeAttributes).toEqual(expect.arrayContaining([attribute('two')]));
    const cleared = await tracker.nodeHeartbeat({ nodeId: first, responseId: rejected.responseId, healthy: true, nodeAttributes: [] });
    expect(cleared.areNodeAttributesAcceptedByRM).toBe(true);
    for (const report of await reports()) expect(report.nodeAttributes).toEqual([
      { prefix: 'rm.yarn.io', name: 'region', value: 'east' },
    ]);
  } finally { tracker?.close(); client?.close(); await rm.close(); }
}, 60_000);
