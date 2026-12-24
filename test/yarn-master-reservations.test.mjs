import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationMasterClient, YarnApplicationState, YarnClient, YarnFinalApplicationStatus,
  YarnNodeManagerServer, YarnResourceManagerServer } from '../src/yarn/index.js';
import { getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';

it.each(['release', 'cancel'])('handles an application master reservation after %s', async action => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  configuration.set('yarn.scheduler.capacity.maximum-am-resource-percent', '1');
  configuration.set('yarn.scheduler.maximum-allocation-mb', '4096');
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  const launched = [];
  let node, smallerNode, client, master;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    node = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 4096n, virtualCores: 4 }, containerExecutor: { startContainer(input) {
        let finish;
        const completion = new Promise(resolve => { finish = resolve; });
        launched.push({ ...input, finish });
        return { completion, stop() { finish({ exitStatus: 0 }); } };
      } } });
    await node.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const submit = async (name, memory, cores) => {
      const { applicationId } = await client.getNewApplication();
      await client.submitApplication({ applicationId, applicationName: name, resource: { memory, virtualCores: cores },
        applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: [name] }) });
      return applicationId;
    };
    const waitForLaunches = async count => {
      for (let i = 0; i < 100 && launched.length < count; i++) { await node.heartbeat(); await sleep(5); }
      expect(launched).toHaveLength(count);
    };
    const first = await submit('first', 3072n, 3);
    await waitForLaunches(1);
    master = await YarnApplicationMasterClient.connect({ host: '127.0.0.1', port: rm.getApplicationMasterAddress().port,
      configuration, token: getYarnAMRMTokenFromCredentials(launched[0].launchContextSpec.tokens) });
    await master.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 });
    smallerNode = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 2048n, virtualCores: 2 } });
    await smallerNode.listen();
    const second = await submit('second', 3072n, 3);
    for (let i = 0; i < 3; i++) await node.heartbeat();
    const metrics = async () => (await (await fetch('http://127.0.0.1:' + rm.getWebappAddress().port
      + '/ws/v1/cluster/metrics')).json()).clusterMetrics;
    expect((await metrics()).reservedMB).toBe(3072);
    expect((await client.getApplicationReport(second)).state).toBe(YarnApplicationState.ACCEPTED);
    if (action === 'cancel') {
      await client.forceKillApplication(second, 'cancelled while waiting');
      await node.heartbeat();
      expect((await metrics()).reservedMB).toBe(0);
      expect((await client.getApplicationReport(second)).state).toBe(YarnApplicationState.KILLED);
    } else {
      await master.finishApplicationMaster({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED });
      launched[0].finish({ exitStatus: 0 });
      await waitForLaunches(2);
      expect((await metrics()).reservedMB).toBe(0);
      expect((await client.getApplicationReport(second)).state).toBe(YarnApplicationState.ACCEPTED);
    }
    expect((await client.getApplicationReport(first)).state).toBe(
      action === 'release' ? YarnApplicationState.FINISHED : YarnApplicationState.RUNNING);
  } finally { master?.close(); client?.close(); await smallerNode?.close(); await node?.close(); await rm.close(); }
}, 60_000);

it.each([true, false])('moves an application master reservation with continue-looking set to %s', async continueLooking => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '60000',
    'yarn.scheduler.capacity.maximum-am-resource-percent': '1',
    'yarn.scheduler.maximum-allocation-mb': '4096',
    'yarn.scheduler.capacity.reservations-continue-look-all-nodes': String(continueLooking),
  })) configuration.set(key, value);
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  const launched = [];
  const nodeOptions = name => ({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
    resource: { memory: 4096n, virtualCores: 4 }, containerExecutor: { startContainer(input) {
      let finish;
      const completion = new Promise(resolve => { finish = resolve; });
      launched.push({ name, input, finish });
      return { completion, stop() { finish({ exitStatus: 0 }); } };
    } } });
  let first, second, small, client, master;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    first = new YarnNodeManagerServer(nodeOptions('first')); await first.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const submit = async name => {
      const { applicationId } = await client.getNewApplication();
      await client.submitApplication({ applicationId, applicationName: name, resource: { memory: 3072n, virtualCores: 3 },
        applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: [name] }) });
      return applicationId;
    };
    await submit('first');
    for (let i = 0; i < 50 && !launched.length; i++) { await first.heartbeat(); await sleep(5); }
    expect(launched.map(item => item.name)).toEqual(['first']);
    master = await YarnApplicationMasterClient.connect({ host: '127.0.0.1', port: rm.getApplicationMasterAddress().port,
      configuration, token: getYarnAMRMTokenFromCredentials(launched[0].input.launchContextSpec.tokens) });
    await master.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 });
    small = new YarnNodeManagerServer({ ...nodeOptions('small'), resource: { memory: 2048n, virtualCores: 2 } });
    await small.listen();
    const pending = await submit('second');
    const metrics = async () => (await (await fetch('http://127.0.0.1:' + rm.getWebappAddress().port
      + '/ws/v1/cluster/metrics')).json()).clusterMetrics;
    for (let i = 0; i < 20 && (await metrics()).reservedMB !== 3072; i++) await first.heartbeat();
    expect((await metrics()).reservedMB).toBe(3072);
    second = new YarnNodeManagerServer(nodeOptions('second')); await second.listen();
    for (let i = 0; i < 10 && launched.length < 2; i++) { await second.heartbeat(); await sleep(5); }
    if (continueLooking) {
      expect(launched.map(item => item.name)).toEqual(['first', 'second']);
    } else {
      expect(launched).toHaveLength(1);
      expect((await metrics()).reservedMB).toBe(3072);
      await master.finishApplicationMaster({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED });
      launched[0].finish({ exitStatus: 0 });
      for (let i = 0; i < 50 && launched.length < 2; i++) { await first.heartbeat(); await sleep(5); }
      expect(launched.map(item => item.name)).toEqual(['first', 'first']);
    }
    expect((await metrics()).reservedMB).toBe(0);
    expect((await client.getApplicationReport(pending)).state).toBe(YarnApplicationState.ACCEPTED);
  } finally { master?.close(); client?.close(); await second?.close(); await small?.close(); await first?.close(); await rm.close(); }
}, 60_000);
