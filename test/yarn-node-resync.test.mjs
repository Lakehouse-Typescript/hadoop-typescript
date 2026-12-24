import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { afterEach, expect, it, vi } from 'vitest';
import { connectWithNMToken, signNMToken } from './helpers/yarn-nm-client.mjs';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnClient, YarnNodeManagerServer, YarnResourceManagerServer } from '../src/yarn/index.js';
import { YarnResourceTrackerClient } from '../src/yarn/client/resource-tracker-client.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import { YarnNodeAction } from '../src/yarn/protocol/resource-tracker-protocol.js';
import { YarnContainerState } from '../src/yarn/protocol/scheduling-protocol.js';

const nmTokenMasterKey = Buffer.from('node manager token test key');

afterEach(() => vi.restoreAllMocks());

it.each([false, true])('re-registers after resync with work preservation set to %s', async preserve => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.resourcemanager.work-preserving-recovery.enabled', String(preserve));
  configuration.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration, nmTokenMasterKey });
  let node, client, containers, launched, stopped = 0;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    node = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 4096n, virtualCores: 4 }, containerExecutor: { startContainer(input) {
        launched = input;
        let finish;
        const completion = new Promise(resolve => { finish = resolve; });
        return { completion, stop() { stopped++; finish({ exitStatus: 0 }); } };
      } } });
    await node.listen();
    const options = { host: '127.0.0.1', configuration, userInfo: { effectiveUser: userInfo().username } };
    client = await YarnClient.connect({ ...options, port: rm.getAddress().port });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'resync', resource: { memory: 1024n, virtualCores: 1 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }) });
    for (let i = 0; i < 100 && !launched; i++) { await node.heartbeat(); if (!launched) await sleep(10); }
    expect(launched).toBeDefined();
    const register = vi.spyOn(YarnResourceTrackerClient.prototype, 'registerNodeManager');
    vi.spyOn(YarnResourceTrackerClient.prototype, 'nodeHeartbeat').mockResolvedValueOnce({ action: YarnNodeAction.RESYNC });
    expect((await node.heartbeat()).action).toBe(YarnNodeAction.RESYNC);
    expect(register).toHaveBeenCalledOnce();
    expect(stopped).toBe(preserve ? 0 : 1);
    containers = await connectWithNMToken(signNMToken(nmTokenMasterKey, { host: '127.0.0.1', port: node.getAddress().port },
      launched.containerId.applicationAttemptId, userInfo().username), configuration);
    const status = (await containers.getContainerStatuses([launched.containerId])).statuses[0];
    expect(status.state).toBe(preserve ? YarnContainerState.RUNNING : YarnContainerState.COMPLETE);
    expect((await node.heartbeat()).action).toBe(YarnNodeAction.NORMAL);
  } finally { containers?.close(); client?.close(); await node?.close(); await rm.close(); }
}, 30_000);
