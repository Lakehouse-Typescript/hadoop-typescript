import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { mkdtemp, readFile, rm as removeDirectory } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnClient, YarnNodeManagerServer, YarnResourceManagerServer } from '../src/yarn/index.js';
import { YarnContainerManagementClient } from '../src/yarn/client/container-management-client.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import { YarnContainerState } from '../src/yarn/protocol/scheduling-protocol.js';

it('restores a supervised container after a NodeManager restart and records a failed recovery', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-node-recovery-'));
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.nodemanager.recovery.enabled', 'true');
  configuration.set('yarn.nodemanager.recovery.supervised', 'true');
  configuration.set('yarn.nodemanager.recovery.dir', join(root, 'state'));
  configuration.set('yarn.nodemanager.local-dirs', join(root, 'local'));
  configuration.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  const started = [], recovered = [];
  let failRecovery = false, failCleanup = false, cleanupCalls = 0, nm, client, containers;
  const localizer = {
    async localize() { return { workDirectory: join(root, 'work'), cleanupPath: join(root, 'work'), resources: new Map() }; },
    async cleanup() { cleanupCalls++; if (failCleanup) throw new Error('localization cleanup failed'); },
  };
  const executor = {
    async startContainer(input) {
      expect(input.preserveProcessOnNodeManagerExit).toBe(true);
      const recoveryState = 'process-1';
      await input.onProcessStarted(recoveryState);
      const completion = new Promise(() => {});
      const execution = { completion, recoveryState, stop() {} };
      started.push({ input, execution });
      return execution;
    },
    recoverContainer(input, recoveryState) {
      recovered.push({ input, recoveryState });
      if (failRecovery) throw new Error('process is unavailable');
      return started[0].execution;
    },
  };
  const startNode = async (port = 0) => {
    nm = new YarnNodeManagerServer({ host: '127.0.0.1', port, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 8192n, virtualCores: 8 }, containerExecutor: executor, containerResourceLocalizer: localizer });
    await nm.listen();
  };
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    await startNode();
    const port = nm.getAddress().port;
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'node recovery',
      resource: { memory: 1024n, virtualCores: 1 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }) });
    for (let i = 0; i < 100 && started.length === 0; i++) { await nm.heartbeat(); await sleep(10); }
    expect(started).toHaveLength(1);
    const id = started[0].input.containerId;
    const snapshot = async () => JSON.parse(await readFile(join(root, 'state', 'containers.json'), 'utf8'));
    expect((await snapshot()).containers[0].executorRecoveryState).toBe('process-1');

    await nm.close();
    await startNode(port);
    expect(recovered).toHaveLength(1);
    expect(recovered[0].recoveryState).toBe('process-1');
    expect(recovered[0].input.containerId).toEqual(id);
    containers = await YarnContainerManagementClient.connect({ host: '127.0.0.1', port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    expect((await containers.getContainerStatuses([id])).statuses[0].state).toBe(YarnContainerState.RUNNING);

    containers.close(); containers = undefined;
    await nm.close();
    failRecovery = true; failCleanup = true;
    await startNode(port);
    expect(recovered).toHaveLength(2);
    containers = await YarnContainerManagementClient.connect({ host: '127.0.0.1', port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const status = (await containers.getContainerStatuses([id])).statuses[0];
    expect(status.state).toBe(YarnContainerState.COMPLETE);
    expect(status.diagnostics).toContain('process is unavailable');
    containers.close(); containers = undefined;
    await nm.close();
    await startNode(port);
    containers = await YarnContainerManagementClient.connect({ host: '127.0.0.1', port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const retried = (await containers.getContainerStatuses([id])).statuses[0];
    expect(retried.diagnostics.match(/localization cleanup failed/g)).toHaveLength(2);
    containers.close(); containers = undefined;
    await nm.close();
    failCleanup = false;
    const previousCleanupCalls = cleanupCalls;
    await startNode(port);
    await nm.close();
    expect(cleanupCalls).toBe(previousCleanupCalls + 1);
    expect((await snapshot()).containers.every(record => record.workingDirectory === undefined)).toBe(true);
  } finally {
    containers?.close(); client?.close();
    await nm?.close(); await rm.close();
    await removeDirectory(root, { recursive: true, force: true });
  }
}, 60_000);
