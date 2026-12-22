import { userInfo } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationMasterClient, YarnApplicationState, YarnClient, YarnFinalApplicationStatus,
  YarnNodeManagerServer, YarnResourceManagerServer } from '../src/yarn/index.js';
import { getYarnAMRMTokenFromCredentials } from '../src/yarn/protocol/amrm-token.js';
import { YarnApplicationAttemptState } from '../src/yarn/protocol/application-history-protocol.js';
import { encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';

it.each([true, false])('retries an application master launch with recovery set to %s', async recover => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.resourcemanager.nodemanagers.heartbeat-interval-ms', '60000');
  configuration.set('yarn.resourcemanager.am.max-attempts', '2');
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  const launches = [];
  let nm, client, master;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', `127.0.0.1:${rm.getResourceTrackerAddress().port}`);
    nm = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 4096n, virtualCores: 4 }, containerExecutor: { startContainer(input) {
        launches.push(input);
        if (!recover || launches.length === 1) throw new Error(`launch ${launches.length} failed`);
        let finish;
        const completion = new Promise(resolve => { finish = resolve; });
        return { completion, stop() { finish({ exitStatus: 0 }); } };
      } } });
    await nm.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'launch recovery', maxAppAttempts: 2,
      resource: { memory: 1024n, virtualCores: 1 },
      applicationMasterContainerSpec: encodeYarnContainerLaunchContext({ commands: ['master'] }) });
    for (let i = 0; i < 100 && launches.length < 2; i++) { await nm.heartbeat(); await sleep(10); }
    expect(launches).toHaveLength(2);
    if (recover) {
      master = await YarnApplicationMasterClient.connect({ host: '127.0.0.1', port: rm.getApplicationMasterAddress().port,
        configuration, token: getYarnAMRMTokenFromCredentials(launches[1].launchContextSpec.tokens) });
      await master.registerApplicationMaster({ host: '127.0.0.1', rpcPort: 12345 });
      expect((await client.getApplicationAttempts(applicationId)).map(a => a.state))
        .toEqual([YarnApplicationAttemptState.FAILED, YarnApplicationAttemptState.RUNNING]);
      await master.finishApplicationMaster({ finalStatus: YarnFinalApplicationStatus.SUCCEEDED });
      expect((await client.getApplicationReport(applicationId)).finalStatus).toBe(YarnFinalApplicationStatus.SUCCEEDED);
    } else {
      for (let i = 0; i < 50 && (await client.getApplicationReport(applicationId)).state !== YarnApplicationState.FAILED; i++) {
        await sleep(10);
      }
      const report = await client.getApplicationReport(applicationId);
      expect(report.state).toBe(YarnApplicationState.FAILED);
      expect(report.diagnostics).toContain('launch 2 failed');
      expect((await client.getApplicationAttempts(applicationId)).map(a => a.state))
        .toEqual([YarnApplicationAttemptState.FAILED, YarnApplicationAttemptState.FAILED]);
    }
  } finally { master?.close(); client?.close(); await nm?.close(); await rm.close(); }
}, 60_000);
