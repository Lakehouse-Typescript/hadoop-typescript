import { userInfo } from 'node:os';
import { expect, it } from 'vitest';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationState, YarnApplicationTimeoutType, YarnClient, YarnResourceManagerServer } from '../src/yarn/index.js';
import { YarnApplicationAttemptState } from '../src/yarn/protocol/application-history-protocol.js';

it('expires silent application masters and application lifetimes independently', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.am.liveness-monitor.expiry-interval-ms', '1000');
  let now = Date.now();
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration, clock: () => now });
  let client;
  try {
    await rm.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    async function submit(lifetime) {
      const { applicationId } = await client.getNewApplication();
      await client.submitApplication({ applicationId, unmanagedApplication: true,
        resource: { memory: 1024n, virtualCores: 1 },
        ...(lifetime === undefined ? {} : { applicationTimeouts: new Map([[YarnApplicationTimeoutType.LIFETIME, lifetime]]) }) });
      return applicationId;
    }
    const silent = await submit();
    const timed = await submit(1n);
    now += 800;
    const recent = await submit();
    rm.expireInactiveApplicationMasterAttempts();
    rm.expireApplicationTimeouts();
    expect((await client.getApplicationReport(silent)).state).toBe(YarnApplicationState.ACCEPTED);

    now += 201;
    rm.expireApplicationTimeouts();
    rm.expireInactiveApplicationMasterAttempts();
    expect((await client.getApplicationReport(timed)).state).toBe(YarnApplicationState.KILLED);
    expect((await client.getApplicationReport(silent)).state).toBe(YarnApplicationState.FAILED);
    expect((await client.getApplicationAttempts(silent))[0].state).toBe(YarnApplicationAttemptState.FAILED);
    expect((await client.getApplicationReport(recent)).state).toBe(YarnApplicationState.ACCEPTED);

    now += 1000;
    rm.expireInactiveApplicationMasterAttempts();
    rm.expireApplicationTimeouts();
    expect((await client.getApplicationReport(recent)).state).toBe(YarnApplicationState.FAILED);
    expect((await client.getApplicationReport(timed)).state).toBe(YarnApplicationState.KILLED);
  } finally { client?.close(); await rm.close(); }
}, 60_000);
