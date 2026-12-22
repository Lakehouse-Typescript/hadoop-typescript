import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { userInfo } from 'node:os';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationState, YarnClient, YarnResourceManagerServer } from '../src/yarn/index.js';

it('moves an accepted application between queues and preserves its state', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'yarn.scheduler.capacity.root.queues': 'alpha,beta',
    'yarn.scheduler.capacity.root.alpha.capacity': '60',
    'yarn.scheduler.capacity.root.beta.capacity': '40',
  })) configuration.set(key, value);
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  let client;
  try {
    await rm.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'move', queue: 'root.alpha',
      unmanagedApplication: true, resource: { memory: 1024n, virtualCores: 1 } });
    await client.moveApplicationAcrossQueues(applicationId, 'root.beta');
    expect(await client.getApplicationReport(applicationId)).toMatchObject({ queue: 'root.beta', state: YarnApplicationState.ACCEPTED });
    await client.moveApplicationAcrossQueues(applicationId, 'root.beta');
    await expect(client.moveApplicationAcrossQueues(applicationId, 'root.missing')).rejects.toThrow(/unavailable/);
    await client.forceKillApplication(applicationId);
    expect((await client.getApplicationReport(applicationId)).state).toBe(YarnApplicationState.KILLED);
    await expect(client.moveApplicationAcrossQueues(applicationId, 'root.alpha')).rejects.toThrow(/cannot be moved/);
  } finally { client?.close(); await rm.close(); }
}, 30_000);
