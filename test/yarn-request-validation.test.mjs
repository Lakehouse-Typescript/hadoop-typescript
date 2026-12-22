import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { userInfo } from 'node:os';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationState, YarnApplicationTimeoutType, YarnClient, YarnResourceManagerServer } from '../src/yarn/index.js';

it('validates application resources and accepts a normalized request after rejection', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  configuration.set('yarn.scheduler.maximum-allocation-mb', '4096');
  configuration.set('yarn.scheduler.maximum-allocation-vcores', '4');
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  let client;
  try {
    await rm.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const { applicationId } = await client.getNewApplication();
    const base = { applicationId, applicationName: 'validation', unmanagedApplication: true };
    const resource = { memory: 1024n, virtualCores: 1 };
    const withTypes = (...entries) => ({ ...resource, resourceValueMap: entries });
    const invalid = [
      [{ memory: -1n, virtualCores: 1 }, /non-negative/],
      [{ memory: 1024n, virtualCores: -1 }, /non-negative/],
      [withTypes({ name: '', value: 1n }), /empty or duplicate/],
      [withTypes({ name: 'vcores', value: 1n }, { name: 'vcores', value: 1n }), /empty or duplicate/],
      [withTypes({ name: 'vcores', value: -1n }), /negative/],
      [withTypes({ name: 'memory-mb', value: 512n }), /inconsistent memory/],
      [withTypes({ name: 'vcores', value: 2n }), /inconsistent vcores/],
      [withTypes({ name: 'example.com/gpu', value: 1n }), /unconfigured resource/],
      [{ memory: 5120n, virtualCores: 1 }, /exceeds the maximum allocation/],
      [{ memory: 1024n, virtualCores: 5 }, /exceeds the maximum allocation/],
    ];
    for (const [requested, message] of invalid) {
      await expect(client.submitApplication({ ...base, resource: requested })).rejects.toThrow(message);
    }
    await expect(client.submitApplication({ ...base, resource,
      applicationTimeouts: new Map([[YarnApplicationTimeoutType.LIFETIME, -1n]]) })).rejects.toThrow(/lifetime must be positive/);
    await client.submitApplication({ ...base, resource: { memory: 1025n, virtualCores: 1 },
      applicationTimeouts: new Map([[YarnApplicationTimeoutType.LIFETIME, 60n]]) });
    const report = await client.getApplicationReport(applicationId);
    expect(report.state).toBe(YarnApplicationState.ACCEPTED);
    expect(report.applicationTimeouts.get(YarnApplicationTimeoutType.LIFETIME).remainingTime).toBeGreaterThan(0n);
  } finally { client?.close(); await rm.close(); }
}, 60_000);
