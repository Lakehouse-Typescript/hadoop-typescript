import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnResourceManagerServer } from '../src/yarn/server/resource-manager-server.js';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';

const placement = 'yarn.resourcemanager.placement-constraints.';
const reservation = 'yarn.resourcemanager.reservation-system.';
const delegated = { 'yarn.node-labels.enabled': 'true', 'yarn.node-labels.configuration-type': 'delegated-centralized' };

it('validates scheduler, placement and delegated label configuration', () => {
  const cases = [
    [{ [reservation + 'enable']: 'true', [reservation + 'class']: 'unknown' }, /Unsupported YARN reservation/],
    [{ [reservation + 'enable']: 'true', [reservation + 'class']:
      'org.apache.hadoop.yarn.server.resourcemanager.reservation.FairReservationSystem' }, /requires the FairScheduler/],
    [{ [placement + 'handler']: 'unknown' }, /Invalid.*handler/],
    [{ [placement + 'handler']: 'placement-processor', [placement + 'algorithm.iterator']: 'unknown' }, /iterator/],
    [{ [placement + 'handler']: 'placement-processor', [placement + 'algorithm.class']: 'custom.Algorithm' }, /placementAlgorithm/],
    [{ [placement + 'retry-attempts']: '-1' }, /retry attempts/],
    [delegated, /MappingProvider is required/],
    [{ ...delegated, 'yarn.resourcemanager.node-labels.provider.fetch-interval-ms': '-2' }, /fetch interval/ , true],
    [{ ...delegated, 'yarn.resourcemanager.node-labels.provider.update-newly-registered-nodes-interval-ms': '0' }, /update interval/ , true],
  ];
  for (const [settings, message, provider] of cases) {
    const configuration = isolateYarnConfiguration(new YarnConfiguration());
    for (const [key, value] of Object.entries(settings)) configuration.set(key, value);
    expect(() => new YarnResourceManagerServer({ configuration, ...(provider ? { nodeLabelsMappingProvider: {} } : {}) }))
      .toThrow(message);
  }
});

it('stops providers and timers when scheduler startup validation fails', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries(delegated)) configuration.set(key, value);
  configuration.set('yarn.resourcemanager.monitor.capacity.queue-management.monitoring-interval', '0');
  const calls = [];
  const server = new YarnResourceManagerServer({ configuration, host: '127.0.0.1', resourceTrackerHost: '127.0.0.1',
    schedulerHost: '127.0.0.1', adminHost: '127.0.0.1', webappHost: '127.0.0.1',
    port: 0, resourceTrackerPort: 0, schedulerPort: 0, adminPort: 0, webappPort: 0,
    nodeLabelsMappingProvider: { start() { calls.push('start'); }, getNodeLabels() { return []; }, close() { calls.push('close'); } },
  });
  try {
    await expect(server.listen()).rejects.toThrow(/management interval must be positive/);
    await expect(server.listen()).rejects.toThrow(/closed/);
    expect(calls).toEqual(['start', 'close']);
  } finally { await server.close(); }
});
