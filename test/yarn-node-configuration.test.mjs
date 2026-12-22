import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnNodeManagerServer } from '../src/yarn/server/node-manager-server.js';

const executor = { startContainer() { throw new Error('Unexpected container'); } };
const resource = { memory: 4096n, virtualCores: 4 };

it.each([
  [{ memory: -1n, virtualCores: 1 }, /non-negative/],
  [{ memory: 1n, virtualCores: -1 }, /non-negative/],
  [{ memory: 1n, virtualCores: 1.5 }, /non-negative/],
  [{ ...resource, resourceValueMap: [{ name: '', value: 1n }] }, /empty or duplicate/],
  [{ ...resource, resourceValueMap: [{ name: 'gpu', value: 1n }, { name: 'gpu', value: 2n }] }, /empty or duplicate/],
  [{ ...resource, resourceValueMap: [{ name: 'gpu', value: -1n }] }, /non-negative/],
  [{ ...resource, resourceValueMap: [{ name: 'memory-mb', value: 1n }] }, /memory-mb/],
  [{ ...resource, resourceValueMap: [{ name: 'vcores', value: 1n }] }, /vcores/],
])('validates node resources %o', (invalid, message) => {
  expect(() => new YarnNodeManagerServer({ resource: invalid, containerExecutor: executor })).toThrow(message);
});

it('validates physical resources and recovery configuration', () => {
  expect(() => new YarnNodeManagerServer({ resource, physicalResource: { memory: -1n, virtualCores: 1 },
    containerExecutor: executor })).toThrow(/physical resource/);
  const configuration = new YarnConfiguration();
  configuration.set('yarn.nodemanager.recovery.enabled', 'true');
  configuration.set('yarn.nodemanager.recovery.supervised', 'true');
  expect(() => new YarnNodeManagerServer({ resource, configuration, containerExecutor: executor }))
    .toThrow(/requires a container executor/);
  configuration.set('yarn.nodemanager.recovery.enabled', 'false');
  configuration.set('yarn.nodemanager.node-labels.provider.fetch-interval-ms', '-2');
  expect(() => new YarnNodeManagerServer({ resource, configuration, containerExecutor: executor }))
    .toThrow(/fetch interval/);
});
