import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { loadDynamicNodeResources } from '../src/yarn/server/dynamic-node-resources.js';
import { convertYarnResourceValue, normalizeYarnResourceUnits } from '../src/yarn/resource-units.js';
import { decodeYarnStrictPreemptionMessage, encodeYarnStrictPreemptionMessage } from '../src/yarn/protocol/preemption-protocol.js';

it('loads dynamic node resources from the configured Hadoop resource file', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-dynamic-resources-'));
  const config = new YarnConfiguration({ confDir: root });
  const types = { memory: 8192n, virtualCores: 8, resourceValueMap: [{ name: 'example.com/gpu', value: 2n }] };
  const xml = properties => '<configuration>' + Object.entries(properties)
    .map(([name, value]) => '<property><name>' + name + '</name><value>' + value + '</value></property>').join('') + '</configuration>';
  try {
    expect(loadDynamicNodeResources(config, types).size).toBe(0);
    await writeFile(join(root, 'dynamic-resources.xml'), xml({
      'yarn.resource.dynamic.nodes': 'worker:1234,[::1]:2345',
      'yarn.resource.dynamic.worker:1234.memory': 4096,
      'yarn.resource.dynamic.worker:1234.vcores': 4,
      'yarn.resource.dynamic.worker:1234.overcommittimeout': 30,
    }));
    const updates = loadDynamicNodeResources(config, types);
    expect(updates.get('worker:1234')).toMatchObject({
      nodeId: { host: 'worker', port: 1234 }, resource: { memory: 4096n, virtualCores: 4 }, overCommitTimeoutMs: 30,
    });
    expect(updates.get('[::1]:2345')).toMatchObject({
      nodeId: { host: '[::1]', port: 2345 }, resource: { memory: 8192n, virtualCores: 8 }, overCommitTimeoutMs: -1,
    });
    expect(updates.get('worker:1234').resource.resourceValueMap.find(r => r.name === 'example.com/gpu').value).toBe(0n);
    await writeFile(join(root, 'dynamic-resources.xml'), xml({ 'yarn.resource.dynamic.nodes': 'worker:70000' }));
    expect(() => loadDynamicNodeResources(config, types)).toThrow(/node ID/);
    await writeFile(join(root, 'dynamic-resources.xml'), xml({
      'yarn.resource.dynamic.nodes': 'worker:1234', 'yarn.resource.dynamic.worker:1234.memory': -1,
    }));
    expect(() => loadDynamicNodeResources(config, types)).toThrow(/Invalid dynamic YARN resource/);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('normalizes custom resource units and preserves configured metadata', () => {
  expect(convertYarnResourceValue(2n, 'Gi', 'Mi')).toBe(2048n);
  expect(convertYarnResourceValue(1500n, 'm', '')).toBe(1n);
  expect(convertYarnResourceValue(1n, 'unknown', 'unknown')).toBe(1n);
  expect(() => convertYarnResourceValue(1n, 'bad', '')).toThrow(RangeError);
  expect(() => convertYarnResourceValue(0x7fffffffffffffffn, 'Gi', 'Mi')).toThrow(RangeError);
  const requested = { memory: 2048n, virtualCores: 2, resourceValueMap: [
    { name: 'memory-mb', value: 0n, units: 'Mi' }, { name: 'vcores', value: 0n },
    { name: 'example.com/bandwidth', value: 2n, units: 'Gi', tags: ['source'] },
    { name: 'example.com/other', value: 5n, units: '' },
  ] };
  const configured = { memory: 8192n, virtualCores: 8, resourceValueMap: [
    { name: 'example.com/bandwidth', value: 0n, units: 'Mi', type: 0, tags: ['configured'] },
  ] };
  expect(normalizeYarnResourceUnits(requested, configured).resourceValueMap).toEqual([
    { name: 'memory-mb', value: 2048n, units: 'Mi' }, { name: 'vcores', value: 2n, units: '' },
    { name: 'example.com/bandwidth', value: 2048n, units: 'Mi', type: 0, tags: ['configured'] },
    { name: 'example.com/other', value: 5n, units: '' },
  ]);
  expect(normalizeYarnResourceUnits({ memory: 1n, virtualCores: 1 }, configured)).toEqual({ memory: 1n, virtualCores: 1 });
});

it('round trips strict preemption contracts', () => {
  const attempt = { applicationId: { clusterTimestamp: 123n, id: 7 }, attemptId: 1 };
  const containers = [{ applicationAttemptId: attempt, id: 11n }, { applicationAttemptId: attempt, id: 12n }];
  expect(decodeYarnStrictPreemptionMessage(addProtobufForwardFields(encodeYarnStrictPreemptionMessage(containers)))).toEqual(containers);
  expect(decodeYarnStrictPreemptionMessage(addProtobufForwardFields(encodeYarnStrictPreemptionMessage([])))).toEqual([]);
});
