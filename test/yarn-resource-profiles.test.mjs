import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnResourceProfiles, YarnResourceProfileNotFoundError, YarnResourceProfilesDisabledError }
  from '../src/yarn/server/resource-profiles.js';

const min = { memory: 1024n, virtualCores: 1 };
const max = { memory: 8192n, virtualCores: 8, resourceValueMap: [
  { name: 'example.com/gpu', units: '', value: 8n },
  { name: 'example.com/license', units: '', value: 4n },
] };

it('loads custom profiles and generates allocation bounds', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-profiles-'));
  const config = new YarnConfiguration(), file = join(root, 'profiles.json');
  try {
    const disabled = new YarnResourceProfiles(config, min, max);
    expect(disabled.enabled).toBe(false);
    expect(() => disabled.getProfiles()).toThrow(YarnResourceProfilesDisabledError);
    config.set('yarn.resourcemanager.resource-profiles.enabled', 'true');
    config.set('yarn.resourcemanager.resource-profiles.source-file', file);
    await writeFile(file, JSON.stringify({
      default: { 'memory-mb': 2048, vcores: 2, 'example.com/gpu': '2' },
      fast: { 'memory-mb': 4096, vcores: 4 },
    }));
    const profiles = new YarnResourceProfiles(config, min, max);
    expect(profiles.enabled).toBe(true);
    expect([...profiles.getProfiles().keys()]).toEqual(['default', 'fast', 'minimum', 'maximum']);
    expect(profiles.getProfile('default').resourceValueMap.find(r => r.name === 'example.com/gpu').value).toBe(2n);
    expect(profiles.getProfile('fast').resourceValueMap.find(r => r.name === 'example.com/gpu').value).toBe(0n);
    expect(profiles.getProfile('maximum').resourceValueMap.find(r => r.name === 'example.com/license').value).toBe(4n);
    expect(() => profiles.getProfile('absent')).toThrow(YarnResourceProfileNotFoundError);
  } finally { await rm(root, { recursive: true, force: true }); }
});

it('reports invalid profile definitions', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-profiles-invalid-'));
  const config = new YarnConfiguration(), file = join(root, 'profiles.json');
  config.set('yarn.resourcemanager.resource-profiles.enabled', 'true');
  config.set('yarn.resourcemanager.resource-profiles.source-file', file);
  try {
    expect(() => new YarnResourceProfiles(config, min, max)).toThrow(/Cannot load/);
    const cases = [
      [[], /JSON object/], [{ minimum: {} }, /reserved/], [{ default: [] }, /Invalid YARN resource profile/],
      [{ default: { vcores: 1 } }, /must contain/],
      [{ default: { 'memory-mb': 1024, vcores: 1, unknown: 1 } }, /Unrecognized/],
      [{ default: { 'memory-mb': 1024, vcores: 1, 'example.com/gpu': '1wat' } }, /Unknown YARN resource unit/],
      [{ default: { 'memory-mb': 'bad', vcores: 1 } }, /Invalid YARN resource value/],
      [{ default: { 'memory-mb': '9223372036854775808', vcores: 1 } }, /outside the 64-bit range/],
      [{ small: { 'memory-mb': 1024, vcores: 1 } }, /Mandatory/],
    ];
    for (const [definition, message] of cases) {
      await writeFile(file, JSON.stringify(definition));
      expect(() => new YarnResourceProfiles(config, min, max)).toThrow(message);
    }
  } finally { await rm(root, { recursive: true, force: true }); }
});
