import assert from 'node:assert/strict';
import { test } from 'vitest';
import {
  addYarnResources,
  componentwiseMinYarnResources,
  maxYarnResources,
  subtractNonNegativeYarnResources,
  subtractYarnResources,
  sumYarnResources,
} from '../src/yarn/resource-calculator.js';

test('YARN resource arithmetic preserves each operand', () => {
  const a = { memory: 8192n, virtualCores: 8, resourceValueMap: [{ name: 'example.com/gpu', value: 3n }] };
  const b = { memory: 2048n, virtualCores: 2, resourceValueMap: [{ name: 'example.com/gpu', value: 1n }] };
  const values = (resource) => [
    resource.memory,
    resource.virtualCores,
    resource.resourceValueMap?.find((entry) => entry.name === 'example.com/gpu')?.value ?? 0n,
  ];
  assert.deepEqual(values(addYarnResources(a, b)), [10240n, 10, 4n]);
  assert.deepEqual(values(subtractYarnResources(a, b)), [6144n, 6, 2n]);
  assert.deepEqual(values(subtractNonNegativeYarnResources(b, a)), [0n, 0, 0n]);
  assert.deepEqual(values(componentwiseMinYarnResources(a, b)), [2048n, 2, 1n]);
  assert.deepEqual(values(maxYarnResources(a, b)), [8192n, 8, 3n]);
  assert.deepEqual(values(sumYarnResources([])), [0n, 0, 0n]);
});
