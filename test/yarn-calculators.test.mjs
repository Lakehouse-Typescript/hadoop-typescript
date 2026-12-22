import { expect, it } from 'vitest';
import {
  createYarnResourceCalculator, DEFAULT_YARN_RESOURCE_CALCULATOR_CLASS, DOMINANT_YARN_RESOURCE_CALCULATOR_CLASS,
  getYarnCountableResourceTypes, getYarnResourceTypes, getYarnResourceValue, getYarnResourceValues,
  createYarnResource, multiplyYarnResource, multiplyYarnResourceBy, scaleYarnResource, hasYarnResource,
} from '../src/yarn/resource-calculator.js';

const resource = (memory, virtualCores, gpu = 0n) => ({ memory, virtualCores,
  resourceValueMap: [{ name: 'example.com/gpu', value: gpu }] });
const values = r => [r.memory, r.virtualCores, getYarnResourceValue(r, 'example.com/gpu')];

it('normalizes resources using memory and dominant-share calculators', () => {
  const memory = createYarnResourceCalculator(DEFAULT_YARN_RESOURCE_CALCULATOR_CLASS);
  const dominant = createYarnResourceCalculator(DOMINANT_YARN_RESOURCE_CALCULATOR_CLASS);
  const input = resource(11n, 3, 5n), step = resource(4n, 2, 2n);
  const minimum = resource(4n, 2, 2n), maximum = resource(20n, 8, 8n);
  expect(values(memory.normalize(input, minimum, maximum, step))).toEqual([12n, 1, 0n]);
  expect(values(dominant.normalize(input, minimum, maximum, step))).toEqual([12n, 4, 6n]);
  expect(values(memory.roundUp(input, step))).toEqual([12n, 1, 0n]);
  expect(values(dominant.roundUp(input, step))).toEqual([12n, 4, 6n]);
  expect(values(dominant.roundDown(input, step))).toEqual([8n, 2, 4n]);
  expect(values(dominant.normalizeDown(input, step))).toEqual([8n, 2, 4n]);
  expect(values(memory.multiplyAndNormalizeUp(input, [1.5], step))).toEqual([20n, 1, 0n]);
  expect(values(dominant.multiplyAndNormalizeUp(input, [1.5, 2, 1], step))).toEqual([20n, 6, 6n]);
  expect(values(dominant.multiplyAndNormalizeDown(input, 0.5, step))).toEqual([4n, 0, 2n]);
  expect(values(memory.multiplyAndNormalizeDown(input, 0.5, step))).toEqual([4n, 1, 0n]);
  expect(() => dominant.multiplyAndNormalizeUp(input, Infinity, step)).toThrow();
  expect(() => memory.multiplyAndNormalizeUp(input, -1, step)).toThrow();
  expect(values(dominant.divideAndCeil(input, 2))).toEqual([6n, 2, 3n]);
  expect(values(memory.divideAndCeil(input, 2))).toEqual([6n, 1, 0n]);
  expect(values(dominant.divideAndCeil(input, 0))).toEqual([0n, 0, 0n]);
  expect(() => dominant.divideAndCeil(input, NaN)).toThrow();
});

it('compares shares, available containers and divisors', () => {
  const memory = createYarnResourceCalculator();
  const dominant = createYarnResourceCalculator(DOMINANT_YARN_RESOURCE_CALCULATOR_CLASS);
  const cluster = resource(100n, 10, 10n), zero = resource(0n, 0);
  const left = resource(40n, 2, 4n), right = resource(20n, 5, 1n);
  expect(memory.compare(cluster, left, right, false)).toBe(1);
  expect(dominant.compare(cluster, left, right, true)).toBe(-1);
  expect(dominant.compare(cluster, resource(50n, 1), resource(50n, 2), false)).toBe(-1);
  expect(dominant.compare(cluster, resource(50n, 1), resource(50n, 2), true)).toBe(0);
  expect(dominant.compare(zero, left, right, false)).toBe(0);
  expect(dominant.compare(zero, left, zero, false)).toBe(1);
  expect(dominant.compare(zero, zero, left, false)).toBe(-1);
  expect(memory.computeAvailableContainers(cluster, resource(20n, 2, 2n))).toBe(5);
  expect(dominant.computeAvailableContainers(cluster, resource(20n, 2, 4n))).toBe(2);
  expect(memory.computeAvailableContainers(cluster, zero)).toBe(0);
  expect(dominant.computeAvailableContainers(cluster, zero)).toBe(2147483647);
  for (const calculator of [memory, dominant]) {
    expect(calculator.fitsIn(left, cluster)).toBe(true);
    expect(calculator.fitsIn(cluster, left)).toBe(false);
    expect(calculator.isInvalidDivisor(zero)).toBe(true);
    expect(calculator.isAllInvalidDivisor(zero)).toBe(true);
    expect(calculator.isAnyMajorResourceZeroOrNegative(zero)).toBe(true);
    expect(calculator.isAnyMajorResourceAboveZero(left)).toBe(true);
    expect(calculator.ratio(left, zero)).toBe(Infinity);
    expect(calculator.divide(cluster, left, cluster)).toBeGreaterThan(0);
  }
  expect(dominant.isInvalidDivisor(resource(1n, 1, 1n))).toBe(false);
  expect(dominant.isInvalidDivisor(resource(1n, 0))).toBe(true);
  expect(dominant.isAllInvalidDivisor(resource(1n, 0))).toBe(false);
});

it('preserves resource metadata and validates calculator implementations', () => {
  const source = { memory: 4n, virtualCores: 2, resourceValueMap: [
    { name: 'gpu', value: 2n, tags: ['accelerator'], attributes: [{ key: 'a', value: '1' }] },
    { name: 'volume', value: 1n, tags: ['system:csi-volume'] },
    { name: 'other', value: 1n, type: 1 },
  ] };
  const extra = { memory: 1n, virtualCores: 1, resourceValueMap: [
    { name: 'gpu', value: 1n, attributes: [{ key: 'b', value: '2' }] },
  ] };
  expect(getYarnResourceTypes(source)).toEqual(['memory-mb', 'vcores', 'gpu', 'volume', 'other']);
  expect(getYarnCountableResourceTypes(source)).toEqual(['memory-mb', 'vcores', 'gpu']);
  expect(getYarnResourceValues(source).get('gpu')).toBe(2n);
  const combined = createYarnResource(new Map([['memory-mb', 8n], ['vcores', 4n], ['gpu', 3n]]), source, extra);
  expect(combined.resourceValueMap[0].attributes).toEqual([{ key: 'a', value: '1' }, { key: 'b', value: '2' }]);
  expect(multiplyYarnResource(source, 2).memory).toBe(8n);
  expect(multiplyYarnResourceBy(source, 3n).virtualCores).toBe(6);
  expect(scaleYarnResource(source, 0.5).memory).toBe(2n);
  expect(hasYarnResource(source)).toBe(true);
  expect(hasYarnResource(resource(0n, 0))).toBe(false);
  expect(() => multiplyYarnResource(source, -1)).toThrow();
  expect(() => multiplyYarnResourceBy(source, -1n)).toThrow();
  expect(() => scaleYarnResource(source, NaN)).toThrow();
  expect(() => createYarnResource(new Map([['vcores', 2n ** 60n]]))).toThrow();
  expect(() => createYarnResourceCalculator('unknown')).toThrow();
  expect(() => createYarnResourceCalculator('custom', new Map([['custom', {}]]))).toThrow();
  const custom = createYarnResourceCalculator();
  expect(createYarnResourceCalculator('custom', new Map([['custom', custom]]))).toBe(custom);
});
