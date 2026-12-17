import type { YarnResource, YarnResourceInformation } from './protocol/application-client-protocol.js';

export const DEFAULT_YARN_RESOURCE_CALCULATOR_CLASS =
  'org.apache.hadoop.yarn.util.resource.DefaultResourceCalculator';
export const DOMINANT_YARN_RESOURCE_CALCULATOR_CLASS =
  'org.apache.hadoop.yarn.util.resource.DominantResourceCalculator';
export const YARN_MEMORY_RESOURCE_NAME = 'memory-mb';
export const YARN_VCORES_RESOURCE_NAME = 'vcores';
export const YARN_EXTERNAL_VOLUME_RESOURCE_TAG = 'system:csi-volume';

/** TypeScript form of Hadoop's resource-comparison and normalization contract. */
export interface YarnResourceCalculator {
  compare(clusterResource: YarnResource, left: YarnResource, right: YarnResource, singleType: boolean): number;
  computeAvailableContainers(available: YarnResource, required: YarnResource): number;
  multiplyAndNormalizeUp(resource: YarnResource, factor: number | readonly number[], stepFactor: YarnResource): YarnResource;
  multiplyAndNormalizeDown(resource: YarnResource, factor: number, stepFactor: YarnResource): YarnResource;
  normalize(resource: YarnResource, minimumResource: YarnResource,
    maximumResource: YarnResource, stepFactor: YarnResource): YarnResource;
  roundUp(resource: YarnResource, stepFactor: YarnResource): YarnResource;
  roundDown(resource: YarnResource, stepFactor: YarnResource): YarnResource;
  divide(clusterResource: YarnResource, numerator: YarnResource, denominator: YarnResource): number;
  isInvalidDivisor(resource: YarnResource): boolean;
  isAllInvalidDivisor(resource: YarnResource): boolean;
  ratio(left: YarnResource, right: YarnResource): number;
  divideAndCeil(resource: YarnResource, denominator: number): YarnResource;
  fitsIn(smaller: YarnResource, bigger: YarnResource): boolean;
  isAnyMajorResourceZeroOrNegative(resource: YarnResource): boolean;
  normalizeDown(resource: YarnResource, stepFactor: YarnResource): YarnResource;
  isAnyMajorResourceAboveZero(resource: YarnResource): boolean;
}

export function createYarnResourceCalculator(
  className: string | undefined,
  calculators?: ReadonlyMap<string, YarnResourceCalculator>,
): YarnResourceCalculator {
  const configuredClass = className?.trim() || DEFAULT_YARN_RESOURCE_CALCULATOR_CLASS;
  const injected = calculators?.get(configuredClass);
  const calculator = injected
    ?? (configuredClass === DEFAULT_YARN_RESOURCE_CALCULATOR_CLASS
      ? new DefaultYarnResourceCalculator()
      : configuredClass === DOMINANT_YARN_RESOURCE_CALCULATOR_CLASS
        ? new DominantYarnResourceCalculator()
        : undefined);
  if (calculator === undefined) {
    throw new RangeError(`Unsupported CapacityScheduler resource calculator: ${configuredClass}`);
  }
  const methods: readonly (keyof YarnResourceCalculator)[] = [
    'compare',
    'computeAvailableContainers',
    'multiplyAndNormalizeUp',
    'multiplyAndNormalizeDown',
    'normalize',
    'roundUp',
    'roundDown',
    'divide',
    'isInvalidDivisor',
    'isAllInvalidDivisor',
    'ratio',
    'divideAndCeil',
    'fitsIn',
    'isAnyMajorResourceZeroOrNegative',
    'normalizeDown',
    'isAnyMajorResourceAboveZero',
  ];
  const candidate = calculator as unknown as Record<string, unknown>;
  const missing = methods.find((method) => typeof candidate[method] !== 'function');
  if (missing !== undefined) throw new RangeError(`Resource calculator ${configuredClass} does not implement ${missing}`);
  return calculator;
}

export function getYarnResourceTypes(...resources: readonly YarnResource[]): string[] {
  const names = new Set([YARN_MEMORY_RESOURCE_NAME, YARN_VCORES_RESOURCE_NAME]);
  for (const resource of resources) {
    for (const information of resource.resourceValueMap ?? []) names.add(information.name);
  }
  return [...names];
}

export function getYarnCountableResourceTypes(...resources: readonly YarnResource[]): string[] {
  const names = new Set([YARN_MEMORY_RESOURCE_NAME, YARN_VCORES_RESOURCE_NAME]);
  const seen = new Set(names);
  for (const resource of resources) {
    for (const information of resource.resourceValueMap ?? []) {
      if (seen.has(information.name)) continue;
      seen.add(information.name);
      if (information.type !== 1 && !information.tags?.includes(YARN_EXTERNAL_VOLUME_RESOURCE_TAG)) {
        names.add(information.name);
      }
    }
  }
  return [...names];
}

export function getYarnResourceValue(resource: YarnResource, name: string): bigint {
  if (name === YARN_MEMORY_RESOURCE_NAME) return resource.memory;
  if (name === YARN_VCORES_RESOURCE_NAME) return BigInt(resource.virtualCores);
  return resource.resourceValueMap?.find((information) => information.name === name)?.value ?? 0n;
}

export function getYarnResourceValues(resource: YarnResource): Map<string, bigint> {
  return new Map(getYarnResourceTypes(resource).map((name) => [name, getYarnResourceValue(resource, name)]));
}

export function createYarnResource(values: ReadonlyMap<string, bigint>, ...sources: readonly YarnResource[]): YarnResource {
  const metadata = new Map<string, YarnResourceInformation>();
  for (const source of sources) {
    for (const information of source.resourceValueMap ?? []) {
      const existing = metadata.get(information.name);
      if (existing === undefined) {
        metadata.set(information.name, information);
        continue;
      }
      const attributes = new Map<string, string>();
      for (const attribute of [...(existing.attributes ?? []), ...(information.attributes ?? [])]) {
        attributes.set(attribute.key, attribute.value);
      }
      metadata.set(information.name, {
        ...information,
        ...existing,
        ...(attributes.size === 0 ? {} : {
          attributes: [...attributes.entries()].map(([key, value]) => ({ key, value })),
        }),
      });
    }
  }
  const memory = values.get(YARN_MEMORY_RESOURCE_NAME) ?? 0n;
  const virtualCoresValue = values.get(YARN_VCORES_RESOURCE_NAME) ?? 0n;
  const virtualCores = Number(virtualCoresValue);
  if (!Number.isSafeInteger(virtualCores)) {
    throw new RangeError('YARN virtual core resource value exceeds the safely representable range');
  }
  const resourceValueMap = [...values.entries()]
    .filter(([name]) => !isBuiltInResource(name) || metadata.has(name))
    .map(([name, value]) => {
    const source = metadata.get(name);
    return {
      ...(source ?? { name }),
      value,
      ...(source?.tags === undefined ? {} : { tags: [...source.tags] }),
      ...(source?.attributes === undefined ? {} : { attributes: source.attributes.map((attribute) => ({ ...attribute })) }),
    };
    });
  return {
    memory,
    virtualCores,
    ...(resourceValueMap.length === 0 ? {} : { resourceValueMap }),
  };
}

export function addYarnResources(left: YarnResource, right: YarnResource): YarnResource {
  return combineYarnResources([left, right], (leftValue, rightValue) => leftValue + rightValue);
}

export function subtractYarnResources(left: YarnResource, right: YarnResource): YarnResource {
  return combineYarnResources([left, right], (leftValue, rightValue) => leftValue - rightValue);
}

export function subtractNonNegativeYarnResources(left: YarnResource, right: YarnResource): YarnResource {
  return combineYarnResources([left, right], (leftValue, rightValue) => {
    const remaining = leftValue - rightValue;
    return remaining > 0n ? remaining : 0n;
  });
}

export function componentwiseMinYarnResources(left: YarnResource, right: YarnResource): YarnResource {
  return combineYarnResources([left, right], (leftValue, rightValue) =>
    leftValue < rightValue ? leftValue : rightValue);
}

export function sumYarnResources(resources: readonly YarnResource[]): YarnResource {
  return combineYarnResources(resources, (leftValue, rightValue) => leftValue + rightValue);
}

export function maxYarnResources(left: YarnResource, right: YarnResource): YarnResource {
  return combineYarnResources([left, right], (leftValue, rightValue) =>
    leftValue > rightValue ? leftValue : rightValue);
}

export function scaleYarnResource(resource: YarnResource, factor: number): YarnResource {
  if (!Number.isFinite(factor) || factor < 0) throw new RangeError('YARN resource scale must be finite and non-negative');
  const scale = 1_000_000_000n;
  const scaledFactor = BigInt(Math.floor(factor * Number(scale)));
  const values = new Map([...getYarnResourceValues(resource)].map(([name, value]) => [
    name,
    value * scaledFactor / scale,
  ]));
  return createYarnResource(values, resource);
}

export function multiplyYarnResource(resource: YarnResource, multiplier: number): YarnResource {
  if (!Number.isSafeInteger(multiplier) || multiplier < 0) {
    throw new RangeError('YARN resource multiplier must be a non-negative safe integer');
  }
  const factor = BigInt(multiplier);
  const values = new Map([...getYarnResourceValues(resource)].map(([name, value]) => [name, value * factor]));
  return createYarnResource(values, resource);
}

export function multiplyYarnResourceBy(resource: YarnResource, multiplier: bigint): YarnResource {
  if (multiplier < 0n) throw new RangeError('YARN resource multiplier must be non-negative');
  const values = new Map([...getYarnResourceValues(resource)].map(([name, value]) => [name, value * multiplier]));
  return createYarnResource(values, resource);
}

export function hasYarnResource(resource: YarnResource): boolean {
  return getYarnCountableResourceTypes(resource)
    .some((name) => getYarnResourceValue(resource, name) !== 0n);
}

export class DefaultYarnResourceCalculator implements YarnResourceCalculator {
  compare(_clusterResource: YarnResource, left: YarnResource, right: YarnResource, _singleType: boolean): number {
    return compareBigInt(left.memory, right.memory);
  }

  computeAvailableContainers(available: YarnResource, required: YarnResource): number {
    if (required.memory <= 0n) return 0;
    return Number(minBigInt(available.memory / required.memory, 2_147_483_647n));
  }

  multiplyAndNormalizeUp(resource: YarnResource, factor: number | readonly number[], stepFactor: YarnResource): YarnResource {
    const scalar = typeof factor === 'number' ? factor : factor[0] ?? 0;
    return normalizeMemoryProduct(resource, scalar, stepFactor, true);
  }

  multiplyAndNormalizeDown(resource: YarnResource, factor: number, stepFactor: YarnResource): YarnResource {
    return normalizeMemoryProduct(resource, factor, stepFactor, false);
  }

  normalize(resource: YarnResource, minimumResource: YarnResource,
    maximumResource: YarnResource, stepFactor: YarnResource): YarnResource {
    const step = stepFactor.memory === 0n ? minimumResource.memory : stepFactor.memory;
    const memory = clampRoundUp(resource.memory, minimumResource.memory, maximumResource.memory, step);
    return defaultCalculatorResource(memory, resource, minimumResource, maximumResource, stepFactor);
  }

  roundUp(resource: YarnResource, stepFactor: YarnResource): YarnResource {
    return defaultCalculatorResource(roundUpBigInt(resource.memory, stepFactor.memory), resource, stepFactor);
  }

  roundDown(resource: YarnResource, stepFactor: YarnResource): YarnResource {
    return defaultCalculatorResource(roundDownBigInt(resource.memory, stepFactor.memory), resource, stepFactor);
  }

  divide(_clusterResource: YarnResource, numerator: YarnResource, denominator: YarnResource): number {
    return divideSafely(numerator.memory, denominator.memory);
  }

  isInvalidDivisor(resource: YarnResource): boolean {
    return resource.memory === 0n;
  }

  isAllInvalidDivisor(resource: YarnResource): boolean {
    return this.isInvalidDivisor(resource);
  }

  ratio(left: YarnResource, right: YarnResource): number {
    return divideSafely(left.memory, right.memory);
  }

  divideAndCeil(resource: YarnResource, denominator: number): YarnResource {
    return defaultCalculatorResource(divideAndCeilBigInt(resource.memory, denominator), resource);
  }

  fitsIn(smaller: YarnResource, bigger: YarnResource): boolean {
    return smaller.memory <= bigger.memory;
  }

  isAnyMajorResourceZeroOrNegative(resource: YarnResource): boolean {
    return resource.memory <= 0n;
  }

  normalizeDown(resource: YarnResource, stepFactor: YarnResource): YarnResource {
    return this.roundDown(resource, stepFactor);
  }

  isAnyMajorResourceAboveZero(resource: YarnResource): boolean {
    return resource.memory > 0n;
  }
}

export class DominantYarnResourceCalculator implements YarnResourceCalculator {
  compare(clusterResource: YarnResource, left: YarnResource, right: YarnResource, singleType = false): number {
    const names = getYarnCountableResourceTypes(clusterResource, left, right);
    if (names.every((name) => getYarnResourceValue(clusterResource, name) === 0n)) {
      let leftGreater = false;
      let rightGreater = false;
      for (const name of names) {
        const comparison = compareBigInt(getYarnResourceValue(left, name), getYarnResourceValue(right, name));
        if (comparison > 0) leftGreater = true;
        if (comparison < 0) rightGreater = true;
      }
      return leftGreater === rightGreater ? 0 : leftGreater ? 1 : -1;
    }
    const leftShares = resourceShares(clusterResource, left, names);
    const rightShares = resourceShares(clusterResource, right, names);
    if (singleType) return compareNumber(maximumFinite(leftShares), maximumFinite(rightShares));
    leftShares.sort((a, b) => a - b);
    rightShares.sort((a, b) => a - b);
    for (let index = names.length - 1; index >= 0; index--) {
      const leftShare = leftShares[index] ?? 0;
      const rightShare = rightShares[index] ?? 0;
      if (!Number.isFinite(leftShare) || !Number.isFinite(rightShare)) continue;
      const comparison = compareNumber(leftShare, rightShare);
      if (comparison !== 0) return comparison;
    }
    return 0;
  }

  computeAvailableContainers(available: YarnResource, required: YarnResource): number {
    let minimum = 2_147_483_647n;
    let hasRequiredResource = false;
    for (const name of getYarnCountableResourceTypes(available, required)) {
      const requiredValue = getYarnResourceValue(required, name);
      if (requiredValue === 0n) continue;
      const count = getYarnResourceValue(available, name) / requiredValue;
      if (count < minimum) minimum = count;
      hasRequiredResource = true;
    }
    return Number(hasRequiredResource ? minimum : 2_147_483_647n);
  }

  multiplyAndNormalizeUp(resource: YarnResource, factor: number | readonly number[], stepFactor: YarnResource): YarnResource {
    return this.multiplyAndNormalize(resource, factor, stepFactor, true);
  }

  multiplyAndNormalizeDown(resource: YarnResource, factor: number, stepFactor: YarnResource): YarnResource {
    return this.multiplyAndNormalize(resource, factor, stepFactor, false);
  }

  normalize(resource: YarnResource, minimumResource: YarnResource,
    maximumResource: YarnResource, stepFactor: YarnResource): YarnResource {
    const names = getYarnCountableResourceTypes(resource, minimumResource, maximumResource, stepFactor);
    const values = new Map(names.map((name) => [name, clampRoundUp(
      getYarnResourceValue(resource, name),
      getYarnResourceValue(minimumResource, name),
      getYarnResourceValue(maximumResource, name),
      getYarnResourceValue(stepFactor, name),
    )]));
    return updateResourceValues(resource, values, minimumResource, maximumResource, stepFactor);
  }

  roundUp(resource: YarnResource, stepFactor: YarnResource): YarnResource {
    return this.round(resource, stepFactor, true);
  }

  roundDown(resource: YarnResource, stepFactor: YarnResource): YarnResource {
    return this.round(resource, stepFactor, false);
  }

  divide(clusterResource: YarnResource, numerator: YarnResource, denominator: YarnResource): number {
    return Math.fround(
      dominantShareInCluster(numerator, clusterResource) / dominantShareInCluster(denominator, clusterResource),
    );
  }

  isInvalidDivisor(resource: YarnResource): boolean {
    return getYarnCountableResourceTypes(resource).some((name) => getYarnResourceValue(resource, name) === 0n);
  }

  isAllInvalidDivisor(resource: YarnResource): boolean {
    return getYarnCountableResourceTypes(resource).every((name) => getYarnResourceValue(resource, name) === 0n);
  }

  ratio(left: YarnResource, right: YarnResource): number {
    return Math.fround(maximum(getYarnCountableResourceTypes(left, right).map((name) =>
      divideSafely(getYarnResourceValue(left, name), getYarnResourceValue(right, name)))));
  }

  divideAndCeil(resource: YarnResource, denominator: number): YarnResource {
    const values = new Map(getYarnCountableResourceTypes(resource).map((name) => [
      name,
      divideAndCeilBigInt(getYarnResourceValue(resource, name), denominator),
    ]));
    return updateResourceValues(resource, values);
  }

  fitsIn(smaller: YarnResource, bigger: YarnResource): boolean {
    return getYarnCountableResourceTypes(smaller, bigger).every((name) =>
      getYarnResourceValue(smaller, name) <= getYarnResourceValue(bigger, name));
  }

  isAnyMajorResourceZeroOrNegative(resource: YarnResource): boolean {
    return getYarnCountableResourceTypes(resource).some((name) => getYarnResourceValue(resource, name) <= 0n);
  }

  normalizeDown(resource: YarnResource, stepFactor: YarnResource): YarnResource {
    const values = new Map(getYarnCountableResourceTypes(resource, stepFactor).map((name) => [
      name,
      roundDownBigInt(getYarnResourceValue(resource, name), getYarnResourceValue(stepFactor, name)),
    ]));
    return updateResourceValues(resource, values, stepFactor);
  }

  isAnyMajorResourceAboveZero(resource: YarnResource): boolean {
    return getYarnCountableResourceTypes(resource).some((name) => getYarnResourceValue(resource, name) > 0n);
  }

  private multiplyAndNormalize(resource: YarnResource, factor: number | readonly number[], stepFactor: YarnResource,
    roundUp: boolean): YarnResource {
    const names = getYarnCountableResourceTypes(resource, stepFactor);
    const values = new Map(names.map((name, index) => {
      const multiplier = typeof factor === 'number' ? factor : factor[index] ?? 0;
      if (!Number.isFinite(multiplier)) throw new RangeError('YARN resource multiplier must be finite');
      const value = BigInt(roundUp
        ? Math.ceil(Number(getYarnResourceValue(resource, name)) * multiplier)
        : Math.floor(Number(getYarnResourceValue(resource, name)) * multiplier));
      const step = getYarnResourceValue(stepFactor, name);
      return [name, step === 0n ? value : roundUp ? roundUpBigInt(value, step) : roundDownBigInt(value, step)];
    }));
    return updateResourceValues(resource, values, stepFactor);
  }

  private round(resource: YarnResource, stepFactor: YarnResource, up: boolean): YarnResource {
    const values = new Map(getYarnCountableResourceTypes(resource, stepFactor).map((name) => [
      name,
      up
        ? roundUpBigInt(getYarnResourceValue(resource, name), getYarnResourceValue(stepFactor, name))
        : roundDownBigInt(getYarnResourceValue(resource, name), getYarnResourceValue(stepFactor, name)),
    ]));
    return updateResourceValues(resource, values, stepFactor);
  }
}

function combineYarnResources(resources: readonly YarnResource[], combine: (left: bigint, right: bigint) => bigint): YarnResource {
  const names = getYarnResourceTypes(...resources);
  const values = new Map<string, bigint>();
  for (const name of names) {
    const first = resources[0];
    values.set(name, first === undefined ? 0n : resources.slice(1)
      .reduce((total, resource) => combine(total, getYarnResourceValue(resource, name)), getYarnResourceValue(first, name)));
  }
  return createYarnResource(values, ...resources);
}

function updateResourceValues(resource: YarnResource, updates: ReadonlyMap<string, bigint>,
  ...additionalSources: readonly YarnResource[]): YarnResource {
  const values = new Map(getYarnResourceValues(resource));
  for (const source of additionalSources) {
    for (const [name, value] of getYarnResourceValues(source)) {
      if (!values.has(name)) values.set(name, value);
    }
  }
  for (const [name, value] of updates) values.set(name, value);
  return createYarnResource(values, resource, ...additionalSources);
}

function normalizeMemoryProduct(resource: YarnResource, factor: number, stepFactor: YarnResource, up: boolean): YarnResource {
  if (!Number.isFinite(factor) || factor < 0) throw new RangeError('YARN resource multiplier must be finite and non-negative');
  const product = BigInt(up
    ? Math.floor(Number(resource.memory) * factor + 0.5)
    : Math.floor(Number(resource.memory) * factor));
  const memory = stepFactor.memory === 0n
    ? product
    : up ? roundUpBigInt(product, stepFactor.memory) : roundDownBigInt(product, stepFactor.memory);
  return defaultCalculatorResource(memory, resource, stepFactor);
}

function defaultCalculatorResource(memory: bigint, ...sources: readonly YarnResource[]): YarnResource {
  const values = new Map(getYarnResourceTypes(...sources).map((name) => [name, 0n]));
  values.set(YARN_MEMORY_RESOURCE_NAME, memory);
  values.set(YARN_VCORES_RESOURCE_NAME, memory > 0n ? 1n : 0n);
  return createYarnResource(values, ...sources);
}

function clampRoundUp(value: bigint, minimum: bigint, maximumValue: bigint, step: bigint): bigint {
  const bounded = value > minimum ? value : minimum;
  const rounded = step === 0n ? bounded : roundUpBigInt(bounded, step);
  return rounded < maximumValue ? rounded : maximumValue;
}

function roundUpBigInt(value: bigint, factor: bigint): bigint {
  if (factor === 0n) return value;
  return ((value + factor - 1n) / factor) * factor;
}

function roundDownBigInt(value: bigint, factor: bigint): bigint {
  if (factor === 0n) return value;
  return (value / factor) * factor;
}

function divideAndCeilBigInt(value: bigint, denominator: number): bigint {
  if (!Number.isFinite(denominator)) throw new RangeError('YARN resource divisor must be finite');
  if (denominator === 0) return 0n;
  if (Number.isInteger(denominator)) {
    const divisor = BigInt(denominator);
    if (divisor < 0n) return value / divisor;
    return value >= 0n ? (value + divisor - 1n) / divisor : value / divisor;
  }
  return BigInt(Math.ceil(Number(value) / denominator));
}

function divideSafely(numerator: bigint, denominator: bigint): number {
  if (numerator === 0n && denominator === 0n) return 0;
  if (denominator === 0n) return numerator < 0n ? Number.NEGATIVE_INFINITY : Number.POSITIVE_INFINITY;
  return Math.fround(Number(numerator) / Number(denominator));
}

function resourceShares(clusterResource: YarnResource, resource: YarnResource, names: readonly string[]): number[] {
  return names.map((name) => divideSafely(
    getYarnResourceValue(resource, name),
    getYarnResourceValue(clusterResource, name),
  ));
}

function maximum(values: readonly number[]): number {
  return values.reduce((result, value) => Math.max(result, value), 0);
}

function maximumFinite(values: readonly number[]): number {
  return values.reduce((result, value) => Number.isFinite(value) ? Math.max(result, value) : result, 0);
}

function dominantShareInCluster(resource: YarnResource, clusterResource: YarnResource): number {
  return maximumFinite(getYarnCountableResourceTypes(resource, clusterResource)
    .filter((name) => getYarnResourceValue(clusterResource, name) !== 0n)
    .map((name) => divideSafely(
      getYarnResourceValue(resource, name),
      getYarnResourceValue(clusterResource, name),
    )));
}

function minBigInt(left: bigint, right: bigint): bigint {
  return left < right ? left : right;
}

function compareBigInt(left: bigint, right: bigint): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function compareNumber(left: number, right: number): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function isBuiltInResource(name: string): boolean {
  return name === YARN_MEMORY_RESOURCE_NAME || name === YARN_VCORES_RESOURCE_NAME;
}
