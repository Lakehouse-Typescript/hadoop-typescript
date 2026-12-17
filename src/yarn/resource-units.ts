import type { YarnResource, YarnResourceInformation } from './protocol/application-client-protocol.js';

const units = new Map<string, readonly [bigint, bigint]>([
  ['p', [1n, 1_000_000_000_000n]], ['n', [1n, 1_000_000_000n]],
  ['u', [1n, 1_000_000n]], ['m', [1n, 1_000n]], ['', [1n, 1n]],
  ['k', [1_000n, 1n]], ['M', [1_000_000n, 1n]], ['G', [1_000_000_000n, 1n]],
  ['T', [1_000_000_000_000n, 1n]], ['P', [1_000_000_000_000_000n, 1n]],
  ['Ki', [1n << 10n, 1n]], ['Mi', [1n << 20n, 1n]], ['Gi', [1n << 30n, 1n]],
  ['Ti', [1n << 40n, 1n]], ['Pi', [1n << 50n, 1n]],
]);

/** Converts a YARN resource value using Hadoop's unit definitions and integer rounding. */
export function convertYarnResourceValue(value: bigint, from: string, to: string): bigint {
  if (from === to) return value;
  const source = units.get(from);
  const target = units.get(to);
  if (source === undefined || target === undefined) throw new RangeError('Unknown YARN resource unit: ' + (source === undefined ? from : to));
  const result = value * source[0] * target[1] / (source[1] * target[0]);
  if (result < -0x8000000000000000n || result > 0x7fffffffffffffffn) {
    throw new RangeError('YARN resource unit conversion exceeds the 64-bit range');
  }
  return result;
}

/** Converts custom resource values to the ResourceManager's configured units. */
export function normalizeYarnResourceUnits(resource: YarnResource, configured: YarnResource): YarnResource {
  if (resource.resourceValueMap === undefined) return resource;
  const types = new Map((configured.resourceValueMap ?? []).map((entry) => [entry.name, entry]));
  const resourceValueMap = resource.resourceValueMap.map((entry): YarnResourceInformation => {
    if (entry.name === 'memory-mb') return { ...entry, units: 'Mi', value: resource.memory };
    if (entry.name === 'vcores') return { ...entry, units: '', value: BigInt(resource.virtualCores) };
    const definition = types.get(entry.name);
    if (definition === undefined) return entry;
    const target = definition.units ?? '';
    const value = convertYarnResourceValue(entry.value, entry.units ?? target, target);
    const { tags: _tags, type: _type, ...information } = entry;
    return {
      ...information, units: target, value,
      ...(definition.type === undefined ? {} : { type: definition.type }),
      ...(definition.tags === undefined ? {} : { tags: definition.tags }),
    };
  });
  return { ...resource, resourceValueMap };
}
