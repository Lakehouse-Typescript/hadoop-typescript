import { readFileSync } from 'node:fs';
import type { YarnConfiguration } from '../../common/config/index.js';
import type { YarnResource, YarnResourceInformation } from '../protocol/application-client-protocol.js';
import { getYarnResourceValue } from '../resource-calculator.js';
import { YarnResourceType, type YarnResourceTypeInfo } from '../protocol/resource-profile-protocol.js';
import { YarnResourceProfileNotFoundError } from '../../error-definitions.js';


const enabledKey = 'yarn.resourcemanager.resource-profiles.enabled';
const sourceKey = 'yarn.resourcemanager.resource-profiles.source-file';
const knownUnits = new Set(['p', 'n', 'u', 'm', '', 'k', 'M', 'G', 'T', 'P', 'Ki', 'Mi', 'Gi', 'Ti', 'Pi']);

export class YarnResourceProfilesDisabledError extends Error {
  override readonly name = 'org.apache.hadoop.yarn.exceptions.YARNFeatureNotEnabledException';

  constructor() {
    super('Resource profiles are disabled. Set ' + enabledKey + ' to true to enable them.');
  }
}

export { YarnResourceProfileNotFoundError } from '../../error-definitions.js';

/** Loads the ResourceManager's configured resource profiles and generated allocation profiles. */
export class YarnResourceProfiles {
  readonly types: readonly YarnResourceTypeInfo[];
  readonly #enabled: boolean;
  readonly #profiles = new Map<string, YarnResource>();

  constructor(configuration: YarnConfiguration, minimum: YarnResource, maximum: YarnResource) {
    this.types = [
      { name: 'memory-mb', units: 'Mi', type: YarnResourceType.COUNTABLE },
      { name: 'vcores', units: '', type: YarnResourceType.COUNTABLE },
      ...(maximum.resourceValueMap ?? []).filter((entry) => entry.name !== 'memory-mb' && entry.name !== 'vcores')
        .map((entry) => ({ name: entry.name, units: entry.units ?? '', type: YarnResourceType.COUNTABLE })),
    ];
    this.#enabled = configuration.getBoolean(enabledKey, false);
    if (!this.#enabled) return;

    const source = configuration.getTrimmed(sourceKey, 'resource-profiles.json');
    const path = configuration.resolveResourcePath(source);
    let definitions: unknown;
    try {
      definitions = JSON.parse(readFileSync(path, 'utf8'), (
        _key: string, value: unknown, context?: { readonly source?: string },
      ): unknown => {
        if (typeof value !== 'number' || context?.source === undefined) return value;
        return context.source;
      });
    } catch (error) {
      throw new Error('Cannot load YARN resource profiles from ' + path, { cause: error });
    }
    if (!isObject(definitions)) throw new RangeError('YARN resource profiles must be a JSON object: ' + path);
    for (const [name, definition] of Object.entries(definitions)) {
      if (name.length === 0 || name === 'minimum' || name === 'maximum') {
        throw new RangeError('Invalid or reserved YARN resource profile name: ' + name);
      }
      if (!isObject(definition)) throw new RangeError('Invalid YARN resource profile: ' + name);
      if (!Object.hasOwn(definition, 'memory-mb') || !Object.hasOwn(definition, 'vcores')) {
        throw new RangeError('YARN resource profile ' + name + ' must contain memory-mb and vcores');
      }
      const values = new Map<string, { readonly value: bigint; readonly units: string }>();
      for (const [resourceName, raw] of Object.entries(definition)) {
        if (!this.types.some((type) => type.name === resourceName)) {
          throw new RangeError('Unrecognized YARN resource type in profile ' + name + ': ' + resourceName);
        }
        values.set(resourceName, parseProfileValue(name, resourceName, raw));
      }
      const memory = values.get('memory-mb')!.value;
      const virtualCores = Number(BigInt.asIntN(32, values.get('vcores')!.value));
      const resourceValueMap = this.types.map((type): YarnResourceInformation => {
        const override = values.get(type.name);
        const configured = maximum.resourceValueMap?.find((entry) => entry.name === type.name);
        if (type.name === 'memory-mb') return { ...type, value: memory };
        if (type.name === 'vcores') return { ...type, value: BigInt(virtualCores) };
        if (override !== undefined) {
          if (!knownUnits.has(override.units)) {
            throw new RangeError('Unknown YARN resource unit in profile ' + name + ': ' + override.units);
          }
          return { ...type, units: override.units, value: override.value };
        }
        return { ...(configured ?? type), value: 0n };
      });
      this.#profiles.set(name, { memory, virtualCores, resourceValueMap });
    }
    if (!this.#profiles.has('default')) throw new RangeError('Mandatory YARN resource profile is missing: default');
    this.#profiles.set('minimum', this.completeResource(minimum));
    this.#profiles.set('maximum', this.completeResource(maximum));
  }

  get enabled(): boolean {
    return this.#enabled;
  }

  getProfiles(): ReadonlyMap<string, YarnResource> {
    if (!this.#enabled) throw new YarnResourceProfilesDisabledError();
    return this.#profiles;
  }

  getProfile(name: string): YarnResource {
    const profile = this.getProfiles().get(name);
    if (profile === undefined) throw new YarnResourceProfileNotFoundError("Resource profile '" + name + "' not found");
    return profile;
  }

  private completeResource(resource: YarnResource): YarnResource {
    return {
      memory: resource.memory,
      virtualCores: resource.virtualCores,
      resourceValueMap: this.types.map((type) => ({
        ...type,
        ...(resource.resourceValueMap?.find((entry) => entry.name === type.name) ?? {}),
        value: getYarnResourceValue(resource, type.name),
      })),
    };
  }
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parseProfileValue(profile: string, name: string, raw: unknown): { value: bigint; units: string } {
  const match = typeof raw === 'string' ? /^([+-]?\d+)([A-Za-z]*)$/u.exec(raw) : null;
  if (match === null || match[1]!.length > 20) {
    throw new RangeError('Invalid YARN resource value in profile ' + profile + ' for ' + name);
  }
  const value = BigInt(match[1]!);
  if (value < -0x8000000000000000n || value > 0x7fffffffffffffffn) {
    throw new RangeError('YARN resource value is outside the 64-bit range in profile ' + profile + ' for ' + name);
  }
  return { value, units: match[2]! };
}
