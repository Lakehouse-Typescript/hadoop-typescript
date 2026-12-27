import { existsSync, readFileSync, statSync } from 'node:fs';
import { basename, dirname, isAbsolute, join, resolve } from 'node:path';
import { tmpdir, userInfo } from 'node:os';
import { fileURLToPath } from 'node:url';
import { formatJavaDouble, formatJavaFloat } from '../java-number.js';
import { currentConfigurationName } from './deprecations.js';
import { ConfigurationError } from './errors.js';
import { DEFAULT_RESOURCES } from './resources.js';
import { parseConfigurationXml } from './xml.js';
import type { ConfigurationIncludeResolver } from './xml.js';
import type {
  ConfigurationEntry,
  ConfigurationLayer,
  ConfigurationOptions,
  ConfigurationResource,
  ConfigurationTimeUnit,
  ParsedConfigurationProperty,
} from './types.js';

interface LoadedResource {
  readonly name: string;
  readonly properties: readonly ParsedConfigurationProperty[];
  readonly layer: ConfigurationLayer | undefined;
  readonly source?: ConfigurationResource;
}

// Only bundled defaults are shared. Site resources and variable expansion belong to each configuration.
const bundledDefaults = new Map<string, readonly ParsedConfigurationProperty[]>();
const maximumSubstitutions = 20;
const minimumLong = -(1n << 63n);
const maximumLong = (1n << 63n) - 1n;
const nanosecondsPerUnit: Readonly<Record<ConfigurationTimeUnit, bigint>> = {
  ns: 1n,
  us: 1_000n,
  ms: 1_000_000n,
  s: 1_000_000_000n,
  m: 60_000_000_000n,
  h: 3_600_000_000_000n,
  d: 86_400_000_000_000n,
};

export class Configuration implements Iterable<ConfigurationEntry> {
  private readonly layers: readonly ConfigurationLayer[];
  private readonly environment: Readonly<Record<string, string | undefined>>;
  private readonly systemProperties: Readonly<Record<string, string | undefined>>;
  private readonly configurationDirectory: string | undefined;
  private readonly loadedResources: LoadedResource[] = [];
  private readonly defaultLayers = new Set<ConfigurationLayer>();
  private readonly overrides = new Map<string, ConfigurationEntry>();
  private readonly finalProperties = new Set<string>();
  private values = new Map<string, ConfigurationEntry>();

  constructor(options: ConfigurationOptions = {}) {
    this.layers = options.layers ?? ['core'];
    this.environment = options.environment ?? process.env;
    this.systemProperties = {
      'user.name': currentUserName(),
      'java.io.tmpdir': tmpdir(),
      ...options.systemProperties,
    };
    this.configurationDirectory = options.confDir ?? this.environment.HADOOP_CONF_DIR;

    if (options.loadDefaults !== false) {
      this.loadDefaults(this.configurationDirectory);
    }
  }

  clone(options: { additionalLayers?: readonly ConfigurationLayer[] } = {}): Configuration {
    const additionalLayers = [...new Set(options.additionalLayers ?? [])]
      .filter((layer) => !this.layers.includes(layer));
    const clone = new Configuration({
      loadDefaults: false,
      layers: [...this.layers, ...additionalLayers],
      environment: this.environment,
      systemProperties: this.systemProperties,
      ...(this.configurationDirectory === undefined ? {} : { confDir: this.configurationDirectory }),
    });
    const copyResource = (resource: LoadedResource): LoadedResource => ({
      ...resource,
      name: resource.name,
      layer: resource.layer,
      properties: resource.properties.map((property) => ({
        ...property,
        sources: [...property.sources],
      })),
    });
    for (const layer of this.defaultLayers) clone.defaultLayers.add(layer);
    clone.loadedResources.push(...this.loadedResources
      .filter((resource) => resource.layer !== undefined)
      .map(copyResource));
    if (additionalLayers.length > 0) {
      clone.loadDefaults(this.configurationDirectory, additionalLayers);
    }
    clone.loadedResources.push(...this.loadedResources
      .filter((resource) => resource.layer === undefined)
      .map(copyResource));
    for (const [name, entry] of this.overrides) {
      clone.overrides.set(name, { ...entry, sources: [...entry.sources] });
    }
    clone.rebuild();
    if (additionalLayers.length === 0) {
      clone.values = new Map([...this.values].map(([name, entry]) => [
        name,
        { ...entry, sources: [...entry.sources] },
      ]));
    }
    return clone;
  }

  /** Reads file-backed resources again while retaining programmatic overrides. */
  reloaded(): Configuration {
    const configuration = new Configuration({
      loadDefaults: false,
      layers: this.layers,
      environment: this.environment,
      systemProperties: this.systemProperties,
      ...(this.configurationDirectory === undefined ? {} : { confDir: this.configurationDirectory }),
    });
    configuration.loadDefaults(this.configurationDirectory, [...this.defaultLayers], true);
    for (const resource of this.loadedResources) {
      if (resource.layer !== undefined || resource.source === undefined) continue;
      const source = resource.source;
      if (source.kind === 'file' && !existsSync(source.path)) continue;
      configuration.loadResource(source);
    }
    for (const [name, entry] of this.overrides) {
      configuration.overrides.set(name, { ...entry, sources: [...entry.sources] });
    }
    configuration.rebuild();
    return configuration;
  }

  addResource(resource: string | ConfigurationResource): this {
    if (typeof resource === 'string') {
      const path = resolve(resource);
      this.loadResource({ kind: 'file', path, name: basename(path) });
      return this;
    }

    this.loadResource(resource);
    return this;
  }

  /** Loads a resource from the configuration directory when it exists. */
  addOptionalResource(name: string): this {
    const path = this.resolveResourcePath(name);
    if (existsSync(path) && statSync(path).isFile()) {
      this.loadResource({ kind: 'file', path, name: basename(path) });
    }
    return this;
  }

  /** Resolves a configuration resource against the configured directory. */
  resolveResourcePath(name: string): string {
    return isAbsolute(name) ? name : resolve(this.configurationDirectory ?? process.cwd(), name);
  }

  addResourceXml(xml: string, name = '<memory>'): this {
    const path = name.startsWith('<') ? resolve(process.cwd(), 'memory.xml') : resolve(name);
    this.loadedResources.push({
      name,
      layer: undefined,
      source: { kind: 'xml', xml, name },
      properties: this.parseResource(xml, name, path),
    });
    this.rebuild();
    return this;
  }

  get(name: string): string | undefined;
  get(name: string, defaultValue: string): string;
  get(name: string, defaultValue?: string): string | undefined {
    const entry = this.lookup(name);
    const raw = entry?.value ?? defaultValue;
    return raw === undefined ? undefined : this.substituteVariables(raw);
  }

  getRaw(name: string): string | undefined {
    return this.lookup(name)?.value;
  }

  getTrimmed(name: string): string | undefined;
  getTrimmed(name: string, defaultValue: string): string;
  getTrimmed(name: string, defaultValue?: string): string | undefined {
    const value = defaultValue === undefined ? this.get(name) : this.get(name, defaultValue);
    return value?.trim();
  }

  getBoolean(name: string, defaultValue: boolean): boolean {
    const value = this.getTrimmed(name);
    if (value === undefined || value.length === 0) return defaultValue;
    if (value.toLowerCase() === 'true') return true;
    if (value.toLowerCase() === 'false') return false;
    return defaultValue;
  }

  getInt(name: string, defaultValue: number): number {
    const value = this.getTrimmed(name);
    if (value === undefined) return defaultValue;
    const parsed = parseInteger(value, name);
    if (parsed < -2_147_483_648n || parsed > 2_147_483_647n) {
      throw new ConfigurationError(`Configuration value ${name} is outside the 32-bit integer range`);
    }
    return Number(parsed);
  }

  getLong(name: string, defaultValue: bigint): bigint {
    const value = this.getTrimmed(name);
    return value === undefined ? defaultValue : parseInteger(value, name, 64);
  }

  getLongBytes(name: string, defaultValue: bigint): bigint {
    const value = this.getTrimmed(name);
    return value === undefined ? defaultValue : parseLongBytes(value, name);
  }

  /**
   * Reads a duration such as `30s` or `5m`. A value without a suffix uses
   * `unit`. The result is truncated to whole `returnUnit` values.
   */
  getTimeDuration(
    name: string,
    defaultValue: bigint | string,
    unit: ConfigurationTimeUnit,
    returnUnit: ConfigurationTimeUnit = unit,
  ): bigint {
    const value = this.getTrimmed(name);
    if (value === undefined && typeof defaultValue === 'bigint') {
      return convertDuration(defaultValue, unit, returnUnit);
    }
    return parseTimeDuration(value ?? String(defaultValue), name, unit, returnUnit);
  }

  getFloat(name: string, defaultValue: number): number {
    const value = this.getTrimmed(name);
    if (value === undefined) return defaultValue;
    return parseFloatingPoint(value, name, true);
  }

  getDouble(name: string, defaultValue: number): number {
    const value = this.getTrimmed(name);
    return value === undefined ? defaultValue : parseFloatingPoint(value, name, false);
  }

  getStrings(name: string): string[] | undefined {
    const value = this.get(name);
    if (value === undefined) return undefined;
    const values = splitStringCollection(value);
    return values.length === 0 ? undefined : values;
  }

  getTrimmedStrings(name: string): string[] {
    const value = this.get(name);
    if (value === undefined || value.trim().length === 0) return [];
    const values = value.trim().split(/\s*[,\n]\s*/);
    while (values.at(-1) === '') values.pop();
    return values;
  }

  getInts(name: string): number[] {
    return this.getTrimmedStrings(name).map((value) => {
      const parsed = parseInteger(value, name);
      if (parsed < -2_147_483_648n || parsed > 2_147_483_647n) {
        throw new ConfigurationError(`Configuration value ${name} is outside the 32-bit integer range`);
      }
      return Number(parsed);
    });
  }

  getClassName(name: string, defaultValue?: string): string | undefined {
    return defaultValue === undefined
      ? this.getTrimmed(name)
      : this.getTrimmed(name, defaultValue);
  }

  set(name: string, value: string, source = 'programmatically'): this {
    const requestedName = normalizeName(name);
    if (value === null || value === undefined) {
      throw new ConfigurationError(`Configuration value for ${requestedName} must not be null`);
    }
    const key = currentConfigurationName(requestedName);
    const entry: ConfigurationEntry = {
      name: key,
      value,
      final: this.finalProperties.has(key),
      sources: [key === requestedName ? source : `because ${requestedName} is deprecated`],
    };
    this.overrides.set(key, entry);
    this.values.set(key, entry);
    return this;
  }

  setIfUnset(name: string, value: string, source?: string): this {
    if (this.getRaw(name) === undefined) {
      this.set(name, value, source);
    }
    return this;
  }

  setBoolean(name: string, value: boolean, source?: string): this {
    return this.set(name, String(value), source);
  }

  setBooleanIfUnset(name: string, value: boolean, source?: string): this {
    return this.setIfUnset(name, String(value), source);
  }

  setInt(name: string, value: number, source?: string): this {
    if (!Number.isInteger(value) || value < -2_147_483_648 || value > 2_147_483_647) {
      throw new ConfigurationError(`Configuration value for ${name} is outside the 32-bit integer range`);
    }
    return this.set(name, String(value), source);
  }

  setLong(name: string, value: bigint, source?: string): this {
    if (value < minimumLong || value > maximumLong) {
      throw new ConfigurationError(`Configuration value for ${name} is outside the 64-bit integer range`);
    }
    return this.set(name, value.toString(), source);
  }

  setFloat(name: string, value: number, source?: string): this {
    return this.set(name, formatJavaFloat(value), source);
  }

  setDouble(name: string, value: number, source?: string): this {
    return this.set(name, formatJavaDouble(value), source);
  }

  setStrings(name: string, ...values: string[]): this {
    return this.set(name, values.join(','));
  }

  unset(name: string): this {
    const key = currentConfigurationName(normalizeName(name));
    this.overrides.delete(key);
    this.values.delete(key);
    return this;
  }

  has(name: string): boolean {
    return this.lookup(name) !== undefined;
  }

  getPropertySources(name: string): readonly string[] | undefined {
    return this.lookup(name)?.sources;
  }

  toMap(): ReadonlyMap<string, string> {
    return new Map([...this.values].map(([name, entry]) => [name, entry.value]));
  }

  [Symbol.iterator](): Iterator<ConfigurationEntry> {
    return this.values.values();
  }

  private loadDefaults(
    confDir: string | undefined,
    layers: readonly ConfigurationLayer[] = this.layers,
    refreshBundled = false,
  ): void {
    const directory = confDir === undefined ? undefined : resolve(confDir);
    for (const layer of layers) {
      this.defaultLayers.add(layer);
      for (const resourceName of DEFAULT_RESOURCES[layer]) {
        if (resourceName.endsWith('-default.xml')) {
          let properties = bundledDefaults.get(resourceName);
          if (properties === undefined || refreshBundled) {
            const path = fileURLToPath(new URL(`./resources/${resourceName}`, import.meta.url));
            properties = this.parseResource(readFileSync(path, 'utf8'), resourceName, path);
            bundledDefaults.set(resourceName, properties);
          }
          this.loadedResources.push({ name: resourceName, layer, properties });
        } else if (directory !== undefined) {
          const path = join(directory, resourceName);
          if (existsSync(path)) {
            this.loadResource({ kind: 'file', path, name: resourceName }, layer);
          }
        }
      }
    }
    this.rebuild();
  }

  private loadResource(resource: ConfigurationResource, layer?: ConfigurationLayer): void {
    const name = resource.name ?? (resource.kind === 'file' ? basename(resource.path) : '<memory>');
    const xml = resource.kind === 'file' ? readFileSync(resource.path, 'utf8') : resource.xml;
    const path = resource.kind === 'file'
      ? resolve(resource.path)
      : name.startsWith('<')
        ? resolve(process.cwd(), 'memory.xml')
        : resolve(name);
    const source: ConfigurationResource = resource.kind === 'file'
      ? { kind: 'file', path, name }
      : resource;
    this.loadedResources.push({ name, layer, source, properties: this.parseResource(xml, name, path) });
    this.rebuild();
  }

  private parseResource(xml: string, name: string, path: string): ParsedConfigurationProperty[] {
    const resolveInclude: ConfigurationIncludeResolver = (href, resourcePath) => {
      let includedPath: string;
      try {
        const url = new URL(href);
        if (url.protocol !== 'file:') return undefined;
        includedPath = fileURLToPath(url);
      } catch {
        const baseDirectory = isAbsolute(resourcePath)
          ? dirname(resourcePath)
          : process.cwd();
        includedPath = isAbsolute(href)
          ? href
          : resolve(baseDirectory, href);
      }
      if (!existsSync(includedPath) || !statSync(includedPath).isFile()) return undefined;
      return {
        name: includedPath,
        path: includedPath,
        xml: readFileSync(includedPath, 'utf8'),
      };
    };
    return parseConfigurationXml(xml, name, resolveInclude, path)
      .map((property) => ({ ...property, name: currentConfigurationName(property.name) }));
  }

  private rebuild(): void {
    const values = new Map<string, ConfigurationEntry>();
    const finals = new Set<string>();

    for (const resource of this.loadedResources) {
      for (const property of resource.properties) {
        if (property.value === undefined) continue;
        if (!finals.has(property.name)) {
          values.set(property.name, {
            name: property.name,
            value: property.value,
            final: property.final,
            sources: [...property.sources],
          });
        }
        if (property.final) finals.add(property.name);
      }
    }

    this.finalProperties.clear();
    for (const key of finals) this.finalProperties.add(key);
    for (const [key, override] of this.overrides) {
      values.set(key, {
        ...override,
        final: finals.has(key),
      });
    }
    this.values = values;
  }

  private lookup(name: string): ConfigurationEntry | undefined {
    return this.values.get(currentConfigurationName(normalizeName(name)));
  }

  private substituteVariables(expression: string): string {
    let value = expression;
    for (let substitutions = 0; substitutions < maximumSubstitutions; substitutions += 1) {
      const match = /\$\{([^}$ ]+)\}/.exec(value);
      if (match === null) return value;

      const variable = match[1];
      if (variable === undefined) return value;
      const replacement = this.resolveVariable(variable);
      if (replacement === undefined) return value;
      const reference = match[0];
      if (replacement.includes(reference)) return expression;

      value = value.slice(0, match.index) + replacement + value.slice(match.index + reference.length);
    }
    throw new ConfigurationError(
      `Configuration value requires more than ${maximumSubstitutions} variable substitutions: ${expression}`,
    );
  }

  private resolveVariable(name: string): string | undefined {
    if (name.startsWith('env.') && name.length > 4) {
      const variable = name.slice(4);
      const fallbackIndex = variable.indexOf(':-');
      if (fallbackIndex >= 0) {
        const key = variable.slice(0, fallbackIndex);
        const value = this.environment[key];
        return value === undefined || value.length === 0
          ? variable.slice(fallbackIndex + 2)
          : value;
      }
      const defaultIndex = variable.indexOf('-');
      if (defaultIndex >= 0) {
        const key = variable.slice(0, defaultIndex);
        const value = this.environment[key];
        return value === undefined ? variable.slice(defaultIndex + 1) : value;
      }
      return this.environment[variable] ?? this.lookup(name)?.value;
    }
    return this.systemProperties[name] ?? this.lookup(name)?.value;
  }
}

function currentUserName(): string | undefined {
  try {
    return userInfo().username;
  } catch {
    return process.env.USER ?? process.env.USERNAME;
  }
}

function normalizeName(name: string): string {
  if (name === null || name === undefined) {
    throw new ConfigurationError('Configuration property name must not be null');
  }
  return name.trim();
}

function parseInteger(value: string, propertyName: string, bits?: 64): bigint {
  const sign = value.startsWith('-') ? -1n : 1n;
  const unsigned = value.replace(/^[+-]/, '');
  let parsed: bigint | undefined;
  try {
    parsed = /^0[xX][\da-fA-F]+$/.test(unsigned)
      ? BigInt(unsigned)
      : /^\d+$/.test(unsigned)
        ? BigInt(unsigned)
        : undefined;
  } catch {
    parsed = undefined;
  }
  if (parsed === undefined) {
    throw new ConfigurationError(`Configuration value ${propertyName} is not a valid integer`);
  }
  parsed *= sign;
  if (bits === 64 && (parsed < minimumLong || parsed > maximumLong)) {
    throw new ConfigurationError(`Configuration value ${propertyName} is outside the 64-bit integer range`);
  }
  return parsed;
}

function parseLongBytes(value: string, propertyName: string): bigint {
  const match = /^([+-]?\d+)([kKmMgGtTpPeE])?$/.exec(value);
  if (match === null || match[1] === undefined) {
    throw new ConfigurationError(`Configuration value ${propertyName} is not a valid byte count`);
  }
  const amount = BigInt(match[1]);
  const suffix = match[2]?.toLowerCase();
  const exponent = suffix === undefined ? 0 : 'kmgtpe'.indexOf(suffix) + 1;
  const result = amount * (1n << BigInt(exponent * 10));
  if (result < minimumLong || result > maximumLong) {
    throw new ConfigurationError(`Configuration value ${propertyName} is outside the 64-bit integer range`);
  }
  return result;
}

function parseTimeDuration(
  value: string,
  propertyName: string,
  defaultUnit: ConfigurationTimeUnit,
  returnUnit: ConfigurationTimeUnit,
): bigint {
  const match = /^([+-]?\d+)(ns|us|ms|s|m|h|d)?$/i.exec(value.trim());
  if (match === null || match[1] === undefined) {
    throw new ConfigurationError(`Configuration value ${propertyName} is not a valid duration: ${value}`);
  }
  const amount = BigInt(match[1]);
  if (amount < minimumLong || amount > maximumLong) {
    throw new ConfigurationError(`Configuration value ${propertyName} is outside the 64-bit integer range`);
  }
  const unit = match[2]?.toLowerCase() as ConfigurationTimeUnit | undefined;
  return convertDuration(amount, unit ?? defaultUnit, returnUnit);
}

function convertDuration(amount: bigint, from: ConfigurationTimeUnit, to: ConfigurationTimeUnit): bigint {
  const converted = amount * nanosecondsPerUnit[from] / nanosecondsPerUnit[to];
  return converted < minimumLong ? minimumLong : converted > maximumLong ? maximumLong : converted;
}

function parseFloatingPoint(value: string, propertyName: string, singlePrecision: boolean): number {
  if (!/^(?:NaN|[+-]?Infinity|[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?[fFdD]?)$/.test(value)) {
    throw new ConfigurationError(`Configuration value ${propertyName} is not a valid floating-point number`);
  }
  const parsed = Number(value.replace(/[fFdD]$/, ''));
  return singlePrecision ? Math.fround(parsed) : parsed;
}

function splitStringCollection(value: string): string[] {
  return value.split(',').filter((item) => item.length > 0);
}

