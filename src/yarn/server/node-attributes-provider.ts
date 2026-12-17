import { execFile as execFileCallback } from 'node:child_process';
import { promisify } from 'node:util';
import type { YarnConfiguration } from '../../common/config/index.js';
import { IOException } from '../../common/io/index.js';
import type { YarnNodeAttribute } from '../protocol/node-attribute-record.js';

const execFile = promisify(execFileCallback);
const providerKey = 'yarn.nodemanager.node-attributes.provider';
const configuredAttributesKey = providerKey + '.configured-node-attributes';
const scriptPathKey = providerKey + '.script.path';
const scriptOptionsKey = providerKey + '.script.opts';
const scriptTimeoutKey = providerKey + '.fetch-timeout-ms';
export const distributedNodeAttributePrefix = 'nm.yarn.io';

export interface YarnNodeAttributesProvider {
  getNodeAttributes(signal?: AbortSignal): readonly YarnNodeAttribute[] | Promise<readonly YarnNodeAttribute[]>;
}

export function createYarnNodeAttributesProvider(configuration: YarnConfiguration): YarnNodeAttributesProvider | undefined {
  const configuredProvider = configuration.getTrimmed(providerKey)?.toLowerCase();
  if (configuredProvider === undefined || configuredProvider.length === 0) return undefined;
  if (configuredProvider === 'config') {
    return {
      getNodeAttributes: () => parseAttributes(configuration.reloaded().getTrimmed(configuredAttributesKey) ?? '', ':'),
    };
  }
  if (configuredProvider !== 'script') {
    throw new IOException(`Unsupported ${providerKey} value ${configuredProvider}; provide a YarnNodeAttributesProvider instance for custom providers`);
  }
  const scriptPath = configuration.getTrimmed(scriptPathKey);
  if (scriptPath === undefined || scriptPath.length === 0) throw new IOException(`A script path must be configured in ${scriptPathKey}`);
  const timeout = configuration.getLong(scriptTimeoutKey, 1_200_000n);
  if (timeout <= 0n || timeout > 2_147_483_647n) throw new IOException(`Invalid node-attribute script timeout in ${scriptTimeoutKey}: ${timeout}`);
  const options = configuration.getStrings(scriptOptionsKey)?.map((option) => option.trim()) ?? [];
  return {
    async getNodeAttributes(signal) {
      let output: string;
      try {
        const result = await execFile(scriptPath, options, {
          encoding: 'utf8', timeout: Number(timeout), maxBuffer: 1024 * 1024, windowsHide: true,
          ...(signal === undefined ? {} : { signal }),
        });
        output = result.stdout;
      } catch (error) {
        throw new IOException('Node-attribute provider script failed: ' + (error instanceof Error ? error.message : String(error)), { cause: error });
      }
      const records = output.split(/\r?\n/u).map((line) => line.trim())
        .filter((line) => line.startsWith('NODE_ATTRIBUTE:')).map((line) => line.slice('NODE_ATTRIBUTE:'.length));
      return parseAttributes(records.join(':'), ':');
    },
  };
}

function parseAttributes(value: string, separator: string): YarnNodeAttribute[] {
  if (value.length === 0) return [];
  const attributes = value.split(separator).map((record) => {
    const fields = record.split(',');
    if (fields.length !== 3 || fields[1] !== 'STRING') throw new IOException('Invalid node attribute record: ' + record);
    return { prefix: distributedNodeAttributePrefix, name: fields[0]!, value: fields[2]! };
  });
  return normalizeYarnDistributedNodeAttributes(attributes);
}

/** Validates a NodeManager report and returns a stable, independent snapshot. */
export function normalizeYarnDistributedNodeAttributes(attributes: readonly YarnNodeAttribute[]): YarnNodeAttribute[] {
  if (!Array.isArray(attributes)) throw new IOException('Node-attribute provider did not return an array');
  const names = new Set<string>();
  const normalized: YarnNodeAttribute[] = [];
  for (const attribute of attributes) {
    if (typeof attribute !== 'object' || attribute === null || attribute.prefix !== distributedNodeAttributePrefix
      || typeof attribute.name !== 'string' || typeof attribute.value !== 'string') {
      throw new IOException('NodeManager attributes must use the ' + distributedNodeAttributePrefix + ' prefix');
    }
    const name = attribute.name.trim(), value = attribute.value.trim();
    if (name.length > 255 || !/^[A-Za-z0-9][A-Za-z0-9_-]*$/u.test(name)
      || value.length > 255 || (value.length > 0 && !/^[A-Za-z0-9][A-Za-z0-9_.-]*$/u.test(value)) || names.has(name)) {
      throw new IOException('Invalid or duplicate node attribute: ' + name);
    }
    names.add(name);
    normalized.push({ prefix: distributedNodeAttributePrefix, name, value });
  }
  return normalized.sort((left, right) => left.name.localeCompare(right.name));
}

/** Refreshes provider values and resends them when the ResourceManager needs a new snapshot. */
export class YarnNodeAttributesReporter {
  readonly #provider: YarnNodeAttributesProvider | undefined;
  readonly #fetchInterval: bigint;
  readonly #resyncInterval: bigint;
  readonly #clock: () => number;
  readonly #controller = new AbortController();
  #attributes: readonly YarnNodeAttribute[] | undefined;
  #fetchedAt: number | undefined;
  #sentAt: number | undefined;
  #pending = true;
  #heartbeatSnapshot: { readonly attributes: readonly YarnNodeAttribute[] | undefined } | undefined;
  #refresh: Promise<void> | undefined;
  #providerError: Error | undefined;
  #reportError: Error | undefined;

  constructor(configuration: YarnConfiguration, provider: YarnNodeAttributesProvider | undefined, clock: () => number) {
    this.#provider = provider;
    this.#clock = clock;
    this.#fetchInterval = configuration.getLong(providerKey + '.fetch-interval-ms', 600_000n);
    this.#resyncInterval = configuration.getLong('yarn.nodemanager.node-attributes.resync-interval-ms', 120_000n);
    if (this.#fetchInterval < -1n || this.#resyncInterval < 0n) throw new RangeError('Invalid node-attribute provider interval');
  }

  get error(): Error | undefined { return this.#providerError ?? this.#reportError; }

  close(): void { this.#controller.abort(); }

  async forRegistration(): Promise<readonly YarnNodeAttribute[] | undefined> {
    this.#heartbeatSnapshot = undefined;
    await this.refresh(true);
    return this.#attributes;
  }

  forHeartbeat(now: number): readonly YarnNodeAttribute[] | undefined {
    void this.refresh(false);
    if (this.#heartbeatSnapshot !== undefined) return this.#heartbeatSnapshot.attributes;
    const shouldSend = this.#attributes !== undefined && (this.#pending || this.#sentAt === undefined
      || BigInt(Math.max(0, now - this.#sentAt)) >= this.#resyncInterval);
    const attributes = shouldSend ? this.#attributes : undefined;
    this.#heartbeatSnapshot = { attributes };
    return attributes;
  }

  acknowledgeHeartbeat(): void { this.#heartbeatSnapshot = undefined; }

  markSent(attributes: readonly YarnNodeAttribute[], now: number, accepted: boolean | undefined, diagnostics?: string): void {
    this.#sentAt = now;
    if (attributes === this.#attributes) this.#pending = false;
    this.#reportError = accepted === true ? undefined : new IOException(diagnostics ?? 'ResourceManager rejected NodeManager attributes');
  }

  private refresh(force: boolean): Promise<void> {
    const provider = this.#provider;
    if (provider === undefined || this.#controller.signal.aborted) return Promise.resolve();
    if (this.#refresh !== undefined) return force ? this.#refresh : Promise.resolve();
    if (!force && this.#fetchedAt !== undefined
      && (this.#fetchInterval < 0n || BigInt(Math.max(0, this.#clock() - this.#fetchedAt)) < this.#fetchInterval)) {
      return Promise.resolve();
    }
    const refresh = Promise.resolve().then(async () => {
      try {
        const attributes = normalizeYarnDistributedNodeAttributes(await provider.getNodeAttributes(this.#controller.signal));
        const previous = this.#attributes;
        if (previous === undefined || previous.length !== attributes.length
          || attributes.some((attribute, index) => previous[index]?.name !== attribute.name || previous[index]?.value !== attribute.value)) {
          this.#attributes = attributes;
          this.#pending = true;
        }
        this.#providerError = undefined;
      } catch (error) {
        this.#providerError = error instanceof Error ? error : new IOException(String(error));
      } finally {
        this.#fetchedAt = this.#clock();
        this.#refresh = undefined;
      }
    });
    this.#refresh = refresh;
    return force ? refresh : Promise.resolve();
  }
}
