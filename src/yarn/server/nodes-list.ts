import { lookup } from 'node:dns/promises';
import { readFileSync } from 'node:fs';
import { isIP } from 'node:net';
import { SaxesParser } from 'saxes';
import type { Configuration } from '../../common/config/index.js';
import { IOException } from '../../common/io/index.js';

/** The include and exclude files used by the ResourceManager. */
export class YarnNodesList {
  readonly #includes: ReadonlySet<string>;
  readonly #excludes: ReadonlyMap<string, number | undefined>;
  readonly #cacheTtlMs: number;
  readonly #addresses = new Map<string, { readonly address: string; readonly expiresAt: number }>();
  readonly defaultTimeoutSeconds: number;

  constructor(configuration: Configuration) {
    const read = (key: string): { readonly name: string; readonly contents: string } | undefined => {
      const name = configuration.getTrimmed(key, '');
      if (name.length === 0) return undefined;
      return { name, contents: readFileSync(configuration.resolveResourcePath(name), 'utf8') };
    };
    const includes = read('yarn.resourcemanager.nodes.include-path');
    const excludes = read('yarn.resourcemanager.nodes.exclude-path');
    this.#includes = new Set(includes === undefined ? [] : parseHostNames(includes.contents));
    this.#excludes = excludes === undefined ? new Map()
      : excludes.name.toLowerCase().endsWith('.xml') ? parseExcludedHostsXml(excludes.contents, excludes.name)
        : new Map(parseHostNames(excludes.contents).map((host) => [host, undefined]));
    this.#cacheTtlMs = Math.max(0, configuration.getInt('yarn.resourcemanager.node-ip-cache.expiry-interval-secs', -1)) * 1000;
    this.defaultTimeoutSeconds = configuration.getInt(
      'yarn.resourcemanager.nodemanager-graceful-decommission-timeout-secs', 3600,
    );
  }

  async resolve(host: string): Promise<string> {
    if (isIP(host) !== 0 || (this.#includes.size === 0 && this.#excludes.size === 0)) return host;
    const cached = this.#addresses.get(host);
    if (cached !== undefined && cached.expiresAt > Date.now()) return cached.address;
    const address = await lookup(host).then((result) => result.address, () => host);
    if (this.#cacheTtlMs > 0) this.#addresses.set(host, { address, expiresAt: Date.now() + this.#cacheTtlMs });
    return address;
  }

  isValid(host: string, address: string): boolean {
    return (this.#includes.size === 0 || this.#includes.has(host) || this.#includes.has(address))
      && !this.#excludes.has(host) && !this.#excludes.has(address);
  }

  timeoutFor(host: string, fallback: number): number {
    return this.#excludes.get(host) ?? fallback;
  }
}

function parseHostNames(contents: string): string[] {
  const hosts: string[] = [];
  for (const line of contents.split(/\r?\n/u)) {
    for (const value of line.trim().split(/\s+/u)) {
      if (value.startsWith('#')) break;
      if (value.length > 0) hosts.push(value);
    }
  }
  return hosts;
}

function parseExcludedHostsXml(contents: string, name: string): ReadonlyMap<string, number | undefined> {
  const hosts = new Map<string, number | undefined>();
  const parser = new SaxesParser({ fileName: name });
  let host: { name: string; timeout: string | undefined } | undefined;
  let element = '';
  parser.on('opentag', (tag) => {
    if (tag.name === 'host') host = { name: '', timeout: undefined };
    else if (host !== undefined && (tag.name === 'name' || tag.name === 'timeout')) {
      element = tag.name;
      if (element === 'timeout') host.timeout = '';
    }
  });
  const append = (value: string): void => {
    if (host === undefined) return;
    if (element === 'name') host.name += value;
    else if (element === 'timeout') host.timeout = (host.timeout ?? '') + value;
  };
  parser.on('text', append);
  parser.on('cdata', append);
  parser.on('closetag', (tag) => {
    if (tag.name === element) element = '';
    if (tag.name !== 'host' || host === undefined) return;
    let timeout: number | undefined;
    if (host.timeout !== undefined) {
      const raw = host.timeout.trim();
      timeout = Number(raw);
      if (!/^[+-]?\d+$/u.test(raw) || !Number.isInteger(timeout) || timeout < -0x80000000 || timeout > 0x7fffffff) {
        throw new IOException('Invalid node decommission timeout in ' + name);
      }
    }
    for (const value of host.name.split(',').map((part) => part.trim()).filter(Boolean)) hosts.set(value, timeout);
    host = undefined;
    element = '';
  });
  parser.write(contents).close();
  return hosts;
}
