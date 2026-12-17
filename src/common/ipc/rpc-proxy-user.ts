import { lookup } from 'node:dns/promises';
import { BlockList, isIP } from 'node:net';
import type { Configuration } from '../config/index.js';
import { HadoopGroups } from '../security/groups.js';
import type { HadoopUserNameMapper } from '../security/kerberos-name.js';

export type HadoopRpcProxyUserAuthorizer = (
  realUser: string, effectiveUser: string, remoteAddress: string | undefined,
) => boolean | Promise<boolean>;

/** Applies Hadoop's configured proxy-user host, user, and group rules. */
export function createHadoopRpcProxyUserAuthorizer(
  configuration: Configuration, groups = new HadoopGroups(configuration), mapUser: HadoopUserNameMapper = shortUser,
): HadoopRpcProxyUserAuthorizer {
  const hosts = new HadoopRpcHostList();
  return async (realUser, effectiveUser, remoteAddress) => {
    const real = mapUser(realUser);
    const effective = mapUser(effectiveUser);
    if (real.length === 0 || effective.length === 0 || remoteAddress === undefined) return false;
    const prefix = `hadoop.proxyuser.${real}.`;
    const allowedUsers = entries(configuration.get(prefix + 'users', ''));
    const allowedGroups = entries(configuration.get(prefix + 'groups', ''));
    if (allowedUsers.length === 0 && allowedGroups.length === 0) return false;
    if (!await hosts.includes(configuration.get(prefix + 'hosts', ''), remoteAddress)) return false;
    if (allowedUsers.includes('*') || allowedUsers.includes(effective) || allowedUsers.includes('~' + real)
      || allowedGroups.includes('*')) return true;
    if (allowedGroups.length === 0) return false;
    const memberships = await groups.getGroups(effective);
    return memberships.some((group) => allowedGroups.includes(group));
  };
}

/** Matches Hadoop machine lists, including names, addresses, and CIDR ranges. */
export class HadoopRpcHostList {
  readonly #cache = new Map<string, { readonly expires: number; readonly list: Promise<BlockList> }>();

  async includes(specification: string, address: string): Promise<boolean> {
    const remote = address.split('%', 1)[0]!;
    const family = isIP(remote);
    if (family === 0) return false;
    const values = entries(specification);
    if (values.includes('*')) return true;
    if (values.length === 0) return false;
    let cached = this.#cache.get(specification);
    if (cached === undefined || cached.expires <= Date.now()) {
      cached = { expires: Date.now() + 300_000, list: this.createList(values) };
      this.#cache.set(specification, cached);
    }
    const list = await cached.list;
    return list.check(remote, family === 4 ? 'ipv4' : 'ipv6');
  }

  private async createList(values: readonly string[]): Promise<BlockList> {
    const list = new BlockList();
    for (const value of values) {
      const separator = value.lastIndexOf('/');
      if (separator >= 0) {
        const network = value.slice(0, separator);
        const family = isIP(network);
        const bits = Number(value.slice(separator + 1));
        if (family === 0 || !/^\d+$/.test(value.slice(separator + 1))
          || !Number.isInteger(bits) || bits < 0 || bits > (family === 4 ? 32 : 128)) {
          throw new RangeError(`Invalid Hadoop host subnet: ${value}`);
        }
        list.addSubnet(network, bits, family === 4 ? 'ipv4' : 'ipv6');
      } else {
        const family = isIP(value);
        const addresses = family === 0
          ? await lookup(value, { all: true }).catch(() => [])
          : [{ address: value, family }];
        for (const item of addresses) {
          if (item.family === 4 || item.family === 6) list.addAddress(item.address, item.family === 4 ? 'ipv4' : 'ipv6');
        }
      }
    }
    return list;
  }
}

function entries(value: string): string[] {
  return value.split(',').map((entry) => entry.trim()).filter((entry) => entry.length > 0);
}

function shortUser(value: string): string {
  return value.split(/[\/@]/, 1)[0] ?? '';
}
