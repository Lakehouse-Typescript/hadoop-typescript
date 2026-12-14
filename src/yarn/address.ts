import { IOException } from '../common/io/index.js';

export interface YarnRpcAddress {
  readonly host: string;
  readonly port: number;
}

export function parseYarnRpcAddress(value: string): YarnRpcAddress {
  const address = value.trim();
  const bracketedIpv6 = /^\[([^\]]+)\]:(\d+)$/.exec(address);
  const lastColon = address.lastIndexOf(':');
  const host = bracketedIpv6?.[1] ?? (lastColon < 0 ? undefined : address.slice(0, lastColon));
  const rawPort = bracketedIpv6?.[2] ?? (lastColon < 0 ? undefined : address.slice(lastColon + 1));
  if (host === undefined || rawPort === undefined || host.length === 0 || !/^\d+$/.test(rawPort)) {
    throw new IOException(`Invalid YARN RPC address: ${value}`);
  }
  const port = Number(rawPort);
  if (!Number.isInteger(port) || port < 0 || port > 0xffff) {
    throw new IOException(`Invalid YARN RPC port: ${rawPort}`);
  }
  return { host, port };
}

export function parseYarnWebAddress(value: string): YarnRpcAddress {
  const address = value.trim();
  const bracketedIpv6 = /^\[([^\]]+)\](?::(\d+))?$/.exec(address);
  const lastColon = address.lastIndexOf(':');
  const host = bracketedIpv6?.[1]
    ?? (lastColon >= 0 && /^\d+$/.test(address.slice(lastColon + 1))
      ? address.slice(0, lastColon)
      : lastColon < 0 ? address : undefined);
  const rawPort = bracketedIpv6?.[2]
    ?? (lastColon >= 0 && /^\d+$/.test(address.slice(lastColon + 1))
      ? address.slice(lastColon + 1)
      : undefined);
  if (host === undefined || host.length === 0 || (bracketedIpv6 === null && host.includes(':'))) {
    throw new IOException(`Invalid YARN web address: ${value}`);
  }
  const port = rawPort === undefined ? 0 : Number(rawPort);
  if (!Number.isInteger(port) || port < 0 || port > 0xffff) {
    throw new IOException(`Invalid YARN web port: ${rawPort}`);
  }
  return { host, port };
}
