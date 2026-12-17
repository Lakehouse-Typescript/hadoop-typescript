import { lookup } from 'node:dns/promises';
import type { Configuration } from '../../common/config/configuration.js';
import type { HadoopRpcToken } from '../../common/ipc/index.js';
import { getHadoopCredentials } from '../../common/security/credentials.js';
import { decodeHdfsDelegationTokenIdentifier, encodeHdfsDelegationTokenUrl } from '../protocol/delegation-token.js';

interface NameNodeEndpoint {
  readonly host: string;
  readonly port: number;
}

/** Selects the HDFS token for a logical nameservice or its RPC endpoint. */
export async function getHdfsDelegationToken(
  endpoints: readonly NameNodeEndpoint[], nameservice: string | undefined, configuration: Configuration,
): Promise<HadoopRpcToken | undefined> {
  const credentials = await getHadoopCredentials();
  if (credentials === undefined) return undefined;
  const tokens = [...credentials.tokens.values()].filter((token) => token.kind === 'HDFS_DELEGATION_TOKEN');
  let selected = nameservice === undefined ? undefined : tokens.find((token) => token.service === 'ha-hdfs:' + nameservice);
  if (nameservice === undefined && selected === undefined) {
    const useIp = configuration.getBoolean('hadoop.security.token.service.use_ip', true);
    for (const endpoint of endpoints) {
      if (tokens.length === 0) break;
      let host = endpoint.host.toLowerCase();
      if (useIp) {
        try {
          host = await resolveTokenHost(endpoint.host);
        } catch {
          continue;
        }
      }
      selected = tokens.find((token) => token.service.toLowerCase() === host.toLowerCase() + ':' + endpoint.port);
      if (selected !== undefined) break;
    }
  }
  return selected === undefined ? undefined : {
    identifier: selected.identifier, password: selected.password,
    effectiveUser: decodeHdfsDelegationTokenIdentifier(selected.identifier).owner,
  };
}

/** Returns the canonical token service used by the HDFS filesystem. */
export async function getHdfsTokenService(
  endpoint: NameNodeEndpoint, nameservice: string | undefined, configuration: Configuration,
): Promise<string> {
  if (nameservice !== undefined) return `ha-hdfs:${nameservice}`;
  const host = configuration.getBoolean('hadoop.security.token.service.use_ip', true)
    ? await resolveTokenHost(endpoint.host) : endpoint.host.toLowerCase();
  return `${host}:${endpoint.port}`;
}

/** Selects and encodes a WebHDFS delegation token for its configured service. */
export async function getWebHdfsDelegationToken(
  endpoints: readonly { readonly baseUrl: string }[], scheme: 'webhdfs' | 'swebhdfs',
  nameservice: string | undefined, configuration: Configuration,
): Promise<{ readonly encoded: string; readonly owner: string } | undefined> {
  const credentials = await getHadoopCredentials();
  if (credentials === undefined) return undefined;
  const kind = scheme === 'swebhdfs' ? 'SWEBHDFS delegation' : 'WEBHDFS delegation';
  const tokens = [...credentials.tokens.values()].filter((token) => token.kind === kind);
  let selected = nameservice === undefined ? undefined : tokens.find((token) => token.service === `ha-${scheme}:${nameservice}`);
  if (nameservice === undefined && selected === undefined && tokens.length > 0) {
    const useIp = configuration.getBoolean('hadoop.security.token.service.use_ip', true);
    for (const endpoint of endpoints) {
      const url = new URL(endpoint.baseUrl);
      let host = url.hostname.replace(/^\[|\]$/g, '').toLowerCase();
      if (useIp) {
        try { host = await resolveTokenHost(host); }
        catch { continue; }
      }
      const port = url.port || (url.protocol === 'https:' ? '443' : '80');
      selected = tokens.find((token) => {
        const service = token.service.toLowerCase();
        return service === `${host}:${port}` || service === `[${host}]:${port}`;
      });
      if (selected !== undefined) break;
    }
  }
  if (selected === undefined) return undefined;
  return {
    encoded: encodeHdfsDelegationTokenUrl({ ...selected, identifier: Buffer.from(selected.identifier), password: Buffer.from(selected.password) }),
    owner: decodeHdfsDelegationTokenIdentifier(selected.identifier).owner,
  };
}

/** Returns the canonical token service used by the WebHDFS filesystem. */
export async function getWebHdfsTokenService(
  endpoint: { readonly baseUrl: string }, scheme: 'webhdfs' | 'swebhdfs',
  nameservice: string | undefined, configuration: Configuration,
): Promise<string> {
  if (nameservice !== undefined) return `ha-${scheme}:${nameservice}`;
  const url = new URL(endpoint.baseUrl);
  let host = url.hostname.replace(/^\[|\]$/g, '').toLowerCase();
  if (configuration.getBoolean('hadoop.security.token.service.use_ip', true)) {
    host = await resolveTokenHost(host);
  }
  return `${host}:${url.port || (url.protocol === 'https:' ? '443' : '80')}`;
}

async function resolveTokenHost(host: string): Promise<string> {
  const addresses = await lookup(host.replace(/^\[|\]$/g, ''), { all: true });
  const address = addresses.find((entry) => entry.family === 4) ?? addresses[0];
  if (address === undefined) throw new Error(`No address found for ${host}`);
  return address.address.toLowerCase();
}
