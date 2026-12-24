import { createServer as createHttpServer, type IncomingMessage, type Server as HttpServer, type ServerResponse } from 'node:http';
import { createServer as createHttpsServer, type Server as HttpsServer, type ServerOptions as HttpsOptions } from 'node:https';
import type { AddressInfo } from 'node:net';
import { hostname } from 'node:os';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import type { HdfsConfiguration } from '../../common/config/index.js';
import {
  AccessControlException, FileNotFoundException, IllegalArgumentException, UnsupportedOperationException,
} from '../../common/fs/errors.js';
import { formatAclEntry, parseAclSpec } from '../../common/fs/acl.js';
import { FsAction, FsPermission } from '../../common/fs/fs-permission.js';
import { Path } from '../../common/fs/path.js';
import type { FSDataInputStream } from '../../common/fs/streams.js';
import { XAttrNamespace, XAttrSetFlag, validateXAttrName, type XAttrName } from '../../common/fs/xattr.js';
import { RemoteRpcException, type HadoopRpcTokenResolver } from '../../common/ipc/index.js';
import { getHadoopRpcExceptionClassName } from '../../common/ipc/rpc-exception.js';
import type { HdfsFileSystem } from '../client/hdfs-file-system.js';
import {
  decodeHdfsDelegationTokenUrl, encodeHdfsDelegationTokenUrl, HDFS_DELEGATION_TOKEN_KIND,
  type HdfsDelegationToken,
} from '../protocol/delegation-token.js';
import { encodeHdfsFileEncryptionInfo } from '../protocol/file-encryption-info.js';
import { HdfsStorageType } from '../protocol/block-locations.js';
import { HDFS_QUOTA_DONT_SET } from '../protocol/quota-constants.js';
import { HdfsErasureCodingPolicyState } from '../protocol/erasure-coding-policy.js';
import { isRenameOption, type RenameOption } from '../protocol/rename.js';
import {
  HdfsWebHdfsAuthenticator, type HdfsWebHdfsAuthenticationOptions, type HdfsWebHdfsAuthenticationPolicy,
  type HdfsWebHdfsIdentity,
} from './webhdfs-authentication.js';
import { acceptRawRequestLines } from './webhdfs-request-line.js';
import {
  webHdfsContentSummary, webHdfsEcPolicy, webHdfsFileStatus, webHdfsJson, webHdfsQuota, webHdfsStoragePolicy,
} from './webhdfs-json.js';

export interface HdfsWebHdfsAddress {
  readonly host: string;
  readonly port: number;
}

function configuredAddress(configuration: HdfsConfiguration, scheme: 'http' | 'https', defaultPort: number): HdfsWebHdfsAddress {
  const value = configuration.getTrimmed(`dfs.namenode.${scheme}-address`, `0.0.0.0:${defaultPort}`);
  const match = /^(?:\[([^\]]+)\]|([^:]+))(?::(\d+))?$/.exec(value);
  if (match === null) throw new RangeError(`Invalid HDFS ${scheme} address: ${value}`);
  const bindHost = configuration.getTrimmed(`dfs.namenode.${scheme}-bind-host`, '');
  return { host: bindHost || match[1] || match[2]!, port: match[3] === undefined ? defaultPort : Number(match[3]) };
}

function validateAddress(address: HdfsWebHdfsAddress): HdfsWebHdfsAddress {
  if (address.host.length === 0 || !Number.isInteger(address.port) || address.port < 0 || address.port > 65535) {
    throw new RangeError(`Invalid WebHDFS listener address: ${address.host}:${address.port}`);
  }
  return { host: address.host.replace(/^\[|\]$/g, ''), port: address.port };
}

function listen(server: WebServer, address: HdfsWebHdfsAddress): Promise<void> {
  return new Promise((resolve, reject) => {
    const failed = (error: Error): void => { server.off('listening', ready); reject(error); };
    const ready = (): void => {
      server.off('error', failed);
      server.on('error', (error: Error) => console.warn('WebHDFS listener failed', error));
      resolve();
    };
    server.once('error', failed);
    server.once('listening', ready);
    server.listen(address.port, address.host);
  });
}

function close(server: WebServer | undefined): Promise<void> {
  if (server === undefined || !server.listening) return Promise.resolve();
  return new Promise((resolve, reject) => {
    server.close((error) => error ? reject(error) : resolve());
    server.closeAllConnections();
  });
}

async function* readStream(input: FSDataInputStream, length: bigint): AsyncGenerator<Buffer> {
  let remaining = length;
  while (remaining !== 0n) {
    const size = remaining < 0n || remaining > 64n * 1024n ? 64 * 1024 : Number(remaining);
    const buffer = Buffer.allocUnsafe(size);
    const count = await input.read(buffer);
    if (count < 0) return;
    if (count === 0) throw new Error('WebHDFS input stream made no progress');
    if (remaining > 0n) remaining -= BigInt(count);
    yield buffer.subarray(0, count);
  }
}

function sendJson(response: ServerResponse, value: unknown, status = 200): void {
  const body = webHdfsJson(value);
  response.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': Buffer.byteLength(body) });
  response.end(body);
}

function decodeWebHdfsServiceToken(value: string): HdfsDelegationToken {
  const token = decodeHdfsDelegationTokenUrl(value);
  return token.kind === 'WEBHDFS delegation' || token.kind === 'SWEBHDFS delegation'
    ? { ...token, kind: HDFS_DELEGATION_TOKEN_KIND } : token;
}

function sendError(response: ServerResponse, error: unknown): void {
  if (response.headersSent || response.destroyed) {
    response.destroy(error instanceof Error ? error : undefined);
    return;
  }
  const javaClassName = error instanceof RemoteRpcException && /^(?:java|javax|org)\./.test(error.remoteClassName)
    ? error.remoteClassName : getHadoopRpcExceptionClassName(error);
  const name = javaClassName.slice(javaClassName.lastIndexOf('.') + 1);
  const status = name === 'AccessControlException' ? 403 : name === 'FileNotFoundException' ? 404
    : name === 'IllegalArgumentException' ? 400 : 500;
  sendJson(response, { RemoteException: {
    exception: name, javaClassName, message: error instanceof RemoteRpcException ? error.remoteMessage
      : error instanceof Error ? error.message : String(error),
  } }, status);
}

function requiredParam(params: URLSearchParams, name: string): string {
  const value = params.get(name);
  if (value === null || value.length === 0) throw new IllegalArgumentException(`Missing WebHDFS parameter: ${name}`);
  return value;
}

function booleanParam(params: URLSearchParams, name: string, defaultValue: boolean): boolean {
  const value = params.get(name);
  if (value === null) return defaultValue;
  if (value.toLowerCase() === 'true') return true;
  if (value.toLowerCase() === 'false') return false;
  throw new IllegalArgumentException(`Invalid WebHDFS ${name}: ${value}`);
}

function longParam(params: URLSearchParams, name: string, defaultValue?: bigint): bigint {
  const value = params.get(name);
  if (value === null) {
    if (defaultValue !== undefined) return defaultValue;
    throw new IllegalArgumentException(`Missing WebHDFS parameter: ${name}`);
  }
  if (!/^-?\d+$/.test(value)) throw new IllegalArgumentException(`Invalid WebHDFS ${name}: ${value}`);
  const result = BigInt(value);
  if (result < -0x8000_0000_0000_0000n || result > 0x7fff_ffff_ffff_ffffn) {
    throw new IllegalArgumentException(`WebHDFS ${name} is out of range`);
  }
  return result;
}

function positiveLongParam(params: URLSearchParams, name: string, defaultValue: bigint): bigint {
  const value = longParam(params, name, defaultValue);
  if (value <= 0n) throw new IllegalArgumentException(`WebHDFS ${name} must be positive`);
  return value;
}

function integerParam(params: URLSearchParams, name: string, defaultValue: number, minimum: number, maximum: number): number {
  const value = longParam(params, name, BigInt(defaultValue));
  if (value < BigInt(minimum) || value > BigInt(maximum)) throw new IllegalArgumentException(`Invalid WebHDFS ${name}: ${value}`);
  return Number(value);
}

function parseXAttrName(value: string): XAttrName {
  const separator = value.indexOf('.');
  const namespace = value.slice(0, separator).toLowerCase() as XAttrNamespace;
  if (separator < 1 || !Object.values(XAttrNamespace).includes(namespace)) {
    throw new IllegalArgumentException(`Invalid XAttr name: ${value}`);
  }
  return validateXAttrName({ namespace, name: value.slice(separator + 1) });
}

function formatXAttrName(name: XAttrName): string { return `${name.namespace}.${name.name}`; }

function decodeXAttrValue(value: string): Buffer {
  if (/^0x/i.test(value)) {
    if (!/^0x(?:[\da-f]{2})*$/i.test(value)) throw new IllegalArgumentException('Invalid hexadecimal XAttr value');
    return Buffer.from(value.slice(2), 'hex');
  }
  if (/^0s/i.test(value)) {
    const encoded = value.slice(2);
    const bytes = Buffer.from(encoded, 'base64');
    if (bytes.toString('base64').replace(/=+$/, '') !== encoded.replace(/=+$/, '')) {
      throw new IllegalArgumentException('Invalid base64 XAttr value');
    }
    return bytes;
  }
  if (value.length >= 2 && value.startsWith('"') && value.endsWith('"')) return Buffer.from(value.slice(1, -1), 'utf8');
  return Buffer.from(value, 'utf8');
}

function encodeXAttrValue(value: Buffer, encoding: string): string {
  if (encoding === 'hex') return '0x' + value.toString('hex');
  if (encoding === 'base64') return '0s' + value.toString('base64');
  return `"${value.toString('utf8')}"`;
}

export interface HdfsWebHdfsServerOptions extends HdfsWebHdfsAuthenticationOptions {
  readonly httpAddress?: HdfsWebHdfsAddress;
  readonly httpsAddress?: HdfsWebHdfsAddress;
  readonly tls?: HttpsOptions;
  readonly advertisedHost?: string;
}

export interface HdfsWebHdfsAddresses {
  readonly http?: AddressInfo;
  readonly https?: AddressInfo;
}

type WebServer = HttpServer | HttpsServer;
type CreateFileSystem = (
  identity: HdfsWebHdfsIdentity, remoteAddress: string | undefined, readEncryptedDataAsIs: boolean,
) => HdfsFileSystem;

const methods: Readonly<Record<string, string>> = Object.freeze({
  GETFILESTATUS: 'GET', GETFILELINKSTATUS: 'GET', LISTSTATUS: 'GET', LISTSTATUS_BATCH: 'GET',
  OPEN: 'GET', GETFILECHECKSUM: 'GET', GETHOMEDIRECTORY: 'GET', GETTRASHROOT: 'GET', GETTRASHROOTS: 'GET',
  GETSTATUS: 'GET', GETSERVERDEFAULTS: 'GET', GETCONTENTSUMMARY: 'GET', GETQUOTAUSAGE: 'GET',
  GETFILEBLOCKLOCATIONS: 'GET', GETLINKTARGET: 'GET', GETACLSTATUS: 'GET', GETXATTRS: 'GET', LISTXATTRS: 'GET',
  CHECKACCESS: 'GET', GETSTORAGEPOLICY: 'GET', GETALLSTORAGEPOLICY: 'GET', GETECPOLICY: 'GET',
  GETECPOLICIES: 'GET', GETECCODECS: 'GET', GETSNAPSHOTLIST: 'GET', GETSNAPSHOTTABLEDIRECTORYLIST: 'GET',
  GETSNAPSHOTDIFF: 'GET', GETSNAPSHOTDIFFLISTING: 'GET', GETDELEGATIONTOKEN: 'GET',
  CREATE: 'PUT', MKDIRS: 'PUT', CREATESYMLINK: 'PUT', RENAME: 'PUT', SETREPLICATION: 'PUT', SETOWNER: 'PUT',
  SETPERMISSION: 'PUT', SETTIMES: 'PUT', MODIFYACLENTRIES: 'PUT', REMOVEACLENTRIES: 'PUT',
  REMOVEDEFAULTACL: 'PUT', REMOVEACL: 'PUT', SETACL: 'PUT', SETXATTR: 'PUT', REMOVEXATTR: 'PUT',
  ALLOWSNAPSHOT: 'PUT', DISALLOWSNAPSHOT: 'PUT', CREATESNAPSHOT: 'PUT', RENAMESNAPSHOT: 'PUT',
  SETSTORAGEPOLICY: 'PUT', SATISFYSTORAGEPOLICY: 'PUT', SETECPOLICY: 'PUT', ENABLEECPOLICY: 'PUT', DISABLEECPOLICY: 'PUT',
  SETQUOTA: 'PUT', SETQUOTABYSTORAGETYPE: 'PUT', RENEWDELEGATIONTOKEN: 'PUT', CANCELDELEGATIONTOKEN: 'PUT',
  APPEND: 'POST', CONCAT: 'POST', TRUNCATE: 'POST', UNSETSTORAGEPOLICY: 'POST', UNSETECPOLICY: 'POST',
  DELETE: 'DELETE', DELETESNAPSHOT: 'DELETE',
});

/** An upload can take any time, so only TCP keep-alive ends the ones whose client is gone. Headers still have a limit. */
const uploadServerOptions = {
  requestTimeout: 0, headersTimeout: 60_000, keepAlive: true, keepAliveInitialDelay: 60_000,
} as const;

/** Serves the WebHDFS REST API over HTTP and HTTPS. */
export class HdfsWebHdfsServer {
  readonly #configuration: HdfsConfiguration;
  readonly #auth: HdfsWebHdfsAuthenticator;
  readonly #createFileSystem: CreateFileSystem;
  readonly #http: WebServer | undefined;
  readonly #https: WebServer | undefined;
  readonly #httpAddress: HdfsWebHdfsAddress | undefined;
  readonly #httpsAddress: HdfsWebHdfsAddress | undefined;
  readonly #advertisedHost: string | undefined;
  readonly #requests = new Set<Promise<void>>();

  constructor(
    configuration: HdfsConfiguration, policy: HdfsWebHdfsAuthenticationPolicy, tokenResolver: HadoopRpcTokenResolver,
    createFileSystem: CreateFileSystem, options: HdfsWebHdfsServerOptions,
  ) {
    this.#configuration = configuration;
    this.#createFileSystem = createFileSystem;
    if (!configuration.getBoolean('dfs.webhdfs.enabled', true)) {
      throw new RangeError('WebHDFS is disabled by dfs.webhdfs.enabled');
    }
    const policyName = configuration.getTrimmed('dfs.http.policy', 'HTTP_ONLY').toUpperCase();
    if (!['HTTP_ONLY', 'HTTPS_ONLY', 'HTTP_AND_HTTPS'].includes(policyName)) {
      throw new RangeError(`Invalid HDFS HTTP policy: ${policyName}`);
    }
    this.#httpAddress = policyName === 'HTTPS_ONLY' ? undefined : validateAddress(
      options.httpAddress ?? configuredAddress(configuration, 'http', 9870),
    );
    this.#httpsAddress = policyName === 'HTTP_ONLY' ? undefined : validateAddress(
      options.httpsAddress ?? configuredAddress(configuration, 'https', 9871),
    );
    if (this.#httpsAddress !== undefined && options.tls === undefined) {
      throw new RangeError('WebHDFS HTTPS requires TLS server options');
    }
    this.#advertisedHost = options.advertisedHost;
    const authHost = options.advertisedHost ?? this.#httpAddress?.host ?? this.#httpsAddress?.host ?? hostname();
    this.#auth = new HdfsWebHdfsAuthenticator(configuration, policy, tokenResolver, authHost, options);
    const listener = (request: IncomingMessage, response: ServerResponse): void => {
      const work = this.handle(request, response).catch((error: unknown) => sendError(response, error))
        .finally(() => this.#requests.delete(work));
      this.#requests.add(work);
      void work.catch(() => response.destroy());
    };
    this.#http = this.#httpAddress === undefined ? undefined : createHttpServer(uploadServerOptions, listener);
    this.#https = this.#httpsAddress === undefined ? undefined
      : createHttpsServer({ ...uploadServerOptions, ...options.tls }, listener);
    if (this.#http !== undefined) acceptRawRequestLines(this.#http, 'connection');
    if (this.#https !== undefined) acceptRawRequestLines(this.#https, 'secureConnection');
  }

  async listen(): Promise<void> {
    const listeners = [
      ...(this.#http === undefined || this.#httpAddress === undefined ? [] : [listen(this.#http, this.#httpAddress)]),
      ...(this.#https === undefined || this.#httpsAddress === undefined ? [] : [listen(this.#https, this.#httpsAddress)]),
    ];
    const results = await Promise.allSettled(listeners);
    const failure = results.find((result): result is PromiseRejectedResult => result.status === 'rejected');
    if (failure !== undefined) {
      await this.close();
      throw failure.reason;
    }
  }

  getAddresses(): HdfsWebHdfsAddresses {
    const http = this.#http?.address();
    const https = this.#https?.address();
    return {
      ...(http === null || http === undefined || typeof http === 'string' ? {} : { http }),
      ...(https === null || https === undefined || typeof https === 'string' ? {} : { https }),
    };
  }

  async close(): Promise<void> {
    await Promise.all([this.#http, this.#https].map((server) => close(server)));
    await Promise.allSettled(this.#requests);
  }

  private async handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    const raw = request.url ?? '';
    if (!raw.startsWith('/webhdfs/v1') || raw.startsWith('//')) {
      response.writeHead(404).end();
      return;
    }
    const separator = raw.indexOf('?');
    const rawPath = separator < 0 ? raw : raw.slice(0, separator);
    const prefix = '/webhdfs/v1';
    if (rawPath.length > prefix.length && rawPath[prefix.length] !== '/') {
      response.writeHead(404).end();
      return;
    }
    let pathName: string;
    try { pathName = decodeURIComponent(rawPath.slice(prefix.length) || '/'); }
    catch { throw new IllegalArgumentException('Invalid WebHDFS path encoding'); }
    if (!pathName.startsWith('/') || pathName.includes('\0') || pathName.split('/').some((part) => part === '.' || part === '..')) {
      throw new IllegalArgumentException('Invalid WebHDFS path');
    }
    const url = new URL(raw, 'http://localhost');
    const operation = (url.searchParams.get('op') ?? '').toUpperCase();
    const secureTransport = 'encrypted' in request.socket && request.socket.encrypted === true;
    const identity = await this.#auth.authenticate(request, response, url, operation, secureTransport);
    if (identity === undefined) return;
    if (request.method === 'OPTIONS') { response.writeHead(200).end(); return; }
    const expectedMethod = methods[operation];
    if (expectedMethod === undefined) throw new UnsupportedOperationException(`WebHDFS operation ${operation || '(missing)'} is not supported`);
    if (request.method !== expectedMethod) {
      response.writeHead(405, { Allow: expectedMethod }).end();
      return;
    }
    this.checkCsrf(request);
    const path = new Path(null, null, pathName);
    const remote = request.socket.remoteAddress?.replace(/^::ffff:(\d+\.\d+\.\d+\.\d+)$/i, '$1');
    const readEncryptedDataAsIs = operation === 'OPEN' && url.searchParams.get('__data') === '1'
      && url.searchParams.get('__raw') === '1';
    const fileSystem = this.#createFileSystem(identity, remote, readEncryptedDataAsIs);
    try {
      if (['OPEN', 'CREATE', 'APPEND', 'GETFILECHECKSUM'].includes(operation)) {
        if (url.searchParams.get('__data') !== '1') {
          const status = operation === 'CREATE' ? undefined : await fileSystem.getFileStatus(path);
          const location = new URL(this.dataLocation(request, raw, secureTransport));
          const acceptEncryptionZones = request.headers['x-hadoop-accept-ez'];
          if (operation === 'OPEN' && status?.isEncrypted()
            && typeof acceptEncryptionZones === 'string' && acceptEncryptionZones.toLowerCase() === 'true') {
            const info = await fileSystem.getFileEncryptionInfo(path);
            if (info === undefined) throw new Error('HDFS returned no file encryption metadata');
            location.searchParams.set('__raw', '1');
            response.setHeader('X-Hadoop-feInfo', encodeHdfsFileEncryptionInfo(info).toString('base64'));
          }
          if (this.#auth.isSecure && !location.searchParams.has('delegation')) {
            const token = await fileSystem.getDelegationToken(identity.shortUserName);
            if (token === undefined) throw new Error('HDFS delegation tokens are unavailable');
            location.searchParams.set('delegation', encodeHdfsDelegationTokenUrl({
              ...token, kind: secureTransport ? 'SWEBHDFS delegation' : 'WEBHDFS delegation', service: location.host,
            }));
          }
          request.resume();
          if (booleanParam(url.searchParams, 'noredirect', false)) sendJson(response, { Location: location.toString() });
          else response.writeHead(307, { Location: location.toString(), 'Content-Type': 'application/octet-stream' }).end();
          return;
        }
        if (operation === 'OPEN') {
          const input = await fileSystem.open(path);
          try {
            const offset = longParam(url.searchParams, 'offset', 0n);
            const length = longParam(url.searchParams, 'length', -1n);
            if (offset < 0n || length < -1n) throw new IllegalArgumentException('Invalid WebHDFS read range');
            input.seek(offset);
            response.writeHead(200, { 'Content-Type': 'application/octet-stream' });
            await pipeline(Readable.from(readStream(input, length)), response);
          } finally { await input.close(); }
          return;
        }
        if (operation === 'GETFILECHECKSUM') {
          const checksum = await fileSystem.getFileChecksum(path);
          sendJson(response, { FileChecksum: checksum === undefined ? null : {
            algorithm: checksum.getAlgorithmName(), length: checksum.getLength(), bytes: checksum.getBytes().toString('hex'),
          } });
          return;
        }
        const output = operation === 'CREATE' ? await fileSystem.create(path, {
          overwrite: booleanParam(url.searchParams, 'overwrite', false),
          createParent: booleanParam(url.searchParams, 'createparent', true),
          permission: this.permission(url.searchParams, false),
          replication: integerParam(url.searchParams, 'replication', fileSystem.getDefaultReplication(path), 1, 0x7fff),
          blockSize: positiveLongParam(url.searchParams, 'blocksize', fileSystem.getDefaultBlockSize(path)),
        }) : await fileSystem.append(path);
        try {
          for await (const chunk of request) await output.write(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array));
          await output.close();
        } catch (error) {
          // Like Hadoop, close the file with the data that arrived, so that its lease does not block a new upload.
          await output.close().catch(() => undefined);
          throw error;
        }
        if (operation === 'CREATE') {
          response.writeHead(201, { Location: `hdfs:${path.toUri().getRawPath()}` }).end();
        } else response.writeHead(200).end();
        return;
      }
      request.resume();
      await this.metadata(request, response, operation, path, url.searchParams, fileSystem, identity, secureTransport);
    } finally { await fileSystem.close(); }
  }

  private dataLocation(request: IncomingMessage, raw: string, secure: boolean): string {
    const scheme = secure ? 'https' : 'http';
    const address = secure ? this.#https?.address() : this.#http?.address();
    const configured = secure ? this.#httpsAddress : this.#httpAddress;
    if (address === null || address === undefined || typeof address === 'string' || configured === undefined) {
      throw new Error('WebHDFS listener is not available');
    }
    const boundHost = configured.host === '0.0.0.0' || configured.host === '::'
      ? request.socket.localAddress?.replace(/^::ffff:(\d+\.\d+\.\d+\.\d+)$/i, '$1') : configured.host;
    const host = this.#advertisedHost ?? boundHost;
    if (host === undefined || !/^(?:\[[0-9a-fA-F:.]+\]|[0-9a-fA-F:.]+|[A-Za-z0-9._-]+)$/.test(host)) {
      throw new IllegalArgumentException('Invalid WebHDFS advertised host');
    }
    const authority = `${host.includes(':') && !host.startsWith('[') ? `[${host}]` : host}:${address.port}`;
    const location = new URL(raw, `${scheme}://${authority}`);
    location.searchParams.delete('noredirect');
    location.searchParams.delete('__raw');
    location.searchParams.set('__data', '1');
    return location.toString();
  }

  private permission(params: URLSearchParams, directory: boolean): FsPermission {
    const masked = params.get('permission');
    const unmasked = params.get('unmaskedpermission');
    const defaultPermission = (directory ? FsPermission.getDirDefault() : FsPermission.getFileDefault())
      .applyUMask(FsPermission.getUMask(this.#configuration));
    return new FsPermission(masked ?? defaultPermission.toShort(), unmasked ?? undefined);
  }

  private checkCsrf(request: IncomingMessage): void {
    if (!this.#configuration.getBoolean('dfs.webhdfs.rest-csrf.enabled', false)) return;
    const ignored = this.#configuration.getTrimmed('dfs.webhdfs.rest-csrf.methods-to-ignore', 'GET,OPTIONS,HEAD,TRACE')
      .split(',').map((entry) => entry.trim().toUpperCase());
    if (ignored.includes(request.method ?? '')) return;
    const agents = this.#configuration.getTrimmed('dfs.webhdfs.rest-csrf.browser-useragents-regex', '^Mozilla.*,^Opera.*')
      .split(',').filter(Boolean).map((entry) => new RegExp(entry));
    if (!agents.some((pattern) => pattern.test(request.headers['user-agent'] ?? ''))) return;
    const header = this.#configuration.getTrimmed('dfs.webhdfs.rest-csrf.custom-header', 'X-XSRF-HEADER').toLowerCase();
    if (request.headers[header] === undefined) throw new AccessControlException('WebHDFS CSRF header is required');
  }

  private async metadata(
    request: IncomingMessage, response: ServerResponse, operation: string, path: Path,
    params: URLSearchParams, fileSystem: HdfsFileSystem, identity: HdfsWebHdfsIdentity, secure: boolean,
  ): Promise<void> {
    const json = (value: unknown): void => sendJson(response, value);
    const empty = (): void => { response.writeHead(200).end(); };
    const bool = (value: boolean): void => json({ boolean: value });
    const required = (name: string): string => requiredParam(params, name);
    switch (operation) {
      case 'GETFILESTATUS':
      case 'GETFILELINKSTATUS': {
        const status = operation === 'GETFILESTATUS'
          ? await fileSystem.getFileStatus(path) : await fileSystem.getFileLinkStatus(path);
        json({ FileStatus: webHdfsFileStatus(status) });
        return;
      }
      case 'LISTSTATUS': {
        const statuses = await fileSystem.listStatus(path);
        const entries = statuses.map((status) => webHdfsFileStatus(status,
          status.getPath().toUri().path === path.toUri().path ? '' : status.getPath().getName()));
        json({ FileStatuses: { FileStatus: entries } });
        return;
      }
      case 'LISTSTATUS_BATCH': {
        const listing = await fileSystem.getDirectoryListing(path, Buffer.from(params.get('startafter') ?? '', 'utf8'));
        const entries = listing.partialListing.map((status) => webHdfsFileStatus(status,
          listing.lastName.length === 0 ? '' : status.getPath().getName()));
        json({ DirectoryListing: { partialListing: { FileStatuses: { FileStatus: entries } }, remainingEntries: listing.remainingEntries } });
        return;
      }
      case 'GETHOMEDIRECTORY': json({ Path: fileSystem.getHomeDirectory().toUri().path }); return;
      case 'GETTRASHROOT': json({ Path: (await fileSystem.getTrashRoot(path)).toUri().path }); return;
      case 'GETTRASHROOTS':
        json({ Paths: (await fileSystem.getTrashRoots(booleanParam(params, 'allusers', false))).map((status) => ({
          path: status.getPath().toUri().path, length: status.getLen(), isdir: status.isDirectory(),
          block_replication: status.getReplication(), blocksize: status.getBlockSize(),
          modification_time: status.getModificationTime(), access_time: status.getAccessTime(),
          permission: status.getPermission().toShort().toString(8).padStart(3, '0'),
          owner: status.getOwner(), group: status.getGroup(),
          ...(status.isSymlink() ? { symlink: status.getSymlink().toString() } : {}),
        })) });
        return;
      case 'GETSTATUS': {
        const status = await fileSystem.getStatus(path);
        json({ FsStatus: { capacity: status.getCapacity(), used: status.getUsed(), remaining: status.getRemaining() } });
        return;
      }
      case 'GETSERVERDEFAULTS': {
        const defaults = await fileSystem.getServerDefaults();
        json({ FsServerDefaults: { ...defaults, defaultStoragePolicyId: defaults.policyId } });
        return;
      }
      case 'GETCONTENTSUMMARY': json({ ContentSummary: webHdfsContentSummary(await fileSystem.getContentSummary(path)) }); return;
      case 'GETQUOTAUSAGE': {
        const usage = await fileSystem.getQuotaUsage(path);
        json({ QuotaUsage: { ...webHdfsQuota(usage), fileAndDirectoryCount: usage.getFileAndDirectoryCount() } });
        return;
      }
      case 'GETFILEBLOCKLOCATIONS': {
        const blocks = await fileSystem.getFileBlockLocations(path, longParam(params, 'offset', 0n),
          longParam(params, 'length', 0x7fff_ffff_ffff_ffffn));
        json({ BlockLocations: { BlockLocation: blocks.map((block) => ({
          ...block, corrupt: block.corrupt ?? false, names: block.names ?? [], cachedHosts: block.cachedHosts ?? [],
          topologyPaths: block.topologyPaths ?? [], storageTypes: block.storageTypes ?? [], storageIds: block.storageIds ?? [],
        })) } });
        return;
      }
      case 'GETLINKTARGET': json({ Path: (await fileSystem.getLinkTarget(path)).toString() }); return;
      case 'MKDIRS': bool(await fileSystem.mkdirs(path, this.permission(params, true))); return;
      case 'CREATESYMLINK':
        await fileSystem.createSymlink(new Path(required('destination')), path, booleanParam(params, 'createparent', false));
        empty(); return;
      case 'RENAME': {
        const destination = new Path(required('destination'));
        const rawOptions = params.get('renameoptions');
        if (rawOptions === null || rawOptions.length === 0) bool(await fileSystem.rename(path, destination));
        else {
          const options: RenameOption[] = rawOptions.split(',').map((option) => {
            if (!isRenameOption(option)) throw new IllegalArgumentException(`Invalid rename option: ${option}`);
            return option;
          });
          await fileSystem.rename(path, destination, options); empty();
        }
        return;
      }
      case 'DELETE': bool(await fileSystem.delete(path, booleanParam(params, 'recursive', false))); return;
      case 'TRUNCATE': bool(await fileSystem.truncate(path, longParam(params, 'newlength'))); return;
      case 'CONCAT': {
        const sources = required('sources').split(',').map((source) => new Path(null, null, source));
        await fileSystem.concat(path, sources); empty(); return;
      }
      case 'SETREPLICATION': bool(await fileSystem.setReplication(path,
        integerParam(params, 'replication', fileSystem.getDefaultReplication(path), 1, 0x7fff))); return;
      case 'SETOWNER':
        await fileSystem.setOwner(path, params.get('owner') ?? undefined, params.get('group') ?? undefined);
        empty(); return;
      case 'SETPERMISSION':
        await fileSystem.setPermission(path, new FsPermission(required('permission'))); empty(); return;
      case 'SETTIMES':
        await fileSystem.setTimes(path, longParam(params, 'modificationtime', -1n), longParam(params, 'accesstime', -1n));
        empty(); return;
      case 'CHECKACCESS': {
        const action = required('fsaction');
        if (!/^[r-][w-][x-]$/.test(action)) throw new IllegalArgumentException('Invalid filesystem action');
        const value = (action[0] === 'r' ? 4 : 0) | (action[1] === 'w' ? 2 : 0) | (action[2] === 'x' ? 1 : 0);
        await fileSystem.access(path, value as FsAction); empty(); return;
      }
      case 'GETACLSTATUS': {
        const status = await fileSystem.getAclStatus(path);
        json({ AclStatus: { ...status, entries: status.entries.map(formatAclEntry),
          ...(status.permission === undefined ? {} : { permission: status.permission.toString(8).padStart(3, '0') }) } });
        return;
      }
      case 'MODIFYACLENTRIES': await fileSystem.modifyAclEntries(path, parseAclSpec(required('aclspec'))); empty(); return;
      case 'REMOVEACLENTRIES': await fileSystem.removeAclEntries(path, parseAclSpec(required('aclspec'), false)); empty(); return;
      case 'REMOVEDEFAULTACL': await fileSystem.removeDefaultAcl(path); empty(); return;
      case 'REMOVEACL': await fileSystem.removeAcl(path); empty(); return;
      case 'SETACL': await fileSystem.setAcl(path, parseAclSpec(required('aclspec'))); empty(); return;
      case 'SETXATTR': {
        const name = parseXAttrName(required('xattr.name'));
        const value = params.get('xattr.value');
        const flags = (params.get('flag') ?? 'CREATE,REPLACE').split(',').map((flag) => {
          if (flag.toUpperCase() === 'CREATE') return XAttrSetFlag.CREATE;
          if (flag.toUpperCase() === 'REPLACE') return XAttrSetFlag.REPLACE;
          throw new IllegalArgumentException(`Invalid XAttr flag: ${flag}`);
        });
        await fileSystem.setXAttr(path, { ...name, ...(value === null ? {} : { value: decodeXAttrValue(value) }) }, flags);
        empty(); return;
      }
      case 'GETXATTRS': {
        const names = params.getAll('xattr.name').map(parseXAttrName);
        const encoding = (params.get('encoding') || 'text').toLowerCase();
        if (!['hex', 'base64', 'text'].includes(encoding)) throw new IllegalArgumentException('Invalid XAttr encoding');
        const attrs = await fileSystem.getXAttrs(path, names.length === 0 ? undefined : names);
        json({ XAttrs: attrs.map((attr) => ({ name: formatXAttrName(attr),
          value: attr.value === undefined ? null : encodeXAttrValue(attr.value, encoding) })) });
        return;
      }
      case 'LISTXATTRS':
        json({ XAttrNames: JSON.stringify((await fileSystem.listXAttrs(path)).map(formatXAttrName)) }); return;
      case 'REMOVEXATTR': await fileSystem.removeXAttr(path, parseXAttrName(required('xattr.name'))); empty(); return;
      case 'GETSTORAGEPOLICY': json({ BlockStoragePolicy: webHdfsStoragePolicy(await fileSystem.getStoragePolicy(path)) }); return;
      case 'GETALLSTORAGEPOLICY':
        json({ BlockStoragePolicies: { BlockStoragePolicy: (await fileSystem.getAllStoragePolicies()).map(webHdfsStoragePolicy) } }); return;
      case 'SETSTORAGEPOLICY': await fileSystem.setStoragePolicy(path, required('storagepolicy')); empty(); return;
      case 'UNSETSTORAGEPOLICY': await fileSystem.unsetStoragePolicy(path); empty(); return;
      case 'SATISFYSTORAGEPOLICY': await fileSystem.satisfyStoragePolicy(path); empty(); return;
      case 'GETECPOLICY': {
        const policy = await fileSystem.getErasureCodingPolicy(path);
        json(policy === undefined ? null : webHdfsEcPolicy(policy)); return;
      }
      case 'GETECPOLICIES':
        json({ ErasureCodingPolicies: { ErasureCodingPolicyInfo: (await fileSystem.getAllErasureCodingPolicies()).map((policy) => ({
          policy: webHdfsEcPolicy(policy), state: HdfsErasureCodingPolicyState[policy.state],
        })) } }); return;
      case 'GETECCODECS': json({ ErasureCodingCodecs: await fileSystem.getAllErasureCodingCodecs() }); return;
      case 'SETECPOLICY': await fileSystem.setErasureCodingPolicy(path, params.get('ecpolicy') ?? undefined); empty(); return;
      case 'UNSETECPOLICY': await fileSystem.unsetErasureCodingPolicy(path); empty(); return;
      case 'ENABLEECPOLICY': await fileSystem.enableErasureCodingPolicy(required('ecpolicy')); empty(); return;
      case 'DISABLEECPOLICY': await fileSystem.disableErasureCodingPolicy(required('ecpolicy')); empty(); return;
      case 'SETQUOTA':
        await fileSystem.setQuota(path, longParam(params, 'namespacequota', HDFS_QUOTA_DONT_SET),
          longParam(params, 'storagespacequota', HDFS_QUOTA_DONT_SET)); empty(); return;
      case 'SETQUOTABYSTORAGETYPE': {
        const name = required('storagetype').toUpperCase();
        const type = Object.entries(HdfsStorageType).find(([key, value]) => key === name && typeof value === 'number')?.[1];
        if (type === undefined) throw new IllegalArgumentException(`Invalid storage type: ${name}`);
        await fileSystem.setQuota(path, HDFS_QUOTA_DONT_SET, longParam(params, 'storagespacequota'), type as HdfsStorageType);
        empty(); return;
      }
      case 'ALLOWSNAPSHOT': await fileSystem.allowSnapshot(path); empty(); return;
      case 'DISALLOWSNAPSHOT': await fileSystem.disallowSnapshot(path); empty(); return;
      case 'CREATESNAPSHOT': json({ Path: (await fileSystem.createSnapshot(path, params.get('snapshotname') ?? undefined)).toUri().path }); return;
      case 'RENAMESNAPSHOT': await fileSystem.renameSnapshot(path, required('oldsnapshotname'), required('snapshotname')); empty(); return;
      case 'DELETESNAPSHOT': await fileSystem.deleteSnapshot(path, required('snapshotname')); empty(); return;
      case 'GETSNAPSHOTLIST':
        json({ SnapshotList: (await fileSystem.getSnapshotListing(path)).map((entry) => ({
          snapshotID: entry.snapshotId, deletionStatus: entry.isDeleted ? 'DELETED' : 'ACTIVE',
          fullPath: new Path(new Path(entry.parentPath, '.snapshot'), entry.status.getPath().getName()).toUri().path,
          dirStatus: webHdfsFileStatus(entry.status, entry.status.getPath().getName()),
        })) }); return;
      case 'GETSNAPSHOTTABLEDIRECTORYLIST':
        json({ SnapshottableDirectoryList: (await fileSystem.getSnapshottableDirectoryListing()).map((entry) => ({
          snapshotQuota: entry.snapshotQuota, snapshotNumber: entry.snapshotNumber, parentFullPath: entry.parentPath.toUri().path,
          dirStatus: webHdfsFileStatus(entry.status, entry.status.getPath().getName()),
        })) }); return;
      case 'GETSNAPSHOTDIFF': {
        const report = await fileSystem.getSnapshotDiffReport(path, params.get('oldsnapshotname') ?? '', params.get('snapshotname') ?? '');
        json({ SnapshotDiffReport: { snapshotRoot: report.snapshotRoot, fromSnapshot: report.fromSnapshot, toSnapshot: report.toSnapshot,
          diffList: report.entries.map((entry) => ({ type: entry.type, sourcePath: entry.sourcePath.toString('utf8'),
            ...(entry.targetPath === undefined ? {} : { targetPath: entry.targetPath.toString('utf8') }) })) } }); return;
      }
      case 'GETSNAPSHOTDIFFLISTING': {
        const listing = await fileSystem.getSnapshotDiffReportListing(path, params.get('oldsnapshotname') ?? '', params.get('snapshotname') ?? '', {
          startPath: Buffer.from(params.get('snapshotdiffstartpath') ?? '', 'utf8'),
          index: integerParam(params, 'snapshotdiffindex', -1, -1, 0x7fffffff),
        });
        const entries = (values: typeof listing.modified): unknown[] => values.map((entry) => ({ ...entry,
          sourcePath: entry.sourcePath.toString('utf8'),
          ...(entry.targetPath === undefined ? {} : { targetPath: entry.targetPath.toString('utf8') }),
        }));
        json({ SnapshotDiffReportListing: { lastPath: listing.cursor.startPath.toString('utf8'), lastIndex: listing.cursor.index,
          isFromEarlier: listing.isFromEarlier, modifyList: entries(listing.modified), createList: entries(listing.created),
          deleteList: entries(listing.deleted) } }); return;
      }
      case 'GETDELEGATIONTOKEN': {
        if (params.has('delegation')) throw new IllegalArgumentException('A delegation token cannot issue another token');
        const token = await fileSystem.getDelegationToken(params.get('renewer') ?? identity.shortUserName);
        if (token === undefined) { json({ Token: null }); return; }
        const endpoint = new URL(this.dataLocation(request, request.url ?? '/webhdfs/v1/', secure));
        const kind = params.get('tokenkind') ?? (secure ? 'SWEBHDFS delegation' : 'WEBHDFS delegation');
        const service = params.get('tokenservice') ?? endpoint.host;
        json({ Token: { urlString: encodeHdfsDelegationTokenUrl({ ...token, kind, service }) } }); return;
      }
      case 'RENEWDELEGATIONTOKEN':
        json({ long: await fileSystem.renewDelegationToken(decodeWebHdfsServiceToken(required('token'))) }); return;
      case 'CANCELDELEGATIONTOKEN':
        await fileSystem.cancelDelegationToken(decodeWebHdfsServiceToken(required('token'))); empty(); return;
      default: throw new UnsupportedOperationException(`WebHDFS operation ${operation} is not supported`);
    }
  }
}
