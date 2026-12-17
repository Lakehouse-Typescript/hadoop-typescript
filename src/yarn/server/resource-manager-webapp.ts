import {
  createServer,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from 'node:http';
import { createServer as createHttpsServer, type Server as HttpsServer, type ServerOptions as HttpsOptions } from 'node:https';
import type { AddressInfo } from 'node:net';
import type { YarnConfiguration } from '../../common/config/index.js';
import { AccessControlException } from '../../common/fs/errors.js';
import { IOException } from '../../common/io/index.js';
import {
  formatApplicationAttemptId, formatApplicationId, parseApplicationAttemptId, parseApplicationId,
  type YarnResourceInformation,
} from '../protocol/application-client-protocol.js';
import {
  YarnApplicationState, YarnFinalApplicationStatus, type YarnApplicationSubmissionContext, type YarnResource,
} from '../protocol/application-client-protocol.js';
import type { YarnNodeIdToLabels, YarnNodeLabel } from '../protocol/node-label-protocol.js';
import { nodeIdKey, YarnNodeState, type YarnNodeId } from '../protocol/resource-tracker-protocol.js';
import { formatContainerId, parseContainerId } from '../protocol/scheduling-protocol.js';
import {
  YarnResourceManagerWebAuthenticator,
  type YarnWebAuthenticationOptions,
  type YarnWebAuthenticationPolicy,
  type YarnWebIdentity,
} from './resource-manager-web-authentication.js';
import {
  serializeYarnWebResponse,
  yarnWebResource,
  type YarnWebApplication,
  type YarnWebApplicationDiagnostics,
  type YarnWebNode,
  type YarnWebNodeLabelMutation,
  type YarnWebObject,
} from './resource-manager-web-data.js';
import {
  parseYarnWebAppPriority, parseYarnWebAppQueue, parseYarnWebAppState, parseYarnWebAppTimeout,
  parseYarnWebNodeId, parseYarnWebNodeLabels, parseYarnWebNodeMappings,
  parseYarnWebSubmission, readYarnWebBody, YarnWebRequestError,
} from './resource-manager-web-request.js';

const nodeLabelsPath = '/ws/v1/cluster/get-rm-node-labels';
const clusterPath = '/ws/v1/cluster';
const longMaximum = '9223372036854775807';

export interface YarnResourceManagerNodeLabelPartition {
  readonly name: string;
  readonly exclusivity: boolean;
  readonly activeNMs: number;
  readonly resourceAvailable: {
    readonly memory: bigint;
    readonly vCores: number;
    readonly resourceValueMap?: readonly YarnResourceInformation[];
  };
}

export interface YarnResourceManagerWebAppOptions {
  readonly host: string;
  readonly port: number;
  readonly httpEnabled?: boolean;
  readonly httpsAddress?: { readonly host: string; readonly port: number };
  readonly tls?: HttpsOptions;
  readonly hostname: string;
  readonly configuration: YarnConfiguration;
  readonly authenticationPolicy: YarnWebAuthenticationPolicy;
  readonly authentication?: YarnWebAuthenticationOptions;
  readonly getNodeLabelPartitions: () => readonly YarnResourceManagerNodeLabelPartition[];
  readonly getClusterInfo: () => YarnWebObject;
  readonly getClusterMetrics: () => YarnWebObject;
  readonly getScheduler: () => YarnWebObject;
  readonly getApplications: (identity: YarnWebIdentity | null) => Promise<readonly YarnWebApplication[]>;
  readonly getApplication: (id: string, identity: YarnWebIdentity | null) => Promise<YarnWebApplication | undefined>;
  readonly getApplicationDiagnostics: (
    id: string, identity: YarnWebIdentity | null, includeContainers: boolean,
  ) => Promise<YarnWebApplicationDiagnostics | undefined>;
  readonly getNodes: () => readonly YarnWebNode[];
  readonly getNodeLabels: () => readonly YarnNodeLabel[];
  readonly getNodeLabelsForNode: (nodeId: YarnNodeId) => readonly YarnNodeLabel[];
  readonly getNodeToLabels: () => readonly YarnNodeIdToLabels[];
  readonly mutateNodeLabels: (mutation: YarnWebNodeLabelMutation, identity: YarnWebIdentity) => Promise<void>;
  readonly newApplication: () => { readonly id: string; readonly maximumCapability: YarnResource };
  readonly submitApplication: (application: YarnApplicationSubmissionContext, identity: YarnWebIdentity) => Promise<void>;
  readonly killApplication: (
    id: string, identity: YarnWebIdentity, diagnostics?: string,
  ) => Promise<{ readonly state: string; readonly completed: boolean }>;
  readonly moveApplication: (id: string, queue: string, identity: YarnWebIdentity) => Promise<string>;
  readonly updateApplicationPriority: (id: string, priority: number, identity: YarnWebIdentity) => Promise<number>;
  readonly getApplicationTimeout: (id: string) => YarnWebObject | undefined;
  readonly updateApplicationTimeout: (id: string, expiry: string, identity: YarnWebIdentity) => Promise<YarnWebObject>;
}

export interface YarnResourceManagerWebappAddresses {
  readonly http?: AddressInfo;
  readonly https?: AddressInfo;
}

type YarnWebServer = Server | HttpsServer;

/** Serves the ResourceManager REST interface over HTTP and HTTPS. */
export class YarnResourceManagerWebApp {
  readonly #http: YarnWebServer | undefined;
  readonly #https: YarnWebServer | undefined;
  readonly #options: YarnResourceManagerWebAppOptions;
  readonly #authenticator: YarnResourceManagerWebAuthenticator;
  #serverError: Error | undefined;

  constructor(options: YarnResourceManagerWebAppOptions) {
    this.#options = options;
    this.#authenticator = new YarnResourceManagerWebAuthenticator(
      options.configuration, options.authenticationPolicy, options.hostname, options.authentication,
    );
    if (options.httpsAddress !== undefined && options.tls === undefined) {
      throw new RangeError('ResourceManager HTTPS requires TLS server options');
    }
    validateWebAddress(options.host, options.port);
    if (options.httpsAddress !== undefined) validateWebAddress(options.httpsAddress.host, options.httpsAddress.port);
    const listener = (request: IncomingMessage, response: ServerResponse): void => {
      void this.handleRequest(request, response).catch(() => {
        if (!response.headersSent) response.writeHead(500);
        response.end();
      });
    };
    this.#http = options.httpEnabled === false ? undefined : createServer(listener);
    this.#https = options.httpsAddress === undefined ? undefined : createHttpsServer(options.tls!, listener);
    for (const server of [this.#http, this.#https]) {
      server?.on('error', (error: Error) => { this.#serverError = error; });
    }
  }

  async listen(): Promise<void> {
    const listeners = [
      ...(this.#http === undefined ? [] : [listenWebServer(this.#http, this.#options.host, this.#options.port)]),
      ...(this.#https === undefined || this.#options.httpsAddress === undefined ? [] : [
        listenWebServer(this.#https, this.#options.httpsAddress.host, this.#options.httpsAddress.port),
      ]),
    ];
    const results = await Promise.allSettled(listeners);
    const failure = results.find((result): result is PromiseRejectedResult => result.status === 'rejected');
    if (failure !== undefined) {
      await this.close();
      throw failure.reason;
    }
  }

  getAddress(): AddressInfo {
    const addresses = this.getAddresses();
    const address = addresses.http ?? addresses.https;
    if (address === undefined) throw new IOException('ResourceManager web application is not listening on a TCP address');
    return address;
  }

  getAddresses(): YarnResourceManagerWebappAddresses {
    const http = this.#http?.address();
    const https = this.#https?.address();
    return {
      ...(http === undefined || http === null || typeof http === 'string' ? {} : { http }),
      ...(https === undefined || https === null || typeof https === 'string' ? {} : { https }),
    };
  }

  get lastServerError(): Error | undefined {
    return this.#serverError;
  }

  async close(): Promise<void> {
    await Promise.all([this.#http, this.#https].map((server) => closeWebServer(server)));
  }

  private async handleRequest(request: IncomingMessage, response: ServerResponse): Promise<void> {
    let url: URL;
    try {
      url = new URL(request.url ?? '/', 'http://localhost');
    } catch {
      response.writeHead(400, { 'content-type': 'text/plain; charset=utf-8' });
      response.end('Bad Request');
      return;
    }
    const format = negotiateFormat(request.headers.accept);
    if (format === undefined) {
      response.writeHead(406, { 'content-type': 'text/plain; charset=utf-8' });
      response.end('Not Acceptable');
      return;
    }
    try {
      const identity = await this.#authenticator.authenticate(request, response, url);
      if (identity === undefined) return;
      if (request.method === 'OPTIONS') {
        response.writeHead(200, { allow: 'GET, HEAD, POST, PUT, OPTIONS' }).end();
        return;
      }
      const path = url.pathname.replace(/\/+$/, '');
      if (request.method !== 'GET' && request.method !== 'HEAD') {
        this.checkCsrf(request);
        if (await this.writeResource(path, url, request, response, format, identity)) return;
        response.setHeader('Allow', 'GET, HEAD, POST, PUT, OPTIONS');
        throw new YarnWebHttpError(405, 'MethodNotAllowedException', 'Method not allowed');
      }
      if (path === nodeLabelsPath) {
        const partitions = this.#options.getNodeLabelPartitions();
        this.send(response, request, format, format === 'xml'
          ? serializeNodeLabelsXml(partitions) : serializeNodeLabelsJson(partitions));
        return;
      }
      const result = await this.getResource(path, url.searchParams, identity);
      this.send(response, request, format, serializeYarnWebResponse(result.root, result.value, format, result.bareJson));
    } catch (error) {
      if (response.headersSent) { response.end(); return; }
      const failure = error instanceof YarnWebHttpError ? error
        : error instanceof YarnWebRequestError ? new YarnWebHttpError(error.status, 'BadRequestException', error.message)
        : error instanceof AccessControlException ? new YarnWebHttpError(403, 'AuthorizationException', error.message)
          : error instanceof Error && error.name === 'org.apache.hadoop.security.AccessControlException'
            ? new YarnWebHttpError(403, 'AuthorizationException', error.message)
          : error instanceof IOException || error instanceof Error && error.name.startsWith('org.apache.hadoop.yarn.exceptions.')
            ? new YarnWebHttpError(400, 'BadRequestException', error.message)
          : new YarnWebHttpError(500, 'YarnException', 'ResourceManager request failed');
      const body = serializeYarnWebResponse('RemoteException', {
        exception: failure.exception,
        javaClassName: failure.javaClassName,
        message: failure.message,
      }, format);
      this.send(response, request, format, body, failure.status);
    }
  }

  private async writeResource(
    path: string, url: URL, request: IncomingMessage, response: ServerResponse,
    format: 'json' | 'xml', identity: YarnWebIdentity | null,
  ): Promise<boolean> {
    const caller = (): YarnWebIdentity => {
      if (identity === null) throw new YarnWebHttpError(401, 'AuthorizationException', 'User is not authenticated');
      return identity;
    };
    const requireSubmissions = (): void => {
      if (!this.#options.configuration.getBoolean('yarn.webapp.enable-rest-app-submissions', true)) {
        throw new YarnWebHttpError(403, 'ForbiddenException', 'Application submission via REST is disabled');
      }
    };
    if (request.method === 'POST' && path === clusterPath + '/apps/new-application') {
      requireSubmissions();
      caller();
      const application = this.#options.newApplication();
      const body = serializeYarnWebResponse('NewApplication', {
        'application-id': application.id, 'maximum-resource-capability': yarnWebResource(application.maximumCapability),
      }, format, true);
      this.send(response, request, format, body);
      return true;
    }
    if (request.method === 'POST' && path === clusterPath + '/apps') {
      requireSubmissions();
      const user = caller();
      const body = await readYarnWebBody(request, 'application-submission-context');
      const application = parseYarnWebSubmission(body);
      await this.#options.submitApplication(application, user);
      response.writeHead(202, { location: requestLocation(request, '/ws/v1/cluster/apps/' + String(body['application-id'])) }).end();
      return true;
    }
    const statePath = /^\/ws\/v1\/cluster\/apps\/([^/]+)\/state$/.exec(path);
    if (request.method === 'PUT' && statePath !== null) {
      const user = caller();
      const id = decodeSegment(statePath[1]!);
      try { parseApplicationId(id); } catch {
        throw new YarnWebHttpError(400, 'BadRequestException', 'Invalid application ID: ' + id);
      }
      const app = await this.#options.getApplication(id, user);
      if (app === undefined) throw new YarnWebHttpError(404, 'NotFoundException', 'Application ' + id + ' was not found');
      const target = parseYarnWebAppState(await readYarnWebBody(request, 'appstate'));
      if (target.state === app.state) {
        this.send(response, request, format, serializeYarnWebResponse('appstate', { state: app.state }, format, true));
        return true;
      }
      if (target.state !== 'KILLED') throw new YarnWebHttpError(400, 'BadRequestException', 'Only KILLED is a valid target state');
      const result = await this.#options.killApplication(id, user, target.diagnostics);
      if (!result.completed) response.setHeader('Location', requestLocation(request, path));
      this.send(response, request, format, serializeYarnWebResponse('appstate', { state: result.state }, format, true),
        result.completed ? 200 : 202);
      return true;
    }
    const schedulingPath = /^\/ws\/v1\/cluster\/apps\/([^/]+)\/(queue|priority)$/.exec(path);
    const timeoutPath = /^\/ws\/v1\/cluster\/apps\/([^/]+)\/timeout$/.exec(path);
    if (request.method === 'PUT' && timeoutPath !== null) {
      const user = caller();
      const id = decodeSegment(timeoutPath[1]!);
      try { parseApplicationId(id); } catch {
        throw new YarnWebHttpError(400, 'BadRequestException', 'Invalid application ID: ' + id);
      }
      if (this.#options.getApplicationTimeout(id) === undefined) {
        throw new YarnWebHttpError(404, 'NotFoundException', 'Application ' + id + ' was not found');
      }
      const expiry = parseYarnWebAppTimeout(await readYarnWebBody(request, 'timeout'));
      const timeout = await this.#options.updateApplicationTimeout(id, expiry, user);
      this.send(response, request, format, serializeYarnWebResponse('timeout', timeout, format));
      return true;
    }
    if (request.method === 'PUT' && schedulingPath !== null) {
      const user = caller();
      const id = decodeSegment(schedulingPath[1]!);
      try { parseApplicationId(id); } catch {
        throw new YarnWebHttpError(400, 'BadRequestException', 'Invalid application ID: ' + id);
      }
      const app = await this.#options.getApplication(id, user);
      if (app === undefined) throw new YarnWebHttpError(404, 'NotFoundException', 'Application ' + id + ' was not found');
      if (schedulingPath[2] === 'queue') {
        const queue = parseYarnWebAppQueue(await readYarnWebBody(request, 'appqueue'));
        const updated = queue === app.queue ? queue : await this.#options.moveApplication(id, queue, user);
        this.send(response, request, format, serializeYarnWebResponse('appqueue', { queue: updated }, format, true));
      } else {
        const priority = parseYarnWebAppPriority(await readYarnWebBody(request, 'applicationpriority'));
        const updated = priority === app.info.priority ? priority : await this.#options.updateApplicationPriority(id, priority, user);
        this.send(response, request, format, serializeYarnWebResponse('applicationpriority', { priority: updated }, format, true));
      }
      return true;
    }
    if (request.method !== 'POST') return false;
    let mutation: YarnWebNodeLabelMutation;
    if (path === clusterPath + '/add-node-labels') {
      caller();
      const body = await readYarnWebBody(request, 'nodeLabelsInfo');
      mutation = { kind: 'add', labels: parseYarnWebNodeLabels(body) };
    } else if (path === clusterPath + '/remove-node-labels') {
      caller();
      mutation = { kind: 'remove', labels: queryValues(url.searchParams, 'labels') };
    } else if (path === clusterPath + '/replace-node-to-labels') {
      caller();
      const body = await readYarnWebBody(request, 'nodeToLabelsName');
      mutation = { kind: 'replace', mappings: parseYarnWebNodeMappings(body) };
    } else {
      const nodePath = /^\/ws\/v1\/cluster\/nodes\/([^/]+)\/replace-labels$/.exec(path);
      if (nodePath === null) return false;
      caller();
      mutation = {
        kind: 'replace',
        mappings: [{ nodeId: parseYarnWebNodeId(decodeSegment(nodePath[1]!)), labels: queryValues(url.searchParams, 'labels') }],
      };
    }
    await this.#options.mutateNodeLabels(mutation, caller());
    response.writeHead(200).end();
    return true;
  }

  private checkCsrf(request: IncomingMessage): void {
    const config = this.#options.configuration;
    if (!config.getBoolean('yarn.resourcemanager.webapp.rest-csrf.enabled', false)) return;
    const ignored = config.getTrimmed('yarn.resourcemanager.webapp.rest-csrf.methods-to-ignore', 'GET,OPTIONS,HEAD,TRACE')
      .split(',').map((value) => value.trim().toUpperCase());
    if (ignored.includes(request.method ?? '')) return;
    const browsers = config.getTrimmed('yarn.resourcemanager.webapp.rest-csrf.browser-useragents-regex', '^Mozilla.*,^Opera.*')
      .split(',').filter(Boolean).map((value) => new RegExp(value));
    if (!browsers.some((pattern) => pattern.test(request.headers['user-agent'] ?? ''))) return;
    const header = config.getTrimmed('yarn.resourcemanager.webapp.rest-csrf.custom-header', 'X-XSRF-HEADER').toLowerCase();
    if (request.headers[header] === undefined) throw new AccessControlException('ResourceManager CSRF header is required');
  }

  private async getResource(
    path: string, query: URLSearchParams, identity: YarnWebIdentity | null,
  ): Promise<{ root: string; value: YarnWebObject; bareJson?: boolean }> {
    if (path === clusterPath || path === clusterPath + '/info') {
      return { root: 'clusterInfo', value: this.#options.getClusterInfo() };
    }
    if (path === clusterPath + '/metrics') {
      return { root: 'clusterMetrics', value: this.#options.getClusterMetrics() };
    }
    if (path === clusterPath + '/scheduler') {
      return { root: 'scheduler', value: this.#options.getScheduler() };
    }
    if (path === clusterPath + '/get-node-labels') {
      return {
        root: 'nodeLabelsInfo',
        value: {
          nodeLabelInfo: this.#options.getNodeLabelPartitions().filter((partition) => partition.name.length > 0).map((partition) => ({
            name: partition.name, exclusivity: partition.exclusivity,
            partitionInfo: { resourceAvailable: yarnWebResource({
              memory: partition.resourceAvailable.memory, virtualCores: partition.resourceAvailable.vCores,
              ...(partition.resourceAvailable.resourceValueMap === undefined
                ? {} : { resourceValueMap: partition.resourceAvailable.resourceValueMap }),
            }) },
          })),
        },
      };
    }
    if (path === clusterPath + '/get-node-to-labels' || path === clusterPath + '/label-mappings') {
      const labels = this.#options.getNodeLabels();
      const byName = new Map(labels.map((label) => [label.name, label]));
      const mappings = this.#options.getNodeToLabels();
      if (path === clusterPath + '/get-node-to-labels') {
        const entry = mappings.map((mapping) => ({
          key: nodeIdKey(mapping.nodeId),
          value: { nodeLabelInfo: mapping.labels.flatMap((name) => {
            const label = byName.get(name);
            return label === undefined ? [] : [{ name: label.name, exclusivity: label.exclusive }];
          }) },
        }));
        return { root: 'nodeToLabelsInfo', value: { nodeToLabels: { entry } } };
      }
      const requested = new Set(queryValues(query, 'labels'));
      const partitions = new Map(this.#options.getNodeLabelPartitions().map((partition) => [partition.name, partition]));
      const entry = labels.filter((label) => requested.size === 0 || requested.has(label.name)).map((label) => {
        const partition = partitions.get(label.name);
        const resource = partition?.resourceAvailable;
        return {
          key: { name: label.name, exclusivity: label.exclusive },
          value: {
            nodes: mappings.filter((mapping) => mapping.labels.includes(label.name)).map((mapping) => nodeIdKey(mapping.nodeId)),
            partitionInfo: { resourceAvailable: yarnWebResource({
              memory: resource?.memory ?? 0n, virtualCores: resource?.vCores ?? 0,
              ...(resource?.resourceValueMap === undefined ? {} : { resourceValueMap: resource.resourceValueMap }),
            }) },
          },
        };
      });
      return { root: 'labelsToNodesInfo', value: { labelsToNodes: { entry } } };
    }
    if (path === clusterPath + '/nodes') {
      const states = query.has('states') ? enumQuery(query, 'states', YarnNodeState) : undefined;
      const nodes = this.#options.getNodes().filter((node) => states === undefined || states.has(node.state));
      return { root: 'nodes', value: { node: nodes.map((node) => node.info) } };
    }
    const nodeLabelsPath = /^\/ws\/v1\/cluster\/nodes\/([^/]+)\/get-labels$/.exec(path);
    if (nodeLabelsPath !== null) {
      const nodeId = parseYarnWebNodeId(decodeSegment(nodeLabelsPath[1]!));
      const labels = this.#options.getNodeLabelsForNode(nodeId);
      return { root: 'nodeLabelsInfo', value: { nodeLabelInfo: labels.map((label) => ({
        name: label.name, exclusivity: label.exclusive,
      })) } };
    }
    if (path.startsWith(clusterPath + '/nodes/')) {
      const id = decodeSegment(path.slice((clusterPath + '/nodes/').length));
      const node = this.#options.getNodes().find((item) => item.id === id);
      if (node === undefined) throw new YarnWebHttpError(404, 'NotFoundException', 'Node ' + id + ' was not found');
      return { root: 'node', value: node.info };
    }
    if (path === clusterPath + '/apps') {
      const apps = filterApplications(await this.#options.getApplications(identity), query);
      const visible = this.#options.configuration.getBoolean('yarn.webapp.filter-entity-list-by-user', false)
        ? apps.filter((app) => app.canView) : apps;
      const limit = queryNumber(query, 'limit', 0x7fff_ffff_ffff_ffffn);
      return {
        root: 'apps',
        value: { app: visible.filter((_, index) => BigInt(index) < limit).map((app) => deselectApplication(app.info, query)) },
      };
    }
    if (path.startsWith(clusterPath + '/apps/')) {
      const [rawId, subresource, ...extra] = path.slice((clusterPath + '/apps/').length).split('/');
      const id = decodeSegment(rawId ?? '');
      try { parseApplicationId(id); } catch {
        throw new YarnWebHttpError(400, 'BadRequestException', 'Invalid application ID: ' + id);
      }
      const app = await this.#options.getApplication(id, identity);
      if (app === undefined) throw new YarnWebHttpError(404, 'NotFoundException', 'Application ' + id + ' was not found');
      if (subresource === 'appattempts') {
        return this.getAttemptResource(id, extra, identity);
      }
      if (subresource === 'timeouts' && extra.length <= 1) {
        if (extra.length === 1 && decodeSegment(extra[0]!).trim().toUpperCase() !== 'LIFETIME') {
          throw new YarnWebHttpError(400, 'BadRequestException', 'Invalid application timeout type');
        }
        const timeout = this.#options.getApplicationTimeout(id)!;
        return extra.length === 0
          ? { root: 'timeouts', value: { timeout: [timeout] } }
          : { root: 'timeout', value: timeout };
      }
      if (extra.length > 0) throw new YarnWebHttpError(404, 'NotFoundException', 'Resource was not found');
      if (subresource === undefined) return { root: 'app', value: deselectApplication(app.info, query) };
      if (subresource === 'state') return { root: 'appstate', value: { state: app.state }, bareJson: true };
      if (subresource === 'queue') return { root: 'appqueue', value: { queue: app.queue }, bareJson: true };
      if (subresource === 'priority') return { root: 'applicationpriority', value: { priority: app.info.priority }, bareJson: true };
    }
    throw new YarnWebHttpError(404, 'NotFoundException', 'Resource was not found');
  }

  private async getAttemptResource(
    applicationId: string, path: readonly string[], identity: YarnWebIdentity | null,
  ): Promise<{ root: string; value: YarnWebObject }> {
    if (path.length > 3 || path.length >= 2 && path[1] !== 'containers') {
      throw new YarnWebHttpError(404, 'NotFoundException', 'Resource was not found');
    }
    let attemptId: string | undefined;
    if (path[0] !== undefined) {
      try {
        const attempt = parseApplicationAttemptId(decodeSegment(path[0]));
        if (formatApplicationId(attempt.applicationId) !== applicationId) {
          throw new YarnWebHttpError(404, 'NotFoundException', "Application and attempt IDs don't match");
        }
        attemptId = formatApplicationAttemptId(attempt);
      } catch (error) {
        if (error instanceof YarnWebHttpError) throw error;
        throw new YarnWebHttpError(400, 'BadRequestException', 'Invalid application attempt ID');
      }
    }
    const diagnostics = await this.#options.getApplicationDiagnostics(applicationId, identity, path.length >= 2);
    if (diagnostics === undefined) throw new YarnWebHttpError(404, 'NotFoundException', 'Application was not found');
    if (attemptId === undefined) return { root: 'appAttempts', value: { appAttempt: diagnostics.attempts.map((attempt) => attempt.summary) } };
    if (!diagnostics.canView) throw new YarnWebHttpError(403, 'AuthorizationException', 'Application details are not available');
    const attempt = diagnostics.attempts.find((item) => item.id === attemptId);
    if (attempt?.detail === undefined) throw new YarnWebHttpError(404, 'NotFoundException', 'Application attempt was not found');
    if (path.length === 1) return { root: 'appAttempt', value: attempt.detail };
    if (path.length === 2) return {
      root: 'containers', value: { container: attempt.containers.filter((container) => container.listed).map((container) => container.info) },
    };
    let containerId: string;
    try {
      const container = parseContainerId(decodeSegment(path[2]!));
      if (formatApplicationAttemptId(container.applicationAttemptId) !== attemptId) {
        throw new YarnWebHttpError(404, 'NotFoundException', "Attempt and container IDs don't match");
      }
      containerId = formatContainerId(container);
    } catch (error) {
      if (error instanceof YarnWebHttpError) throw error;
      throw new YarnWebHttpError(400, 'BadRequestException', 'Invalid container ID');
    }
    const container = attempt.containers.find((item) => item.id === containerId);
    if (container === undefined) throw new YarnWebHttpError(404, 'NotFoundException', 'Container was not found');
    return { root: 'container', value: container.info };
  }

  private send(
    response: ServerResponse, request: IncomingMessage, format: 'json' | 'xml', body: string, status = 200,
  ): void {
    response.writeHead(status, {
      'content-type': format === 'xml' ? 'application/xml; charset=utf-8' : 'application/json; charset=utf-8',
      'content-length': Buffer.byteLength(body),
      'cache-control': 'no-store',
      'x-content-type-options': 'nosniff',
    });
    response.end(request.method === 'HEAD' ? undefined : body);
  }
}

class YarnWebHttpError extends Error {
  readonly javaClassName: string;

  constructor(readonly status: number, readonly exception: string, message: string) {
    super(message);
    this.javaClassName = 'org.apache.hadoop.yarn.webapp.' + exception;
  }
}

function validateWebAddress(host: string, port: number): void {
  if (host.length === 0 || !Number.isInteger(port) || port < 0 || port > 65535) {
    throw new RangeError(`Invalid ResourceManager web address: ${host}:${port}`);
  }
}

function listenWebServer(server: YarnWebServer, host: string, port: number): Promise<void> {
  if (server.listening) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const failed = (error: Error): void => { server.off('listening', ready); reject(error); };
    const ready = (): void => { server.off('error', failed); resolve(); };
    server.once('error', failed);
    server.once('listening', ready);
    server.listen(port, host.replace(/^\[|\]$/g, ''));
  });
}

function closeWebServer(server: YarnWebServer | undefined): Promise<void> {
  if (server === undefined || !server.listening) return Promise.resolve();
  return new Promise((resolve, reject) => {
    server.close((error) => error ? reject(error) : resolve());
  });
}

function requestLocation(request: IncomingMessage, path: string): string {
  const host = request.headers.host ?? 'localhost';
  if (!/^(?:[a-z0-9.-]+|\[[a-f0-9:.]+\])(?::\d+)?$/i.test(host)) return path;
  const secure = 'encrypted' in request.socket && request.socket.encrypted === true;
  return (secure ? 'https://' : 'http://') + host + path;
}

function decodeSegment(value: string): string {
  try {
    const decoded = decodeURIComponent(value);
    if (decoded.includes('/') || decoded.includes('\0')) throw new Error();
    return decoded;
  } catch {
    throw new YarnWebHttpError(400, 'BadRequestException', 'Invalid resource path');
  }
}

function queryValues(query: URLSearchParams, name: string): string[] {
  return query.getAll(name).flatMap((value) => value.split(',')).map((value) => value.trim()).filter(Boolean);
}

function enumQuery(
  query: URLSearchParams, name: string, enumeration: Readonly<Record<string, string | number>>,
): Set<string> {
  const values = queryValues(query, name).map((value) => value.toUpperCase());
  for (const value of values) {
    if (typeof enumeration[value] !== 'number') {
      throw new YarnWebHttpError(400, 'BadRequestException', 'Invalid ' + name + ' value: ' + value);
    }
  }
  return new Set(values);
}

function queryNumber(query: URLSearchParams, name: string, fallback: bigint): bigint {
  const raw = query.get(name);
  if (raw === null || raw.length === 0) return fallback;
  if (!/^\d+$/.test(raw) || raw.length > 19 || BigInt(raw) > 0x7fff_ffff_ffff_ffffn
    || (name === 'limit' && BigInt(raw) === 0n)) {
    throw new YarnWebHttpError(400, 'BadRequestException', 'Invalid ' + name + ' value');
  }
  return BigInt(raw);
}

function filterApplications(apps: readonly YarnWebApplication[], query: URLSearchParams): YarnWebApplication[] {
  const states = new Set([
    ...enumQuery(query, 'states', YarnApplicationState),
    ...enumQuery(query, 'state', YarnApplicationState),
  ]);
  const finalStatus = query.get('finalStatus')?.toUpperCase();
  if (finalStatus && typeof YarnFinalApplicationStatus[finalStatus as keyof typeof YarnFinalApplicationStatus] !== 'number') {
    throw new YarnWebHttpError(400, 'BadRequestException', 'Invalid finalStatus value: ' + finalStatus);
  }
  const start = queryNumber(query, 'startedTimeBegin', 0n);
  const end = queryNumber(query, 'startedTimeEnd', 0x7fff_ffff_ffff_ffffn);
  const finishStart = queryNumber(query, 'finishedTimeBegin', 0n);
  const finishEnd = queryNumber(query, 'finishedTimeEnd', 0x7fff_ffff_ffff_ffffn);
  if (start > end || finishStart > finishEnd) {
    throw new YarnWebHttpError(400, 'BadRequestException', 'The beginning of a time range must precede its end');
  }
  const types = new Set(queryValues(query, 'applicationTypes').map((value) => value.toLowerCase()));
  const tags = new Set(queryValues(query, 'applicationTags').map((value) => value.toLowerCase()));
  const user = query.get('user');
  const queue = query.get('queue');
  const name = query.get('name');
  return apps.filter((app) =>
    (states.size === 0 || states.has(app.state))
    && (!finalStatus || app.finalStatus === finalStatus)
    && (!user || app.user === user)
    && (!queue || app.queue === queue || app.queue === 'root.' + queue)
    && (name === null || app.name === name)
    && (types.size === 0 || types.has(app.applicationType.toLowerCase()))
    && (tags.size === 0 || app.tags.some((tag) => tags.has(tag.toLowerCase())))
    && app.startedTime >= start && app.startedTime <= end
    && app.finishedTime >= finishStart && app.finishedTime <= finishEnd);
}

function deselectApplication(info: YarnWebObject, query: URLSearchParams): YarnWebObject {
  const deselected = new Set(queryValues(query, 'deSelects').map((value) => value.toLowerCase()));
  const result = { ...info };
  for (const field of ['resourceRequests', 'amNodeLabelExpression', 'appNodeLabelExpression', 'resourceInfo']) {
    if (deselected.has(field.toLowerCase())) delete result[field];
  }
  if (deselected.has('apptimeouts')) delete result.timeouts;
  return result;
}

function negotiateFormat(accept: string | undefined): 'json' | 'xml' | undefined {
  if (accept === undefined || accept.trim().length === 0 || accept.trim() === '*/*') return 'json';
  const preferences = accept.split(',').map((value) => {
    const [mediaType, ...parameters] = value.trim().toLowerCase().split(';');
    const qualityParameter = parameters.find((parameter) => parameter.trim().startsWith('q='));
    const quality = qualityParameter === undefined ? 1 : Number(qualityParameter.trim().slice(2));
    return { mediaType, quality: Number.isFinite(quality) && quality >= 0 && quality <= 1 ? quality : 0 };
  });
  const json = preferences.find((preference) => preference.mediaType === 'application/json');
  const xml = preferences.find((preference) => preference.mediaType === 'application/xml' || preference.mediaType === 'text/xml');
  const applicationWildcard = preferences.find((preference) => preference.mediaType === 'application/*');
  const textWildcard = preferences.find((preference) => preference.mediaType === 'text/*');
  const allWildcard = preferences.find((preference) => preference.mediaType === '*/*');
  if (json === undefined && xml === undefined && applicationWildcard === undefined
    && textWildcard === undefined && allWildcard === undefined) return undefined;
  const jsonQuality = json?.quality ?? applicationWildcard?.quality ?? allWildcard?.quality ?? 0;
  const xmlQuality = xml?.quality ?? applicationWildcard?.quality ?? textWildcard?.quality ?? allWildcard?.quality ?? 0;
  if (jsonQuality === 0 && xmlQuality === 0) return undefined;
  if (xmlQuality > jsonQuality) return 'xml';
  if (jsonQuality > 0) return 'json';
  return 'xml';
}

function serializeNodeLabelsJson(partitions: readonly YarnResourceManagerNodeLabelPartition[]): string {
  const nodeLabels = partitions.map((partition) => {
    const memory = partition.resourceAvailable.memory.toString();
    const cores = String(partition.resourceAvailable.vCores);
    const customResources = (partition.resourceAvailable.resourceValueMap ?? [])
      .filter((resource) => resource.name !== 'memory-mb' && resource.name !== 'vcores')
      .map(serializeResourceInformationJsonFromResource);
    const resources = [
      serializeResourceInformationJson('memory-mb', 'Mi', memory),
      serializeResourceInformationJson('vcores', '', cores),
      ...customResources,
    ];
    return `{"name":${JSON.stringify(partition.name)},"exclusivity":${partition.exclusivity},"partitionInfo":{"resourceAvailable":{"memory":${memory},"vCores":${cores},"resourceInformations":{"resourceInformation":[${resources.join(',')}]}}},"activeNMs":${partition.activeNMs}}`;
  });
  return `{"nodeLabelsInfo":[${nodeLabels.join(',')}]}`;
}

function serializeResourceInformationJson(name: string, units: string, value: string): string {
  return `{"name":${JSON.stringify(name)},"units":${JSON.stringify(units)},"resourceType":"COUNTABLE","value":${value},"minimumAllocation":0,"maximumAllocation":${longMaximum},"tags":[],"attributes":{}}`;
}

function serializeResourceInformationJsonFromResource(resource: YarnResourceInformation): string {
  const resourceType = 'COUNTABLE';
  const attributes = Object.fromEntries((resource.attributes ?? []).map(({ key, value }) => [key, value]));
  return `{"name":${JSON.stringify(resource.name)},"units":${JSON.stringify(resource.units ?? '')},"resourceType":${JSON.stringify(resourceType)},"value":${resource.value},"minimumAllocation":0,"maximumAllocation":${longMaximum},"tags":${JSON.stringify(resource.tags ?? [])},"attributes":${JSON.stringify(attributes)}}`;
}

function serializeNodeLabelsXml(partitions: readonly YarnResourceManagerNodeLabelPartition[]): string {
  const nodeLabels = partitions.map((partition) => {
    const memory = partition.resourceAvailable.memory.toString();
    const cores = String(partition.resourceAvailable.vCores);
    const customResources = (partition.resourceAvailable.resourceValueMap ?? [])
      .filter((resource) => resource.name !== 'memory-mb' && resource.name !== 'vcores')
      .map((resource) => `<resourceInformation>${serializeResourceInformationXmlFromResource(resource)}</resourceInformation>`)
      .join('');
    return `<nodeLabelInfo><name>${escapeXml(partition.name)}</name><exclusivity>${partition.exclusivity}</exclusivity><partitionInfo><resourceAvailable><memory>${memory}</memory><vCores>${cores}</vCores><resourceInformations><resourceInformation>${serializeResourceInformationXml('memory-mb', 'Mi', memory)}</resourceInformation><resourceInformation>${serializeResourceInformationXml('vcores', '', cores)}</resourceInformation>${customResources}</resourceInformations></resourceAvailable></partitionInfo><activeNMs>${partition.activeNMs}</activeNMs></nodeLabelInfo>`;
  });
  return `<?xml version="1.0" encoding="UTF-8"?><nodeLabelsInfo>${nodeLabels.join('')}</nodeLabelsInfo>`;
}

function serializeResourceInformationXml(name: string, units: string, value: string): string {
  return `<name>${escapeXml(name)}</name><units>${escapeXml(units)}</units><resourceType>COUNTABLE</resourceType><value>${value}</value><minimumAllocation>0</minimumAllocation><maximumAllocation>${longMaximum}</maximumAllocation><tags/><attributes/>`;
}

function serializeResourceInformationXmlFromResource(resource: YarnResourceInformation): string {
  const resourceType = 'COUNTABLE';
  const tags = (resource.tags ?? []).map((tag) => `<tag>${escapeXml(tag)}</tag>`).join('');
  const attributes = (resource.attributes ?? []).map(({ key, value }) =>
    `<attribute><key>${escapeXml(key)}</key><value>${escapeXml(value)}</value></attribute>`).join('');
  return `<name>${escapeXml(resource.name)}</name><units>${escapeXml(resource.units ?? '')}</units><resourceType>${resourceType}</resourceType><value>${resource.value}</value><minimumAllocation>0</minimumAllocation><maximumAllocation>${longMaximum}</maximumAllocation><tags>${tags}</tags><attributes>${attributes}</attributes>`;
}

function escapeXml(value: string): string {
  return value.replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&apos;');
}
