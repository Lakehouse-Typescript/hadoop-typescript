import {
  createServer,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from 'node:http';
import type { AddressInfo } from 'node:net';
import { IOException } from '../../common/io/index.js';
import type { YarnResourceInformation } from '../protocol/application-client-protocol.js';

const nodeLabelsPath = '/ws/v1/cluster/get-rm-node-labels';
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
  readonly getNodeLabelPartitions: () => readonly YarnResourceManagerNodeLabelPartition[];
}

/** Serves the ResourceManager node-label REST endpoint. */
export class YarnResourceManagerWebApp {
  readonly #server: Server;
  readonly #getNodeLabelPartitions: () => readonly YarnResourceManagerNodeLabelPartition[];
  #serverError: Error | undefined;

  constructor(options: YarnResourceManagerWebAppOptions) {
    this.#getNodeLabelPartitions = options.getNodeLabelPartitions;
    this.#server = createServer((request, response) => this.handleRequest(request, response));
    this.#server.on('error', (error: Error) => {
      this.#serverError = error;
    });
    this.#host = options.host;
    this.#port = options.port;
  }

  readonly #host: string;
  readonly #port: number;

  async listen(): Promise<void> {
    if (this.#server.listening) return;
    await new Promise<void>((resolve, reject) => {
      const onError = (error: Error): void => {
        this.#server.off('listening', onListening);
        reject(error);
      };
      const onListening = (): void => {
        this.#server.off('error', onError);
        resolve();
      };
      this.#server.once('error', onError);
      this.#server.once('listening', onListening);
      this.#server.listen(this.#port, this.#host);
    });
  }

  getAddress(): AddressInfo {
    const address = this.#server.address();
    if (address === null || typeof address === 'string') {
      throw new IOException('ResourceManager web application is not listening on a TCP address');
    }
    return address;
  }

  get lastServerError(): Error | undefined {
    return this.#serverError;
  }

  async close(): Promise<void> {
    if (!this.#server.listening) return;
    await new Promise<void>((resolve, reject) => {
      this.#server.close((error) => {
        if (error !== undefined) reject(error);
        else resolve();
      });
    });
  }

  private handleRequest(request: IncomingMessage, response: ServerResponse): void {
    if (request.method !== 'GET') {
      response.writeHead(405, { allow: 'GET', 'content-type': 'text/plain; charset=utf-8' });
      response.end('Method Not Allowed');
      return;
    }

    let pathname: string;
    try {
      pathname = new URL(request.url ?? '/', 'http://localhost').pathname;
    } catch {
      response.writeHead(400, { 'content-type': 'text/plain; charset=utf-8' });
      response.end('Bad Request');
      return;
    }
    if (pathname !== nodeLabelsPath) {
      response.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
      response.end('Not Found');
      return;
    }

    const format = negotiateFormat(request.headers.accept);
    if (format === undefined) {
      response.writeHead(406, { 'content-type': 'text/plain; charset=utf-8' });
      response.end('Not Acceptable');
      return;
    }

    const partitions = this.#getNodeLabelPartitions();
    const body = format === 'xml'
      ? serializeNodeLabelsXml(partitions)
      : serializeNodeLabelsJson(partitions);
    response.writeHead(200, {
      'content-type': format === 'xml' ? 'application/xml; charset=utf-8' : 'application/json; charset=utf-8',
      'x-content-type-options': 'nosniff',
    });
    response.end(body);
  }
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
  const resourceType = resource.type === 1 ? 'NON_COUNTABLE' : 'COUNTABLE';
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
  const resourceType = resource.type === 1 ? 'NON_COUNTABLE' : 'COUNTABLE';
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
