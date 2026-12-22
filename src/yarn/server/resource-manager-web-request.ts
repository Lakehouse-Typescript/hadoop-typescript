import type { IncomingMessage } from 'node:http';
import { SaxesParser } from 'saxes';
import { DataInputBuffer, ProtobufWriter, WritableUtils } from '../../common/io/index.js';
import { encodeHadoopCredentials, type HadoopCredentialToken } from '../../common/security/credentials.js';
import { parseApplicationId, type YarnApplicationSubmissionContext, type YarnResource } from '../protocol/application-client-protocol.js';
import {
  encodeYarnContainerLaunchContext, YarnLocalResourceType, YarnLocalResourceVisibility, type YarnLocalResource,
} from '../protocol/container-management-protocol.js';
import type { YarnNodeIdToLabels, YarnNodeLabel } from '../protocol/node-label-protocol.js';
import type { YarnNodeId } from '../protocol/resource-tracker-protocol.js';
import { parseReservationId } from '../protocol/reservation-protocol.js';
import { YarnWebRequestError } from '../../error-definitions.js';


const maximumBodyLength = 4 * 1024 * 1024;

export { YarnWebRequestError } from '../../error-definitions.js';

type InputObject = Record<string, unknown>;

interface XmlElement {
  readonly name: string;
  readonly children: XmlElement[];
  text: string;
}

/** Reads bounded JSON or XML request bodies in Hadoop's REST format. */
export async function readYarnWebBody(request: IncomingMessage, root: string): Promise<InputObject> {
  const contentType = request.headers['content-type']?.split(';', 1)[0]?.trim().toLowerCase();
  const xml = contentType === 'application/xml' || contentType === 'text/xml';
  if (!xml && contentType !== 'application/json') throw new YarnWebRequestError(415, 'JSON or XML content is required');
  const length = request.headers['content-length'];
  if (length !== undefined && (!/^\d+$/.test(length) || length.length > 10 || Number(length) > maximumBodyLength)) {
    throw new YarnWebRequestError(413, 'Request body exceeds the size limit');
  }
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
    size += bytes.length;
    if (size > maximumBodyLength) {
      request.resume();
      throw new YarnWebRequestError(413, 'Request body exceeds the size limit');
    }
    chunks.push(bytes);
  }
  try {
    const text = Buffer.concat(chunks).toString('utf8');
    const value: unknown = xml ? parseXml(text, root) : JSON.parse(text, (
      _key: string, item: unknown, context?: { readonly source?: string },
    ): unknown => {
      if (typeof item === 'number' && !Number.isSafeInteger(item) && context?.source !== undefined
        && /^-?\d+$/.test(context.source)) {
        if (context.source.length > 20) throw new YarnWebRequestError(400, 'Invalid integer value');
        return BigInt(context.source);
      }
      return item;
    });
    checkComplexity(value);
    const object = xml && value === '' ? {} : asObject(value, root);
    return Object.hasOwn(object, root) ? asObject(object[root], root) : object;
  } catch (error) {
    if (error instanceof YarnWebRequestError) throw error;
    throw new YarnWebRequestError(400, 'Invalid ' + root + ' request body');
  }
}

export function parseYarnWebAppState(body: InputObject): { readonly state: string; readonly diagnostics?: string } {
  const state = stringValue(body.state, 'state');
  const diagnostics = optionalString(body.diagnostics, 'diagnostics');
  return { state, ...(diagnostics === undefined ? {} : { diagnostics }) };
}

export function parseYarnWebAppQueue(body: InputObject): string {
  return stringValue(body.queue, 'queue');
}

export function parseYarnWebAppPriority(body: InputObject): number {
  return int32(body.priority, 'priority');
}

export function parseYarnWebAppTimeout(body: InputObject): string {
  const type = stringValue(body.type, 'type').trim().toUpperCase();
  if (type !== 'LIFETIME') throw new YarnWebRequestError(400, 'Invalid application timeout type: ' + type);
  return stringValue(body.expiryTime, 'expiryTime');
}

export function parseYarnWebSubmission(body: InputObject): YarnApplicationSubmissionContext {
  const id = stringValue(body['application-id'], 'application-id');
  let applicationId: YarnApplicationSubmissionContext['applicationId'];
  try { applicationId = parseApplicationId(id); }
  catch { throw new YarnWebRequestError(400, 'Invalid application-id'); }
  const resource = parseResource(asObject(body.resource, 'resource'));
  const launch = body['am-container-spec'] === undefined ? {} : asObject(body['am-container-spec'], 'am-container-spec');
  const launchContext = encodeYarnContainerLaunchContext(parseLaunchContext(launch));
  const reservation = optionalString(body['reservation-id'], 'reservation-id');
  let reservationId: ReturnType<typeof parseReservationId> | undefined;
  if (reservation) {
    try { reservationId = parseReservationId(reservation); }
    catch { throw new YarnWebRequestError(400, 'Invalid reservation-id'); }
  }
  const name = optionalString(body['application-name'], 'application-name');
  const queue = optionalString(body.queue, 'queue');
  const type = optionalString(body['application-type'], 'application-type');
  const label = optionalString(body['app-node-label-expression'], 'app-node-label-expression');
  const amLabel = optionalString(body['am-container-node-label-expression'], 'am-container-node-label-expression');
  const priority = body.priority === undefined ? undefined : int32(body.priority, 'priority');
  const maxAttempts = body['max-app-attempts'] === undefined ? undefined : int32(body['max-app-attempts'], 'max-app-attempts');
  const validity = body['attempt-failures-validity-interval'] === undefined ? undefined
    : int64(body['attempt-failures-validity-interval'], 'attempt-failures-validity-interval');
  return {
    applicationId, applicationMasterContainerSpec: launchContext, resource,
    ...(name === undefined ? {} : { applicationName: name }),
    ...(queue === undefined ? {} : { queue }),
    ...(type === undefined ? {} : { applicationType: type }),
    ...(priority === undefined ? {} : { priority }),
    ...(maxAttempts === undefined ? {} : { maxAppAttempts: maxAttempts }),
    ...(validity === undefined ? {} : { attemptFailuresValidityInterval: validity }),
    ...(reservationId === undefined ? {} : { reservationId }),
    unmanagedApplication: booleanValue(body['unmanaged-AM'], false, 'unmanaged-AM'),
    keepContainersAcrossApplicationAttempts: booleanValue(
      body['keep-containers-across-application-attempts'], false, 'keep-containers-across-application-attempts',
    ),
    applicationTags: stringList(body['application-tags'], 'tag'),
    ...(label === undefined ? {} : { nodeLabelExpression: label }),
    ...(amLabel === undefined ? {} : { amContainerResourceRequest: { resource, nodeLabelExpression: amLabel } }),
  };
}

export function parseYarnWebNodeLabels(body: InputObject): YarnNodeLabel[] {
  return listValue(body.nodeLabelInfo).map((item) => {
    const label = asObject(item, 'nodeLabelInfo');
    return {
      name: stringValue(label.name, 'name'),
      exclusive: booleanValue(label.exclusivity, true, 'exclusivity'),
    };
  });
}

export function parseYarnWebNodeMappings(body: InputObject): YarnNodeIdToLabels[] {
  return listValue(body.nodeToLabels).map((item) => {
    const mapping = asObject(item, 'nodeToLabels');
    return { nodeId: parseYarnWebNodeId(stringValue(mapping.nodeId, 'nodeId')), labels: stringList(mapping.labels, 'labels') };
  });
}

export function parseYarnWebNodeId(value: string): YarnNodeId {
  if (value.length === 0 || /[\s\0/]/.test(value)) throw new YarnWebRequestError(400, 'Invalid node ID');
  const bracketed = /^\[([^\]]+)\](?::(\d+))?$/.exec(value);
  const separator = value.lastIndexOf(':');
  const host = bracketed?.[1] ?? (separator < 0 ? value : value.slice(0, separator));
  const portText = bracketed?.[2] ?? (bracketed !== null || separator < 0 ? '0' : value.slice(separator + 1));
  if (host.length === 0 || !/^\d+$/.test(portText) || Number(portText) > 65535) {
    throw new YarnWebRequestError(400, 'Invalid node ID');
  }
  return { host, port: Number(portText) };
}

function parseLaunchContext(body: InputObject): Parameters<typeof encodeYarnContainerLaunchContext>[0] {
  const resources = new Map<string, YarnLocalResource>();
  for (const [name, value] of mapEntries(body['local-resources'])) {
    const item = asObject(value, 'local resource');
    const type = stringValue(item.type, 'local resource type') as keyof typeof YarnLocalResourceType;
    const visibility = stringValue(item.visibility, 'local resource visibility') as keyof typeof YarnLocalResourceVisibility;
    if (typeof YarnLocalResourceType[type] !== 'number' || typeof YarnLocalResourceVisibility[visibility] !== 'number') {
      throw new YarnWebRequestError(400, 'Invalid local resource type or visibility');
    }
    const pattern = optionalString(item.pattern, 'local resource pattern');
    resources.set(name, {
      resource: parseResourceUrl(stringValue(item.resource, 'local resource URI')),
      size: int64(item.size, 'local resource size', 0n),
      timestamp: int64(item.timestamp, 'local resource timestamp', 0n),
      type: YarnLocalResourceType[type],
      visibility: YarnLocalResourceVisibility[visibility],
      ...(pattern === undefined ? {} : { pattern }),
    });
  }
  const environment = Object.fromEntries(mapEntries(body.environment).map(([key, value]) => [key, stringValue(value, 'environment')]));
  const serviceData = [...mapEntries(body['service-data'])].filter(([, value]) => value !== '')
    .map(([key, value]) => ({ key, value: decodeBase64(stringValue(value, 'service data')) }));
  const acls = [...mapEntries(body['application-acls'])].map(([key, value]) => {
    const type = key === 'VIEW_APP' ? 1 : key === 'MODIFY_APP' ? 2 : 0;
    if (type === 0) throw new YarnWebRequestError(400, 'Invalid application ACL type');
    return new ProtobufWriter().writeEnum(1, type).writeString(2, stringValue(value, 'application ACL')).toBuffer();
  });
  const credentials = body.credentials === undefined || body.credentials === '' ? {} : asObject(body.credentials, 'credentials');
  const tokens = new Map<string, HadoopCredentialToken>();
  const secrets = new Map<string, Buffer>();
  for (const [alias, value] of mapEntries(credentials.tokens)) {
    tokens.set(alias, decodeToken(alias, stringValue(value, 'token')));
  }
  for (const [alias, value] of mapEntries(credentials.secrets)) {
    secrets.set(alias, decodeBase64(stringValue(value, 'secret')));
  }
  const commands = stringList(body.commands, 'command');
  return {
    localResources: resources, environment, commands, serviceData, applicationAcls: acls,
    tokens: encodeHadoopCredentials({ tokens, secretKeys: secrets }),
  };
}

function parseResource(body: InputObject): YarnResource {
  return {
    memory: int64(body.memory ?? body.memorySize, 'memory', 0n),
    virtualCores: int32(body.vCores ?? body.virtualCores, 'vCores', 0),
  };
}

function parseResourceUrl(value: string): YarnLocalResource['resource'] {
  if (value.startsWith('/') && !value.startsWith('//')) return { file: value };
  try {
    const url = new URL(value);
    if (url.search || url.hash || url.pathname.length === 0) throw new Error();
    const host = url.hostname.replace(/^\[|\]$/g, '');
    const userInfo = url.username.length === 0 ? undefined
      : decodeURIComponent(url.username + (url.password.length === 0 ? '' : ':' + url.password));
    return {
      scheme: url.protocol.slice(0, -1), file: decodeURIComponent(url.pathname),
      ...(host.length === 0 ? {} : { host }),
      ...(url.port.length === 0 ? {} : { port: Number(url.port) }),
      ...(userInfo === undefined ? {} : { userInfo }),
    };
  } catch {
    throw new YarnWebRequestError(400, 'Invalid local resource URI');
  }
}

function decodeToken(alias: string, value: string): HadoopCredentialToken {
  const bytes = decodeBase64(value, true);
  const input = new DataInputBuffer(bytes);
  const readBytes = (): Buffer => {
    const result = Buffer.alloc(WritableUtils.readVIntInRange(input, 0, 1024 * 1024));
    input.readFully(result);
    return result;
  };
  try {
    const identifier = readBytes();
    const password = readBytes();
    const kind = WritableUtils.readStringSafely(input, 65536);
    const service = WritableUtils.readStringSafely(input, 65536);
    if (input.available() !== 0) throw new Error();
    return { alias, identifier, password, kind, service };
  } catch {
    throw new YarnWebRequestError(400, 'Invalid Hadoop credential token');
  }
}

function decodeBase64(value: string, urlSafe = false): Buffer {
  const pattern = urlSafe ? /^[A-Za-z0-9_-]*={0,2}$/ : /^[A-Za-z0-9+/_-]*={0,2}$/;
  if (!pattern.test(value) || value.replace(/=+$/, '').length % 4 === 1) {
    throw new YarnWebRequestError(400, 'Invalid base64 data');
  }
  const bytes = Buffer.from(value, 'base64');
  const normalized = value.replace(/=+$/, '').replaceAll('+', '-').replaceAll('/', '_');
  if (bytes.toString('base64url') !== normalized) throw new YarnWebRequestError(400, 'Invalid base64 data');
  return bytes;
}

function mapEntries(value: unknown): [string, unknown][] {
  if (value === undefined || value === null || value === '') return [];
  const object = asObject(value, 'map');
  if (!Object.hasOwn(object, 'entry')) return Object.entries(object);
  const seen = new Set<string>();
  return listValue(object.entry).map((item) => {
    const entry = asObject(item, 'map entry');
    const key = stringValue(entry.key, 'map key');
    if (seen.has(key)) throw new YarnWebRequestError(400, 'Duplicate map key');
    seen.add(key);
    return [key, entry.value];
  });
}

function listValue(value: unknown): unknown[] {
  return value === undefined || value === null || value === '' ? [] : Array.isArray(value) ? value : [value];
}

function stringList(value: unknown, field: string): string[] {
  if (value !== null && typeof value === 'object' && !Array.isArray(value)) value = asObject(value, field)[field];
  return listValue(value).map((item) => stringValue(item, field));
}

function asObject(value: unknown, field: string): InputObject {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new YarnWebRequestError(400, 'Invalid ' + field);
  }
  return value as InputObject;
}

function stringValue(value: unknown, field: string): string {
  if (typeof value !== 'string') throw new YarnWebRequestError(400, 'Invalid ' + field);
  return value;
}

function optionalString(value: unknown, field: string): string | undefined {
  return value === undefined || value === null ? undefined : stringValue(value, field);
}

function booleanValue(value: unknown, fallback: boolean, field: string): boolean {
  if (value === undefined || value === null) return fallback;
  if (value === true || value === 'true') return true;
  if (value === false || value === 'false') return false;
  throw new YarnWebRequestError(400, 'Invalid ' + field);
}

function int64(value: unknown, field: string, minimum = -(1n << 63n)): bigint {
  if ((typeof value !== 'bigint' && typeof value !== 'number' && typeof value !== 'string')
    || (typeof value === 'number' && !Number.isSafeInteger(value)) || String(value).length > 20
    || !/^-?\d+$/.test(String(value))) {
    throw new YarnWebRequestError(400, 'Invalid ' + field);
  }
  const result = BigInt(value);
  if (result < minimum || result > (1n << 63n) - 1n) throw new YarnWebRequestError(400, 'Invalid ' + field);
  return result;
}

function int32(value: unknown, field: string, minimum = -0x80000000): number {
  const result = int64(value, field, BigInt(minimum));
  if (result > 0x7fffffffn) throw new YarnWebRequestError(400, 'Invalid ' + field);
  return Number(result);
}

function parseXml(text: string, expectedRoot: string): unknown {
  const parser = new SaxesParser({ xmlns: false });
  const stack: XmlElement[] = [];
  let root: XmlElement | undefined;
  let count = 0;
  parser.on('doctype', () => { throw new Error('Document types are disabled'); });
  parser.on('opentag', (tag) => {
    if (++count > 32768 || stack.length >= 32) throw new Error('XML is too complex');
    const element: XmlElement = { name: tag.name.split(':').at(-1)!, children: [], text: '' };
    const parent = stack.at(-1);
    if (parent === undefined) root = element;
    else parent.children.push(element);
    stack.push(element);
  });
  const append = (value: string): void => { const element = stack.at(-1); if (element !== undefined) element.text += value; };
  parser.on('text', append);
  parser.on('cdata', append);
  parser.on('closetag', () => { stack.pop(); });
  parser.write(text).close();
  if (root === undefined || root.name !== expectedRoot) throw new Error('Unexpected XML root');
  const convert = (element: XmlElement): unknown => {
    if (element.children.length === 0) return element.text;
    if (element.text.trim().length > 0) throw new Error('Mixed XML content');
    const result: InputObject = Object.create(null) as InputObject;
    for (const child of element.children) {
      const value = convert(child);
      if (!Object.hasOwn(result, child.name)) result[child.name] = value;
      else if (Array.isArray(result[child.name])) (result[child.name] as unknown[]).push(value);
      else result[child.name] = [result[child.name], value];
    }
    return result;
  };
  return convert(root);
}

function checkComplexity(value: unknown): void {
  const pending: { value: unknown; depth: number }[] = [{ value, depth: 0 }];
  let count = 0;
  while (pending.length > 0) {
    const current = pending.pop()!;
    if (++count > 65536 || current.depth > 32) throw new YarnWebRequestError(400, 'Request body is too complex');
    if (current.value !== null && typeof current.value === 'object') {
      for (const child of Object.values(current.value)) pending.push({ value: child, depth: current.depth + 1 });
    }
  }
}
