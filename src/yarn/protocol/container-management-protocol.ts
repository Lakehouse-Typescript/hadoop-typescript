import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  decodeContainerId,
  decodeContainerStatus,
  decodeYarnContainerToken,
  encodeContainerId,
  encodeContainerStatus,
  encodeYarnContainerToken,
  type YarnContainerId,
  type YarnContainerStatus,
  type YarnContainerToken,
} from './scheduling-protocol.js';

export const CONTAINER_MANAGEMENT_PROTOCOL_NAME = 'org.apache.hadoop.yarn.api.ContainerManagementProtocolPB';
export const CONTAINER_MANAGEMENT_PROTOCOL_VERSION = 1n;

export enum YarnLocalResourceType {
  ARCHIVE = 1,
  FILE = 2,
  PATTERN = 3,
}

export enum YarnLocalResourceVisibility {
  PUBLIC = 1,
  PRIVATE = 2,
  APPLICATION = 3,
}

export interface YarnResourceUrl {
  readonly scheme?: string;
  readonly host?: string;
  readonly port?: number;
  readonly file: string;
  readonly userInfo?: string;
}

export interface YarnLocalResource {
  readonly resource: YarnResourceUrl;
  readonly size: bigint;
  readonly timestamp: bigint;
  readonly type: YarnLocalResourceType;
  readonly visibility: YarnLocalResourceVisibility;
  readonly pattern?: string;
  readonly shouldBeUploadedToSharedCache?: boolean;
}

export interface YarnContainerLaunchContext {
  readonly localResources?: ReadonlyMap<string, YarnLocalResource>;
  readonly tokens?: Uint8Array;
  readonly serviceData?: readonly { readonly key: string; readonly value: Uint8Array }[];
  readonly environment?: Readonly<Record<string, string>>;
  readonly commands?: readonly string[];
  readonly applicationAcls?: readonly Uint8Array[];
  readonly containerRetryContext?: Uint8Array;
  readonly tokensConf?: Uint8Array;
}

export interface YarnStartContainerRequest {
  readonly launchContext: Uint8Array;
  readonly containerToken: YarnContainerToken;
}

export interface YarnContainerManagementFailure {
  readonly containerId: YarnContainerId;
  readonly exceptionClass: string;
  readonly message: string;
  readonly encodedException: Buffer;
}

export interface YarnStartContainersResponse {
  readonly succeededRequests: readonly YarnContainerId[];
  readonly failedRequests: readonly YarnContainerManagementFailure[];
  readonly servicesMetaData: ReadonlyMap<string, Buffer>;
}

export interface YarnStopContainersResponse {
  readonly succeededRequests: readonly YarnContainerId[];
  readonly failedRequests: readonly YarnContainerManagementFailure[];
}

export interface YarnGetContainerStatusesResponse {
  readonly statuses: readonly YarnContainerStatus[];
  readonly failedRequests: readonly YarnContainerManagementFailure[];
}

export function encodeYarnContainerLaunchContext(context: YarnContainerLaunchContext): Buffer {
  const writer = new ProtobufWriter();
  for (const [key, localResource] of context.localResources ?? []) {
    writer.writeMessage(1, new ProtobufWriter()
      .writeString(1, key)
      .writeMessage(2, encodeLocalResource(localResource))
      .toBuffer());
  }
  if (context.tokens !== undefined) writer.writeBytes(2, context.tokens);
  for (const serviceData of context.serviceData ?? []) {
    writer.writeMessage(3, new ProtobufWriter()
      .writeString(1, serviceData.key)
      .writeBytes(2, serviceData.value)
      .toBuffer());
  }
  for (const [key, value] of Object.entries(context.environment ?? {})) {
    writer.writeMessage(4, new ProtobufWriter().writeString(1, key).writeString(2, value).toBuffer());
  }
  for (const command of context.commands ?? []) writer.writeString(5, command);
  for (const acl of context.applicationAcls ?? []) writer.writeMessage(6, acl);
  if (context.containerRetryContext !== undefined) writer.writeMessage(7, context.containerRetryContext);
  if (context.tokensConf !== undefined) writer.writeBytes(8, context.tokensConf);
  return writer.toBuffer();
}

export function decodeYarnContainerLaunchContext(bytes: Uint8Array): YarnContainerLaunchContext {
  const reader = new ProtobufReader(bytes);
  const localResources = new Map<string, YarnLocalResource>();
  const serviceData: { key: string; value: Buffer }[] = [];
  const environment: Record<string, string> = {};
  const commands: string[] = [];
  const applicationAcls: Buffer[] = [];
  let tokens: Buffer | undefined;
  let containerRetryContext: Buffer | undefined;
  let tokensConf: Buffer | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      const entry = reader.readMessage(field);
      let key: string | undefined;
      let value: YarnLocalResource | undefined;
      for (let item = entry.nextField(); item !== null; item = entry.nextField()) {
        if (item.fieldNumber === 1) key = entry.readString(item);
        else if (item.fieldNumber === 2) value = decodeLocalResource(entry.readBytes(item));
        else entry.skipField(item);
      }
      if (key === undefined || value === undefined || key.length === 0) {
        throw new IOException('StringLocalResourceMapProto is missing a key or local resource');
      }
      if (localResources.has(key)) throw new IOException(`Container launch context repeats local resource ${key}`);
      localResources.set(key, value);
    } else if (field.fieldNumber === 2) tokens = reader.readBytes(field);
    else if (field.fieldNumber === 3) serviceData.push(decodeStringBytesMap(reader.readBytes(field)));
    else if (field.fieldNumber === 4) {
      const entry = decodeStringStringMap(reader.readBytes(field));
      environment[entry.key] = entry.value;
    } else if (field.fieldNumber === 5) commands.push(reader.readString(field));
    else if (field.fieldNumber === 6) applicationAcls.push(reader.readBytes(field));
    else if (field.fieldNumber === 7) containerRetryContext = reader.readBytes(field);
    else if (field.fieldNumber === 8) tokensConf = reader.readBytes(field);
    else reader.skipField(field);
  }
  return {
    localResources,
    serviceData,
    environment,
    commands,
    applicationAcls,
    ...(tokens === undefined ? {} : { tokens }),
    ...(containerRetryContext === undefined ? {} : { containerRetryContext }),
    ...(tokensConf === undefined ? {} : { tokensConf }),
  };
}

export function encodeStartContainersRequest(requests: readonly YarnStartContainerRequest[]): Buffer {
  const writer = new ProtobufWriter();
  for (const request of requests) {
    writer.writeMessage(1, new ProtobufWriter()
      .writeBytes(1, request.launchContext)
      .writeMessage(2, encodeYarnContainerToken(request.containerToken))
      .toBuffer());
  }
  return writer.toBuffer();
}

export function decodeStartContainersRequest(bytes: Uint8Array): YarnStartContainerRequest[] {
  const reader = new ProtobufReader(bytes);
  const requests: YarnStartContainerRequest[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber !== 1) {
      reader.skipField(field);
      continue;
    }
    const request = reader.readMessage(field);
    let launchContext: Buffer | undefined;
    let containerToken: YarnContainerToken | undefined;
    for (let item = request.nextField(); item !== null; item = request.nextField()) {
      if (item.fieldNumber === 1) launchContext = request.readBytes(item);
      else if (item.fieldNumber === 2) containerToken = decodeYarnContainerToken(request.readBytes(item));
      else request.skipField(item);
    }
    if (launchContext === undefined || containerToken === undefined) {
      throw new IOException('StartContainerRequestProto is missing container_launch_context or container_token');
    }
    requests.push({ launchContext, containerToken });
  }
  return requests;
}

export function encodeStartContainersResponse(response: YarnStartContainersResponse): Buffer {
  const writer = new ProtobufWriter();
  for (const [key, value] of response.servicesMetaData) {
    writer.writeMessage(1, new ProtobufWriter().writeString(1, key).writeBytes(2, value).toBuffer());
  }
  for (const containerId of response.succeededRequests) writer.writeMessage(2, encodeContainerId(containerId));
  for (const failure of response.failedRequests) {
    writer.writeMessage(3, encodeFailure(failure.containerId, failure.exceptionClass, failure.message));
  }
  return writer.toBuffer();
}

export function decodeStartContainersResponse(bytes: Uint8Array): YarnStartContainersResponse {
  const reader = new ProtobufReader(bytes);
  const servicesMetaData = new Map<string, Buffer>();
  const succeededRequests: YarnContainerId[] = [];
  const failedRequests: YarnContainerManagementFailure[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      const entry = decodeStringBytesMap(reader.readBytes(field));
      servicesMetaData.set(entry.key, entry.value);
    } else if (field.fieldNumber === 2) succeededRequests.push(decodeContainerId(reader.readBytes(field)));
    else if (field.fieldNumber === 3) failedRequests.push(decodeFailure(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return { servicesMetaData, succeededRequests, failedRequests };
}

export function encodeStopContainersRequest(containerIds: readonly YarnContainerId[]): Buffer {
  const writer = new ProtobufWriter();
  for (const containerId of containerIds) writer.writeMessage(1, encodeContainerId(containerId));
  return writer.toBuffer();
}

export function decodeContainerManagementContainerIdsRequest(bytes: Uint8Array): YarnContainerId[] {
  const reader = new ProtobufReader(bytes);
  const containerIds: YarnContainerId[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) containerIds.push(decodeContainerId(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return containerIds;
}

export function encodeStopContainersResponse(response: YarnStopContainersResponse): Buffer {
  const writer = new ProtobufWriter();
  for (const containerId of response.succeededRequests) writer.writeMessage(1, encodeContainerId(containerId));
  for (const failure of response.failedRequests) {
    writer.writeMessage(2, encodeFailure(failure.containerId, failure.exceptionClass, failure.message));
  }
  return writer.toBuffer();
}

export function decodeStopContainersResponse(bytes: Uint8Array): YarnStopContainersResponse {
  const reader = new ProtobufReader(bytes);
  const succeededRequests: YarnContainerId[] = [];
  const failedRequests: YarnContainerManagementFailure[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) succeededRequests.push(decodeContainerId(reader.readBytes(field)));
    else if (field.fieldNumber === 2) failedRequests.push(decodeFailure(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return { succeededRequests, failedRequests };
}

export function encodeGetContainerStatusesRequest(containerIds: readonly YarnContainerId[]): Buffer {
  const writer = new ProtobufWriter();
  for (const containerId of containerIds) writer.writeMessage(1, encodeContainerId(containerId));
  return writer.toBuffer();
}

export function encodeGetContainerStatusesResponse(response: YarnGetContainerStatusesResponse): Buffer {
  const writer = new ProtobufWriter();
  for (const status of response.statuses) writer.writeMessage(1, encodeContainerStatus(status));
  for (const failure of response.failedRequests) {
    writer.writeMessage(2, encodeFailure(failure.containerId, failure.exceptionClass, failure.message));
  }
  return writer.toBuffer();
}

export function decodeGetContainerStatusesResponse(bytes: Uint8Array): YarnGetContainerStatusesResponse {
  const reader = new ProtobufReader(bytes);
  const statuses: YarnContainerStatus[] = [];
  const failedRequests: YarnContainerManagementFailure[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) statuses.push(decodeContainerStatus(reader.readBytes(field)));
    else if (field.fieldNumber === 2) failedRequests.push(decodeFailure(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return { statuses, failedRequests };
}

function encodeFailure(containerId: YarnContainerId, exceptionClass: string, message: string): Buffer {
  const exception = new ProtobufWriter()
    .writeString(1, message)
    .writeString(3, exceptionClass)
    .toBuffer();
  return new ProtobufWriter()
    .writeMessage(1, encodeContainerId(containerId))
    .writeMessage(2, exception)
    .toBuffer();
}

function decodeFailure(bytes: Uint8Array): YarnContainerManagementFailure {
  const reader = new ProtobufReader(bytes);
  let containerId: YarnContainerId | undefined;
  let encodedException: Buffer | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) containerId = decodeContainerId(reader.readBytes(field));
    else if (field.fieldNumber === 2) encodedException = reader.readBytes(field);
    else reader.skipField(field);
  }
  if (containerId === undefined || encodedException === undefined) {
    throw new IOException('ContainerExceptionMapProto is missing container_id or exception');
  }
  const exception = new ProtobufReader(encodedException);
  let message = '';
  let exceptionClass = '';
  for (let field = exception.nextField(); field !== null; field = exception.nextField()) {
    if (field.fieldNumber === 1) message = exception.readString(field);
    else if (field.fieldNumber === 3) exceptionClass = exception.readString(field);
    else exception.skipField(field);
  }
  return { containerId, exceptionClass, message, encodedException };
}

function decodeStringBytesMap(bytes: Uint8Array): { readonly key: string; readonly value: Buffer } {
  const reader = new ProtobufReader(bytes);
  let key: string | undefined;
  let value: Buffer | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) key = reader.readString(field);
    else if (field.fieldNumber === 2) value = reader.readBytes(field);
    else reader.skipField(field);
  }
  if (key === undefined || value === undefined) throw new IOException('StringBytesMapProto is missing key or value');
  return { key, value };
}

function encodeLocalResource(resource: YarnLocalResource): Buffer {
  const url = new ProtobufWriter();
  if (resource.resource.scheme !== undefined) url.writeString(1, resource.resource.scheme);
  if (resource.resource.host !== undefined) url.writeString(2, resource.resource.host);
  if (resource.resource.port !== undefined) url.writeInt32(3, resource.resource.port);
  url.writeString(4, resource.resource.file);
  if (resource.resource.userInfo !== undefined) url.writeString(5, resource.resource.userInfo);
  const writer = new ProtobufWriter()
    .writeMessage(1, url.toBuffer())
    .writeInt64(2, resource.size)
    .writeInt64(3, resource.timestamp)
    .writeEnum(4, resource.type)
    .writeEnum(5, resource.visibility);
  if (resource.pattern !== undefined) writer.writeString(6, resource.pattern);
  if (resource.shouldBeUploadedToSharedCache !== undefined) {
    writer.writeBool(7, resource.shouldBeUploadedToSharedCache);
  }
  return writer.toBuffer();
}

function decodeLocalResource(bytes: Uint8Array): YarnLocalResource {
  const reader = new ProtobufReader(bytes);
  let resourceUrl: YarnResourceUrl | undefined;
  let size = 0n;
  let timestamp = 0n;
  let type: YarnLocalResourceType | undefined;
  let visibility: YarnLocalResourceVisibility | undefined;
  let pattern: string | undefined;
  let shouldBeUploadedToSharedCache: boolean | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) resourceUrl = decodeResourceUrl(reader.readBytes(field));
    else if (field.fieldNumber === 2) size = reader.readInt64(field);
    else if (field.fieldNumber === 3) timestamp = reader.readInt64(field);
    else if (field.fieldNumber === 4) type = reader.readEnum(field) as YarnLocalResourceType;
    else if (field.fieldNumber === 5) visibility = reader.readEnum(field) as YarnLocalResourceVisibility;
    else if (field.fieldNumber === 6) pattern = reader.readString(field);
    else if (field.fieldNumber === 7) shouldBeUploadedToSharedCache = reader.readBool(field);
    else reader.skipField(field);
  }
  if (resourceUrl === undefined || type === undefined || visibility === undefined) {
    throw new IOException('LocalResourceProto is missing its resource URL, type, or visibility');
  }
  if (!Object.values(YarnLocalResourceType).includes(type)) {
    throw new IOException(`LocalResourceProto has unknown resource type ${type}`);
  }
  if (!Object.values(YarnLocalResourceVisibility).includes(visibility)) {
    throw new IOException(`LocalResourceProto has unknown visibility ${visibility}`);
  }
  return {
    resource: resourceUrl,
    size,
    timestamp,
    type,
    visibility,
    ...(pattern === undefined ? {} : { pattern }),
    ...(shouldBeUploadedToSharedCache === undefined ? {} : { shouldBeUploadedToSharedCache }),
  };
}

function decodeResourceUrl(bytes: Uint8Array): YarnResourceUrl {
  const reader = new ProtobufReader(bytes);
  let scheme: string | undefined;
  let host: string | undefined;
  let port: number | undefined;
  let file: string | undefined;
  let userInfo: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) scheme = reader.readString(field);
    else if (field.fieldNumber === 2) host = reader.readString(field);
    else if (field.fieldNumber === 3) port = reader.readInt32(field);
    else if (field.fieldNumber === 4) file = reader.readString(field);
    else if (field.fieldNumber === 5) userInfo = reader.readString(field);
    else reader.skipField(field);
  }
  if (file === undefined) throw new IOException('URLProto is missing its file path');
  return {
    file,
    ...(scheme === undefined ? {} : { scheme }),
    ...(host === undefined ? {} : { host }),
    ...(port === undefined ? {} : { port }),
    ...(userInfo === undefined ? {} : { userInfo }),
  };
}

function decodeStringStringMap(bytes: Uint8Array): { readonly key: string; readonly value: string } {
  const reader = new ProtobufReader(bytes);
  let key: string | undefined;
  let value: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) key = reader.readString(field);
    else if (field.fieldNumber === 2) value = reader.readString(field);
    else reader.skipField(field);
  }
  if (key === undefined || value === undefined) throw new IOException('StringStringMapProto is missing its key or value');
  return { key, value };
}
