import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { decodeResource, encodeResource, type YarnResource } from './application-client-protocol.js';

export enum YarnResourceType {
  COUNTABLE = 0,
}

export enum YarnSchedulerResourceType {
  MEMORY = 0,
  CPU = 1,
}

export interface YarnResourceTypeInfo {
  readonly name: string;
  readonly units: string;
  readonly type: YarnResourceType;
}

export function encodeYarnResourceTypeInfo(info: YarnResourceTypeInfo): Buffer {
  return new ProtobufWriter().writeString(1, info.name).writeString(2, info.units)
    .writeEnum(3, info.type).toBuffer();
}

export function decodeYarnResourceTypeInfo(bytes: Uint8Array): YarnResourceTypeInfo {
  const reader = new ProtobufReader(bytes);
  let name: string | undefined;
  let units = '';
  let type = YarnResourceType.COUNTABLE;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) name = reader.readString(field);
    else if (field.fieldNumber === 2) units = reader.readString(field);
    else if (field.fieldNumber === 3) {
      type = reader.readEnum(field);
      if (type !== YarnResourceType.COUNTABLE) throw new IOException('Unknown YARN resource type: ' + type);
    } else reader.skipField(field);
  }
  if (name === undefined) throw new IOException('ResourceTypeInfoProto is missing name');
  return { name, units, type };
}

export function encodeYarnResourceProfiles(profiles: ReadonlyMap<string, YarnResource>): Buffer {
  const writer = new ProtobufWriter();
  for (const [name, resource] of profiles) {
    writer.writeMessage(1, new ProtobufWriter().writeString(1, name)
      .writeMessage(2, encodeResource(resource)).toBuffer());
  }
  return writer.toBuffer();
}

export function decodeYarnResourceProfiles(bytes: Uint8Array): Map<string, YarnResource> {
  const reader = new ProtobufReader(bytes);
  const profiles = new Map<string, YarnResource>();
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber !== 1) { reader.skipField(field); continue; }
    const entry = reader.readMessage(field);
    let name: string | undefined;
    let resource: YarnResource | undefined;
    for (let item = entry.nextField(); item !== null; item = entry.nextField()) {
      if (item.fieldNumber === 1) name = entry.readString(item);
      else if (item.fieldNumber === 2) resource = decodeResource(entry.readBytes(item));
      else entry.skipField(item);
    }
    if (name === undefined || resource === undefined) {
      throw new IOException('ResourceProfileEntry is missing name or resources');
    }
    profiles.set(name, resource);
  }
  return profiles;
}

export function encodeYarnResourceProfileRequest(name: string): Buffer {
  return new ProtobufWriter().writeString(1, name).toBuffer();
}

export function decodeYarnResourceProfileRequest(bytes: Uint8Array): string {
  const reader = new ProtobufReader(bytes);
  let name: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) name = reader.readString(field);
    else reader.skipField(field);
  }
  if (name === undefined) throw new IOException('GetResourceProfileRequestProto is missing profile');
  return name;
}

export function encodeYarnResourceProfilesResponse(profiles: ReadonlyMap<string, YarnResource>): Buffer {
  return new ProtobufWriter().writeMessage(1, encodeYarnResourceProfiles(profiles)).toBuffer();
}

export function decodeYarnResourceProfilesResponse(bytes: Uint8Array): Map<string, YarnResource> {
  const reader = new ProtobufReader(bytes);
  let profiles: Map<string, YarnResource> | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) profiles = decodeYarnResourceProfiles(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (profiles === undefined) throw new IOException('GetAllResourceProfilesResponseProto is missing resource_profiles');
  return profiles;
}

export function encodeYarnResourceProfileResponse(resource: YarnResource): Buffer {
  return new ProtobufWriter().writeMessage(1, encodeResource(resource)).toBuffer();
}

export function decodeYarnResourceProfileResponse(bytes: Uint8Array): YarnResource {
  const reader = new ProtobufReader(bytes);
  let resource: YarnResource | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) resource = decodeResource(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (resource === undefined) throw new IOException('GetResourceProfileResponseProto is missing resources');
  return resource;
}

export function encodeYarnResourceTypeInfoResponse(types: readonly YarnResourceTypeInfo[]): Buffer {
  const writer = new ProtobufWriter();
  for (const type of types) writer.writeMessage(1, encodeYarnResourceTypeInfo(type));
  return writer.toBuffer();
}

export function decodeYarnResourceTypeInfoResponse(bytes: Uint8Array): YarnResourceTypeInfo[] {
  const reader = new ProtobufReader(bytes);
  const types: YarnResourceTypeInfo[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) types.push(decodeYarnResourceTypeInfo(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return types;
}
