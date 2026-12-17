import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { decodeYarnNodeAttribute, encodeYarnNodeAttribute, type YarnNodeAttribute } from './node-attribute-record.js';

export enum YarnNodeAttributeMappingOperation {
  REPLACE = 1,
  ADD = 2,
  REMOVE = 3,
}

export interface YarnNodeToAttributes {
  readonly node: string;
  readonly attributes: readonly YarnNodeAttribute[];
}

export interface YarnNodeAttributeMappingRequest {
  readonly operation?: YarnNodeAttributeMappingOperation;
  readonly mappings: readonly YarnNodeToAttributes[];
  readonly failOnUnknownNodes?: boolean;
}

export interface YarnNodeAttributeKey {
  readonly prefix: string;
  readonly name: string;
}

export interface YarnNodeAttributeInfo extends YarnNodeAttributeKey {
  readonly type: 'STRING';
}

export interface YarnAttributeToNodes {
  readonly attribute: YarnNodeAttributeKey;
  readonly nodes: readonly { readonly host: string; readonly value: string }[];
}

export function encodeYarnNodeAttributeMappingRequest(request: YarnNodeAttributeMappingRequest): Buffer {
  const writer = new ProtobufWriter();
  if (request.operation !== undefined) writer.writeEnum(1, request.operation);
  for (const mapping of request.mappings) {
    const entry = new ProtobufWriter().writeString(1, mapping.node);
    for (const attribute of mapping.attributes) entry.writeMessage(2, encodeYarnNodeAttribute(attribute));
    writer.writeMessage(2, entry.toBuffer());
  }
  if (request.failOnUnknownNodes !== undefined) writer.writeBool(3, request.failOnUnknownNodes);
  return writer.toBuffer();
}

export function decodeYarnNodeAttributeMappingRequest(bytes: Uint8Array): YarnNodeAttributeMappingRequest {
  const reader = new ProtobufReader(bytes);
  let operation = YarnNodeAttributeMappingOperation.REPLACE;
  let failOnUnknownNodes = false;
  const mappings: YarnNodeToAttributes[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) operation = reader.readEnum(field) as YarnNodeAttributeMappingOperation;
    else if (field.fieldNumber === 2) {
      const entry = reader.readMessage(field);
      let node = '';
      const attributes: YarnNodeAttribute[] = [];
      for (let item = entry.nextField(); item !== null; item = entry.nextField()) {
        if (item.fieldNumber === 1) node = entry.readString(item);
        else if (item.fieldNumber === 2) attributes.push(decodeYarnNodeAttribute(entry.readBytes(item)));
        else entry.skipField(item);
      }
      mappings.push({ node, attributes });
    } else if (field.fieldNumber === 3) failOnUnknownNodes = reader.readBool(field);
    else reader.skipField(field);
  }
  if (![YarnNodeAttributeMappingOperation.REPLACE, YarnNodeAttributeMappingOperation.ADD,
    YarnNodeAttributeMappingOperation.REMOVE].includes(operation)) {
    throw new IOException('Unknown YARN node attribute operation: ' + operation);
  }
  return { operation, mappings, failOnUnknownNodes };
}

export function encodeYarnNodeAttributeKeys(keys: readonly YarnNodeAttributeKey[]): Buffer {
  const writer = new ProtobufWriter();
  for (const key of keys) writer.writeMessage(1, encodeKey(key));
  return writer.toBuffer();
}

export function decodeYarnNodeAttributeKeys(bytes: Uint8Array): YarnNodeAttributeKey[] {
  const reader = new ProtobufReader(bytes);
  const keys: YarnNodeAttributeKey[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) keys.push(decodeKey(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return keys;
}

export function encodeYarnNodeAttributeInfos(attributes: readonly YarnNodeAttributeInfo[]): Buffer {
  const writer = new ProtobufWriter();
  for (const attribute of attributes) {
    writer.writeMessage(1, new ProtobufWriter().writeMessage(1, encodeKey(attribute)).writeEnum(2, 1).toBuffer());
  }
  return writer.toBuffer();
}

export function decodeYarnNodeAttributeInfos(bytes: Uint8Array): YarnNodeAttributeInfo[] {
  const reader = new ProtobufReader(bytes);
  const attributes: YarnNodeAttributeInfo[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber !== 1) { reader.skipField(field); continue; }
    const entry = reader.readMessage(field);
    let key: YarnNodeAttributeKey | undefined;
    let type: number | undefined;
    for (let item = entry.nextField(); item !== null; item = entry.nextField()) {
      if (item.fieldNumber === 1) key = decodeKey(entry.readBytes(item));
      else if (item.fieldNumber === 2) type = entry.readEnum(item);
      else entry.skipField(item);
    }
    if (key === undefined || type !== 1) throw new IOException('Invalid YARN node attribute information');
    attributes.push({ ...key, type: 'STRING' });
  }
  return attributes;
}

export function encodeYarnNodeAttributeHosts(hosts: readonly string[]): Buffer {
  const writer = new ProtobufWriter();
  for (const host of hosts) writer.writeString(1, host);
  return writer.toBuffer();
}

export function decodeYarnNodeAttributeHosts(bytes: Uint8Array): string[] {
  const reader = new ProtobufReader(bytes);
  const hosts: string[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) hosts.push(reader.readString(field));
    else reader.skipField(field);
  }
  return hosts;
}

export function decodeYarnNodeToAttributesResponse(bytes: Uint8Array): YarnNodeToAttributes[] {
  const reader = new ProtobufReader(bytes);
  const mappings: YarnNodeToAttributes[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber !== 1) { reader.skipField(field); continue; }
    const entry = reader.readMessage(field);
    let node = '';
    const attributes: YarnNodeAttribute[] = [];
    for (let item = entry.nextField(); item !== null; item = entry.nextField()) {
      if (item.fieldNumber === 1) node = entry.readString(item);
      else if (item.fieldNumber === 2) attributes.push(decodeYarnNodeAttribute(entry.readBytes(item)));
      else entry.skipField(item);
    }
    mappings.push({ node, attributes });
  }
  return mappings;
}

export function encodeYarnNodeToAttributesResponse(mappings: readonly YarnNodeToAttributes[]): Buffer {
  const writer = new ProtobufWriter();
  for (const mapping of mappings) {
    const entry = new ProtobufWriter().writeString(1, mapping.node);
    for (const attribute of mapping.attributes) entry.writeMessage(2, encodeYarnNodeAttribute(attribute));
    writer.writeMessage(1, entry.toBuffer());
  }
  return writer.toBuffer();
}

export function encodeYarnAttributesToNodes(mappings: readonly YarnAttributeToNodes[]): Buffer {
  const writer = new ProtobufWriter();
  for (const mapping of mappings) {
    const entry = new ProtobufWriter().writeMessage(1, encodeKey(mapping.attribute));
    for (const node of mapping.nodes) {
      entry.writeMessage(2, new ProtobufWriter().writeString(1, node.host).writeString(2, node.value).toBuffer());
    }
    writer.writeMessage(1, entry.toBuffer());
  }
  return writer.toBuffer();
}

export function decodeYarnAttributesToNodes(bytes: Uint8Array): YarnAttributeToNodes[] {
  const reader = new ProtobufReader(bytes);
  const mappings: YarnAttributeToNodes[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber !== 1) { reader.skipField(field); continue; }
    const entry = reader.readMessage(field);
    let attribute: YarnNodeAttributeKey | undefined;
    const nodes: { host: string; value: string }[] = [];
    for (let item = entry.nextField(); item !== null; item = entry.nextField()) {
      if (item.fieldNumber === 1) attribute = decodeKey(entry.readBytes(item));
      else if (item.fieldNumber === 2) {
        const node = entry.readMessage(item);
        let host: string | undefined, value: string | undefined;
        for (let part = node.nextField(); part !== null; part = node.nextField()) {
          if (part.fieldNumber === 1) host = node.readString(part);
          else if (part.fieldNumber === 2) value = node.readString(part);
          else node.skipField(part);
        }
        if (host === undefined || value === undefined) throw new IOException('Invalid YARN node attribute value');
        nodes.push({ host, value });
      } else entry.skipField(item);
    }
    if (attribute === undefined) throw new IOException('Missing YARN node attribute key');
    mappings.push({ attribute, nodes });
  }
  return mappings;
}

function encodeKey(key: YarnNodeAttributeKey): Buffer {
  return new ProtobufWriter().writeString(1, key.prefix).writeString(2, key.name).toBuffer();
}

function decodeKey(bytes: Uint8Array): YarnNodeAttributeKey {
  const reader = new ProtobufReader(bytes);
  let prefix = 'rm.yarn.io', name: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) prefix = reader.readString(field);
    else if (field.fieldNumber === 2) name = reader.readString(field);
    else reader.skipField(field);
  }
  if (name === undefined) throw new IOException('YARN node attribute key is missing a name');
  return { prefix, name };
}
