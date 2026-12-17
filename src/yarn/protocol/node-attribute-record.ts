import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';

export interface YarnNodeAttribute {
  readonly prefix: string;
  readonly name: string;
  readonly value: string;
}

export function encodeYarnNodeAttribute(attribute: YarnNodeAttribute): Buffer {
  const key = new ProtobufWriter().writeString(1, attribute.prefix).writeString(2, attribute.name).toBuffer();
  return new ProtobufWriter().writeMessage(1, key).writeEnum(2, 1).writeString(3, attribute.value).toBuffer();
}

export function decodeYarnNodeAttribute(bytes: Uint8Array): YarnNodeAttribute {
  const reader = new ProtobufReader(bytes);
  let prefix = 'rm.yarn.io', name: string | undefined, value = '';
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      const key = reader.readMessage(field);
      for (let item = key.nextField(); item !== null; item = key.nextField()) {
        if (item.fieldNumber === 1) prefix = key.readString(item);
        else if (item.fieldNumber === 2) name = key.readString(item);
        else key.skipField(item);
      }
    } else if (field.fieldNumber === 2) {
      if (reader.readEnum(field) !== 1) throw new IOException('Invalid YARN node attribute type');
    } else if (field.fieldNumber === 3) value = reader.readString(field);
    else reader.skipField(field);
  }
  if (name === undefined) throw new IOException('NodeAttributeProto is missing attributeName');
  return { prefix, name, value };
}

export function encodeYarnNodeAttributes(attributes: readonly YarnNodeAttribute[]): Buffer {
  const writer = new ProtobufWriter();
  for (const attribute of attributes) writer.writeMessage(1, encodeYarnNodeAttribute(attribute));
  return writer.toBuffer();
}

export function decodeYarnNodeAttributes(bytes: Uint8Array): YarnNodeAttribute[] {
  const reader = new ProtobufReader(bytes);
  const attributes: YarnNodeAttribute[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) attributes.push(decodeYarnNodeAttribute(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return attributes;
}
