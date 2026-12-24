import { IOException } from '../../common/io/index.js';
import { ProtobufReader, ProtobufWriter, type ProtobufFieldTag } from '../../common/io/protobuf.js';
import { validateXAttr, validateXAttrName, XAttrNamespace, type XAttr, type XAttrName } from '../../common/fs/xattr.js';

export const xAttrNamespaceToProto: Readonly<Record<XAttrNamespace, number>> = {
  [XAttrNamespace.USER]: 0,
  [XAttrNamespace.TRUSTED]: 1,
  [XAttrNamespace.SECURITY]: 2,
  [XAttrNamespace.SYSTEM]: 3,
  [XAttrNamespace.RAW]: 4,
};

export const protoToXAttrNamespace = [
  XAttrNamespace.USER,
  XAttrNamespace.TRUSTED,
  XAttrNamespace.SECURITY,
  XAttrNamespace.SYSTEM,
  XAttrNamespace.RAW,
] as const;

export function encodeXAttrProto(xAttr: XAttrName | XAttr): Buffer {
  const name = validateXAttrName(xAttr);
  const message = new ProtobufWriter()
    .writeEnum(1, xAttrNamespaceToProto[name.namespace])
    .writeString(2, name.name);
  if ('value' in xAttr && xAttr.value !== undefined) message.writeBytes(3, Buffer.from(xAttr.value));
  return message.toBuffer();
}

export function decodeXAttrProto(bytes: Uint8Array): XAttr {
  return decodeXAttrProtoReader(new ProtobufReader(bytes));
}

export function decodeXAttrProtoReader(reader: ProtobufReader): XAttr {
  let namespaceValue: number | undefined;
  let name: string | undefined;
  let value: Buffer | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) namespaceValue = reader.readEnum(field);
    else if (field.fieldNumber === 2) name = reader.readString(field);
    else if (field.fieldNumber === 3) value = Buffer.from(reader.readBytes(field));
    else reader.skipField(field);
  }
  const namespace = namespaceValue === undefined ? undefined : protoToXAttrNamespace[namespaceValue];
  if (namespace === undefined || name === undefined) throw new IOException('XAttrProto is missing a valid namespace or name');
  try {
    return validateXAttr({ namespace, name, ...(value === undefined ? {} : { value }) });
  } catch (error) {
    throw new IOException('XAttrProto contains an invalid namespace or name', { cause: error });
  }
}

export function encodeXAttrEditLogProto(src: string | undefined, xAttrs: readonly XAttr[]): Buffer {
  const message = new ProtobufWriter();
  if (src !== undefined) message.writeString(1, src);
  for (const xAttr of xAttrs) message.writeMessage(2, encodeXAttrProto(xAttr));
  return message.toDelimitedBuffer();
}

export function decodeXAttrEditLogProto(reader: ProtobufReader): { readonly src?: string; readonly xAttrs: readonly XAttr[] } {
  let src: string | undefined;
  const xAttrs: XAttr[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) src = reader.readString(field);
    else if (field.fieldNumber === 2) xAttrs.push(decodeXAttrProtoReader(reader.readMessage(field)));
    else reader.skipField(field);
  }
  return { ...(src === undefined ? {} : { src }), xAttrs };
}

export function decodeXAttrProtoField(reader: ProtobufReader, tag: ProtobufFieldTag): XAttr {
  return decodeXAttrProtoReader(reader.readMessage(tag));
}
