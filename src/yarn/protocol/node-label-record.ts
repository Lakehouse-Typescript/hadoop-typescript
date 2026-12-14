import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';

export interface YarnNodeLabel {
  readonly name: string;
  readonly exclusive: boolean;
}

export function encodeNodeLabel(label: YarnNodeLabel): Buffer {
  return new ProtobufWriter().writeString(1, label.name).writeBool(2, label.exclusive).toBuffer();
}

export function decodeNodeLabel(bytes: Uint8Array): YarnNodeLabel {
  const reader = new ProtobufReader(bytes);
  let name: string | undefined;
  let exclusive = true;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) name = reader.readString(field);
    else if (field.fieldNumber === 2) exclusive = reader.readBool(field);
    else reader.skipField(field);
  }
  if (name === undefined) throw new IOException('NodeLabelProto is missing name');
  return { name, exclusive };
}

export function encodeNodeLabelsProto(labels: readonly YarnNodeLabel[]): Buffer {
  const writer = new ProtobufWriter();
  for (const label of labels) writer.writeMessage(1, encodeNodeLabel(label));
  return writer.toBuffer();
}

export function decodeNodeLabelsProto(bytes: Uint8Array): YarnNodeLabel[] {
  const reader = new ProtobufReader(bytes);
  const labels: YarnNodeLabel[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) labels.push(decodeNodeLabel(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return labels;
}
