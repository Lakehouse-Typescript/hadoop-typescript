import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';

export interface YarnNodeId {
  readonly host: string;
  readonly port: number;
}

export function encodeNodeId(nodeId: YarnNodeId): Buffer {
  return new ProtobufWriter().writeString(1, nodeId.host).writeInt32(2, nodeId.port).toBuffer();
}

export function decodeNodeId(bytes: Uint8Array): YarnNodeId {
  const reader = new ProtobufReader(bytes);
  let host: string | undefined;
  let port: number | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) host = reader.readString(field);
    else if (field.fieldNumber === 2) port = reader.readInt32(field);
    else reader.skipField(field);
  }
  if (host === undefined || port === undefined) throw new IOException('NodeIdProto is missing host or port');
  validateNodeId({ host, port });
  return { host, port };
}

function validateNodeId(nodeId: YarnNodeId): void {
  if (nodeId.host.length === 0) throw new IOException('NodeManager host must not be empty');
  validatePort(nodeId.port, 'NodeManager port');
}

export function validatePort(port: number, label: string): void {
  if (!Number.isInteger(port) || port < 0 || port > 0xffff) throw new IOException(`Invalid ${label}: ${port}`);
}
