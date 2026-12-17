import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { decodeNodeId, encodeNodeId, type YarnNodeId } from './resource-tracker-protocol.js';

export enum YarnDecommissionType {
  NORMAL = 1,
  GRACEFUL = 2,
  FORCEFUL = 3,
}

export interface YarnRefreshNodesOptions {
  readonly decommissionType?: YarnDecommissionType;
  readonly decommissionTimeoutSeconds?: number;
}

export function encodeYarnRefreshNodesRequest(options: YarnRefreshNodesOptions = {}): Buffer {
  const writer = new ProtobufWriter();
  if (options.decommissionType !== undefined) writer.writeEnum(1, options.decommissionType);
  if (options.decommissionTimeoutSeconds !== undefined) writer.writeInt32(2, options.decommissionTimeoutSeconds);
  return writer.toBuffer();
}

export function decodeYarnRefreshNodesRequest(bytes: Uint8Array): YarnRefreshNodesOptions {
  const reader = new ProtobufReader(bytes);
  let decommissionType = YarnDecommissionType.NORMAL;
  let decommissionTimeoutSeconds: number | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) decommissionType = reader.readEnum(field) as YarnDecommissionType;
    else if (field.fieldNumber === 2) decommissionTimeoutSeconds = reader.readInt32(field);
    else reader.skipField(field);
  }
  if (![YarnDecommissionType.NORMAL, YarnDecommissionType.GRACEFUL, YarnDecommissionType.FORCEFUL].includes(decommissionType)) {
    throw new IOException('Unknown YARN decommission type: ' + decommissionType);
  }
  return { decommissionType, ...(decommissionTimeoutSeconds === undefined ? {} : { decommissionTimeoutSeconds }) };
}

export function encodeYarnDecommissioningNodes(nodes: readonly YarnNodeId[]): Buffer {
  const writer = new ProtobufWriter();
  for (const node of nodes) writer.writeMessage(1, encodeNodeId(node));
  return writer.toBuffer();
}

export function decodeYarnDecommissioningNodes(bytes: Uint8Array): YarnNodeId[] {
  const reader = new ProtobufReader(bytes);
  const nodes: YarnNodeId[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) nodes.push(decodeNodeId(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return nodes;
}
