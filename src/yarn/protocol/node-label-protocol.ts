import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { decodeNodeId, encodeNodeId, type YarnNodeId } from './resource-tracker-protocol.js';
import { decodeNodeLabel, encodeNodeLabel } from './node-label-record.js';
import type { YarnNodeLabel } from './node-label-record.js';

export { decodeNodeLabel, encodeNodeLabel } from './node-label-record.js';
export type { YarnNodeLabel } from './node-label-record.js';

export const RESOURCE_MANAGER_ADMINISTRATION_PROTOCOL_NAME =
  'org.apache.hadoop.yarn.server.api.ResourceManagerAdministrationProtocolPB';
export const RESOURCE_MANAGER_ADMINISTRATION_PROTOCOL_VERSION = 1n;

export interface YarnNodeIdToLabels {
  readonly nodeId: YarnNodeId;
  readonly labels: readonly string[];
}

export interface YarnLabelsToNodeIds {
  readonly label: string;
  readonly nodeIds: readonly YarnNodeId[];
}

export interface YarnReplaceLabelsOnNodesRequest {
  readonly mappings: readonly YarnNodeIdToLabels[];
  readonly failOnUnknownNodes: boolean;
}

export function encodeNodeIdToLabels(mapping: YarnNodeIdToLabels): Buffer {
  const writer = new ProtobufWriter().writeMessage(1, encodeNodeId(mapping.nodeId));
  for (const label of mapping.labels) writer.writeString(2, label);
  return writer.toBuffer();
}

export function decodeNodeIdToLabels(bytes: Uint8Array): YarnNodeIdToLabels {
  const reader = new ProtobufReader(bytes);
  let nodeId: YarnNodeId | undefined;
  const labels: string[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) nodeId = decodeNodeId(reader.readBytes(field));
    else if (field.fieldNumber === 2) labels.push(reader.readString(field));
    else reader.skipField(field);
  }
  if (nodeId === undefined) throw new IOException('NodeIdToLabelsProto is missing nodeId');
  return { nodeId, labels };
}

export function decodeAddToClusterNodeLabelsRequest(bytes: Uint8Array): YarnNodeLabel[] {
  const reader = new ProtobufReader(bytes);
  const labels: YarnNodeLabel[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) labels.push({ name: reader.readString(field), exclusive: true });
    else if (field.fieldNumber === 2) labels.push(decodeNodeLabel(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return labels;
}

export function encodeAddToClusterNodeLabelsRequest(labels: readonly YarnNodeLabel[]): Buffer {
  const writer = new ProtobufWriter();
  for (const label of labels) writer.writeMessage(2, encodeNodeLabel(label));
  return writer.toBuffer();
}

export function decodeRemoveFromClusterNodeLabelsRequest(bytes: Uint8Array): string[] {
  const reader = new ProtobufReader(bytes);
  const labels: string[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) labels.push(reader.readString(field));
    else reader.skipField(field);
  }
  return labels;
}

export function encodeRemoveFromClusterNodeLabelsRequest(labels: readonly string[]): Buffer {
  const writer = new ProtobufWriter();
  for (const label of labels) writer.writeString(1, label);
  return writer.toBuffer();
}

export function encodeReplaceLabelsOnNodesRequest(mappings: readonly YarnNodeIdToLabels[]): Buffer {
  const writer = new ProtobufWriter();
  for (const mapping of mappings) writer.writeMessage(1, encodeNodeIdToLabels(mapping));
  return writer.toBuffer();
}

export function decodeReplaceLabelsOnNodesRequest(bytes: Uint8Array): YarnReplaceLabelsOnNodesRequest {
  const reader = new ProtobufReader(bytes);
  const mappings: YarnNodeIdToLabels[] = [];
  let failOnUnknownNodes = false;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) mappings.push(decodeNodeIdToLabels(reader.readBytes(field)));
    else if (field.fieldNumber === 2) failOnUnknownNodes = reader.readBool(field);
    else reader.skipField(field);
  }
  return { mappings, failOnUnknownNodes };
}

export function encodeGetNodesToLabelsResponse(mappings: readonly YarnNodeIdToLabels[]): Buffer {
  const writer = new ProtobufWriter();
  for (const mapping of mappings) writer.writeMessage(1, encodeNodeIdToLabels(mapping));
  return writer.toBuffer();
}

export function decodeGetNodesToLabelsResponse(bytes: Uint8Array): YarnNodeIdToLabels[] {
  const reader = new ProtobufReader(bytes);
  const mappings: YarnNodeIdToLabels[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) mappings.push(decodeNodeIdToLabels(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return mappings;
}

export function decodeGetLabelsToNodesRequest(bytes: Uint8Array): string[] {
  const reader = new ProtobufReader(bytes);
  const labels: string[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) labels.push(reader.readString(field));
    else reader.skipField(field);
  }
  return labels;
}

export function encodeGetLabelsToNodesResponse(mappings: readonly YarnLabelsToNodeIds[]): Buffer {
  const writer = new ProtobufWriter();
  for (const mapping of mappings) {
    const labelMapping = new ProtobufWriter().writeString(1, mapping.label);
    for (const nodeId of mapping.nodeIds) labelMapping.writeMessage(2, encodeNodeId(nodeId));
    writer.writeMessage(1, labelMapping.toBuffer());
  }
  return writer.toBuffer();
}

export function decodeGetLabelsToNodesResponse(bytes: Uint8Array): YarnLabelsToNodeIds[] {
  const reader = new ProtobufReader(bytes);
  const mappings: YarnLabelsToNodeIds[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber !== 1) {
      reader.skipField(field);
      continue;
    }
    const mapping = reader.readMessage(field);
    let label: string | undefined;
    const nodeIds: YarnNodeId[] = [];
    for (let mappingField = mapping.nextField(); mappingField !== null; mappingField = mapping.nextField()) {
      if (mappingField.fieldNumber === 1) label = mapping.readString(mappingField);
      else if (mappingField.fieldNumber === 2) nodeIds.push(decodeNodeId(mapping.readBytes(mappingField)));
      else mapping.skipField(mappingField);
    }
    if (label === undefined) throw new IOException('LabelsToNodeIdsProto is missing nodeLabels');
    mappings.push({ label, nodeIds });
  }
  return mappings;
}

export function encodeGetClusterNodeLabelsResponse(labels: readonly YarnNodeLabel[]): Buffer {
  const writer = new ProtobufWriter();
  for (const label of labels) {
    writer.writeString(1, label.name).writeMessage(2, encodeNodeLabel(label));
  }
  return writer.toBuffer();
}

export function decodeGetClusterNodeLabelsResponse(bytes: Uint8Array): YarnNodeLabel[] {
  const reader = new ProtobufReader(bytes);
  const labels = new Map<string, YarnNodeLabel>();
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      const name = reader.readString(field);
      labels.set(name, { name, exclusive: true });
    } else if (field.fieldNumber === 2) {
      const label = decodeNodeLabel(reader.readBytes(field));
      labels.set(label.name, label);
    } else reader.skipField(field);
  }
  return [...labels.values()];
}
