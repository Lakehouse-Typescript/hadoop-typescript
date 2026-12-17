import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { decodeResource, encodeResource, type YarnResource } from './application-client-protocol.js';
import { decodeNodeId, encodeNodeId, nodeIdKey, type YarnNodeId } from './resource-tracker-protocol.js';

export interface YarnNodeResourceUpdate {
  readonly nodeId: YarnNodeId;
  readonly resource: YarnResource;
  readonly overCommitTimeoutMs?: number;
}

export function encodeYarnNodeResourceUpdates(updates: readonly YarnNodeResourceUpdate[], subClusterId?: string): Buffer {
  const writer = new ProtobufWriter();
  for (const update of updates) {
    const timeout = update.overCommitTimeoutMs ?? -1;
    if (!Number.isInteger(timeout) || timeout < -2_147_483_648 || timeout > 2_147_483_647) {
      throw new RangeError('YARN overcommit timeout must be a signed 32-bit integer');
    }
    const option = new ProtobufWriter().writeMessage(1, encodeResource(update.resource)).writeInt32(2, timeout);
    writer.writeMessage(1, new ProtobufWriter().writeMessage(1, encodeNodeId(update.nodeId))
      .writeMessage(2, option.toBuffer()).toBuffer());
  }
  if (subClusterId !== undefined) writer.writeString(2, subClusterId);
  return writer.toBuffer();
}

export function decodeYarnNodeResourceUpdates(bytes: Uint8Array): YarnNodeResourceUpdate[] {
  const reader = new ProtobufReader(bytes);
  const updates = new Map<string, YarnNodeResourceUpdate>();
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber !== 1) { reader.skipField(field); continue; }
    const entry = reader.readMessage(field);
    let nodeId: YarnNodeId | undefined;
    let option: Uint8Array | undefined;
    for (let item = entry.nextField(); item !== null; item = entry.nextField()) {
      if (item.fieldNumber === 1) nodeId = decodeNodeId(entry.readBytes(item));
      else if (item.fieldNumber === 2) option = entry.readBytes(item);
      else entry.skipField(item);
    }
    if (nodeId === undefined || option === undefined) {
      throw new IOException('NodeResourceMapProto is missing node_id or resource_option');
    }
    const optionReader = new ProtobufReader(option);
    let resource: YarnResource | undefined;
    let overCommitTimeoutMs = 0;
    for (let item = optionReader.nextField(); item !== null; item = optionReader.nextField()) {
      if (item.fieldNumber === 1) resource = decodeResource(optionReader.readBytes(item));
      else if (item.fieldNumber === 2) overCommitTimeoutMs = optionReader.readInt32(item);
      else optionReader.skipField(item);
    }
    if (resource === undefined) throw new IOException('ResourceOptionProto is missing resource');
    updates.set(nodeIdKey(nodeId), { nodeId, resource, overCommitTimeoutMs });
  }
  return [...updates.values()];
}

