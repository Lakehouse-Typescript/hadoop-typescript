import { ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { decodeContainerId, encodeContainerId, type YarnContainerId } from './scheduling-protocol.js';

export function encodeYarnStrictPreemptionMessage(containers: readonly YarnContainerId[]): Buffer {
  const contract = new ProtobufWriter();
  for (const container of containers) {
    contract.writeMessage(1, new ProtobufWriter().writeMessage(1, encodeContainerId(container)).toBuffer());
  }
  return new ProtobufWriter().writeMessage(1, contract.toBuffer()).toBuffer();
}

export function decodeYarnStrictPreemptionMessage(bytes: Uint8Array): YarnContainerId[] {
  const reader = new ProtobufReader(bytes);
  const containers: YarnContainerId[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber !== 1) { reader.skipField(field); continue; }
    const contract = reader.readMessage(field);
    for (let item = contract.nextField(); item !== null; item = contract.nextField()) {
      if (item.fieldNumber !== 1) { contract.skipField(item); continue; }
      const container = contract.readMessage(item);
      for (let id = container.nextField(); id !== null; id = container.nextField()) {
        if (id.fieldNumber === 1) containers.push(decodeContainerId(container.readBytes(id)));
        else container.skipField(id);
      }
    }
  }
  return containers;
}
