import { ProtobufReader, ProtobufWriter } from '../../src/common/io/index.js';

// Add a future field to each explicitly described nested protobuf message.
export function addProtobufForwardFields(bytes, nestedFields = {}) {
  const reader = new ProtobufReader(bytes);
  const parts = [];
  for (;;) {
    const start = reader.position;
    const field = reader.nextField();
    if (field === null) break;
    const nested = nestedFields[field.fieldNumber];
    if (nested !== undefined) {
      const message = reader.readBytes(field);
      parts.push(new ProtobufWriter().writeBytes(field.fieldNumber, addProtobufForwardFields(message, nested)).toBuffer());
    } else {
      reader.skipField(field);
      parts.push(Buffer.from(bytes).subarray(start, reader.position));
    }
  }
  parts.push(new ProtobufWriter().writeUInt32(99, 42).toBuffer());
  return Buffer.concat(parts);
}
