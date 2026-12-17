import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';

export function encodeYarnGetGroupsForUserRequest(user: string): Buffer {
  return new ProtobufWriter().writeString(1, user).toBuffer();
}

export function decodeYarnGetGroupsForUserRequest(bytes: Uint8Array): string {
  const reader = new ProtobufReader(bytes);
  let user: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) user = reader.readString(field);
    else reader.skipField(field);
  }
  if (user === undefined) throw new IOException('GetGroupsForUserRequestProto is missing user');
  return user;
}

export function encodeYarnGetGroupsForUserResponse(groups: readonly string[]): Buffer {
  const writer = new ProtobufWriter();
  for (const group of groups) writer.writeString(1, group);
  return writer.toBuffer();
}

export function decodeYarnGetGroupsForUserResponse(bytes: Uint8Array): string[] {
  const reader = new ProtobufReader(bytes);
  const groups: string[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) groups.push(reader.readString(field));
    else reader.skipField(field);
  }
  return groups;
}
