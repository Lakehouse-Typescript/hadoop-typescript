import { createHash } from 'node:crypto';
import { IllegalArgumentException } from '../../common/fs/errors.js';
import { getHadoopRpcExceptionClassName } from '../../common/ipc/rpc-exception.js';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';

function hashPaths(paths: readonly string[]): Buffer {
  const hash = createHash('md5');
  for (const path of paths) hash.update(path, 'utf8');
  return hash.digest();
}

export function encodeBatchedListingKey(paths: readonly string[], index: number, startAfter: Uint8Array): Buffer {
  return new ProtobufWriter().writeBytes(1, hashPaths(paths)).writeUInt32(2, index).writeBytes(3, startAfter).toBuffer();
}

export function decodeBatchedListingKey(paths: readonly string[], key: Uint8Array): {
  readonly index: number;
  readonly startAfter: Buffer;
} {
  if (key.byteLength === 0) return { index: 0, startAfter: Buffer.alloc(0) };
  const reader = new ProtobufReader(key);
  let checksum: Buffer | undefined;
  let index: number | undefined;
  let startAfter: Buffer | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) checksum = Buffer.from(reader.readBytes(field));
    else if (field.fieldNumber === 2) index = reader.readUInt32(field);
    else if (field.fieldNumber === 3) startAfter = Buffer.from(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (checksum === undefined || index === undefined || startAfter === undefined) {
    throw new IOException('BatchedListingKeyProto is missing required fields');
  }
  if (!checksum.equals(hashPaths(paths)) || index >= paths.length) {
    throw new IllegalArgumentException('Batched listing key does not match the requested paths');
  }
  return { index: startAfter.length === 0 ? index + 1 : index, startAfter };
}

export function getBatchedListingException(error: unknown): { readonly className: string; readonly message: string } {
  const message = error instanceof Error ? error.message : 'Could not list HDFS path';
  return { className: getHadoopRpcExceptionClassName(error), message };
}
