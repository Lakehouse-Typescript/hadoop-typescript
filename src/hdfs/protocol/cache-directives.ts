import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';

export const HDFS_CACHE_MAX_RELATIVE_EXPIRY_MS = 0x7fff_ffff_ffff_ffffn / 4n;
export const HDFS_CACHE_UNLIMITED = 0x7fff_ffff_ffff_ffffn;

export interface HdfsCacheExpiration {
  readonly millis: bigint;
  readonly relative: boolean;
}

export interface HdfsCacheDirectiveInfo {
  readonly id?: bigint;
  readonly path?: string;
  readonly replication?: number;
  readonly pool?: string;
  readonly expiration?: HdfsCacheExpiration;
}

export interface HdfsCachePoolInfo {
  readonly poolName: string;
  readonly ownerName?: string;
  readonly groupName?: string;
  readonly mode?: number;
  readonly limit?: bigint;
  readonly maxRelativeExpiryMs?: bigint;
  readonly defaultReplication?: number;
}

export interface HdfsCacheDirectiveStats {
  readonly bytesNeeded: bigint;
  readonly bytesCached: bigint;
  readonly filesNeeded: bigint;
  readonly filesCached: bigint;
  readonly hasExpired: boolean;
}

export interface HdfsCachePoolStats {
  readonly bytesNeeded: bigint;
  readonly bytesCached: bigint;
  readonly bytesOverlimit: bigint;
  readonly filesNeeded: bigint;
  readonly filesCached: bigint;
}

export interface HdfsCacheDirectiveEntry {
  readonly info: HdfsCacheDirectiveInfo;
  readonly stats: HdfsCacheDirectiveStats;
}

export interface HdfsCachePoolEntry {
  readonly info: HdfsCachePoolInfo;
  readonly stats: HdfsCachePoolStats;
}

export interface HdfsCachePage<T> {
  readonly entries: readonly T[];
  readonly hasMore: boolean;
}

export function encodeHdfsCacheDirectiveInfo(info: HdfsCacheDirectiveInfo): Buffer {
  const writer = new ProtobufWriter();
  if (info.id !== undefined) writer.writeInt64(1, info.id);
  if (info.path !== undefined) writer.writeString(2, info.path);
  if (info.replication !== undefined) writer.writeUInt32(3, info.replication);
  if (info.pool !== undefined) writer.writeString(4, info.pool);
  if (info.expiration !== undefined) writer.writeMessage(5, new ProtobufWriter()
    .writeInt64(1, info.expiration.millis).writeBool(2, info.expiration.relative).toBuffer());
  return writer.toBuffer();
}

export function decodeHdfsCacheDirectiveInfo(bytes: Uint8Array): HdfsCacheDirectiveInfo {
  const reader = new ProtobufReader(bytes);
  let id: bigint | undefined, path: string | undefined, replication: number | undefined;
  let pool: string | undefined, expiration: HdfsCacheExpiration | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) id = reader.readInt64(field);
    else if (field.fieldNumber === 2) path = reader.readString(field);
    else if (field.fieldNumber === 3) replication = reader.readUInt32(field);
    else if (field.fieldNumber === 4) pool = reader.readString(field);
    else if (field.fieldNumber === 5) {
      const value = reader.readMessage(field);
      let millis: bigint | undefined, relative: boolean | undefined;
      for (let item = value.nextField(); item !== null; item = value.nextField()) {
        if (item.fieldNumber === 1) millis = value.readInt64(item);
        else if (item.fieldNumber === 2) relative = value.readBool(item);
        else value.skipField(item);
      }
      if (millis === undefined || relative === undefined) throw new IOException('Cache expiration is incomplete');
      expiration = { millis, relative };
    } else reader.skipField(field);
  }
  return {
    ...(id === undefined ? {} : { id }), ...(path === undefined ? {} : { path }),
    ...(replication === undefined ? {} : { replication }), ...(pool === undefined ? {} : { pool }),
    ...(expiration === undefined ? {} : { expiration }),
  };
}

export function encodeHdfsCachePoolInfo(info: HdfsCachePoolInfo): Buffer {
  const writer = new ProtobufWriter().writeString(1, info.poolName);
  if (info.ownerName !== undefined) writer.writeString(2, info.ownerName);
  if (info.groupName !== undefined) writer.writeString(3, info.groupName);
  if (info.mode !== undefined) writer.writeInt32(4, info.mode);
  if (info.limit !== undefined) writer.writeInt64(5, info.limit);
  if (info.maxRelativeExpiryMs !== undefined) writer.writeInt64(6, info.maxRelativeExpiryMs);
  if (info.defaultReplication !== undefined) writer.writeUInt32(7, info.defaultReplication);
  return writer.toBuffer();
}

export function decodeHdfsCachePoolInfo(bytes: Uint8Array): HdfsCachePoolInfo {
  const reader = new ProtobufReader(bytes);
  let poolName: string | undefined, ownerName: string | undefined, groupName: string | undefined;
  let mode: number | undefined, limit: bigint | undefined, maxRelativeExpiryMs: bigint | undefined;
  let defaultReplication: number | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) poolName = reader.readString(field);
    else if (field.fieldNumber === 2) ownerName = reader.readString(field);
    else if (field.fieldNumber === 3) groupName = reader.readString(field);
    else if (field.fieldNumber === 4) mode = reader.readInt32(field);
    else if (field.fieldNumber === 5) limit = reader.readInt64(field);
    else if (field.fieldNumber === 6) maxRelativeExpiryMs = reader.readInt64(field);
    else if (field.fieldNumber === 7) defaultReplication = reader.readUInt32(field);
    else reader.skipField(field);
  }
  if (poolName === undefined) throw new IOException('Cache pool name is missing');
  return {
    poolName, ...(ownerName === undefined ? {} : { ownerName }), ...(groupName === undefined ? {} : { groupName }),
    ...(mode === undefined ? {} : { mode }), ...(limit === undefined ? {} : { limit }),
    ...(maxRelativeExpiryMs === undefined ? {} : { maxRelativeExpiryMs }),
    ...(defaultReplication === undefined ? {} : { defaultReplication }),
  };
}

export function encodeHdfsCacheDirectiveRequest(info: HdfsCacheDirectiveInfo, force = false): Buffer {
  const writer = new ProtobufWriter().writeMessage(1, encodeHdfsCacheDirectiveInfo(info));
  if (force) writer.writeUInt32(2, 1);
  return writer.toBuffer();
}

export function decodeHdfsCacheDirectiveRequest(bytes: Uint8Array): { info: HdfsCacheDirectiveInfo; force: boolean } {
  const reader = new ProtobufReader(bytes);
  let info: HdfsCacheDirectiveInfo | undefined, flags = 0;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) info = decodeHdfsCacheDirectiveInfo(reader.readBytes(field));
    else if (field.fieldNumber === 2) flags = reader.readUInt32(field);
    else reader.skipField(field);
  }
  if (info === undefined || (flags & ~1) !== 0) throw new IOException('Invalid cache directive request');
  return { info, force: (flags & 1) !== 0 };
}

export function encodeHdfsCacheDirectiveListRequest(previous: bigint, filter: HdfsCacheDirectiveInfo): Buffer {
  return new ProtobufWriter().writeInt64(1, previous).writeMessage(2, encodeHdfsCacheDirectiveInfo(filter)).toBuffer();
}

export function decodeHdfsCacheDirectiveListRequest(bytes: Uint8Array): { previous: bigint; filter: HdfsCacheDirectiveInfo } {
  const reader = new ProtobufReader(bytes);
  let previous: bigint | undefined, filter: HdfsCacheDirectiveInfo | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) previous = reader.readInt64(field);
    else if (field.fieldNumber === 2) filter = decodeHdfsCacheDirectiveInfo(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (previous === undefined || filter === undefined) throw new IOException('Cache directive list request is incomplete');
  return { previous, filter };
}

export function encodeHdfsCachePoolRequest(info: HdfsCachePoolInfo): Buffer {
  return new ProtobufWriter().writeMessage(1, encodeHdfsCachePoolInfo(info)).toBuffer();
}

export function decodeHdfsCachePoolRequest(bytes: Uint8Array): HdfsCachePoolInfo {
  const reader = new ProtobufReader(bytes);
  let info: HdfsCachePoolInfo | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) info = decodeHdfsCachePoolInfo(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (info === undefined) throw new IOException('Cache pool info is missing');
  return info;
}

export function encodeHdfsCacheDirectivePage(page: HdfsCachePage<HdfsCacheDirectiveEntry>): Buffer {
  const writer = new ProtobufWriter();
  for (const { info, stats } of page.entries) {
    const encodedStats = new ProtobufWriter().writeInt64(1, stats.bytesNeeded).writeInt64(2, stats.bytesCached)
      .writeInt64(3, stats.filesNeeded).writeInt64(4, stats.filesCached).writeBool(5, stats.hasExpired);
    writer.writeMessage(1, new ProtobufWriter().writeMessage(1, encodeHdfsCacheDirectiveInfo(info))
      .writeMessage(2, encodedStats).toBuffer());
  }
  return writer.writeBool(2, page.hasMore).toBuffer();
}

export function decodeHdfsCacheDirectivePage(bytes: Uint8Array): HdfsCachePage<HdfsCacheDirectiveEntry> {
  const reader = new ProtobufReader(bytes);
  const entries: HdfsCacheDirectiveEntry[] = [];
  let hasMore: boolean | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      const entry = reader.readMessage(field);
      let info: HdfsCacheDirectiveInfo | undefined, stats: HdfsCacheDirectiveStats | undefined;
      for (let item = entry.nextField(); item !== null; item = entry.nextField()) {
        if (item.fieldNumber === 1) info = decodeHdfsCacheDirectiveInfo(entry.readBytes(item));
        else if (item.fieldNumber === 2) {
          const value = entry.readMessage(item);
          let bytesNeeded = 0n, bytesCached = 0n, filesNeeded = 0n, filesCached = 0n, hasExpired = false;
          for (let tag = value.nextField(); tag !== null; tag = value.nextField()) {
            if (tag.fieldNumber === 1) bytesNeeded = value.readInt64(tag);
            else if (tag.fieldNumber === 2) bytesCached = value.readInt64(tag);
            else if (tag.fieldNumber === 3) filesNeeded = value.readInt64(tag);
            else if (tag.fieldNumber === 4) filesCached = value.readInt64(tag);
            else if (tag.fieldNumber === 5) hasExpired = value.readBool(tag);
            else value.skipField(tag);
          }
          stats = { bytesNeeded, bytesCached, filesNeeded, filesCached, hasExpired };
        } else entry.skipField(item);
      }
      if (info === undefined || stats === undefined) throw new IOException('Cache directive entry is incomplete');
      entries.push({ info, stats });
    } else if (field.fieldNumber === 2) hasMore = reader.readBool(field);
    else reader.skipField(field);
  }
  if (hasMore === undefined) throw new IOException('Cache directive page is missing hasMore');
  return { entries, hasMore };
}

export function encodeHdfsCachePoolPage(page: HdfsCachePage<HdfsCachePoolEntry>): Buffer {
  const writer = new ProtobufWriter();
  for (const { info, stats } of page.entries) {
    const encodedStats = new ProtobufWriter().writeInt64(1, stats.bytesNeeded).writeInt64(2, stats.bytesCached)
      .writeInt64(3, stats.bytesOverlimit).writeInt64(4, stats.filesNeeded).writeInt64(5, stats.filesCached);
    writer.writeMessage(1, new ProtobufWriter().writeMessage(1, encodeHdfsCachePoolInfo(info))
      .writeMessage(2, encodedStats).toBuffer());
  }
  return writer.writeBool(2, page.hasMore).toBuffer();
}

export function decodeHdfsCachePoolPage(bytes: Uint8Array): HdfsCachePage<HdfsCachePoolEntry> {
  const reader = new ProtobufReader(bytes);
  const entries: HdfsCachePoolEntry[] = [];
  let hasMore: boolean | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) {
      const entry = reader.readMessage(field);
      let info: HdfsCachePoolInfo | undefined, stats: HdfsCachePoolStats | undefined;
      for (let item = entry.nextField(); item !== null; item = entry.nextField()) {
        if (item.fieldNumber === 1) info = decodeHdfsCachePoolInfo(entry.readBytes(item));
        else if (item.fieldNumber === 2) {
          const value = entry.readMessage(item);
          const fields = new Map<number, bigint>();
          for (let tag = value.nextField(); tag !== null; tag = value.nextField()) {
            if (tag.fieldNumber >= 1 && tag.fieldNumber <= 5) fields.set(tag.fieldNumber, value.readInt64(tag));
            else value.skipField(tag);
          }
          stats = { bytesNeeded: fields.get(1) ?? 0n, bytesCached: fields.get(2) ?? 0n,
            bytesOverlimit: fields.get(3) ?? 0n, filesNeeded: fields.get(4) ?? 0n, filesCached: fields.get(5) ?? 0n };
        } else entry.skipField(item);
      }
      if (info === undefined || stats === undefined) throw new IOException('Cache pool entry is incomplete');
      entries.push({ info, stats });
    } else if (field.fieldNumber === 2) hasMore = reader.readBool(field);
    else reader.skipField(field);
  }
  if (hasMore === undefined) throw new IOException('Cache pool page is missing hasMore');
  return { entries, hasMore };
}
