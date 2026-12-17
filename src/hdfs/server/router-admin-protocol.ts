import { IOException, ProtobufWriter } from '../../common/io/index.js';
import type { HdfsRouterMount } from './federation-router.js';
import {
  readRouterFields, routerBytes, routerField, routerText, routerUInt, type RouterWireField,
} from './router-protocol.js';

export const ROUTER_ADMIN_PROTOCOL_NAME = 'org.apache.hadoop.hdfs.protocolPB.RouterAdminProtocol';
export const ROUTER_ADMIN_PROTOCOL_VERSION = 1;
export const ROUTER_ADMIN_METHODS = [
  'addMountTableEntry', 'addMountTableEntries', 'updateMountTableEntry',
  'removeMountTableEntry', 'getMountTableEntries', 'refreshMountTableEntries',
  'enterSafeMode', 'leaveSafeMode', 'getSafeMode', 'getDestination',
  'disableNameservice', 'enableNameservice', 'getDisabledNameservices',
  'refreshSuperUserGroupsConfiguration',
] as const;

export function decodeRouterAdminMount(data: Uint8Array): HdfsRouterMount {
  const fields = readRouterFields(data, 14);
  const destinations = fields.filter((field) => field.number === 2);
  if (destinations.length !== 1) throw new IOException('Router mounts require exactly one destination');
  const destination = readRouterFields(routerBytes(destinations[0]), 2);
  const readOnly = optionalBool(fields, 5);
  const faultTolerant = optionalBool(fields, 14);
  if (faultTolerant === true) throw new IOException('Fault tolerant mounts require multiple destinations');
  const order = optionalNumber(fields, 6, 5);
  const mode = optionalNumber(fields, 12, 0o7777);
  const createdAt = optionalNumber(fields, 3, Number.MAX_SAFE_INTEGER);
  const modifiedAt = optionalNumber(fields, 4, Number.MAX_SAFE_INTEGER);
  const owner = optionalText(fields, 10);
  const group = optionalText(fields, 11);
  const quota = routerField(fields, 13, false);
  if (quota !== undefined) {
    const values = readRouterFields(routerBytes(quota), 5);
    const reset = (1n << 64n) - 1n;
    const types = routerField(values, 5, false);
    if (routerUInt(routerField(values, 2)) !== reset || routerUInt(routerField(values, 4)) !== reset
      || (types !== undefined && readRouterFields(routerBytes(types), 1).length !== 0)) {
      throw new IOException('Mount table quotas require a quota manager');
    }
  }
  return {
    source: routerText(routerField(fields, 1)),
    nameserviceId: routerText(routerField(destination, 1)),
    destination: routerText(routerField(destination, 2)),
    ...(readOnly === undefined ? {} : { readOnly }),
    ...(order === undefined ? {} : { destinationOrder: order }),
    ...(mode === undefined ? {} : { mode }),
    ...(owner === undefined ? {} : { owner }),
    ...(group === undefined ? {} : { group }),
    ...(createdAt === undefined ? {} : { createdAt }),
    ...(modifiedAt === undefined ? {} : { modifiedAt }),
  };
}

export function encodeRouterAdminMount(mount: HdfsRouterMount, owner: string, group: string): Buffer {
  const destination = new ProtobufWriter()
    .writeString(1, mount.nameserviceId).writeString(2, mount.destination).toBuffer();
  return new ProtobufWriter().writeString(1, mount.source).writeBytes(2, destination)
    .writeUInt64(3, mount.createdAt ?? 0).writeUInt64(4, mount.modifiedAt ?? 0)
    .writeBool(5, mount.readOnly ?? false).writeEnum(6, mount.destinationOrder ?? 0)
    .writeString(10, mount.owner ?? owner).writeString(11, mount.group ?? group)
    .writeInt32(12, mount.mode ?? 0o755).toBuffer();
}

function optionalNumber(fields: readonly RouterWireField[], number: number, maximum: number): number | undefined {
  const field = routerField(fields, number, false);
  if (field === undefined) return undefined;
  const value = routerUInt(field);
  if (value > BigInt(maximum)) throw new IOException('Invalid router mount number: ' + number);
  return Number(value);
}

function optionalBool(fields: readonly RouterWireField[], number: number): boolean | undefined {
  const value = optionalNumber(fields, number, 1);
  return value === undefined ? undefined : value === 1;
}

function optionalText(fields: readonly RouterWireField[], number: number): string | undefined {
  const field = routerField(fields, number, false);
  if (field === undefined) return undefined;
  const value = routerText(field);
  if (value.length === 0 || value.length > 4096 || value.includes('\0')) {
    throw new IOException('Invalid router mount text: ' + number);
  }
  return value;
}
