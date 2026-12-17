import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { IllegalArgumentException } from '../../common/fs/errors.js';
import { decodeDatanodeInfo, encodeDatanodeId, type HdfsDataNodeInfo } from './block-locations.js';
import { decodeStorageReport, encodeStorageReport, type HdfsDataNodeStorageReport } from './data-node-protocol.js';

export enum HdfsDataNodeReportType {
  ALL = 1,
  LIVE = 2,
  DEAD = 3,
  DECOMMISSIONING = 4,
  ENTERING_MAINTENANCE = 5,
  IN_MAINTENANCE = 6,
}

export enum HdfsDataNodeAdminState {
  NORMAL = 0,
  DECOMMISSION_INPROGRESS = 1,
  DECOMMISSIONED = 2,
  ENTERING_MAINTENANCE = 3,
  IN_MAINTENANCE = 4,
}

export interface HdfsDataNodeReportInfo extends HdfsDataNodeInfo {
  readonly capacity: bigint;
  readonly dfsUsed: bigint;
  readonly remaining: bigint;
  readonly blockPoolUsed: bigint;
  readonly lastUpdate: bigint;
  readonly xceiverCount: number;
  readonly nonDfsUsed: bigint;
  readonly adminState: HdfsDataNodeAdminState;
  readonly cacheCapacity: bigint;
  readonly cacheUsed: bigint;
  readonly lastUpdateMonotonic: bigint;
  readonly lastBlockReportTime: bigint;
  readonly lastBlockReportMonotonic: bigint;
  readonly numBlocks: number;
  readonly softwareVersion?: string;
}

export interface HdfsDataNodeStorageReportInfo {
  readonly dataNode: HdfsDataNodeReportInfo;
  readonly storageReports: readonly HdfsDataNodeStorageReport[];
}

export function encodeDataNodeReportRequest(type: HdfsDataNodeReportType): Buffer {
  if (!Number.isInteger(type) || type < HdfsDataNodeReportType.ALL || type > HdfsDataNodeReportType.IN_MAINTENANCE) {
    throw new IllegalArgumentException(`Invalid DataNode report type: ${type}`);
  }
  return new ProtobufWriter().writeEnum(1, type).toBuffer();
}

export function decodeDataNodeReportRequest(data: Uint8Array): HdfsDataNodeReportType {
  const reader = new ProtobufReader(data);
  let type: number | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) type = reader.readEnum(field);
    else reader.skipField(field);
  }
  if (type === undefined) throw new IOException('DataNode report request is missing its type');
  encodeDataNodeReportRequest(type);
  return type;
}

export function encodeDataNodeReportInfo(node: HdfsDataNodeReportInfo): Buffer {
  const writer = new ProtobufWriter().writeMessage(1, encodeDatanodeId(node))
    .writeUInt64(2, node.capacity).writeUInt64(3, node.dfsUsed).writeUInt64(4, node.remaining)
    .writeUInt64(5, node.blockPoolUsed).writeUInt64(6, node.lastUpdate).writeUInt32(7, node.xceiverCount)
    .writeUInt64(9, node.nonDfsUsed).writeEnum(10, node.adminState)
    .writeUInt64(11, node.cacheCapacity).writeUInt64(12, node.cacheUsed)
    .writeUInt64(13, node.lastUpdateMonotonic).writeUInt64(15, node.lastBlockReportTime)
    .writeUInt64(16, node.lastBlockReportMonotonic).writeUInt32(17, node.numBlocks);
  if (node.networkLocation !== undefined) writer.writeString(8, node.networkLocation);
  if (node.upgradeDomain !== undefined) writer.writeString(14, node.upgradeDomain);
  if (node.softwareVersion !== undefined) writer.writeString(18, node.softwareVersion);
  return writer.toBuffer();
}

export function decodeDataNodeReportInfo(data: Uint8Array): HdfsDataNodeReportInfo {
  const node = decodeDatanodeInfo(new ProtobufReader(data));
  const reader = new ProtobufReader(data);
  let capacity = 0n;
  let dfsUsed = 0n;
  let remaining = 0n;
  let blockPoolUsed = 0n;
  let lastUpdate = 0n;
  let xceiverCount = 0;
  let nonDfsUsed = 0n;
  let adminState = HdfsDataNodeAdminState.NORMAL;
  let cacheCapacity = 0n;
  let cacheUsed = 0n;
  let lastUpdateMonotonic = 0n;
  let lastBlockReportTime = 0n;
  let lastBlockReportMonotonic = 0n;
  let numBlocks = 0;
  let softwareVersion: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    switch (field.fieldNumber) {
      case 2: capacity = reader.readUInt64(field); break;
      case 3: dfsUsed = reader.readUInt64(field); break;
      case 4: remaining = reader.readUInt64(field); break;
      case 5: blockPoolUsed = reader.readUInt64(field); break;
      case 6: lastUpdate = reader.readUInt64(field); break;
      case 7: xceiverCount = reader.readUInt32(field); break;
      case 9: nonDfsUsed = reader.readUInt64(field); break;
      case 10: {
        const value = reader.readEnum(field);
        if (value >= HdfsDataNodeAdminState.NORMAL && value <= HdfsDataNodeAdminState.IN_MAINTENANCE) adminState = value;
        break;
      }
      case 11: cacheCapacity = reader.readUInt64(field); break;
      case 12: cacheUsed = reader.readUInt64(field); break;
      case 13: lastUpdateMonotonic = reader.readUInt64(field); break;
      case 15: lastBlockReportTime = reader.readUInt64(field); break;
      case 16: lastBlockReportMonotonic = reader.readUInt64(field); break;
      case 17: numBlocks = reader.readUInt32(field); break;
      case 18: softwareVersion = reader.readString(field); break;
      default: reader.skipField(field);
    }
  }
  return {
    ...node, capacity, dfsUsed, remaining, blockPoolUsed, lastUpdate, xceiverCount, nonDfsUsed, adminState,
    cacheCapacity, cacheUsed, lastUpdateMonotonic, lastBlockReportTime, lastBlockReportMonotonic, numBlocks,
    ...(softwareVersion === undefined ? {} : { softwareVersion }),
  };
}

export function encodeDataNodeReports(nodes: readonly HdfsDataNodeReportInfo[]): Buffer {
  const writer = new ProtobufWriter();
  for (const node of nodes) writer.writeMessage(1, encodeDataNodeReportInfo(node));
  return writer.toBuffer();
}

export function decodeDataNodeReports(data: Uint8Array): HdfsDataNodeReportInfo[] {
  const reader = new ProtobufReader(data);
  const nodes: HdfsDataNodeReportInfo[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) nodes.push(decodeDataNodeReportInfo(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return nodes;
}

export function encodeDataNodeStorageReports(reports: readonly HdfsDataNodeStorageReportInfo[]): Buffer {
  const writer = new ProtobufWriter();
  for (const report of reports) {
    const message = new ProtobufWriter().writeMessage(1, encodeDataNodeReportInfo(report.dataNode));
    for (const storage of report.storageReports) message.writeMessage(2, encodeStorageReport(storage));
    writer.writeMessage(1, message);
  }
  return writer.toBuffer();
}

export function decodeDataNodeStorageReports(data: Uint8Array): HdfsDataNodeStorageReportInfo[] {
  const reader = new ProtobufReader(data);
  const reports: HdfsDataNodeStorageReportInfo[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber !== 1) {
      reader.skipField(field);
      continue;
    }
    const message = reader.readMessage(field);
    let dataNode: HdfsDataNodeReportInfo | undefined;
    const storageReports: HdfsDataNodeStorageReport[] = [];
    for (let tag = message.nextField(); tag !== null; tag = message.nextField()) {
      if (tag.fieldNumber === 1) dataNode = decodeDataNodeReportInfo(message.readBytes(tag));
      else if (tag.fieldNumber === 2) storageReports.push(decodeStorageReport(message.readMessage(tag)));
      else message.skipField(tag);
    }
    if (dataNode === undefined) throw new IOException('DatanodeStorageReportProto is missing datanodeInfo');
    reports.push({ dataNode, storageReports });
  }
  return reports;
}

export function mergeDataNodeStorageReports(
  reports: readonly HdfsDataNodeStorageReportInfo[],
): HdfsDataNodeStorageReportInfo[] {
  const nodes = new Map<string, HdfsDataNodeStorageReportInfo>();
  for (const report of reports) {
    const node = report.dataNode;
    const key = `${node.ipAddress}:${node.xferPort}`;
    const previous = nodes.get(key);
    if (previous === undefined) {
      nodes.set(key, report);
      continue;
    }
    const latest = node.lastUpdate > previous.dataNode.lastUpdate ? report : previous;
    nodes.set(key, {
      ...latest,
      dataNode: { ...latest.dataNode, numBlocks: Math.min(0xffffffff, node.numBlocks + previous.dataNode.numBlocks) },
    });
  }
  return [...nodes.values()];
}
