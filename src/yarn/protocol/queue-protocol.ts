import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  decodeApplicationReport, decodeResource, encodeApplicationReport, encodeResource,
  type YarnApplicationReport, type YarnResource,
} from './application-client-protocol.js';

export enum YarnQueueState {
  STOPPED = 1,
  RUNNING = 2,
  DRAINING = 3,
}

export enum YarnQueueAcl {
  SUBMIT_APPLICATIONS = 1,
  ADMINISTER_QUEUE = 2,
}

export interface YarnQueueInfoRequest {
  readonly queueName: string;
  readonly includeApplications?: boolean;
  readonly includeChildQueues?: boolean;
  readonly recursive?: boolean;
  readonly subClusterId?: string;
}

export interface YarnQueueConfiguration {
  readonly capacity?: number;
  readonly absoluteCapacity?: number;
  readonly maxCapacity?: number;
  readonly absoluteMaxCapacity?: number;
  readonly maxAMPercentage?: number;
  readonly effectiveMinCapacity?: YarnResource;
  readonly effectiveMaxCapacity?: YarnResource;
  readonly configuredMinCapacity?: YarnResource;
  readonly configuredMaxCapacity?: YarnResource;
}

const statisticFields = [
  'numAppsSubmitted', 'numAppsRunning', 'numAppsPending', 'numAppsCompleted',
  'numAppsKilled', 'numAppsFailed', 'numActiveUsers', 'availableMemoryMB',
  'allocatedMemoryMB', 'pendingMemoryMB', 'reservedMemoryMB', 'availableVCores',
  'allocatedVCores', 'pendingVCores', 'reservedVCores', 'allocatedContainers',
  'pendingContainers', 'reservedContainers',
] as const;

export type YarnQueueStatistics = Readonly<Record<typeof statisticFields[number], bigint>>;

export interface YarnQueueInfo {
  readonly queueName?: string;
  readonly queuePath?: string;
  readonly capacity?: number;
  readonly maximumCapacity?: number;
  readonly currentCapacity?: number;
  readonly state?: YarnQueueState;
  readonly childQueues: readonly YarnQueueInfo[];
  readonly applications: readonly YarnApplicationReport[];
  readonly accessibleNodeLabels: readonly string[];
  readonly defaultNodeLabelExpression?: string;
  readonly statistics?: YarnQueueStatistics;
  readonly preemptionDisabled?: boolean;
  readonly intraQueuePreemptionDisabled?: boolean;
  readonly configurations: ReadonlyMap<string, YarnQueueConfiguration>;
  readonly weight?: number;
  readonly maxParallelApps?: number;
  readonly schedulerType?: string;
  readonly minResourceVCore?: number;
  readonly minResourceMemory?: bigint;
  readonly maxResourceVCore?: number;
  readonly maxResourceMemory?: bigint;
  readonly reservedResourceVCore?: number;
  readonly reservedResourceMemory?: bigint;
  readonly steadyFairShareVCore?: number;
  readonly steadyFairShareMemory?: bigint;
  readonly subClusterId?: string;
  readonly maxRunningApp?: number;
}

export interface YarnQueueUserAclInfo {
  readonly queueName?: string;
  readonly userAcls: readonly YarnQueueAcl[];
}

export function encodeYarnQueueInfoRequest(request: YarnQueueInfoRequest): Buffer {
  const writer = new ProtobufWriter().writeString(1, request.queueName);
  if (request.includeApplications !== undefined) writer.writeBool(2, request.includeApplications);
  if (request.includeChildQueues !== undefined) writer.writeBool(3, request.includeChildQueues);
  if (request.recursive !== undefined) writer.writeBool(4, request.recursive);
  if (request.subClusterId !== undefined) writer.writeString(5, request.subClusterId);
  return writer.toBuffer();
}

export function decodeYarnQueueInfoRequest(bytes: Uint8Array): YarnQueueInfoRequest {
  const reader = new ProtobufReader(bytes);
  let queueName = '', includeApplications = false, includeChildQueues = false, recursive = false;
  let subClusterId: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) queueName = reader.readString(field);
    else if (field.fieldNumber === 2) includeApplications = reader.readBool(field);
    else if (field.fieldNumber === 3) includeChildQueues = reader.readBool(field);
    else if (field.fieldNumber === 4) recursive = reader.readBool(field);
    else if (field.fieldNumber === 5) subClusterId = reader.readString(field);
    else reader.skipField(field);
  }
  return { queueName, includeApplications, includeChildQueues, recursive, ...(subClusterId === undefined ? {} : { subClusterId }) };
}

export function encodeYarnQueueInfoResponse(info: YarnQueueInfo | undefined): Buffer {
  const writer = new ProtobufWriter();
  if (info !== undefined) writer.writeMessage(1, encodeYarnQueueInfo(info));
  return writer.toBuffer();
}

export function decodeYarnQueueInfoResponse(bytes: Uint8Array): YarnQueueInfo | undefined {
  const reader = new ProtobufReader(bytes);
  let info: YarnQueueInfo | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) info = decodeYarnQueueInfo(reader.readBytes(field));
    else reader.skipField(field);
  }
  return info;
}

export function encodeYarnQueueInfo(info: YarnQueueInfo): Buffer {
  const writer = new ProtobufWriter();
  if (info.queueName !== undefined) writer.writeString(1, info.queueName);
  if (info.capacity !== undefined) writer.writeFloat(2, info.capacity);
  if (info.maximumCapacity !== undefined) writer.writeFloat(3, info.maximumCapacity);
  if (info.currentCapacity !== undefined) writer.writeFloat(4, info.currentCapacity);
  if (info.state !== undefined) writer.writeEnum(5, info.state);
  for (const child of info.childQueues) writer.writeMessage(6, encodeYarnQueueInfo(child));
  for (const application of info.applications) writer.writeMessage(7, encodeApplicationReport(application));
  for (const label of info.accessibleNodeLabels) writer.writeString(8, label);
  if (info.defaultNodeLabelExpression !== undefined) writer.writeString(9, info.defaultNodeLabelExpression);
  if (info.statistics !== undefined) writer.writeMessage(10, encodeStatistics(info.statistics));
  if (info.preemptionDisabled !== undefined) writer.writeBool(11, info.preemptionDisabled);
  for (const [name, configuration] of info.configurations) {
    writer.writeMessage(12, new ProtobufWriter().writeString(1, name)
      .writeMessage(2, encodeQueueConfiguration(configuration)).toBuffer());
  }
  if (info.intraQueuePreemptionDisabled !== undefined) writer.writeBool(13, info.intraQueuePreemptionDisabled);
  if (info.weight !== undefined) writer.writeFloat(14, info.weight);
  if (info.queuePath !== undefined) writer.writeString(15, info.queuePath);
  if (info.maxParallelApps !== undefined) writer.writeInt32(16, info.maxParallelApps);
  if (info.schedulerType !== undefined) writer.writeString(17, info.schedulerType);
  if (info.minResourceVCore !== undefined) writer.writeInt32(18, info.minResourceVCore);
  if (info.minResourceMemory !== undefined) writer.writeInt64(19, info.minResourceMemory);
  if (info.maxResourceVCore !== undefined) writer.writeInt32(20, info.maxResourceVCore);
  if (info.maxResourceMemory !== undefined) writer.writeInt64(21, info.maxResourceMemory);
  if (info.reservedResourceVCore !== undefined) writer.writeInt32(22, info.reservedResourceVCore);
  if (info.reservedResourceMemory !== undefined) writer.writeInt64(23, info.reservedResourceMemory);
  if (info.steadyFairShareVCore !== undefined) writer.writeInt32(24, info.steadyFairShareVCore);
  if (info.steadyFairShareMemory !== undefined) writer.writeInt64(25, info.steadyFairShareMemory);
  if (info.subClusterId !== undefined) writer.writeString(26, info.subClusterId);
  if (info.maxRunningApp !== undefined) writer.writeInt32(27, info.maxRunningApp);
  return writer.toBuffer();
}

export function decodeYarnQueueInfo(bytes: Uint8Array): YarnQueueInfo {
  const reader = new ProtobufReader(bytes);
  const childQueues: YarnQueueInfo[] = [], applications: YarnApplicationReport[] = [], accessibleNodeLabels: string[] = [];
  const configurations = new Map<string, YarnQueueConfiguration>();
  const info: {
    -readonly [K in keyof YarnQueueInfo]?: YarnQueueInfo[K]
  } = { childQueues, applications, accessibleNodeLabels, configurations };
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    switch (field.fieldNumber) {
      case 1: info.queueName = reader.readString(field); break;
      case 2: info.capacity = reader.readFloat(field); break;
      case 3: info.maximumCapacity = reader.readFloat(field); break;
      case 4: info.currentCapacity = reader.readFloat(field); break;
      case 5: info.state = readEnum(reader.readEnum(field), 1, 3, 'QueueState'); break;
      case 6: childQueues.push(decodeYarnQueueInfo(reader.readBytes(field))); break;
      case 7: applications.push(decodeApplicationReport(reader.readBytes(field))); break;
      case 8: accessibleNodeLabels.push(reader.readString(field)); break;
      case 9: info.defaultNodeLabelExpression = reader.readString(field); break;
      case 10: info.statistics = decodeStatistics(reader.readBytes(field)); break;
      case 11: info.preemptionDisabled = reader.readBool(field); break;
      case 12: {
        const [name, value] = decodeConfigurationEntry(reader.readBytes(field));
        configurations.set(name, value);
        break;
      }
      case 13: info.intraQueuePreemptionDisabled = reader.readBool(field); break;
      case 14: info.weight = reader.readFloat(field); break;
      case 15: info.queuePath = reader.readString(field); break;
      case 16: info.maxParallelApps = reader.readInt32(field); break;
      case 17: info.schedulerType = reader.readString(field); break;
      case 18: info.minResourceVCore = reader.readInt32(field); break;
      case 19: info.minResourceMemory = reader.readInt64(field); break;
      case 20: info.maxResourceVCore = reader.readInt32(field); break;
      case 21: info.maxResourceMemory = reader.readInt64(field); break;
      case 22: info.reservedResourceVCore = reader.readInt32(field); break;
      case 23: info.reservedResourceMemory = reader.readInt64(field); break;
      case 24: info.steadyFairShareVCore = reader.readInt32(field); break;
      case 25: info.steadyFairShareMemory = reader.readInt64(field); break;
      case 26: info.subClusterId = reader.readString(field); break;
      case 27: info.maxRunningApp = reader.readInt32(field); break;
      default: reader.skipField(field);
    }
  }
  return { ...info, childQueues, applications, accessibleNodeLabels, configurations };
}

export function encodeYarnQueueUserAclResponse(entries: readonly YarnQueueUserAclInfo[]): Buffer {
  const response = new ProtobufWriter();
  for (const entry of entries) {
    const writer = new ProtobufWriter();
    if (entry.queueName !== undefined) writer.writeString(1, entry.queueName);
    for (const acl of entry.userAcls) writer.writeEnum(2, acl);
    response.writeMessage(1, writer.toBuffer());
  }
  return response.toBuffer();
}

export function decodeYarnQueueUserAclResponse(bytes: Uint8Array): YarnQueueUserAclInfo[] {
  const reader = new ProtobufReader(bytes), entries: YarnQueueUserAclInfo[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber !== 1) { reader.skipField(field); continue; }
    const entry = reader.readMessage(field), userAcls: YarnQueueAcl[] = [];
    let queueName: string | undefined;
    for (let item = entry.nextField(); item !== null; item = entry.nextField()) {
      if (item.fieldNumber === 1) queueName = entry.readString(item);
      else if (item.fieldNumber === 2) userAcls.push(readEnum(entry.readEnum(item), 1, 2, 'QueueACL'));
      else entry.skipField(item);
    }
    entries.push({ userAcls, ...(queueName === undefined ? {} : { queueName }) });
  }
  return entries;
}

function encodeStatistics(statistics: YarnQueueStatistics): Buffer {
  const writer = new ProtobufWriter();
  statisticFields.forEach((name, index) => writer.writeInt64(index + 1, statistics[name]));
  return writer.toBuffer();
}

function decodeStatistics(bytes: Uint8Array): YarnQueueStatistics {
  const reader = new ProtobufReader(bytes);
  const result = Object.fromEntries(statisticFields.map((name) => [name, 0n])) as Record<typeof statisticFields[number], bigint>;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    const name = statisticFields[field.fieldNumber - 1];
    if (name === undefined) reader.skipField(field);
    else result[name] = reader.readInt64(field);
  }
  return result;
}

function encodeQueueConfiguration(configuration: YarnQueueConfiguration): Buffer {
  const writer = new ProtobufWriter();
  if (configuration.capacity !== undefined) writer.writeFloat(1, configuration.capacity);
  if (configuration.absoluteCapacity !== undefined) writer.writeFloat(2, configuration.absoluteCapacity);
  if (configuration.maxCapacity !== undefined) writer.writeFloat(3, configuration.maxCapacity);
  if (configuration.absoluteMaxCapacity !== undefined) writer.writeFloat(4, configuration.absoluteMaxCapacity);
  if (configuration.maxAMPercentage !== undefined) writer.writeFloat(5, configuration.maxAMPercentage);
  if (configuration.effectiveMinCapacity !== undefined) writer.writeMessage(6, encodeResource(configuration.effectiveMinCapacity));
  if (configuration.effectiveMaxCapacity !== undefined) writer.writeMessage(7, encodeResource(configuration.effectiveMaxCapacity));
  if (configuration.configuredMinCapacity !== undefined) writer.writeMessage(8, encodeResource(configuration.configuredMinCapacity));
  if (configuration.configuredMaxCapacity !== undefined) writer.writeMessage(9, encodeResource(configuration.configuredMaxCapacity));
  return writer.toBuffer();
}

function decodeQueueConfiguration(bytes: Uint8Array): YarnQueueConfiguration {
  const reader = new ProtobufReader(bytes);
  const result: { -readonly [K in keyof YarnQueueConfiguration]: YarnQueueConfiguration[K] } = {};
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) result.capacity = reader.readFloat(field);
    else if (field.fieldNumber === 2) result.absoluteCapacity = reader.readFloat(field);
    else if (field.fieldNumber === 3) result.maxCapacity = reader.readFloat(field);
    else if (field.fieldNumber === 4) result.absoluteMaxCapacity = reader.readFloat(field);
    else if (field.fieldNumber === 5) result.maxAMPercentage = reader.readFloat(field);
    else if (field.fieldNumber === 6) result.effectiveMinCapacity = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 7) result.effectiveMaxCapacity = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 8) result.configuredMinCapacity = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 9) result.configuredMaxCapacity = decodeResource(reader.readBytes(field));
    else reader.skipField(field);
  }
  return result;
}

function decodeConfigurationEntry(bytes: Uint8Array): readonly [string, YarnQueueConfiguration] {
  const reader = new ProtobufReader(bytes);
  let name: string | undefined, value: YarnQueueConfiguration = {};
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) name = reader.readString(field);
    else if (field.fieldNumber === 2) value = decodeQueueConfiguration(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (name === undefined) throw new IOException('QueueConfigurationsMapProto is missing partitionName');
  return [name, value];
}

function readEnum<T extends number>(value: number, min: number, max: number, name: string): T {
  if (value < min || value > max) throw new IOException('Invalid ' + name + ': ' + value);
  return value as T;
}
