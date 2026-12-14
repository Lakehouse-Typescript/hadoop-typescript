import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { decodeReservationId, encodeReservationId, type YarnReservationId } from './reservation-id.js';

export const APPLICATION_CLIENT_PROTOCOL_NAME = 'org.apache.hadoop.yarn.api.ApplicationClientProtocolPB';
export const APPLICATION_CLIENT_PROTOCOL_VERSION = 1n;

export interface YarnApplicationId {
  readonly id: number;
  readonly clusterTimestamp: bigint;
}

export interface YarnResource {
  readonly memory: bigint;
  readonly virtualCores: number;
  readonly resourceValueMap?: readonly YarnResourceInformation[];
}

export interface YarnResourceInformation {
  readonly name: string;
  readonly value: bigint;
  readonly units?: string;
  readonly type?: number;
  readonly tags?: readonly string[];
  readonly attributes?: readonly YarnResourceAttribute[];
}

export interface YarnResourceAttribute {
  readonly key: string;
  readonly value: string;
}

export interface YarnApplicationAttemptId {
  readonly applicationId: YarnApplicationId;
  readonly attemptId: number;
}

export enum YarnApplicationState {
  NEW = 1,
  NEW_SAVING = 2,
  SUBMITTED = 3,
  ACCEPTED = 4,
  RUNNING = 5,
  FINISHED = 6,
  FAILED = 7,
  KILLED = 8,
}

export enum YarnFinalApplicationStatus {
  UNDEFINED = 0,
  SUCCEEDED = 1,
  FAILED = 2,
  KILLED = 3,
  ENDED = 4,
}

export interface YarnApplicationSubmissionContext {
  readonly applicationId: YarnApplicationId;
  readonly reservationId?: YarnReservationId;
  readonly applicationMasterContainerSpec?: Uint8Array;
  readonly resource?: YarnResource;
  readonly applicationName?: string;
  readonly queue?: string;
  readonly applicationType?: string;
  readonly unmanagedApplication?: boolean;
  readonly keepContainersAcrossApplicationAttempts?: boolean;
  readonly maxAppAttempts?: number;
  readonly attemptFailuresValidityInterval?: bigint;
  readonly priority?: number;
  readonly applicationTags?: readonly string[];
  readonly nodeLabelExpression?: string;
  readonly amContainerResourceRequest?: {
    readonly resource: YarnResource;
    readonly nodeLabelExpression?: string;
  };
}

export interface YarnApplicationReport {
  readonly applicationId: YarnApplicationId;
  readonly user: string;
  readonly queue: string;
  readonly name: string;
  readonly host: string;
  readonly rpcPort: number;
  readonly state: YarnApplicationState;
  readonly trackingUrl: string;
  readonly diagnostics: string;
  readonly startTime: bigint;
  readonly finishTime: bigint;
  readonly finalStatus: YarnFinalApplicationStatus;
  readonly progress: number;
  readonly applicationType: string;
  readonly submitTime: bigint;
  readonly launchTime: bigint;
  readonly currentApplicationAttemptId?: YarnApplicationAttemptId;
  readonly amrmToken?: YarnApplicationReportToken;
  readonly applicationTags: readonly string[];
  readonly unmanagedApplication: boolean;
  readonly priority?: number;
  readonly rmClusterId?: string;
}

export interface YarnApplicationReportToken {
  readonly identifier: Uint8Array;
  readonly password: Uint8Array;
  readonly kind: string;
  readonly service: string;
}

export interface YarnClusterMetrics {
  readonly nodeManagers: number;
  readonly decommissionedNodeManagers: number;
  readonly activeNodeManagers: number;
  readonly lostNodeManagers: number;
  readonly unhealthyNodeManagers: number;
  readonly rebootedNodeManagers: number;
  readonly decommissioningNodeManagers: number;
  readonly shutdownNodeManagers: number;
}

export function encodeApplicationId(applicationId: YarnApplicationId): Buffer {
  return new ProtobufWriter()
    .writeInt32(1, applicationId.id)
    .writeInt64(2, applicationId.clusterTimestamp)
    .toBuffer();
}

export function decodeApplicationId(bytes: Uint8Array): YarnApplicationId {
  const reader = new ProtobufReader(bytes);
  let id: number | undefined;
  let clusterTimestamp: bigint | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) id = reader.readInt32(field);
    else if (field.fieldNumber === 2) clusterTimestamp = reader.readInt64(field);
    else reader.skipField(field);
  }
  if (id === undefined || clusterTimestamp === undefined) {
    throw new IOException('ApplicationIdProto is missing id or cluster_timestamp');
  }
  return { id, clusterTimestamp };
}

export function encodeApplicationAttemptId(attemptId: YarnApplicationAttemptId): Buffer {
  return new ProtobufWriter()
    .writeMessage(1, encodeApplicationId(attemptId.applicationId))
    .writeInt32(2, attemptId.attemptId)
    .toBuffer();
}

export function decodeApplicationAttemptId(bytes: Uint8Array): YarnApplicationAttemptId {
  const reader = new ProtobufReader(bytes);
  let applicationId: YarnApplicationId | undefined;
  let attemptId: number | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) applicationId = decodeApplicationId(reader.readBytes(field));
    else if (field.fieldNumber === 2) attemptId = reader.readInt32(field);
    else reader.skipField(field);
  }
  if (applicationId === undefined || attemptId === undefined) {
    throw new IOException('ApplicationAttemptIdProto is missing application_id or attemptId');
  }
  return { applicationId, attemptId };
}

export function encodeResource(resource: YarnResource): Buffer {
  const writer = new ProtobufWriter()
    .writeInt64(1, resource.memory)
    .writeInt32(2, resource.virtualCores);
  for (const information of resource.resourceValueMap ?? []) {
    const informationWriter = new ProtobufWriter().writeString(1, information.name);
    informationWriter.writeInt64(2, information.value);
    if (information.units !== undefined) informationWriter.writeString(3, information.units);
    if (information.type !== undefined) informationWriter.writeEnum(4, information.type);
    for (const tag of information.tags ?? []) informationWriter.writeString(5, tag);
    for (const attribute of information.attributes ?? []) {
      informationWriter.writeMessage(6, new ProtobufWriter()
        .writeString(1, attribute.key)
        .writeString(2, attribute.value)
        .toBuffer());
    }
    writer.writeMessage(3, informationWriter.toBuffer());
  }
  return writer.toBuffer();
}

export function decodeResource(bytes: Uint8Array): YarnResource {
  const reader = new ProtobufReader(bytes);
  let memory = 0n;
  let virtualCores = 0;
  const resourceValueMap: YarnResourceInformation[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) memory = reader.readInt64(field);
    else if (field.fieldNumber === 2) virtualCores = reader.readInt32(field);
    else if (field.fieldNumber === 3) resourceValueMap.push(decodeResourceInformation(reader.readBytes(field)));
    else reader.skipField(field);
  }
  return { memory, virtualCores, ...(resourceValueMap.length === 0 ? {} : { resourceValueMap }) };
}

function decodeResourceInformation(bytes: Uint8Array): YarnResourceInformation {
  const reader = new ProtobufReader(bytes);
  let name: string | undefined;
  let value = 0n;
  let units: string | undefined;
  let type = 0;
  const tags: string[] = [];
  const attributes: YarnResourceAttribute[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) name = reader.readString(field);
    else if (field.fieldNumber === 2) value = reader.readInt64(field);
    else if (field.fieldNumber === 3) units = reader.readString(field);
    else if (field.fieldNumber === 4) type = reader.readEnum(field);
    else if (field.fieldNumber === 5) tags.push(reader.readString(field));
    else if (field.fieldNumber === 6) attributes.push(decodeResourceAttribute(reader.readBytes(field)));
    else reader.skipField(field);
  }
  if (name === undefined) throw new IOException('ResourceInformationProto is missing key');
  return {
    name,
    value,
    ...(units === undefined ? {} : { units }),
    type,
    ...(tags.length === 0 ? {} : { tags }),
    ...(attributes.length === 0 ? {} : { attributes }),
  };
}

function decodeResourceAttribute(bytes: Uint8Array): YarnResourceAttribute {
  const reader = new ProtobufReader(bytes);
  let key: string | undefined;
  let value: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) key = reader.readString(field);
    else if (field.fieldNumber === 2) value = reader.readString(field);
    else reader.skipField(field);
  }
  if (key === undefined || value === undefined) {
    throw new IOException('ResourceInformationProto attribute is missing key or value');
  }
  return { key, value };
}

export function encodeApplicationSubmissionContext(context: YarnApplicationSubmissionContext): Buffer {
  const writer = new ProtobufWriter().writeMessage(1, encodeApplicationId(context.applicationId));
  if (context.applicationName !== undefined) writer.writeString(2, context.applicationName);
  if (context.queue !== undefined) writer.writeString(3, context.queue);
  if (context.priority !== undefined) {
    writer.writeMessage(4, new ProtobufWriter().writeInt32(1, context.priority));
  }
  if (context.applicationMasterContainerSpec !== undefined) {
    writer.writeMessage(5, context.applicationMasterContainerSpec);
  }
  if (context.unmanagedApplication !== undefined) writer.writeBool(7, context.unmanagedApplication);
  if (context.maxAppAttempts !== undefined) writer.writeInt32(8, context.maxAppAttempts);
  if (context.keepContainersAcrossApplicationAttempts !== undefined) {
    writer.writeBool(11, context.keepContainersAcrossApplicationAttempts);
  }
  for (const tag of context.applicationTags ?? []) writer.writeString(12, tag);
  if (context.applicationType !== undefined) writer.writeString(10, context.applicationType);
  if (context.resource !== undefined) writer.writeMessage(9, encodeResource(context.resource));
  if (context.attemptFailuresValidityInterval !== undefined) {
    writer.writeInt64(13, context.attemptFailuresValidityInterval);
  }
  if (context.reservationId !== undefined) writer.writeMessage(15, encodeReservationId(context.reservationId));
  if (context.nodeLabelExpression !== undefined) writer.writeString(16, context.nodeLabelExpression);
  if (context.amContainerResourceRequest !== undefined) {
    const amRequest = new ProtobufWriter()
      .writeMessage(1, new ProtobufWriter().writeInt32(1, 0).toBuffer())
      .writeString(2, '*')
      .writeMessage(3, encodeResource(context.amContainerResourceRequest.resource))
      .writeInt32(4, 1);
    if (context.amContainerResourceRequest.nodeLabelExpression !== undefined) {
      amRequest.writeString(6, context.amContainerResourceRequest.nodeLabelExpression);
    }
    writer.writeMessage(17, amRequest.toBuffer());
  }
  return writer.toBuffer();
}

export function decodeApplicationSubmissionContext(bytes: Uint8Array): YarnApplicationSubmissionContext {
  const reader = new ProtobufReader(bytes);
  let applicationId: YarnApplicationId | undefined;
  let applicationName: string | undefined;
  let queue: string | undefined;
  let applicationType: string | undefined;
  let applicationMasterContainerSpec: Buffer | undefined;
  let resource: YarnResource | undefined;
  let unmanagedApplication: boolean | undefined;
  let keepContainersAcrossApplicationAttempts: boolean | undefined;
  let maxAppAttempts: number | undefined;
  let attemptFailuresValidityInterval: bigint | undefined;
  let priority: number | undefined;
  let nodeLabelExpression: string | undefined;
  let reservationId: YarnReservationId | undefined;
  let amContainerResourceRequest: YarnApplicationSubmissionContext['amContainerResourceRequest'];
  const applicationTags: string[] = [];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) applicationId = decodeApplicationId(reader.readBytes(field));
    else if (field.fieldNumber === 2) applicationName = reader.readString(field);
    else if (field.fieldNumber === 3) queue = reader.readString(field);
    else if (field.fieldNumber === 4) priority = decodePriority(reader.readBytes(field));
    else if (field.fieldNumber === 5) applicationMasterContainerSpec = reader.readBytes(field);
    else if (field.fieldNumber === 7) unmanagedApplication = reader.readBool(field);
    else if (field.fieldNumber === 8) maxAppAttempts = reader.readInt32(field);
    else if (field.fieldNumber === 11) keepContainersAcrossApplicationAttempts = reader.readBool(field);
    else if (field.fieldNumber === 9) resource = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 10) applicationType = reader.readString(field);
    else if (field.fieldNumber === 12) applicationTags.push(reader.readString(field));
    else if (field.fieldNumber === 13) attemptFailuresValidityInterval = reader.readInt64(field);
    else if (field.fieldNumber === 15) reservationId = decodeReservationId(reader.readBytes(field));
    else if (field.fieldNumber === 16) nodeLabelExpression = reader.readString(field);
    else if (field.fieldNumber === 17) {
      const request = decodeApplicationMasterResourceRequest(reader.readBytes(field));
      if (request !== undefined) amContainerResourceRequest = request;
    }
    else reader.skipField(field);
  }
  if (applicationId === undefined) throw new IOException('ApplicationSubmissionContextProto is missing application_id');
  return {
    applicationId,
    ...(applicationName === undefined ? {} : { applicationName }),
    ...(queue === undefined ? {} : { queue }),
    ...(applicationType === undefined ? {} : { applicationType }),
    ...(applicationMasterContainerSpec === undefined ? {} : { applicationMasterContainerSpec }),
    ...(resource === undefined ? {} : { resource }),
    ...(unmanagedApplication === undefined ? {} : { unmanagedApplication }),
    ...(keepContainersAcrossApplicationAttempts === undefined ? {} : { keepContainersAcrossApplicationAttempts }),
    ...(maxAppAttempts === undefined ? {} : { maxAppAttempts }),
    ...(attemptFailuresValidityInterval === undefined ? {} : { attemptFailuresValidityInterval }),
    ...(priority === undefined ? {} : { priority }),
    ...(applicationTags.length === 0 ? {} : { applicationTags }),
    ...(reservationId === undefined ? {} : { reservationId }),
    ...(nodeLabelExpression === undefined ? {} : { nodeLabelExpression }),
    ...(amContainerResourceRequest === undefined ? {} : { amContainerResourceRequest }),
  };
}

function decodeApplicationMasterResourceRequest(
  bytes: Uint8Array,
): NonNullable<YarnApplicationSubmissionContext['amContainerResourceRequest']> | undefined {
  const reader = new ProtobufReader(bytes);
  let resourceName = '';
  let resource: YarnResource | undefined;
  let numContainers = 0;
  let nodeLabelExpression: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 2) resourceName = reader.readString(field);
    else if (field.fieldNumber === 3) resource = decodeResource(reader.readBytes(field));
    else if (field.fieldNumber === 4) numContainers = reader.readInt32(field);
    else if (field.fieldNumber === 6) nodeLabelExpression = reader.readString(field);
    else reader.skipField(field);
  }
  if (resourceName !== '*' || numContainers <= 0 || resource === undefined) return undefined;
  return {
    resource,
    ...(nodeLabelExpression === undefined ? {} : { nodeLabelExpression }),
  };
}

export function encodeApplicationReport(report: YarnApplicationReport): Buffer {
  const writer = new ProtobufWriter()
    .writeMessage(1, encodeApplicationId(report.applicationId))
    .writeString(2, report.user)
    .writeString(3, report.queue)
    .writeString(4, report.name)
    .writeString(5, report.host)
    .writeInt32(6, report.rpcPort)
    .writeEnum(8, report.state)
    .writeString(9, report.trackingUrl)
    .writeString(10, report.diagnostics)
    .writeInt64(11, report.startTime)
    .writeInt64(12, report.finishTime)
    .writeEnum(13, report.finalStatus)
    .writeFloat(17, report.progress)
    .writeString(18, report.applicationType)
    .writeBool(22, report.unmanagedApplication)
    .writeInt64(27, report.launchTime)
    .writeInt64(28, report.submitTime);
  if (report.currentApplicationAttemptId !== undefined) {
    writer.writeMessage(16, encodeApplicationAttemptId(report.currentApplicationAttemptId));
  }
  if (report.amrmToken !== undefined) writer.writeMessage(19, encodeApplicationReportToken(report.amrmToken));
  if (report.priority !== undefined) writer.writeMessage(23, encodePriority(report.priority));
  for (const tag of report.applicationTags) writer.writeString(20, tag);
  if (report.rmClusterId !== undefined) writer.writeString(29, report.rmClusterId);
  return writer.toBuffer();
}

export function decodeApplicationReport(bytes: Uint8Array): YarnApplicationReport {
  const reader = new ProtobufReader(bytes);
  let applicationId: YarnApplicationId | undefined;
  let user = '';
  let queue = 'default';
  let name = 'N/A';
  let host = 'N/A';
  let rpcPort = -1;
  let state = YarnApplicationState.NEW;
  let trackingUrl = 'N/A';
  let diagnostics = 'N/A';
  let startTime = 0n;
  let finishTime = 0n;
  let finalStatus = YarnFinalApplicationStatus.UNDEFINED;
  let progress = 0;
  let applicationType = 'YARN';
  let submitTime = 0n;
  let launchTime = 0n;
  let currentApplicationAttemptId: YarnApplicationAttemptId | undefined;
  let amrmToken: YarnApplicationReportToken | undefined;
  const applicationTags: string[] = [];
  let unmanagedApplication = false;
  let priority: number | undefined;
  let rmClusterId: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) applicationId = decodeApplicationId(reader.readBytes(field));
    else if (field.fieldNumber === 2) user = reader.readString(field);
    else if (field.fieldNumber === 3) queue = reader.readString(field);
    else if (field.fieldNumber === 4) name = reader.readString(field);
    else if (field.fieldNumber === 5) host = reader.readString(field);
    else if (field.fieldNumber === 6) rpcPort = reader.readInt32(field);
    else if (field.fieldNumber === 8) state = reader.readEnum(field) as YarnApplicationState;
    else if (field.fieldNumber === 9) trackingUrl = reader.readString(field);
    else if (field.fieldNumber === 10) diagnostics = reader.readString(field);
    else if (field.fieldNumber === 11) startTime = reader.readInt64(field);
    else if (field.fieldNumber === 12) finishTime = reader.readInt64(field);
    else if (field.fieldNumber === 13) finalStatus = reader.readEnum(field) as YarnFinalApplicationStatus;
    else if (field.fieldNumber === 16) currentApplicationAttemptId = decodeApplicationAttemptId(reader.readBytes(field));
    else if (field.fieldNumber === 19) amrmToken = decodeApplicationReportToken(reader.readBytes(field));
    else if (field.fieldNumber === 17) progress = reader.readFloat(field);
    else if (field.fieldNumber === 18) applicationType = reader.readString(field);
    else if (field.fieldNumber === 20) applicationTags.push(reader.readString(field));
    else if (field.fieldNumber === 22) unmanagedApplication = reader.readBool(field);
    else if (field.fieldNumber === 23) priority = decodePriority(reader.readBytes(field));
    else if (field.fieldNumber === 27) launchTime = reader.readInt64(field);
    else if (field.fieldNumber === 28) submitTime = reader.readInt64(field);
    else if (field.fieldNumber === 29) rmClusterId = reader.readString(field);
    else reader.skipField(field);
  }
  if (applicationId === undefined) throw new IOException('ApplicationReportProto is missing applicationId');
  return {
    applicationId,
    user,
    queue,
    name,
    host,
    rpcPort,
    state,
    trackingUrl,
    diagnostics,
    startTime,
    finishTime,
    finalStatus,
    progress,
    applicationType,
    submitTime,
    launchTime,
    ...(currentApplicationAttemptId === undefined ? {} : { currentApplicationAttemptId }),
    ...(amrmToken === undefined ? {} : { amrmToken }),
    applicationTags,
    unmanagedApplication,
    ...(priority === undefined ? {} : { priority }),
    ...(rmClusterId === undefined ? {} : { rmClusterId }),
  };
}

function encodeApplicationReportToken(token: YarnApplicationReportToken): Buffer {
  return new ProtobufWriter()
    .writeBytes(1, token.identifier)
    .writeBytes(2, token.password)
    .writeString(3, token.kind)
    .writeString(4, token.service)
    .toBuffer();
}

function decodeApplicationReportToken(bytes: Uint8Array): YarnApplicationReportToken {
  const reader = new ProtobufReader(bytes);
  let identifier: Buffer | undefined;
  let password: Buffer | undefined;
  let kind: string | undefined;
  let service: string | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) identifier = reader.readBytes(field);
    else if (field.fieldNumber === 2) password = reader.readBytes(field);
    else if (field.fieldNumber === 3) kind = reader.readString(field);
    else if (field.fieldNumber === 4) service = reader.readString(field);
    else reader.skipField(field);
  }
  if (identifier === undefined || password === undefined || kind === undefined || service === undefined) {
    throw new IOException('TokenProto is missing identifier, password, kind, or service');
  }
  return { identifier, password, kind, service };
}

export function decodeClusterMetrics(bytes: Uint8Array): YarnClusterMetrics {
  const reader = new ProtobufReader(bytes);
  const values = [0, 0, 0, 0, 0, 0, 0, 0];
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber >= 1 && field.fieldNumber <= 8) values[field.fieldNumber - 1] = reader.readInt32(field);
    else reader.skipField(field);
  }
  return {
    nodeManagers: values[0]!,
    decommissionedNodeManagers: values[1]!,
    activeNodeManagers: values[2]!,
    lostNodeManagers: values[3]!,
    unhealthyNodeManagers: values[4]!,
    rebootedNodeManagers: values[5]!,
    decommissioningNodeManagers: values[6]!,
    shutdownNodeManagers: values[7]!,
  };
}

export function encodeClusterMetrics(metrics: YarnClusterMetrics): Buffer {
  return new ProtobufWriter()
    .writeInt32(1, metrics.nodeManagers)
    .writeInt32(2, metrics.decommissionedNodeManagers)
    .writeInt32(3, metrics.activeNodeManagers)
    .writeInt32(4, metrics.lostNodeManagers)
    .writeInt32(5, metrics.unhealthyNodeManagers)
    .writeInt32(6, metrics.rebootedNodeManagers)
    .writeInt32(7, metrics.decommissioningNodeManagers)
    .writeInt32(8, metrics.shutdownNodeManagers)
    .toBuffer();
}

export function decodeNewApplicationResponse(bytes: Uint8Array): {
  readonly applicationId: YarnApplicationId;
  readonly maximumCapability: YarnResource;
} {
  const reader = new ProtobufReader(bytes);
  let applicationId: YarnApplicationId | undefined;
  let maximumCapability: YarnResource | undefined;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) applicationId = decodeApplicationId(reader.readBytes(field));
    else if (field.fieldNumber === 2) maximumCapability = decodeResource(reader.readBytes(field));
    else reader.skipField(field);
  }
  if (applicationId === undefined || maximumCapability === undefined) {
    throw new IOException('GetNewApplicationResponseProto is missing application_id or maximumCapability');
  }
  return { applicationId, maximumCapability };
}

export function decodePriority(bytes: Uint8Array): number {
  const reader = new ProtobufReader(bytes);
  let priority = 0;
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) priority = reader.readInt32(field);
    else reader.skipField(field);
  }
  return priority;
}

export function encodePriority(priority: number): Buffer {
  return new ProtobufWriter().writeInt32(1, priority).toBuffer();
}

export function applicationIdKey(applicationId: YarnApplicationId): string {
  return `${applicationId.clusterTimestamp}:${applicationId.id}`;
}

export function formatApplicationId(applicationId: YarnApplicationId): string {
  return `application_${applicationId.clusterTimestamp}_${applicationId.id.toString().padStart(4, '0')}`;
}

export function formatApplicationAttemptId(attemptId: YarnApplicationAttemptId): string {
  return `appattempt_${attemptId.applicationId.clusterTimestamp}_${attemptId.applicationId.id.toString().padStart(4, '0')}_${attemptId.attemptId.toString().padStart(6, '0')}`;
}

export function parseApplicationAttemptId(value: string): YarnApplicationAttemptId {
  const match = /^appattempt_(\d+)_(\d{4,})_(\d{6,})$/.exec(value);
  if (match === null) throw new IOException(`Invalid YARN application attempt ID: ${value}`);
  const clusterTimestamp = BigInt(match[1]!);
  const applicationId = Number(match[2]);
  const attemptId = Number(match[3]);
  if (!Number.isSafeInteger(applicationId) || applicationId < 1
    || !Number.isSafeInteger(attemptId) || attemptId < 1) {
    throw new IOException(`Invalid YARN application attempt ID: ${value}`);
  }
  const result = { applicationId: { id: applicationId, clusterTimestamp }, attemptId };
  if (formatApplicationAttemptId(result) !== value) {
    throw new IOException(`Invalid YARN application attempt ID: ${value}`);
  }
  return result;
}
