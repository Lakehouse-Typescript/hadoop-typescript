import { YarnConfiguration } from '../../common/config/index.js';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import { type HadoopRpcClientOptions, type RpcCallOptions } from '../../common/ipc/index.js';
import { YarnResourceManagerRpcClient } from './resource-manager-rpc-client.js';
import {
  APPLICATION_CLIENT_PROTOCOL_NAME,
  APPLICATION_CLIENT_PROTOCOL_VERSION,
  decodeApplicationReport,
  decodeClusterMetrics,
  decodeNewApplicationResponse,
  decodePriority,
  decodeYarnApplicationTimeoutUpdates,
  encodeApplicationId,
  encodeApplicationAttemptId,
  encodeApplicationSubmissionContext,
  encodeMoveApplicationAcrossQueuesRequest,
  encodeUpdateApplicationPriorityRequest,
  encodeYarnApplicationTimeoutUpdateRequest,
  type YarnApplicationId,
  type YarnApplicationAttemptId,
  type YarnApplicationReport,
  type YarnApplicationSubmissionContext,
  type YarnApplicationTimeoutType,
  type YarnClusterMetrics,
  type YarnResource,
} from '../protocol/application-client-protocol.js';
import {
  decodeApplicationAttemptReport, decodeContainerReport, decodeReportResponse,
  type YarnApplicationAttemptReport, type YarnContainerReport,
} from '../protocol/application-history-protocol.js';
import { encodeContainerId, type YarnContainerId } from '../protocol/scheduling-protocol.js';
import {
  decodeYarnApplicationsResponse, decodeYarnClusterNodesResponse,
  encodeYarnApplicationsRequest, encodeYarnClusterNodesRequest,
  type YarnApplicationsRequest, type YarnNodeReport,
} from '../protocol/cluster-listing-protocol.js';
import type { YarnNodeState } from '../protocol/resource-tracker-protocol.js';
import {
  decodeYarnAttributesToNodes, decodeYarnNodeAttributeInfos, decodeYarnNodeToAttributesResponse,
  encodeYarnNodeAttributeHosts, encodeYarnNodeAttributeKeys,
  type YarnAttributeToNodes, type YarnNodeAttributeInfo, type YarnNodeAttributeKey, type YarnNodeToAttributes,
} from '../protocol/node-attribute-protocol.js';
import {
  decodeYarnQueueInfoResponse, decodeYarnQueueUserAclResponse, encodeYarnQueueInfoRequest,
  type YarnQueueInfo, type YarnQueueInfoRequest, type YarnQueueUserAclInfo,
} from '../protocol/queue-protocol.js';
import {
  decodeYarnResourceProfileResponse, decodeYarnResourceProfilesResponse, decodeYarnResourceTypeInfoResponse,
  encodeYarnResourceProfileRequest, type YarnResourceTypeInfo,
} from '../protocol/resource-profile-protocol.js';
import {
  decodeGetClusterNodeLabelsResponse,
  decodeGetLabelsToNodesResponse,
  decodeGetNodesToLabelsResponse,
  type YarnLabelsToNodeIds,
  type YarnNodeIdToLabels,
  type YarnNodeLabel,
} from '../protocol/node-label-protocol.js';
import {
  decodeReservationListResponse,
  decodeGetNewReservationResponse,
  encodeReservationDeleteRequest,
  encodeReservationListRequest,
  encodeReservationSubmissionRequest,
  encodeReservationUpdateRequest,
  type YarnReservationListRequest,
  type YarnReservationAllocationState,
  type YarnReservationId,
  type YarnReservationSubmissionRequest,
  type YarnReservationUpdateRequest,
} from '../protocol/reservation-protocol.js';

const defaultResourceManagerAddress = '0.0.0.0:8032';

export interface YarnClientOptions extends Omit<HadoopRpcClientOptions, 'host' | 'port' | 'protocolName'> {
  readonly host?: string;
  readonly port?: number;
  readonly configuration?: YarnConfiguration;
}

/** Client for the YARN ResourceManager application protocol. */
export class YarnClient {
  readonly #rpc: YarnResourceManagerRpcClient;

  private constructor(rpc: YarnResourceManagerRpcClient) {
    this.#rpc = rpc;
  }

  static async connect(options: YarnClientOptions = {}): Promise<YarnClient> {
    const {
      host,
      port,
      configuration = new YarnConfiguration(),
      ...rpcOptions
    } = options;
    const rpc = await YarnResourceManagerRpcClient.connect({
      ...rpcOptions,
      configuration,
      ...(host === undefined ? {} : { host }),
      ...(port === undefined ? {} : { port }),
      addressKey: 'yarn.resourcemanager.address',
      defaultAddress: defaultResourceManagerAddress,
      protocolName: APPLICATION_CLIENT_PROTOCOL_NAME,
    });
    return new YarnClient(rpc);
  }

  close(): void {
    this.#rpc.close();
  }

  async getNewApplication(options: RpcCallOptions = {}): Promise<{
    readonly applicationId: YarnApplicationId;
    readonly maximumCapability: YarnResource;
  }> {
    const response = await this.call('getNewApplication', Buffer.alloc(0), options);
    return decodeNewApplicationResponse(response.payload);
  }

  async getNewReservation(options: RpcCallOptions = {}): Promise<YarnReservationId> {
    const response = await this.call('getNewReservation', Buffer.alloc(0), options);
    return decodeGetNewReservationResponse(response.payload);
  }

  async submitReservation(
    request: YarnReservationSubmissionRequest,
    options: RpcCallOptions = {},
  ): Promise<void> {
    await this.call('submitReservation', encodeReservationSubmissionRequest(request), options);
  }

  async updateReservation(
    request: YarnReservationUpdateRequest,
    options: RpcCallOptions = {},
  ): Promise<void> {
    await this.call('updateReservation', encodeReservationUpdateRequest(request), options);
  }

  async deleteReservation(reservationId: YarnReservationId, options: RpcCallOptions = {}): Promise<void> {
    await this.call('deleteReservation', encodeReservationDeleteRequest(reservationId), options);
  }

  async listReservations(
    request: YarnReservationListRequest,
    options: RpcCallOptions = {},
  ): Promise<readonly YarnReservationAllocationState[]> {
    const response = await this.call('listReservations', encodeReservationListRequest(request), options);
    return decodeReservationListResponse(response.payload);
  }

  async submitApplication(
    submission: YarnApplicationSubmissionContext,
    options: RpcCallOptions = {},
  ): Promise<void> {
    const request = new ProtobufWriter()
      .writeMessage(1, encodeApplicationSubmissionContext(submission))
      .toBuffer();
    await this.call('submitApplication', request, options);
  }

  async getApplicationReport(
    applicationId: YarnApplicationId,
    options: RpcCallOptions = {},
  ): Promise<YarnApplicationReport> {
    const request = new ProtobufWriter().writeMessage(1, encodeApplicationId(applicationId)).toBuffer();
    const response = await this.call('getApplicationReport', request, options);
    const reader = new ProtobufReader(response.payload);
    let report: YarnApplicationReport | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) report = decodeApplicationReport(reader.readBytes(field));
      else reader.skipField(field);
    }
    if (report === undefined) throw new IOException('GetApplicationReportResponseProto is missing application_report');
    return report;
  }

  async updateApplicationTimeouts(
    applicationId: YarnApplicationId, timeouts: ReadonlyMap<YarnApplicationTimeoutType, string>,
    options: RpcCallOptions = {},
  ): Promise<ReadonlyMap<YarnApplicationTimeoutType, string>> {
    const response = await this.call('updateApplicationTimeouts', encodeYarnApplicationTimeoutUpdateRequest(applicationId, timeouts), options);
    return decodeYarnApplicationTimeoutUpdates(response.payload);
  }

  async getApplications(
    request: YarnApplicationsRequest = {}, options: RpcCallOptions = {},
  ): Promise<readonly YarnApplicationReport[]> {
    const response = await this.call('getApplications', encodeYarnApplicationsRequest(request), options);
    return decodeYarnApplicationsResponse(response.payload);
  }

  async getClusterNodes(
    states: readonly YarnNodeState[] = [], options: RpcCallOptions = {},
  ): Promise<readonly YarnNodeReport[]> {
    const response = await this.call('getClusterNodes', encodeYarnClusterNodesRequest(states), options);
    return decodeYarnClusterNodesResponse(response.payload);
  }

  async getQueueInfo(request: YarnQueueInfoRequest, options: RpcCallOptions = {}): Promise<YarnQueueInfo | undefined> {
    const response = await this.call('getQueueInfo', encodeYarnQueueInfoRequest(request), options);
    return decodeYarnQueueInfoResponse(response.payload);
  }

  async getQueueUserAcls(options: RpcCallOptions = {}): Promise<readonly YarnQueueUserAclInfo[]> {
    const response = await this.call('getQueueUserAcls', Buffer.alloc(0), options);
    return decodeYarnQueueUserAclResponse(response.payload);
  }

  async getResourceProfiles(options: RpcCallOptions = {}): Promise<ReadonlyMap<string, YarnResource>> {
    const response = await this.call('getResourceProfiles', Buffer.alloc(0), options);
    return decodeYarnResourceProfilesResponse(response.payload);
  }

  async getResourceProfile(name: string, options: RpcCallOptions = {}): Promise<YarnResource> {
    const response = await this.call('getResourceProfile', encodeYarnResourceProfileRequest(name), options);
    return decodeYarnResourceProfileResponse(response.payload);
  }

  async getResourceTypeInfo(options: RpcCallOptions = {}): Promise<readonly YarnResourceTypeInfo[]> {
    const response = await this.call('getResourceTypeInfo', Buffer.alloc(0), options);
    return decodeYarnResourceTypeInfoResponse(response.payload);
  }

  async getApplicationAttemptReport(
    attemptId: YarnApplicationAttemptId, options: RpcCallOptions = {},
  ): Promise<YarnApplicationAttemptReport> {
    const request = new ProtobufWriter().writeMessage(1, encodeApplicationAttemptId(attemptId)).toBuffer();
    const response = await this.call('getApplicationAttemptReport', request, options);
    const report = decodeReportResponse(response.payload, decodeApplicationAttemptReport)[0];
    if (report === undefined) throw new IOException('GetApplicationAttemptReportResponseProto is missing application_attempt_report');
    return report;
  }

  async getApplicationAttempts(
    applicationId: YarnApplicationId, options: RpcCallOptions = {},
  ): Promise<readonly YarnApplicationAttemptReport[]> {
    const request = new ProtobufWriter().writeMessage(1, encodeApplicationId(applicationId)).toBuffer();
    const response = await this.call('getApplicationAttempts', request, options);
    return decodeReportResponse(response.payload, decodeApplicationAttemptReport);
  }

  async getContainerReport(containerId: YarnContainerId, options: RpcCallOptions = {}): Promise<YarnContainerReport> {
    const request = new ProtobufWriter().writeMessage(1, encodeContainerId(containerId)).toBuffer();
    const response = await this.call('getContainerReport', request, options);
    const report = decodeReportResponse(response.payload, decodeContainerReport)[0];
    if (report === undefined) throw new IOException('GetContainerReportResponseProto is missing container_report');
    return report;
  }

  async getContainers(
    attemptId: YarnApplicationAttemptId, options: RpcCallOptions = {},
  ): Promise<readonly YarnContainerReport[]> {
    const request = new ProtobufWriter().writeMessage(1, encodeApplicationAttemptId(attemptId)).toBuffer();
    const response = await this.call('getContainers', request, options);
    return decodeReportResponse(response.payload, decodeContainerReport);
  }

  async forceKillApplication(
    applicationId: YarnApplicationId,
    diagnostics?: string,
    options: RpcCallOptions = {},
  ): Promise<boolean> {
    const requestWriter = new ProtobufWriter().writeMessage(1, encodeApplicationId(applicationId));
    if (diagnostics !== undefined) requestWriter.writeString(2, diagnostics);
    const response = await this.call('forceKillApplication', requestWriter.toBuffer(), options);
    const reader = new ProtobufReader(response.payload);
    let completed = false;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) completed = reader.readBool(field);
      else reader.skipField(field);
    }
    return completed;
  }

  async moveApplicationAcrossQueues(
    applicationId: YarnApplicationId, targetQueue: string, options: RpcCallOptions = {},
  ): Promise<void> {
    await this.call('moveApplicationAcrossQueues', encodeMoveApplicationAcrossQueuesRequest(applicationId, targetQueue), options);
  }

  async updateApplicationPriority(
    applicationId: YarnApplicationId, priority: number, options: RpcCallOptions = {},
  ): Promise<number> {
    const response = await this.call('updateApplicationPriority', encodeUpdateApplicationPriorityRequest(applicationId, priority), options);
    const reader = new ProtobufReader(response.payload);
    let result: number | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) result = decodePriority(reader.readBytes(field));
      else reader.skipField(field);
    }
    if (result === undefined) throw new IOException('UpdateApplicationPriorityResponseProto is missing applicationPriority');
    return result;
  }

  async getClusterMetrics(options: RpcCallOptions = {}): Promise<YarnClusterMetrics> {
    const response = await this.call('getClusterMetrics', Buffer.alloc(0), options);
    const reader = new ProtobufReader(response.payload);
    let metrics: YarnClusterMetrics | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) metrics = decodeClusterMetrics(reader.readBytes(field));
      else reader.skipField(field);
    }
    if (metrics === undefined) throw new IOException('GetClusterMetricsResponseProto is missing cluster_metrics');
    return metrics;
  }

  async getNodeToLabels(options: RpcCallOptions = {}): Promise<YarnNodeIdToLabels[]> {
    const response = await this.call('getNodeToLabels', Buffer.alloc(0), options);
    return decodeGetNodesToLabelsResponse(response.payload);
  }

  async getLabelsToNodes(labels: readonly string[] = [], options: RpcCallOptions = {}): Promise<YarnLabelsToNodeIds[]> {
    const request = new ProtobufWriter();
    for (const label of labels) request.writeString(1, label);
    const response = await this.call('getLabelsToNodes', request.toBuffer(), options);
    return decodeGetLabelsToNodesResponse(response.payload);
  }

  async getClusterNodeLabels(options: RpcCallOptions = {}): Promise<YarnNodeLabel[]> {
    const response = await this.call('getClusterNodeLabels', Buffer.alloc(0), options);
    return decodeGetClusterNodeLabelsResponse(response.payload);
  }

  async getClusterNodeAttributes(options: RpcCallOptions = {}): Promise<YarnNodeAttributeInfo[]> {
    const response = await this.call('getClusterNodeAttributes', Buffer.alloc(0), options);
    return decodeYarnNodeAttributeInfos(response.payload);
  }

  async getNodesToAttributes(hosts: readonly string[] = [], options: RpcCallOptions = {}): Promise<YarnNodeToAttributes[]> {
    const response = await this.call('getNodesToAttributes', encodeYarnNodeAttributeHosts(hosts), options);
    return decodeYarnNodeToAttributesResponse(response.payload);
  }

  async getAttributesToNodes(
    keys: readonly YarnNodeAttributeKey[] = [], options: RpcCallOptions = {},
  ): Promise<YarnAttributeToNodes[]> {
    const response = await this.call('getAttributesToNodes', encodeYarnNodeAttributeKeys(keys), options);
    return decodeYarnAttributesToNodes(response.payload);
  }

  private call(methodName: string, request: Uint8Array, options: RpcCallOptions) {
    return this.#rpc.callProtobuf({
      methodName,
      declaringClassProtocolName: APPLICATION_CLIENT_PROTOCOL_NAME,
      clientProtocolVersion: APPLICATION_CLIENT_PROTOCOL_VERSION,
    }, request, options);
  }
}
