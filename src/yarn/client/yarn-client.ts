import { YarnConfiguration } from '../../common/config/index.js';
import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';
import {
  HadoopRpcClient,
  type HadoopRpcClientOptions,
  type RpcCallOptions,
} from '../../common/ipc/index.js';
import { parseYarnRpcAddress } from '../address.js';
import {
  APPLICATION_CLIENT_PROTOCOL_NAME,
  APPLICATION_CLIENT_PROTOCOL_VERSION,
  decodeApplicationReport,
  decodeClusterMetrics,
  decodeNewApplicationResponse,
  encodeApplicationId,
  encodeApplicationSubmissionContext,
  type YarnApplicationId,
  type YarnApplicationReport,
  type YarnApplicationSubmissionContext,
  type YarnClusterMetrics,
  type YarnResource,
} from '../protocol/application-client-protocol.js';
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
  readonly #rpc: HadoopRpcClient;

  private constructor(rpc: HadoopRpcClient) {
    this.#rpc = rpc;
  }

  static async connect(options: YarnClientOptions = {}): Promise<YarnClient> {
    const {
      host,
      port,
      configuration = new YarnConfiguration(),
      ...rpcOptions
    } = options;
    const address = parseYarnRpcAddress(configuration.getTrimmed(
      'yarn.resourcemanager.address',
      defaultResourceManagerAddress,
    ));
    const rpc = await HadoopRpcClient.connect({
      ...rpcOptions,
      host: host ?? address.host,
      port: port ?? address.port,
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

  private call(methodName: string, request: Uint8Array, options: RpcCallOptions) {
    return this.#rpc.callProtobuf({
      methodName,
      declaringClassProtocolName: APPLICATION_CLIENT_PROTOCOL_NAME,
      clientProtocolVersion: APPLICATION_CLIENT_PROTOCOL_VERSION,
    }, request, options);
  }
}
