import {
  HadoopRpcClient,
  type HadoopRpcClientOptions,
  type RpcCallOptions,
} from '../../common/ipc/index.js';
import {
  CONTAINER_MANAGEMENT_PROTOCOL_NAME,
  CONTAINER_MANAGEMENT_PROTOCOL_VERSION,
  decodeGetContainerStatusesResponse,
  decodeStartContainersResponse,
  decodeStopContainersResponse,
  encodeGetContainerStatusesRequest,
  encodeStartContainersRequest,
  encodeStopContainersRequest,
  type YarnGetContainerStatusesResponse,
  type YarnStartContainerRequest,
  type YarnStartContainersResponse,
  type YarnStopContainersResponse,
} from '../protocol/container-management-protocol.js';
import type { YarnContainerId } from '../protocol/scheduling-protocol.js';

export interface YarnContainerManagementClientOptions
  extends Omit<HadoopRpcClientOptions, 'host' | 'port' | 'protocolName'> {
  readonly host: string;
  readonly port: number;
}

/** Client for Hadoop's NodeManager ContainerManagementProtocol. */
export class YarnContainerManagementClient {
  readonly #rpc: HadoopRpcClient;

  private constructor(rpc: HadoopRpcClient) {
    this.#rpc = rpc;
  }

  static async connect(options: YarnContainerManagementClientOptions): Promise<YarnContainerManagementClient> {
    const { host, port, ...rpcOptions } = options;
    const rpc = await HadoopRpcClient.connect({
      ...rpcOptions,
      host,
      port,
      protocolName: CONTAINER_MANAGEMENT_PROTOCOL_NAME,
    });
    return new YarnContainerManagementClient(rpc);
  }

  close(): void {
    this.#rpc.close();
  }

  async startContainers(
    requests: readonly YarnStartContainerRequest[],
    options: RpcCallOptions = {},
  ): Promise<YarnStartContainersResponse> {
    const response = await this.call('startContainers', encodeStartContainersRequest(requests), options);
    return decodeStartContainersResponse(response.payload);
  }

  async stopContainers(
    containerIds: readonly YarnContainerId[],
    options: RpcCallOptions = {},
  ): Promise<YarnStopContainersResponse> {
    const response = await this.call('stopContainers', encodeStopContainersRequest(containerIds), options);
    return decodeStopContainersResponse(response.payload);
  }

  async getContainerStatuses(
    containerIds: readonly YarnContainerId[],
    options: RpcCallOptions = {},
  ): Promise<YarnGetContainerStatusesResponse> {
    const response = await this.call('getContainerStatuses', encodeGetContainerStatusesRequest(containerIds), options);
    return decodeGetContainerStatusesResponse(response.payload);
  }

  private call(methodName: string, request: Uint8Array, options: RpcCallOptions) {
    return this.#rpc.callProtobuf({
      methodName,
      declaringClassProtocolName: CONTAINER_MANAGEMENT_PROTOCOL_NAME,
      clientProtocolVersion: CONTAINER_MANAGEMENT_PROTOCOL_VERSION,
    }, request, options);
  }
}
