import { YarnConfiguration } from '../../common/config/index.js';
import { ProtobufWriter } from '../../common/io/index.js';
import { type HadoopRpcClientOptions, type RpcCallOptions } from '../../common/ipc/index.js';
import { YarnResourceManagerRpcClient } from './resource-manager-rpc-client.js';
import {
  RESOURCE_TRACKER_PROTOCOL_NAME,
  RESOURCE_TRACKER_PROTOCOL_VERSION,
  decodeNodeHeartbeatResponse,
  decodeNodeRegistrationResponse,
  encodeNodeHeartbeat,
  encodeNodeId,
  encodeNodeRegistration,
  type YarnNodeHeartbeatResponse,
  type YarnNodeId,
  type YarnNodeRegistration,
  type YarnNodeRegistrationResponse,
  type YarnNodeStatus,
} from '../protocol/resource-tracker-protocol.js';

const defaultResourceTrackerAddress = '0.0.0.0:8031';

export interface YarnResourceTrackerClientOptions extends Omit<HadoopRpcClientOptions, 'host' | 'port' | 'protocolName'> {
  readonly host?: string;
  readonly port?: number;
  readonly configuration?: YarnConfiguration;
}

/** NodeManager-facing client for the ResourceManager ResourceTracker protocol. */
export class YarnResourceTrackerClient {
  readonly #rpc: YarnResourceManagerRpcClient;

  private constructor(rpc: YarnResourceManagerRpcClient) {
    this.#rpc = rpc;
  }

  static async connect(options: YarnResourceTrackerClientOptions = {}): Promise<YarnResourceTrackerClient> {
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
      addressKey: 'yarn.resourcemanager.resource-tracker.address',
      defaultAddress: defaultResourceTrackerAddress,
      protocolName: RESOURCE_TRACKER_PROTOCOL_NAME,
    });
    return new YarnResourceTrackerClient(rpc);
  }

  close(): void {
    this.#rpc.close();
  }

  async registerNodeManager(
    registration: YarnNodeRegistration,
    options: RpcCallOptions = {},
  ): Promise<YarnNodeRegistrationResponse> {
    const response = await this.call('registerNodeManager', encodeNodeRegistration(registration), options);
    return decodeNodeRegistrationResponse(response.payload);
  }

  async nodeHeartbeat(
    status: YarnNodeStatus,
    options: RpcCallOptions = {},
  ): Promise<YarnNodeHeartbeatResponse> {
    const response = await this.call('nodeHeartbeat', encodeNodeHeartbeat(status), options);
    return decodeNodeHeartbeatResponse(response.payload);
  }

  async unRegisterNodeManager(nodeId: YarnNodeId, options: RpcCallOptions = {}): Promise<void> {
    const request = new ProtobufWriter().writeMessage(1, encodeNodeId(nodeId)).toBuffer();
    await this.call('unRegisterNodeManager', request, options);
  }

  private call(methodName: string, request: Uint8Array, options: RpcCallOptions) {
    return this.#rpc.callProtobuf({
      methodName,
      declaringClassProtocolName: RESOURCE_TRACKER_PROTOCOL_NAME,
      clientProtocolVersion: RESOURCE_TRACKER_PROTOCOL_VERSION,
    }, request, options);
  }

}
