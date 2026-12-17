import { YarnConfiguration } from '../../common/config/index.js';
import { type HadoopRpcClientOptions, type HadoopRpcToken, type RpcCallOptions } from '../../common/ipc/index.js';
import { YarnResourceManagerRpcClient } from './resource-manager-rpc-client.js';
import {
  APPLICATION_MASTER_PROTOCOL_NAME,
  APPLICATION_MASTER_PROTOCOL_VERSION,
  decodeAllocateResponse,
  decodeFinishApplicationMasterResponse,
  decodeRegisterApplicationMasterResponse,
  encodeAllocateRequest,
  encodeFinishApplicationMasterRequest,
  encodeRegisterApplicationMasterRequest,
  type YarnAllocateRequest,
  type YarnAllocateResponse,
  type YarnApplicationMasterFinishRequest,
  type YarnApplicationMasterFinishResponse,
  type YarnApplicationMasterRegistrationRequest,
  type YarnApplicationMasterRegistrationResponse,
} from '../protocol/application-master-protocol.js';

const defaultSchedulerAddress = '0.0.0.0:8030';

export interface YarnApplicationMasterClientOptions
  extends Omit<HadoopRpcClientOptions, 'host' | 'port' | 'protocolName'> {
  readonly host?: string;
  readonly port?: number;
  readonly configuration?: YarnConfiguration;
}

/** Client for the YARN ResourceManager ApplicationMaster protocol. */
export class YarnApplicationMasterClient {
  readonly #rpc: YarnResourceManagerRpcClient;

  private constructor(rpc: YarnResourceManagerRpcClient) {
    this.#rpc = rpc;
  }

  static async connect(options: YarnApplicationMasterClientOptions = {}): Promise<YarnApplicationMasterClient> {
    const { host, port, configuration = new YarnConfiguration(), ...rpcOptions } = options;
    const rpc = await YarnResourceManagerRpcClient.connect({
      ...rpcOptions,
      configuration,
      ...(host === undefined ? {} : { host }),
      ...(port === undefined ? {} : { port }),
      addressKey: 'yarn.resourcemanager.scheduler.address',
      defaultAddress: defaultSchedulerAddress,
      protocolName: APPLICATION_MASTER_PROTOCOL_NAME,
    });
    return new YarnApplicationMasterClient(rpc);
  }

  close(): void {
    this.#rpc.close();
  }

  updateToken(token: HadoopRpcToken): void {
    this.#rpc.updateToken(token);
  }

  async registerApplicationMaster(
    request: YarnApplicationMasterRegistrationRequest,
    options: RpcCallOptions = {},
  ): Promise<YarnApplicationMasterRegistrationResponse> {
    const response = await this.call('registerApplicationMaster', encodeRegisterApplicationMasterRequest(request), options);
    return decodeRegisterApplicationMasterResponse(response.payload);
  }

  async allocate(request: YarnAllocateRequest, options: RpcCallOptions = {}): Promise<YarnAllocateResponse> {
    const response = await this.call('allocate', encodeAllocateRequest(request), options);
    return decodeAllocateResponse(response.payload);
  }

  async finishApplicationMaster(
    request: YarnApplicationMasterFinishRequest,
    options: RpcCallOptions = {},
  ): Promise<YarnApplicationMasterFinishResponse> {
    const response = await this.call('finishApplicationMaster', encodeFinishApplicationMasterRequest(request), options);
    return decodeFinishApplicationMasterResponse(response.payload);
  }

  private call(methodName: string, request: Uint8Array, options: RpcCallOptions) {
    return this.#rpc.callProtobuf({
      methodName,
      declaringClassProtocolName: APPLICATION_MASTER_PROTOCOL_NAME,
      clientProtocolVersion: APPLICATION_MASTER_PROTOCOL_VERSION,
    }, request, options);
  }
}
