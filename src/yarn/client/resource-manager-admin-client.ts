import { YarnConfiguration } from '../../common/config/index.js';
import { ProtobufWriter } from '../../common/io/index.js';
import {
  HadoopRpcClient,
  type HadoopRpcClientOptions,
  type RpcCallOptions,
} from '../../common/ipc/index.js';
import { parseYarnRpcAddress } from '../address.js';
import {
  RESOURCE_MANAGER_ADMINISTRATION_PROTOCOL_NAME,
  RESOURCE_MANAGER_ADMINISTRATION_PROTOCOL_VERSION,
  encodeNodeIdToLabels,
  encodeNodeLabel,
  type YarnNodeIdToLabels,
  type YarnNodeLabel,
} from '../protocol/node-label-protocol.js';

const defaultResourceManagerAdminAddress = '0.0.0.0:8033';

export interface YarnResourceManagerAdminClientOptions
  extends Omit<HadoopRpcClientOptions, 'host' | 'port' | 'protocolName'> {
  readonly host?: string;
  readonly port?: number;
  readonly configuration?: YarnConfiguration;
}

/** Client for YARN ResourceManager administration operations. */
export class YarnResourceManagerAdminClient {
  readonly #rpc: HadoopRpcClient;

  private constructor(rpc: HadoopRpcClient) {
    this.#rpc = rpc;
  }

  static async connect(options: YarnResourceManagerAdminClientOptions = {}): Promise<YarnResourceManagerAdminClient> {
    const {
      host,
      port,
      configuration = new YarnConfiguration(),
      ...rpcOptions
    } = options;
    const address = parseYarnRpcAddress(configuration.getTrimmed(
      'yarn.resourcemanager.admin.address',
      defaultResourceManagerAdminAddress,
    ));
    const rpc = await HadoopRpcClient.connect({
      ...rpcOptions,
      host: host ?? address.host,
      port: port ?? address.port,
      protocolName: RESOURCE_MANAGER_ADMINISTRATION_PROTOCOL_NAME,
    });
    return new YarnResourceManagerAdminClient(rpc);
  }

  close(): void {
    this.#rpc.close();
  }

  async addToClusterNodeLabels(labels: readonly YarnNodeLabel[], options: RpcCallOptions = {}): Promise<void> {
    const request = new ProtobufWriter();
    for (const label of labels) request.writeMessage(2, encodeNodeLabel(label));
    await this.call('addToClusterNodeLabels', request.toBuffer(), options);
  }

  async removeFromClusterNodeLabels(labels: readonly string[], options: RpcCallOptions = {}): Promise<void> {
    const request = new ProtobufWriter();
    for (const label of labels) request.writeString(1, label);
    await this.call('removeFromClusterNodeLabels', request.toBuffer(), options);
  }

  async replaceLabelsOnNodes(
    mappings: readonly YarnNodeIdToLabels[],
    options: { readonly failOnUnknownNodes?: boolean } = {},
    callOptions: RpcCallOptions = {},
  ): Promise<void> {
    const request = new ProtobufWriter();
    for (const mapping of mappings) request.writeMessage(1, encodeNodeIdToLabels(mapping));
    if (options.failOnUnknownNodes === true) request.writeBool(2, true);
    await this.call('replaceLabelsOnNodes', request.toBuffer(), callOptions);
  }

  private call(methodName: string, request: Uint8Array, options: RpcCallOptions) {
    return this.#rpc.callProtobuf({
      methodName,
      declaringClassProtocolName: RESOURCE_MANAGER_ADMINISTRATION_PROTOCOL_NAME,
      clientProtocolVersion: RESOURCE_MANAGER_ADMINISTRATION_PROTOCOL_VERSION,
    }, request, options);
  }
}
