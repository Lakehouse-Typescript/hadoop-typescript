import { YarnConfiguration } from '../../common/config/index.js';
import { ProtobufWriter } from '../../common/io/index.js';
import { type HadoopRpcClientOptions, type RpcCallOptions } from '../../common/ipc/index.js';
import { YarnResourceManagerRpcClient } from './resource-manager-rpc-client.js';
import { encodeYarnNodeResourceUpdates, type YarnNodeResourceUpdate } from '../protocol/node-resource-protocol.js';
import {
  decodeYarnGetGroupsForUserResponse, encodeYarnGetGroupsForUserRequest,
} from '../protocol/user-group-protocol.js';
import {
  decodeYarnDecommissioningNodes, encodeYarnRefreshNodesRequest, type YarnRefreshNodesOptions,
} from '../protocol/node-decommission-protocol.js';
import type { YarnNodeId } from '../protocol/resource-tracker-protocol.js';
import {
  encodeYarnNodeAttributeMappingRequest, type YarnNodeAttributeMappingRequest,
} from '../protocol/node-attribute-protocol.js';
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
  readonly #rpc: YarnResourceManagerRpcClient;

  private constructor(rpc: YarnResourceManagerRpcClient) {
    this.#rpc = rpc;
  }

  static async connect(options: YarnResourceManagerAdminClientOptions = {}): Promise<YarnResourceManagerAdminClient> {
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
      addressKey: 'yarn.resourcemanager.admin.address',
      defaultAddress: defaultResourceManagerAdminAddress,
      protocolName: RESOURCE_MANAGER_ADMINISTRATION_PROTOCOL_NAME,
    });
    return new YarnResourceManagerAdminClient(rpc);
  }

  close(): void {
    this.#rpc.close();
  }

  async updateNodeResource(updates: readonly YarnNodeResourceUpdate[], options: RpcCallOptions = {}): Promise<void> {
    await this.call('updateNodeResource', encodeYarnNodeResourceUpdates(updates), options);
  }

  async refreshNodesResources(options: RpcCallOptions = {}): Promise<void> {
    await this.call('refreshNodesResources', Buffer.alloc(0), options);
  }

  async getGroupsForUser(user: string, options: RpcCallOptions = {}): Promise<string[]> {
    const response = await this.call('getGroupsForUser', encodeYarnGetGroupsForUserRequest(user), options);
    return decodeYarnGetGroupsForUserResponse(response.payload);
  }

  async refreshUserToGroupsMappings(options: RpcCallOptions = {}): Promise<void> {
    await this.call('refreshUserToGroupsMappings', Buffer.alloc(0), options);
  }

  async refreshClusterMaxPriority(options: RpcCallOptions = {}): Promise<void> {
    await this.call('refreshClusterMaxPriority', Buffer.alloc(0), options);
  }

  async refreshAdminAcls(options: RpcCallOptions = {}): Promise<void> {
    await this.call('refreshAdminAcls', Buffer.alloc(0), options);
  }

  async refreshSuperUserGroupsConfiguration(options: RpcCallOptions = {}): Promise<void> {
    await this.call('refreshSuperUserGroupsConfiguration', Buffer.alloc(0), options);
  }

  async refreshServiceAcls(options: RpcCallOptions = {}): Promise<void> {
    await this.call('refreshServiceAcls', Buffer.alloc(0), options);
  }

  async refreshQueues(options: RpcCallOptions = {}): Promise<void> {
    await this.call('refreshQueues', Buffer.alloc(0), options);
  }

  async refreshNodes(options: YarnRefreshNodesOptions = {}, callOptions: RpcCallOptions = {}): Promise<void> {
    await this.call('refreshNodes', encodeYarnRefreshNodesRequest(options), callOptions);
  }

  async checkForDecommissioningNodes(options: RpcCallOptions = {}): Promise<YarnNodeId[]> {
    const response = await this.call('checkForDecommissioningNodes', Buffer.alloc(0), options);
    return decodeYarnDecommissioningNodes(response.payload);
  }

  async mapAttributesToNodes(request: YarnNodeAttributeMappingRequest, options: RpcCallOptions = {}): Promise<void> {
    await this.call('mapAttributesToNodes', encodeYarnNodeAttributeMappingRequest(request), options);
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
