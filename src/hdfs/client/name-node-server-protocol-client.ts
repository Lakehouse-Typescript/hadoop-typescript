import { HdfsConfiguration } from '../../common/config/index.js';
import { HadoopRpcClient, type HadoopRpcClientOptions, type RpcCallOptions } from '../../common/ipc/index.js';
import { ProtobufReader } from '../../common/io/index.js';
import { decodeHdfsExportedBlockKeys, type HdfsExportedBlockKeys } from '../protocol/block-token.js';
import { decodeVersionResponse, type HdfsNamespaceInfo } from '../protocol/data-node-protocol.js';
import { NAMENODE_PROTOCOL_NAME, NAMENODE_PROTOCOL_VERSION } from '../protocol/ha-service-protocol.js';
import { HdfsNameNodeFailoverClient, type HdfsNameNodeRpcEndpoint } from './name-node-failover-client.js';

export interface HdfsNameNodeServerProtocolClientOptions extends Omit<HadoopRpcClientOptions, 'protocolName'> {
  readonly configuration?: HdfsConfiguration;
  readonly failoverEndpoints?: readonly HdfsNameNodeRpcEndpoint[];
  readonly nameserviceId?: string;
}

/** Connects services such as the storage policy satisfier to the NamenodeProtocol. */
export class HdfsNameNodeServerProtocolClient {
  readonly #rpc: Pick<HadoopRpcClient, 'callProtobuf' | 'close'>;

  private constructor(rpc: Pick<HadoopRpcClient, 'callProtobuf' | 'close'>) {
    this.#rpc = rpc;
  }

  static async connect(options: HdfsNameNodeServerProtocolClientOptions): Promise<HdfsNameNodeServerProtocolClient> {
    const { configuration: configured, failoverEndpoints, nameserviceId, ...rpcOptions } = options;
    const configuration = configured ?? new HdfsConfiguration();
    if (failoverEndpoints !== undefined) {
      if (nameserviceId === undefined) throw new RangeError('HDFS failover endpoints require a nameservice ID');
      return new HdfsNameNodeServerProtocolClient(await HdfsNameNodeFailoverClient.connect({
        endpoints: failoverEndpoints, nameserviceId, configuration, rpcOptions, protocolName: NAMENODE_PROTOCOL_NAME,
      }));
    }
    return new HdfsNameNodeServerProtocolClient(await HadoopRpcClient.connect({
      ...rpcOptions, configuration, protocolName: NAMENODE_PROTOCOL_NAME,
    }));
  }

  close(): void { this.#rpc.close(); }

  async getNextSPSPath(options: RpcCallOptions = {}): Promise<bigint | undefined> {
    const reader = new ProtobufReader(await this.call('getNextSPSPath', options));
    let id: bigint | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) id = reader.readUInt64(field);
      else reader.skipField(field);
    }
    return id;
  }

  async getBlockKeys(options: RpcCallOptions = {}): Promise<HdfsExportedBlockKeys | undefined> {
    const reader = new ProtobufReader(await this.call('getBlockKeys', options));
    let keys: HdfsExportedBlockKeys | undefined;
    for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
      if (field.fieldNumber === 1) keys = decodeHdfsExportedBlockKeys(reader.readBytes(field));
      else reader.skipField(field);
    }
    return keys;
  }

  async versionRequest(options: RpcCallOptions = {}): Promise<HdfsNamespaceInfo> {
    return decodeVersionResponse(await this.call('versionRequest', options));
  }

  private async call(methodName: string, options: RpcCallOptions): Promise<Buffer> {
    const response = await this.#rpc.callProtobuf({
      methodName, declaringClassProtocolName: NAMENODE_PROTOCOL_NAME,
      clientProtocolVersion: NAMENODE_PROTOCOL_VERSION,
    }, Buffer.alloc(0), options);
    return response.payload;
  }
}
