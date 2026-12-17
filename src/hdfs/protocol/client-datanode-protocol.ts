import type { ProtobufRpcRequestHeader } from '../../common/ipc/index.js';

export const CLIENT_DATANODE_PROTOCOL_NAME = 'org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol';
export const CLIENT_DATANODE_PROTOCOL_VERSION = 1n;

export function createClientDatanodeMethodHeader(methodName: string): ProtobufRpcRequestHeader {
  return {
    methodName,
    declaringClassProtocolName: CLIENT_DATANODE_PROTOCOL_NAME,
    clientProtocolVersion: CLIENT_DATANODE_PROTOCOL_VERSION,
  };
}
