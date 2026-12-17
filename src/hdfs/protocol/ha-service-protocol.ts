import { IOException, ProtobufReader, ProtobufWriter } from '../../common/io/index.js';

export const HA_SERVICE_PROTOCOL_NAME = 'org.apache.hadoop.ha.HAServiceProtocol';
export const HA_SERVICE_PROTOCOL_VERSION = 1;
export const NAMENODE_PROTOCOL_NAME = 'org.apache.hadoop.hdfs.server.protocol.NamenodeProtocol';
export const NAMENODE_PROTOCOL_VERSION = 1;

export type HdfsHaServiceState = 'initializing' | 'active' | 'standby' | 'observer';

const states: readonly HdfsHaServiceState[] = ['initializing', 'active', 'standby', 'observer'];

export function encodeHaServiceStatus(state: HdfsHaServiceState): Buffer {
  return new ProtobufWriter().writeEnum(1, states.indexOf(state)).toBuffer();
}

export function decodeHaServiceStatus(bytes: Uint8Array): HdfsHaServiceState {
  const reader = new ProtobufReader(bytes);
  let state: HdfsHaServiceState | undefined;
  let field: ReturnType<ProtobufReader['nextField']>;
  while ((field = reader.nextField()) !== null) {
    if (field.fieldNumber === 1) state = states[reader.readEnum(field)];
    else reader.skipField(field);
  }
  if (state === undefined) throw new IOException('Invalid HA service state');
  return state;
}
