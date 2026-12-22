import { expect, it } from 'vitest';
import { ProtobufWriter } from '../src/common/io/index.js';
import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';
import {
  decodeContainerManagementContainerIdsRequest, decodeGetContainerStatusesResponse,
  decodeStartContainersRequest, decodeStartContainersResponse, decodeStopContainersResponse,
  decodeYarnContainerLaunchContext, encodeGetContainerStatusesRequest, encodeGetContainerStatusesResponse,
  encodeStartContainersRequest, encodeStartContainersResponse, encodeStopContainersRequest,
  encodeStopContainersResponse, encodeYarnContainerLaunchContext, YarnLocalResourceType, YarnLocalResourceVisibility,
} from '../src/yarn/protocol/container-management-protocol.js';
import { YarnContainerState } from '../src/yarn/protocol/scheduling-protocol.js';

const id = { applicationAttemptId: { applicationId: { clusterTimestamp: 123n, id: 2 }, attemptId: 1 }, id: 4n };
const token = { identifier: Buffer.from('id'), password: Buffer.from('password'), kind: 'ContainerToken', service: 'node:123' };

it('round trips container launch resources, tokens and service data', () => {
  const context = {
    localResources: new Map([['archive', {
      resource: { scheme: 'hdfs', host: 'namenode', port: 8020, file: '/path/archive', userInfo: 'user03' },
      size: 1234n, timestamp: 567n, type: YarnLocalResourceType.PATTERN,
      visibility: YarnLocalResourceVisibility.APPLICATION, pattern: '*.jar', shouldBeUploadedToSharedCache: false,
    }]]),
    tokens: Buffer.from('credentials'), serviceData: [{ key: 'service', value: Buffer.from('data') }],
    environment: { PATH: '/bin', MODE: 'batch' }, commands: ['echo one', 'echo two'],
    applicationAcls: [Buffer.from('acl')], containerRetryContext: Buffer.from('retry'), tokensConf: Buffer.from('conf'),
  };
  const encoded = encodeYarnContainerLaunchContext(context);
  expect(decodeYarnContainerLaunchContext(encoded)).toEqual(context);
  const requests = [{ launchContext: encoded, containerToken: token }];
  expect(decodeStartContainersRequest(encodeStartContainersRequest(requests))).toEqual(requests);
  expect(decodeContainerManagementContainerIdsRequest(encodeStopContainersRequest([id]))).toEqual([id]);
  expect(decodeContainerManagementContainerIdsRequest(encodeGetContainerStatusesRequest([id]))).toEqual([id]);
  const launchSchema = { 1: { 2: { 1: {} } }, 3: {}, 4: {} };
  expect(decodeYarnContainerLaunchContext(addProtobufForwardFields(encoded, launchSchema))).toEqual(context);
  expect(decodeStartContainersRequest(addProtobufForwardFields(encodeStartContainersRequest(requests), { 1: { 2: {} } })))
    .toEqual(requests);
  const idSchema = { 1: {}, 2: { 1: {} } };
  expect(decodeContainerManagementContainerIdsRequest(addProtobufForwardFields(encodeStopContainersRequest([id]), { 1: idSchema })))
    .toEqual([id]);
});

it('preserves success and failure details in container responses', () => {
  const failure = { containerId: id, exceptionClass: 'IOException', message: 'not found' };
  const common = { succeededRequests: [id], failedRequests: [failure] };
  const start = decodeStartContainersResponse(addProtobufForwardFields(encodeStartContainersResponse({
    ...common, servicesMetaData: new Map([['shuffle', Buffer.from('metadata')]]),
  })));
  const stop = decodeStopContainersResponse(encodeStopContainersResponse(common));
  const status = { containerId: id, state: YarnContainerState.COMPLETE, diagnostics: 'done',
    exitStatus: -100, capability: { memory: 1024n, virtualCores: 1 } };
  const statuses = decodeGetContainerStatusesResponse(encodeGetContainerStatusesResponse({ statuses: [status], failedRequests: [failure] }));
  expect(start.servicesMetaData.get('shuffle').toString()).toBe('metadata');
  for (const response of [start, stop, statuses]) {
    expect(response.failedRequests[0]).toMatchObject(failure);
    expect(response.failedRequests[0].encodedException.length).toBeGreaterThan(0);
  }
  expect(stop.succeededRequests).toEqual([id]);
  expect(statuses.statuses).toEqual([status]);
  const idSchema = { 1: {}, 2: { 1: {} } };
  const futureStatus = decodeGetContainerStatusesResponse(addProtobufForwardFields(
    encodeGetContainerStatusesResponse({ statuses: [status], failedRequests: [failure] }),
    { 1: { 1: idSchema, 5: {} }, 2: { 1: idSchema } },
  ));
  expect(futureStatus.statuses).toEqual([status]);
  expect(futureStatus.failedRequests[0]).toMatchObject(failure);
  expect(decodeStopContainersResponse(addProtobufForwardFields(encodeStopContainersResponse(common),
    { 1: idSchema, 2: { 1: idSchema } })).failedRequests[0]).toMatchObject(failure);
});

it('rejects incomplete or repeated launch entries and unknown resource types', () => {
  const message = writer => writer.toBuffer();
  const envelope = entry => message(new ProtobufWriter().writeMessage(1, entry));
  expect(() => decodeYarnContainerLaunchContext(envelope(Buffer.alloc(0)))).toThrow(/missing a key/);
  const resource = type => new ProtobufWriter()
    .writeMessage(1, new ProtobufWriter().writeString(4, '/file').toBuffer())
    .writeInt64(2, 1n).writeInt64(3, 2n).writeEnum(4, type).writeEnum(5, YarnLocalResourceVisibility.PUBLIC).toBuffer();
  const entry = type => new ProtobufWriter().writeString(1, 'file').writeMessage(2, resource(type)).toBuffer();
  expect(() => decodeYarnContainerLaunchContext(envelope(entry(99)))).toThrow(/unknown resource type/);
  const unknownVisibility = new ProtobufWriter().writeMessage(1, new ProtobufWriter().writeString(4, '/file'))
    .writeEnum(4, YarnLocalResourceType.FILE).writeEnum(5, 99);
  expect(() => decodeYarnContainerLaunchContext(envelope(new ProtobufWriter().writeString(1, 'file')
    .writeMessage(2, unknownVisibility)))).toThrow(/unknown visibility/);
  const missingResource = new ProtobufWriter().writeString(1, 'file').writeMessage(2, Buffer.alloc(0));
  expect(() => decodeYarnContainerLaunchContext(envelope(missingResource))).toThrow(/missing its resource URL/);
  const repeated = new ProtobufWriter().writeMessage(1, entry(YarnLocalResourceType.FILE))
    .writeMessage(1, entry(YarnLocalResourceType.FILE)).toBuffer();
  expect(() => decodeYarnContainerLaunchContext(repeated)).toThrow(/repeats/);
  expect(() => decodeYarnContainerLaunchContext(new ProtobufWriter().writeMessage(4, Buffer.alloc(0)).toBuffer())).toThrow(/missing its key/);
  expect(() => decodeStartContainersRequest(envelope(Buffer.alloc(0)))).toThrow(/missing container/);
  expect(() => decodeStopContainersResponse(new ProtobufWriter().writeMessage(2, Buffer.alloc(0)).toBuffer())).toThrow(/missing container_id/);
});
