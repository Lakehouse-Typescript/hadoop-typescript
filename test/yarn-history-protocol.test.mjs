import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';
import { expect, it } from 'vitest';
import { ProtobufWriter } from '../src/common/io/index.js';
import {
  YarnApplicationAttemptState, decodeApplicationAttemptReport, decodeContainerReport, decodeReportResponse,
  encodeApplicationAttemptReport, encodeContainerReport,
} from '../src/yarn/protocol/application-history-protocol.js';
import { YarnContainerState, YarnExecutionType } from '../src/yarn/protocol/scheduling-protocol.js';

const attemptId = { applicationId: { clusterTimestamp: 1234n, id: 8 }, attemptId: 2 };
const containerId = { applicationAttemptId: attemptId, id: 23n };
const attempt = { attemptId, host: 'worker', rpcPort: 123, trackingUrl: 'http://worker/',
  originalTrackingUrl: 'http://origin/', diagnostics: 'finished', state: YarnApplicationAttemptState.FINISHED,
  amContainerId: containerId, startTime: 100n, finishTime: 200n };
const container = { containerId, resource: { memory: 1024n, virtualCores: 1 },
  nodeId: { host: 'worker', port: 123 }, priority: 4, creationTime: 100n, finishTime: 200n,
  diagnostics: 'finished', logUrl: 'http://worker/log', exitStatus: 0, state: YarnContainerState.COMPLETE,
  nodeHttpAddress: 'worker:8042', executionType: YarnExecutionType.GUARANTEED, exposedPorts: '{}' };

it('round trips application attempt and container history reports', () => {
  expect(decodeApplicationAttemptReport(addProtobufForwardFields(encodeApplicationAttemptReport(attempt)))).toEqual(attempt);
  expect(decodeContainerReport(addProtobufForwardFields(encodeContainerReport(container)))).toEqual(container);
  const { amContainerId, ...shortAttempt } = attempt;
  const { resource, nodeId, logUrl, nodeHttpAddress, exposedPorts, ...shortContainer } = container;
  expect(decodeApplicationAttemptReport(addProtobufForwardFields(encodeApplicationAttemptReport(shortAttempt)))).toEqual(shortAttempt);
  expect(decodeContainerReport(addProtobufForwardFields(encodeContainerReport(shortContainer)))).toEqual(shortContainer);
  const response = new ProtobufWriter().writeMessage(1, encodeApplicationAttemptReport(attempt))
    .writeUInt32(9, 1).writeMessage(1, encodeApplicationAttemptReport(shortAttempt)).toBuffer();
  expect(decodeReportResponse(response, decodeApplicationAttemptReport)).toEqual([attempt, shortAttempt]);
});

it('reports missing required history identifiers and invalid states', () => {
  expect(() => decodeApplicationAttemptReport(Buffer.alloc(0))).toThrow(/application_attempt_id/);
  expect(() => decodeContainerReport(Buffer.alloc(0))).toThrow(/container_id/);
  const invalidAttempt = Buffer.concat([encodeApplicationAttemptReport(attempt),
    new ProtobufWriter().writeEnum(6, 99).toBuffer()]);
  const invalidContainer = Buffer.concat([encodeContainerReport(container),
    new ProtobufWriter().writeEnum(10, 99).toBuffer()]);
  expect(() => decodeApplicationAttemptReport(invalidAttempt)).toThrow(/StateProto/);
  expect(() => decodeContainerReport(invalidContainer)).toThrow(/StateProto/);
});
