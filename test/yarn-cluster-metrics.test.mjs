import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';
import { expect, it } from 'vitest';
import { decodeClusterMetrics, encodeClusterMetrics } from '../src/yarn/protocol/application-client-protocol.ts';

it('round-trips Hadoop ClusterMetrics field names and values', () => {
  const metrics = {
    numNodeManagers: 8,
    numDecommissionedNodeManagers: 1,
    numActiveNodeManagers: 2,
    numLostNodeManagers: 3,
    numUnhealthyNodeManagers: 4,
    numRebootedNodeManagers: 5,
    numDecommissioningNodeManagers: 6,
    numShutdownNodeManagers: 7,
  };
  expect(decodeClusterMetrics(addProtobufForwardFields(encodeClusterMetrics(metrics)))).toEqual(metrics);
});
