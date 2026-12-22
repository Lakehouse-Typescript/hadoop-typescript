import { expect, it } from 'vitest';
import { HdfsNameNodeServer } from '../src/hdfs/server/name-node-server.js';

function candidate(id, rack, used = 10) {
  return { info: { datanodeUuid: id }, storageUuid: id + '-disk', writable: true, remaining: 1000n,
    dfsUsedPercent: used, networkLocation: '/' + rack, rackLocation: '/' + rack, nodeGroupLocation: '/' + rack };
}

const a = candidate('a', 'r1'), b = candidate('b', 'r1'), f = candidate('f', 'r1');
const c = candidate('c', 'r2'), d = candidate('d', 'r2'), e = candidate('e', 'r3');
const cluster = [a, b, f, c, d, e];

// Keep the policy's final random choice deterministic while testing rack constraints.
function select(matching, chosen, replication, isNew, strategy, writer) {
  const policy = { choosePolicyDataNodeCandidate: candidates => candidates[0] };
  return HdfsNameNodeServer.prototype.chooseRackAwareTarget.call(
    policy, matching, cluster, chosen, replication, isNew, strategy, writer,
  );
}

it('balances new replicas across racks and preserves the default third-replica ordering', () => {
  expect(select([], [], 3, true, 'default')).toBeUndefined();
  expect(select([a], [], 1, true, 'default')).toBe(a);
  expect(select([b, c, e], [a], 3, true, 'default')).toBe(c);
  expect(select([b, d, e], [a, c], 3, true, 'default')).toBe(d);
  expect(select([b, d, e], [a, c], 3, true, 'rack-fault-tolerant')).toBe(e);
  expect(select([b, d], [a, c], 3, true, 'rack-fault-tolerant')).toBe(b);
  expect(select([f], [a, b], 4, true, 'default')).toBe(f);
});

it('uses remote racks and writer locality for node-group placement', () => {
  expect(select([b, c], [a], 3, true, 'node-group')).toBe(c);
  expect(select([b], [a], 3, true, 'node-group')).toBe(b);
  expect(select([f, c], [a, b], 4, true, 'node-group')).toBe(c);
  expect(select([f], [a, b], 4, true, 'node-group')).toBe(f);
  expect(select([b, d, e], [a, c], 3, true, 'node-group')).toBe(d);
  expect(select([b, d, e], [a, c], 3, false, 'node-group', 'e')).toBe(e);
  expect(select([d], [a, c], 3, false, 'node-group', 'e')).toBe(d);
  expect(select([e], [a, c], 3, false, 'node-group', 'unknown')).toBe(e);
});

it('honors available-space preference and local balancing thresholds', () => {
  const low = candidate('low', 'r1', 20), high = candidate('high', 'r2', 80);
  const options = { balancedPreference: 100, balancedSpaceTolerance: 5, balancedSpaceToleranceLimit: 100, balanceLocalNode: false };
  const choose = (first, second, settings, local = false) =>
    HdfsNameNodeServer.prototype.chooseAvailableSpaceCandidate.call({}, first, second, settings, local);
  expect(choose(high, low, options)).toBe(low);
  expect(choose(high, low, { ...options, balancedPreference: 0 })).toBe(high);
  expect(choose(low, high, options, true)).toBe(low);
  expect(choose(low, { ...low, dfsUsedPercent: 90 }, options)).toBe(low);
  expect(choose(low, candidate('near', 'r2', 23), options)).toBe(low);
});
