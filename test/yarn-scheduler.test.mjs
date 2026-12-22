import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { CapacitySchedulerQueues } from '../src/yarn/server/capacity-scheduler-queues.js';
import { CapacityReservationSystem } from '../src/yarn/server/capacity-reservation-system.js';
import { YarnNodeLabelManager } from '../src/yarn/server/node-label-manager.js';
import { YarnNodeAttributesManager } from '../src/yarn/server/node-attributes-manager.js';
import {
  YarnAllocationTagsManager, validateYarnPlacementConstraint, supportsYarnSchedulerPlacementConstraint,
  yarnPlacementConstraintMatches,
} from '../src/yarn/server/placement-constraints.js';
import {
  YarnPlacementConstraintTargetType as Target, YarnNodeAttributeOpCode as Op,
  YarnPlacementConstraintCompositeType as Composite, YarnPlacementConstraintDelayUnit as Delay,
} from '../src/yarn/protocol/scheduling-protocol.js';
import { YarnReservationRequestInterpreter as Interpreter, formatReservationId } from '../src/yarn/protocol/reservation-protocol.js';
import { YarnNodeAttributeMappingOperation as AttributeOp } from '../src/yarn/protocol/node-attribute-protocol.js';

describe('capacity scheduler reservations', () => {
  it.each([Interpreter.ANY, Interpreter.ALL, Interpreter.ORDER, Interpreter.ORDER_NO_GAP])(
    'plans and updates interpreter %s reservations', interpreter => {
      const config = new YarnConfiguration();
      for (const [key, value] of Object.entries({
        'yarn.scheduler.capacity.root.queues': 'plan,default',
        'yarn.scheduler.capacity.root.plan.capacity': '50',
        'yarn.scheduler.capacity.root.default.capacity': '50',
        'yarn.scheduler.capacity.root.plan.reservable': 'true',
        'yarn.resourcemanager.reservation-system.planfollower.time-step': '1000',
      })) config.set(key, value);
      const scheduler = new CapacitySchedulerQueues(config);
      const now = 1_700_000_000_000;
      const removed = [];
      const system = new CapacityReservationSystem({ configuration: config, capacityScheduler: scheduler,
        clusterTimestamp: 100n, clock: () => now,
        getClusterResources: () => ({ memory: 16384n, virtualCores: 16 }),
        maximumAllocation: { memory: 8192n, virtualCores: 8 },
        handleExpiredReservationQueue: (...args) => removed.push(args),
      });
      const id = { clusterTimestamp: 100n, id: 1n };
      const definition = { arrival: BigInt(now), deadline: BigInt(now + 100000), reservationName: 'batch',
        reservationRequests: { interpreter, reservationResources: [
          { capability: { memory: 1024n, virtualCores: 1 }, numContainers: 2, concurrency: 1, duration: 10000n },
          { capability: { memory: 1024n, virtualCores: 1 }, numContainers: 1, concurrency: 1, duration: 5000n },
        ] } };
      expect(scheduler.resolveSubmissionQueue('root.plan').path).toBe('root.plan.plan-default');
      system.submit('root.plan', id, definition, 'user03');
      system.submit('root.plan', id, definition, 'user03');
      const records = system.list({ queue: 'root.plan', reservationId: formatReservationId(id), includeResourceAllocations: true });
      expect(records).toHaveLength(1);
      expect(records[0].allocationRequests.length).toBeGreaterThan(0);
      expect(records[0].user).toBe('user03');
      expect(() => system.submit('root.plan', { ...id, id: 2n }, { ...definition, deadline: BigInt(now - 1) }, 'user03')).toThrow();
      system.update(id, { ...definition, reservationName: 'updated' }, 'user03');
      expect(system.list({ queue: 'root.plan' })[0].reservationDefinition.reservationName).toBe('updated');
      system.delete(id, 'user03');
      expect(system.list({ queue: 'root.plan' })).toEqual([]);
      expect(() => system.delete(id, 'user03')).toThrow();
    },
  );
});

describe('node labels and attributes', () => {
  it('persists label and attribute edits across restarts', async () => {
    const root = await mkdtemp(join(tmpdir(), 'yarn-labels-'));
    const config = new YarnConfiguration();
    config.set('yarn.node-labels.enabled', 'true');
    config.set('yarn.node-labels.fs-store.root-dir', join(root, 'labels'));
    config.set('yarn.node-attribute.fs-store.root-dir', join(root, 'attributes'));
    const options = { queueUsesLabel: label => label === 'protected' };
    const node = { host: 'worker', port: 1234 };
    const known = new Set(['worker:1234']);
    let labels = new YarnNodeLabelManager(config, options);
    let attributes = new YarnNodeAttributesManager(config);
    try {
      await labels.initialize();
      await attributes.initialize();
      await labels.addToClusterNodeLabels([{ name: 'gpu', exclusive: true }, { name: 'shared', exclusive: false },
        { name: 'protected', exclusive: true }]);
      await labels.replaceLabelsOnNodes([{ nodeId: node, labels: ['gpu'] }], known, true);
      expect(labels.getNodeLabel(node)).toBe('gpu');
      expect(labels.getLabelsToNodes(['gpu'], [node])[0].nodeIds).toEqual([node]);
      await expect(labels.removeFromClusterNodeLabels(['protected'])).rejects.toThrow();
      await expect(labels.replaceLabelsOnNodes([{ nodeId: { host: 'missing', port: 1 }, labels: ['gpu'] }], known, true)).rejects.toThrow();
      const attr = { prefix: 'rm.yarn.io', name: 'zone', value: 'west' };
      await attributes.update({ operation: AttributeOp.ADD, mappings: [{ node: 'worker', attributes: [attr] }], failOnUnknownNodes: true }, new Set(['worker']));
      expect(attributes.getAttributes('worker', new Map()).get('zone')).toBe('west');
      await labels.close(); await attributes.close();
      labels = new YarnNodeLabelManager(config, options);
      attributes = new YarnNodeAttributesManager(config);
      await labels.initialize(); await attributes.initialize();
      expect(labels.getNodeLabel(node)).toBe('gpu');
      expect(attributes.getAttributes('worker', new Map()).get('zone')).toBe('west');
      await labels.removeFromClusterNodeLabels(['gpu']);
      expect(labels.getNodeLabel(node)).toBe('');
      await attributes.update({ operation: AttributeOp.REMOVE, mappings: [{ node: 'worker', attributes: [attr] }] }, new Set(['worker']));
      expect(attributes.getAttributes('worker', new Map()).has('zone')).toBe(false);
    } finally {
      await labels.close(); await attributes.close();
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe('placement constraints', () => {
  it('evaluates node attributes, tag cardinalities, and composite delays', () => {
    const tags = new YarnAllocationTagsManager();
    tags.add('c1', 'app', 'node1', '/rack1', ['web', 'web']);
    tags.add('c2', 'app', 'node2', '/rack1', ['web']);
    expect(tags.getCardinalities('rack', 'node1', '/rack1', new Set(['app']), ['web', 'db'])).toEqual([2, 0]);
    const copy = tags.fork();
    copy.remove('c1');
    expect(copy.getCardinalities('node', 'node1', '/rack1', new Set(['app']), ['web'])).toEqual([0]);
    const context = { applicationId: 'app', nodeId: 'node1', rackName: '/rack1', nodePartition: 'gpu',
      nodeAttributes: new Map([['zone', 'west']]), applications: [{ applicationId: 'app', tags: ['job'] }],
      getAllocationTagCardinalities: (scope, ids, names) => tags.getCardinalities(scope, 'node1', '/rack1', ids, names),
      submittedAtMs: 100n, nowMs: 110n, schedulingOpportunities: 1n };
    const attr = { kind: 'simple', value: { scope: 'node', attributeOpCode: Op.EQ,
      targetExpressions: [{ targetType: Target.NODE_ATTRIBUTE, targetKey: 'zone', targetValues: ['west'] }] } };
    const anti = { kind: 'simple', value: { scope: 'node', minCardinality: 0, maxCardinality: 0,
      targetExpressions: [{ targetType: Target.ALLOCATION_TAG, targetKey: 'self', targetValues: ['web'] }] } };
    validateYarnPlacementConstraint(attr);
    validateYarnPlacementConstraint(anti);
    expect(supportsYarnSchedulerPlacementConstraint(anti)).toBe(true);
    expect(yarnPlacementConstraintMatches(attr, context)).toBe(true);
    expect(yarnPlacementConstraintMatches(anti, context)).toBe(false);
    const composite = type => ({ kind: 'composite', value: { compositeType: type,
      childConstraints: [attr, anti], timedChildConstraints: [] } });
    expect(yarnPlacementConstraintMatches(composite(Composite.AND), context)).toBe(false);
    expect(yarnPlacementConstraintMatches(composite(Composite.OR), context)).toBe(true);
    const delayed = { kind: 'composite', value: { compositeType: Composite.DELAYED_OR, childConstraints: [],
      timedChildConstraints: [{ placementConstraint: attr, schedulingDelay: 20n, delayUnit: Delay.MILLISECONDS },
        { placementConstraint: anti, schedulingDelay: 3n, delayUnit: Delay.OPPORTUNITIES }] } };
    validateYarnPlacementConstraint(delayed);
    expect(yarnPlacementConstraintMatches(delayed, context)).toBe(true);
    expect(yarnPlacementConstraintMatches(delayed, { ...context, nowMs: 130n })).toBe(false);
    tags.remove('c1'); tags.remove('c2');
    expect(tags.getCardinalities('rack', 'node1', '/rack1', new Set(['app']), ['web'])).toEqual([0]);
  });
});
