import { describe, expect, it } from 'vitest';
import {
  YarnNodeAttributeOpCode as Op,
  YarnPlacementConstraintCompositeType as Composite,
  YarnPlacementConstraintDelayUnit as Delay,
  YarnPlacementConstraintTargetType as Target,
} from '../src/yarn/protocol/scheduling-protocol.js';
import {
  supportsYarnSchedulerPlacementConstraint,
  validateYarnPlacementConstraint,
  validateYarnPlacementConstraintMapEntry,
  YarnAllocationTagsManager,
  yarnPlacementConstraintMatches,
} from '../src/yarn/server/placement-constraints.js';

const applications = [
  { applicationId: 'application_123_0001', tags: ['batch'] },
  { applicationId: 'application_123_0002', tags: ['interactive'] },
  { applicationId: 'application_123_0003', tags: ['batch'] },
];

const simple = (targetExpressions, options = {}) => ({
  kind: 'simple', value: { scope: 'node', targetExpressions, ...options },
});
const tag = (targetKey, ...targetValues) => ({ targetType: Target.ALLOCATION_TAG, targetKey, targetValues });
const attribute = (targetKey, ...targetValues) => ({ targetType: Target.NODE_ATTRIBUTE, targetKey, targetValues });
const composite = (compositeType, childConstraints = [], timedChildConstraints = []) => ({
  kind: 'composite', value: { compositeType, childConstraints, timedChildConstraints },
});

function fixture() {
  const tags = new YarnAllocationTagsManager();
  tags.add('c1', applications[0].applicationId, 'n1', '/r1', ['worker', 'worker', 'io']);
  tags.add('c2', applications[0].applicationId, 'n2', '/r1', ['worker']);
  tags.add('c3', applications[1].applicationId, 'n1', '/r1', ['worker']);
  tags.add('c4', applications[2].applicationId, 'n3', '/r2', ['worker']);
  const context = {
    applicationId: applications[0].applicationId, nodeId: 'n1', rackName: '/r1', nodePartition: 'gpu',
    nodeAttributes: new Map([['gpu', 'nvidia'], ['zone', 'east']]), applications,
    getAllocationTagCardinalities: (scope, ids, names) => tags.getCardinalities(scope, 'n1', '/r1', ids, names),
    submittedAtMs: 100n, nowMs: 100n, schedulingOpportunities: 0n,
  };
  return { tags, context, matches: constraint => yarnPlacementConstraintMatches(constraint, context) };
}

describe('placement allocation tags', () => {
  it('counts unique tags by application and location and isolates forks', () => {
    const { tags } = fixture();
    const ids = new Set(applications.map(app => app.applicationId));
    expect(tags.getCardinalities('node', 'n1', '/r1', ids, ['worker', 'io', 'missing', 'worker'])).toEqual([2, 1, 0]);
    expect(tags.getCardinalities('rack', 'n1', '/r1', ids, ['worker'])).toEqual([3]);
    expect(tags.getCardinalities('node', 'absent', '/r1', ids, ['worker'])).toEqual([0]);
    expect(tags.getCardinalities('node', 'n1', '/r1', new Set([applications[0].applicationId]), [])).toEqual([1, 1]);
    const fork = tags.fork();
    fork.add('c1', applications[1].applicationId, 'n2', '/r2', ['replacement']);
    fork.remove('c2');
    fork.remove('missing');
    fork.add('empty', applications[0].applicationId, 'n1', '/r1', []);
    fork.remove('empty');
    expect(fork.getCardinalities('node', 'n1', '/r1', ids, ['worker', 'io'])).toEqual([1, 0]);
    expect(fork.getCardinalities('rack', 'n2', '/r2', ids, ['replacement'])).toEqual([1]);
    expect(tags.getCardinalities('rack', 'n1', '/r1', ids, ['worker', 'io'])).toEqual([3, 1]);
  });

  it('resolves namespaces and enforces minimum and maximum cardinalities', () => {
    const { matches } = fixture();
    const check = (key, minCardinality, maxCardinality, scope = 'node') =>
      matches(simple([tag(key, 'worker')], { scope, minCardinality, maxCardinality }));
    expect(check(undefined, 1, 1)).toBe(true);
    expect(check('self', 2, 2, 'rack')).toBe(true);
    expect(check('not-self', 1, 1)).toBe(true);
    expect(check('all', 2, 2)).toBe(true);
    expect(check('app-id/application_123_2', 1, 1)).toBe(true);
    expect(check('app-tag/batch', 1, 1)).toBe(true);
    expect(check('app-tag/interactive', 0, 0, 'rack')).toBe(false);
    expect(check('all', 3, -1)).toBe(false);
    expect(check('all', -1, 1)).toBe(false);
    expect(matches(simple([tag('all', 'worker', 'absent')], { minCardinality: 1 }))).toBe(false);
    expect(matches(simple([tag('all')], { minCardinality: 1 }))).toBe(true);
    expect(matches(simple([tag('app-tag/missing')], { maxCardinality: 0 }))).toBe(true);
  });
});

describe('placement constraints', () => {
  it('evaluates node attributes, partitions, and self targets', () => {
    const { context, matches } = fixture();
    const attr = (key, value, attributeOpCode) => simple([attribute(key, ...value)], { attributeOpCode });
    expect(matches(attr('gpu', ['nvidia'], Op.EQ))).toBe(true);
    expect(matches(attr('rm.yarn.io/gpu', ['amd'], Op.EQ))).toBe(false);
    expect(matches(attr('rm.yarn.io/gpu', ['amd'], Op.NE))).toBe(true);
    expect(matches(attr('missing', ['value'], Op.EQ))).toBe(false);
    expect(matches(attr('missing', [], Op.EQ))).toBe(true);
    expect(matches(attr('missing', ['value'], Op.NO_OP))).toBe(true);
    expect(matches(attr('yarn_node_partition/', ['gpu'], Op.EQ))).toBe(true);
    expect(matches(attr('yarn_node_partition/', [], Op.EQ))).toBe(false);
    context.nodePartition = '';
    expect(matches(attr('yarn_node_partition/', [], Op.EQ))).toBe(true);
    expect(matches(simple([{ targetType: Target.SELF, targetValues: [] }]))).toBe(true);
  });

  it('evaluates nested boolean and delayed constraints at their boundaries', () => {
    const { context, matches } = fixture();
    const yes = simple([attribute('zone', 'east')], { attributeOpCode: Op.EQ });
    const no = simple([attribute('zone', 'west')], { attributeOpCode: Op.EQ });
    expect(matches(composite(Composite.AND, [yes, composite(Composite.OR, [no, yes])]))).toBe(true);
    expect(matches(composite(Composite.AND, [yes, no]))).toBe(false);
    expect(matches(composite(Composite.OR, [no]))).toBe(false);
    const delayed = composite(Composite.DELAYED_OR, [], [
      { placementConstraint: no, schedulingDelay: 10n, delayUnit: Delay.MILLISECONDS },
      { placementConstraint: yes, schedulingDelay: 2n, delayUnit: Delay.OPPORTUNITIES },
      { placementConstraint: no, schedulingDelay: 5n },
    ]);
    validateYarnPlacementConstraint(delayed);
    context.nowMs = 109n;
    expect(matches(delayed)).toBe(false);
    context.nowMs = 110n;
    context.schedulingOpportunities = 1n;
    expect(matches(delayed)).toBe(true);
    context.schedulingOpportunities = 2n;
    expect(matches(delayed)).toBe(false);
    context.nowMs = 115n;
    expect(matches(delayed)).toBe(false);
    context.nowMs = 90n;
    expect(matches(delayed)).toBe(false);
    expect(matches(composite(Composite.DELAYED_OR))).toBe(false);
  });

  it('recognizes scheduler anti-affinity constraints', () => {
    const anti = simple([tag('self', 'worker')], { minCardinality: 0, maxCardinality: 0 });
    expect(supportsYarnSchedulerPlacementConstraint(anti)).toBe(true);
    expect(supportsYarnSchedulerPlacementConstraint({ ...anti, value: { ...anti.value, scope: 'rack' } })).toBe(true);
    for (const constraint of [
      composite(Composite.AND, [anti]),
      simple([tag('self', 'worker')], { scope: 'zone', maxCardinality: 0 }),
      simple([tag('self', 'worker')], { minCardinality: 1, maxCardinality: 2 }),
      simple([], { maxCardinality: 0 }),
      simple([attribute('zone', 'east')], { maxCardinality: 0 }),
    ]) expect(supportsYarnSchedulerPlacementConstraint(constraint)).toBe(false);
  });

  it('validates constraints and allocation tag mappings', () => {
    const valid = simple([tag('app-id/application_123_2', 'worker'), attribute('zone', 'east')]);
    expect(() => validateYarnPlacementConstraintMapEntry({ allocationTags: ['worker'], placementConstraint: valid })).not.toThrow();
    expect(() => validateYarnPlacementConstraintMapEntry({ allocationTags: ['worker'] })).not.toThrow();
    for (const allocationTags of [[], [''], ['one', 'two']]) {
      expect(() => validateYarnPlacementConstraintMapEntry({ allocationTags })).toThrow(/exactly one/);
    }
    for (const constraint of [
      { kind: 'unknown' },
      simple([], { scope: 'zone' }),
      simple([], { minCardinality: -2 }),
      simple([], { maxCardinality: -2 }),
      simple([], { minCardinality: 3, maxCardinality: 2 }),
      simple([], { attributeOpCode: 99 }),
      simple([{ targetType: 99, targetValues: [] }]),
      simple([attribute('', 'value')]),
      simple([tag('unknown', 'worker')]),
      simple([tag('app-id/not-an-id', 'worker')]),
      simple([tag('app-id/application_999999999999999999999_1', 'worker')]),
      simple([tag('app-id/application_123_0', 'worker')]),
      simple([tag('app-tag', 'worker')]),
      simple([tag('app-tag/one/two', 'worker')]),
      composite(99),
      composite(Composite.AND, [simple([], { scope: 'zone' })]),
      composite(Composite.DELAYED_OR, [], [{ placementConstraint: valid, schedulingDelay: -1n }]),
      composite(Composite.OR, [], [{ placementConstraint: valid, schedulingDelay: 1n, delayUnit: 99 }]),
    ]) expect(() => validateYarnPlacementConstraint(constraint)).toThrow(RangeError);
    expect(() => validateYarnPlacementConstraint(composite(Composite.OR, [valid], [
      { placementConstraint: valid, schedulingDelay: 0n, delayUnit: Delay.OPPORTUNITIES },
    ]))).not.toThrow();
  });
});
