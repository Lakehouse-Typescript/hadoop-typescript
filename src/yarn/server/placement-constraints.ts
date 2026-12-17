import {
  YarnNodeAttributeOpCode,
  YarnPlacementConstraintCompositeType,
  YarnPlacementConstraintDelayUnit,
  YarnPlacementConstraintTargetType,
  type YarnPlacementConstraint,
  type YarnPlacementConstraintMapEntry,
  type YarnPlacementConstraintTarget,
  type YarnSimplePlacementConstraint,
  type YarnSchedulingRequest,
  type YarnTimedPlacementConstraint,
} from '../protocol/scheduling-protocol.js';

const nodePartitionTargetKey = 'yarn_node_partition/';
const maximumCardinality = 0x7fffffff;

export interface YarnPlacementApplication {
  readonly applicationId: string;
  readonly tags: readonly string[];
}

export interface YarnPlacementAlgorithmRequest {
  /** Stable request key for the current application attempt. */
  readonly id: string;
  readonly request: YarnSchedulingRequest;
  readonly remainingAllocations: number;
  readonly placementConstraint?: YarnPlacementConstraint;
  readonly excludedNodeIds: readonly string[];
}

export interface YarnPlacementAlgorithmNode {
  readonly id: string;
  readonly rackName: string;
  readonly nodePartition: string;
  readonly nodeAttributes: Readonly<Record<string, string>>;
  readonly availableResource: { readonly memory: bigint; readonly virtualCores: number };
}

export interface YarnPlacementAlgorithmPlacement {
  readonly requestId: string;
  readonly nodeId: string;
}

export interface YarnPlacementAlgorithmInput {
  readonly requests: readonly YarnPlacementAlgorithmRequest[];
  readonly nodes: readonly YarnPlacementAlgorithmNode[];
  /** Checks a candidate against live cluster state and the supplied provisional placements. */
  readonly canPlace: (
    requestId: string,
    nodeId: string,
    planned: readonly YarnPlacementAlgorithmPlacement[],
  ) => boolean;
}

/** Selects candidate nodes for a batch of YARN SchedulingRequests. */
export interface YarnPlacementAlgorithm {
  /** Returns ordered placement assignments; the ResourceManager validates them before allocation. */
  place(input: YarnPlacementAlgorithmInput): readonly YarnPlacementAlgorithmPlacement[];
}

export type YarnPlacementConstraintScope = 'node' | 'rack';

interface TrackedAllocationTags {
  readonly applicationId: string;
  readonly nodeId: string;
  readonly rackName: string;
  readonly tags: readonly string[];
}

/** Counts live allocation tags by application, node, and rack. */
export class YarnAllocationTagsManager {
  readonly #allocations = new Map<string, TrackedAllocationTags>();
  readonly #nodeCounts = new Map<string, Map<string, Map<string, number>>>();
  readonly #rackCounts = new Map<string, Map<string, Map<string, number>>>();

  fork(): YarnAllocationTagsManager {
    const copy = new YarnAllocationTagsManager();
    for (const [containerKey, allocation] of this.#allocations) {
      copy.add(
        containerKey,
        allocation.applicationId,
        allocation.nodeId,
        allocation.rackName,
        allocation.tags,
      );
    }
    return copy;
  }

  add(
    containerKey: string,
    applicationId: string,
    nodeId: string,
    rackName: string,
    tags: readonly string[],
  ): void {
    this.remove(containerKey);
    const uniqueTags = [...new Set(tags)];
    this.#allocations.set(containerKey, { applicationId, nodeId, rackName, tags: uniqueTags });
    this.#change(this.#nodeCounts, nodeId, applicationId, uniqueTags, 1);
    this.#change(this.#rackCounts, rackName, applicationId, uniqueTags, 1);
  }

  remove(containerKey: string): void {
    const allocation = this.#allocations.get(containerKey);
    if (allocation === undefined) return;
    this.#allocations.delete(containerKey);
    this.#change(this.#nodeCounts, allocation.nodeId, allocation.applicationId, allocation.tags, -1);
    this.#change(this.#rackCounts, allocation.rackName, allocation.applicationId, allocation.tags, -1);
  }

  getCardinalities(
    scope: YarnPlacementConstraintScope,
    nodeId: string,
    rackName: string,
    applicationIds: ReadonlySet<string>,
    targetTags: readonly string[],
  ): readonly number[] {
    const byLocation = scope === 'node' ? this.#nodeCounts : this.#rackCounts;
    const perApplication = byLocation.get(scope === 'node' ? nodeId : rackName);
    if (perApplication === undefined) return targetTags.map(() => 0);
    const counts = new Map<string, number>();
    for (const [applicationId, tags] of perApplication) {
      if (!applicationIds.has(applicationId)) continue;
      for (const [tag, count] of tags) counts.set(tag, (counts.get(tag) ?? 0) + count);
    }
    const requestedTags = targetTags.length > 0 ? [...new Set(targetTags)] : [...counts.keys()];
    return requestedTags.map((tag) => counts.get(tag) ?? 0);
  }

  #change(
    byLocation: Map<string, Map<string, Map<string, number>>>,
    location: string,
    applicationId: string,
    tags: readonly string[],
    delta: 1 | -1,
  ): void {
    if (tags.length === 0) return;
    const perApplication = byLocation.get(location) ?? new Map<string, Map<string, number>>();
    const counts = perApplication.get(applicationId) ?? new Map<string, number>();
    for (const tag of tags) {
      const count = (counts.get(tag) ?? 0) + delta;
      if (count <= 0) counts.delete(tag);
      else counts.set(tag, count);
    }
    if (counts.size === 0) perApplication.delete(applicationId);
    else perApplication.set(applicationId, counts);
    if (perApplication.size === 0) byLocation.delete(location);
    else byLocation.set(location, perApplication);
  }
}

export interface YarnPlacementConstraintEvaluationContext {
  readonly applicationId: string;
  readonly nodeId: string;
  readonly rackName: string;
  readonly nodePartition: string;
  readonly nodeAttributes: ReadonlyMap<string, string>;
  readonly applications: readonly YarnPlacementApplication[];
  readonly getAllocationTagCardinalities: (
    scope: YarnPlacementConstraintScope,
    applicationIds: ReadonlySet<string>,
    tags: readonly string[],
  ) => readonly number[];
  readonly submittedAtMs: bigint;
  readonly nowMs: bigint;
  readonly schedulingOpportunities: bigint;
}

export function validateYarnPlacementConstraint(constraint: YarnPlacementConstraint): void {
  if (constraint.kind === 'simple') {
    validateSimpleConstraint(constraint.value);
    return;
  }
  if (constraint.kind !== 'composite') throw new RangeError('Unknown placement constraint type');
  const composite = constraint.value;
  if (composite.compositeType !== YarnPlacementConstraintCompositeType.AND
    && composite.compositeType !== YarnPlacementConstraintCompositeType.OR
    && composite.compositeType !== YarnPlacementConstraintCompositeType.DELAYED_OR) {
    throw new RangeError(`Invalid placement constraint composite type: ${composite.compositeType}`);
  }
  if (composite.compositeType === YarnPlacementConstraintCompositeType.DELAYED_OR) {
    for (const timed of composite.timedChildConstraints) {
      if (timed.schedulingDelay < 0n) throw new RangeError('Placement constraint delay must be non-negative');
      if (timed.delayUnit !== undefined
        && timed.delayUnit !== YarnPlacementConstraintDelayUnit.MILLISECONDS
        && timed.delayUnit !== YarnPlacementConstraintDelayUnit.OPPORTUNITIES) {
        throw new RangeError(`Invalid placement constraint delay unit: ${timed.delayUnit}`);
      }
      validateYarnPlacementConstraint(timed.placementConstraint);
    }
    for (const child of composite.childConstraints) validateYarnPlacementConstraint(child);
    return;
  }
  for (const child of composite.childConstraints) validateYarnPlacementConstraint(child);
  for (const timed of composite.timedChildConstraints) {
    if (timed.schedulingDelay < 0n) throw new RangeError('Placement constraint delay must be non-negative');
    if (timed.delayUnit !== undefined
      && timed.delayUnit !== YarnPlacementConstraintDelayUnit.MILLISECONDS
      && timed.delayUnit !== YarnPlacementConstraintDelayUnit.OPPORTUNITIES) {
      throw new RangeError(`Invalid placement constraint delay unit: ${timed.delayUnit}`);
    }
    validateYarnPlacementConstraint(timed.placementConstraint);
  }
}

export function validateYarnPlacementConstraintMapEntry(entry: YarnPlacementConstraintMapEntry): void {
  if (entry.allocationTags.length !== 1 || entry.allocationTags[0]!.length === 0) {
    throw new RangeError('Placement constraint mappings require exactly one non-empty allocation tag');
  }
  if (entry.placementConstraint !== undefined) validateYarnPlacementConstraint(entry.placementConstraint);
}

export function supportsYarnSchedulerPlacementConstraint(constraint: YarnPlacementConstraint): boolean {
  if (constraint.kind !== 'simple') return false;
  const value = constraint.value;
  return (value.scope === 'node' || value.scope === 'rack')
    && (value.minCardinality ?? 0) === 0
    && value.maxCardinality === 0
    && value.targetExpressions.length > 0
    && value.targetExpressions.every((target) =>
      target.targetType === YarnPlacementConstraintTargetType.ALLOCATION_TAG);
}

export function yarnPlacementConstraintMatches(
  constraint: YarnPlacementConstraint,
  context: YarnPlacementConstraintEvaluationContext,
): boolean {
  if (constraint.kind === 'simple') return simpleConstraintMatches(constraint.value, context);
  const composite = constraint.value;
  if (composite.compositeType === YarnPlacementConstraintCompositeType.AND) {
    return composite.childConstraints.every((child) => yarnPlacementConstraintMatches(child, context));
  }
  if (composite.compositeType === YarnPlacementConstraintCompositeType.OR) {
    return composite.childConstraints.some((child) => yarnPlacementConstraintMatches(child, context));
  }
  if (composite.compositeType === YarnPlacementConstraintCompositeType.DELAYED_OR) {
    return delayedOrMatches(composite.timedChildConstraints, context);
  }
  return false;
}

function validateSimpleConstraint(constraint: YarnSimplePlacementConstraint): void {
  if (constraint.scope !== 'node' && constraint.scope !== 'rack') {
    throw new RangeError(`Unsupported placement constraint scope: ${constraint.scope}`);
  }
  const min = constraint.minCardinality;
  const max = constraint.maxCardinality;
  if (min !== undefined && min < -1) throw new RangeError(`Invalid minimum cardinality: ${min}`);
  if (max !== undefined && max < -1) throw new RangeError(`Invalid maximum cardinality: ${max}`);
  if (min !== undefined && max !== undefined && min >= 0 && max >= 0 && min > max) {
    throw new RangeError(`Minimum cardinality ${min} exceeds maximum cardinality ${max}`);
  }
  if (constraint.attributeOpCode !== undefined
    && constraint.attributeOpCode !== YarnNodeAttributeOpCode.NO_OP
    && constraint.attributeOpCode !== YarnNodeAttributeOpCode.EQ
    && constraint.attributeOpCode !== YarnNodeAttributeOpCode.NE) {
    throw new RangeError(`Invalid node attribute operator: ${constraint.attributeOpCode}`);
  }
  for (const target of constraint.targetExpressions) validateTargetExpression(target);
}

function validateTargetExpression(target: YarnPlacementConstraintTarget): void {
  if (target.targetType !== YarnPlacementConstraintTargetType.NODE_ATTRIBUTE
    && target.targetType !== YarnPlacementConstraintTargetType.ALLOCATION_TAG
    && target.targetType !== YarnPlacementConstraintTargetType.SELF) {
    throw new RangeError(`Invalid placement constraint target type: ${target.targetType}`);
  }
  if (target.targetType === YarnPlacementConstraintTargetType.ALLOCATION_TAG) {
    parseAllocationTagNamespace(target.targetKey);
  } else if (target.targetType === YarnPlacementConstraintTargetType.NODE_ATTRIBUTE
    && (target.targetKey === undefined || target.targetKey.length === 0)) {
    throw new RangeError('Node attribute placement targets require a target key');
  }
}

function simpleConstraintMatches(
  constraint: YarnSimplePlacementConstraint,
  context: YarnPlacementConstraintEvaluationContext,
): boolean {
  return constraint.targetExpressions.every((target) => {
    if (target.targetType === YarnPlacementConstraintTargetType.ALLOCATION_TAG) {
      return allocationTagConstraintMatches(constraint, target, context);
    }
    if (target.targetType === YarnPlacementConstraintTargetType.NODE_ATTRIBUTE) {
      return nodeAttributeConstraintMatches(constraint, target, context);
    }
    return true;
  });
}

function allocationTagConstraintMatches(
  constraint: YarnSimplePlacementConstraint,
  target: YarnPlacementConstraintTarget,
  context: YarnPlacementConstraintEvaluationContext,
): boolean {
  const namespace = parseAllocationTagNamespace(target.targetKey);
  const applicationIds = new Set(context.applications
    .filter((application) => namespaceMatches(namespace, context.applicationId, application))
    .map((application) => application.applicationId));
  const scope: YarnPlacementConstraintScope = constraint.scope === 'rack' ? 'rack' : 'node';
  const counts = context.getAllocationTagCardinalities(
    scope,
    applicationIds,
    target.targetValues,
  );
  const minimum = counts.length === 0 ? 0 : Math.min(...counts);
  const maximum = counts.length === 0 ? 0 : Math.max(...counts);
  const minimumRequired = constraint.minCardinality ?? 0;
  const maximumAllowed = constraint.maxCardinality ?? maximumCardinality;
  return (minimumRequired < 0 || minimum >= minimumRequired)
    && (maximumAllowed < 0 || maximum <= maximumAllowed);
}

function nodeAttributeConstraintMatches(
  constraint: YarnSimplePlacementConstraint,
  target: YarnPlacementConstraintTarget,
  context: YarnPlacementConstraintEvaluationContext,
): boolean {
  if (target.targetKey === nodePartitionTargetKey) {
    if (target.targetValues.length === 0) return context.nodePartition.length === 0;
    return target.targetValues[0] === context.nodePartition;
  }
  const requestedValue = target.targetValues[0];
  if (requestedValue === undefined) return true;
  const key = target.targetKey;
  const actualValue = key === undefined ? undefined : context.nodeAttributes.get(key)
    ?? (key.startsWith('rm.yarn.io/') ? context.nodeAttributes.get(key.slice('rm.yarn.io/'.length)) : undefined);
  const operator = constraint.attributeOpCode ?? YarnNodeAttributeOpCode.NO_OP;
  if (operator === YarnNodeAttributeOpCode.EQ) return actualValue === requestedValue;
  if (operator === YarnNodeAttributeOpCode.NE) return actualValue !== requestedValue;
  return true;
}

function delayedOrMatches(
  timedConstraints: readonly YarnTimedPlacementConstraint[],
  context: YarnPlacementConstraintEvaluationContext,
): boolean {
  if (timedConstraints.length === 0) return false;
  let millisecondsElapsedBeforeChild = 0n;
  let opportunitiesElapsedBeforeChild = 0n;
  const elapsedMs = context.nowMs > context.submittedAtMs ? context.nowMs - context.submittedAtMs : 0n;
  for (const timed of timedConstraints) {
    if (timed.delayUnit === YarnPlacementConstraintDelayUnit.OPPORTUNITIES) {
      const deadline = opportunitiesElapsedBeforeChild + timed.schedulingDelay;
      if (context.schedulingOpportunities < deadline) {
        return yarnPlacementConstraintMatches(timed.placementConstraint, context);
      }
      opportunitiesElapsedBeforeChild = deadline;
    } else {
      const deadline = millisecondsElapsedBeforeChild + timed.schedulingDelay;
      if (elapsedMs < deadline) return yarnPlacementConstraintMatches(timed.placementConstraint, context);
      millisecondsElapsedBeforeChild = deadline;
    }
  }
  return false;
}

type AllocationTagNamespace =
  | { readonly type: 'self' }
  | { readonly type: 'not-self' }
  | { readonly type: 'all' }
  | { readonly type: 'app-id'; readonly value: string }
  | { readonly type: 'app-tag'; readonly value: string };

function parseAllocationTagNamespace(value: string | undefined): AllocationTagNamespace {
  if (value === undefined || value.length === 0) return { type: 'self' };
  const segments = value.split('/').filter((segment) => segment.length > 0);
  const type = segments[0];
  const argument = segments[1];
  if (type === undefined || segments.length > 2) throw new RangeError(`Invalid allocation tag namespace: ${value}`);
  if (type === 'self') return { type: 'self' };
  if (type === 'not-self') return { type: 'not-self' };
  if (type === 'all') return { type: 'all' };
  if (type === 'app-id' && segments.length === 2 && argument !== undefined) {
    return { type: 'app-id', value: canonicalApplicationId(argument) };
  }
  if (type === 'app-tag' && segments.length === 2 && argument !== undefined) {
    return { type: 'app-tag', value: argument };
  }
  throw new RangeError(`Invalid allocation tag namespace: ${value}`);
}

function canonicalApplicationId(value: string): string {
  const match = /^application_(\d+)_(\d+)$/.exec(value);
  if (match === null) throw new RangeError(`Invalid application ID in allocation tag namespace: ${value}`);
  const clusterTimestamp = BigInt(match[1]!);
  const applicationNumber = Number(match[2]);
  if (clusterTimestamp > 0x7fffffffffffffffn
    || !Number.isSafeInteger(applicationNumber)
    || applicationNumber < 1
    || applicationNumber > 0x7fffffff) {
    throw new RangeError(`Invalid application ID in allocation tag namespace: ${value}`);
  }
  return `application_${clusterTimestamp}_${applicationNumber.toString().padStart(4, '0')}`;
}

function namespaceMatches(
  namespace: AllocationTagNamespace,
  currentApplicationId: string,
  application: YarnPlacementApplication,
): boolean {
  if (namespace.type === 'self') return application.applicationId === currentApplicationId;
  if (namespace.type === 'not-self') return application.applicationId !== currentApplicationId;
  if (namespace.type === 'all') return true;
  if (namespace.type === 'app-id') return application.applicationId === namespace.value;
  return application.tags.includes(namespace.value);
}
