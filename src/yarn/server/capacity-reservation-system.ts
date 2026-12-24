import { isDeepStrictEqual } from 'node:util';
import type { YarnConfiguration } from '../../common/config/index.js';
import type { YarnResource } from '../protocol/application-client-protocol.js';
import {
  formatReservationId,
  parseReservationId,
  type YarnReservationAllocationState,
  type YarnReservationDefinition,
  type YarnReservationId,
  type YarnReservationListRequest,
  type YarnReservationRequest,
  type YarnReservationRequestInterpreter,
} from '../protocol/reservation-protocol.js';
import type {
  CapacitySchedulerExpiredReservationQueueHandler,
  CapacitySchedulerQueue,
  CapacitySchedulerReservationEntitlement,
} from './capacity-scheduler-queues.js';
import { CapacitySchedulerQueueError, CapacitySchedulerQueues } from './capacity-scheduler-queues.js';
import {
  addYarnResources,
  createYarnResourceCalculator,
  createYarnResource,
  getYarnResourceTypes,
  getYarnResourceValue,
  hasYarnResource,
  maxYarnResources,
  multiplyYarnResource,
  multiplyYarnResourceBy,
  scaleYarnResource,
  sumYarnResources,
  type YarnResourceCalculator,
} from '../resource-calculator.js';
import { CapacityReservationPlanningError } from '../../error-definitions.js';


const defaultPlanFollowerStepMs = 1000n;
const defaultReservationWindowMs = 24n * 60n * 60n * 1000n;
const defaultSmoothnessFactor = 10;
const supportedInterpreters = new Set([0, 1, 2, 3]);

interface ReservationIntervalAllocation {
  readonly startTime: bigint;
  readonly endTime: bigint;
  readonly resource: YarnResource;
}

interface PlannedReservationInterval extends ReservationIntervalAllocation {
  readonly user: string;
  readonly periodicity: bigint;
}

interface StoredReservation {
  readonly reservationId: YarnReservationId;
  readonly queuePath: string;
  readonly user: string;
  readonly reservationDefinition: YarnReservationDefinition;
  readonly allocationRequests: readonly ReservationIntervalAllocation[];
  readonly startTime: bigint;
  readonly endTime: bigint;
  readonly periodicity: bigint;
  readonly acceptanceTime: bigint;
  readonly containsGangs: boolean;
}

interface ReservationPlan {
  readonly queue: CapacitySchedulerQueue;
  readonly reservations: Map<string, StoredReservation>;
}

interface CapacityReservationSystemOptions {
  readonly configuration: YarnConfiguration;
  readonly capacityScheduler: CapacitySchedulerQueues;
  readonly clusterTimestamp: bigint;
  readonly clock: () => number;
  readonly getClusterResources: () => YarnResource;
  readonly maximumAllocation: YarnResource;
  readonly resourceCalculator?: YarnResourceCalculator;
  readonly handleExpiredReservationQueue: CapacitySchedulerExpiredReservationQueueHandler;
  readonly resourceCalculators?: ReadonlyMap<string, YarnResourceCalculator>;
}

export interface CapacityReservationAccessContext {
  readonly queuePath: string;
  readonly user: string;
}

export { CapacityReservationPlanningError } from '../../error-definitions.js';

export class CapacityReservationSystem {
  readonly #configuration: YarnConfiguration;
  readonly #capacityScheduler: CapacitySchedulerQueues;
  readonly #clusterTimestamp: bigint;
  readonly #clock: () => number;
  readonly #getClusterResources: () => YarnResource;
  readonly #maximumAllocation: YarnResource;
  readonly #handleExpiredReservationQueue: CapacitySchedulerExpiredReservationQueueHandler;
  readonly #resourceCalculator: YarnResourceCalculator;
  readonly #plans = new Map<string, ReservationPlan>();
  readonly #reservationPlans = new Map<string, string>();
  readonly #stepMs: bigint;
  readonly #maximumPeriodicity: bigint;
  readonly #favorEarlyAllocation: boolean;
  readonly #smoothnessFactor: number;

  constructor(options: CapacityReservationSystemOptions) {
    this.#configuration = options.configuration;
    this.#capacityScheduler = options.capacityScheduler;
    this.#clusterTimestamp = options.clusterTimestamp;
    this.#clock = options.clock;
    this.#getClusterResources = options.getClusterResources;
    this.#maximumAllocation = options.maximumAllocation;
    this.#handleExpiredReservationQueue = options.handleExpiredReservationQueue;
    this.#resourceCalculator = options.resourceCalculator ?? createYarnResourceCalculator(
      this.#configuration.getTrimmed('yarn.scheduler.capacity.resource-calculator'),
      options.resourceCalculators,
    );
    this.#stepMs = this.#configuration.getLong(
      'yarn.resourcemanager.reservation-system.planfollower.time-step',
      defaultPlanFollowerStepMs,
    );
    if (this.#stepMs <= 0n) {
      throw new RangeError('Reservation plan follower time step must be positive');
    }
    this.#maximumPeriodicity = this.#configuration.getLong(
      'yarn.resourcemanager.reservation-system.max-periodicity',
      86_400_000n,
    );
    this.#favorEarlyAllocation = this.#configuration.getBoolean(
      'yarn.resourcemanager.reservation-system.favor-early-allocation',
      true,
    );
    this.#smoothnessFactor = this.#configuration.getInt(
      'yarn.resourcemanager.reservation-system.smoothness-factor',
      defaultSmoothnessFactor,
    );
    if (this.#smoothnessFactor <= 0) {
      throw new RangeError('Reservation planner smoothness factor must be positive');
    }
    for (const queue of this.#capacityScheduler.getReservableQueues()) {
      this.#plans.set(queue.path, { queue, reservations: new Map() });
    }
  }

  reconfigured(configuration: YarnConfiguration, capacityScheduler: CapacitySchedulerQueues): CapacityReservationSystem {
    const replacement = new CapacityReservationSystem({
      configuration,
      capacityScheduler,
      clusterTimestamp: this.#clusterTimestamp,
      clock: this.#clock,
      getClusterResources: this.#getClusterResources,
      maximumAllocation: this.#maximumAllocation,
      resourceCalculator: this.#resourceCalculator,
      handleExpiredReservationQueue: this.#handleExpiredReservationQueue,
    });
    for (const [path, plan] of this.#plans) {
      const updated = replacement.#plans.get(path);
      if (updated === undefined) {
        if (plan.reservations.size > 0) {
          throw new CapacityReservationPlanningError(`Cannot remove reservation plan with active reservations: ${path}`);
        }
        continue;
      }
      for (const [key, reservation] of plan.reservations) {
        updated.reservations.set(key, reservation);
        replacement.#reservationPlans.set(key, path);
      }
    }
    return replacement;
  }

  get planFollowerStepMs(): bigint {
    return this.#stepMs;
  }

  get reservationAclsEnabled(): boolean {
    return this.#configuration.getBoolean('yarn.acl.enable', false)
      && this.#configuration.getBoolean('yarn.acl.reservation-enable', false);
  }

  getPlanQueuePath(queueName: string | undefined): string {
    return this.requirePlan(queueName).queue.path;
  }

  getReservationAccessContext(
    reservationId: YarnReservationId | undefined,
  ): CapacityReservationAccessContext | undefined {
    const id = this.requireReservationId(reservationId);
    const reservationKey = formatReservationId(id);
    const planPath = this.#reservationPlans.get(reservationKey);
    if (planPath === undefined) return undefined;
    const reservation = this.#plans.get(planPath)?.reservations.get(reservationKey);
    if (reservation === undefined) return undefined;
    return { queuePath: planPath, user: reservation.user };
  }

  requireReservationAccessContext(
    reservationId: YarnReservationId | undefined,
  ): CapacityReservationAccessContext {
    const id = this.requireReservationId(reservationId);
    const context = this.getReservationAccessContext(id);
    if (context === undefined) {
      throw new CapacityReservationPlanningError('Reservation does not exist: ' + formatReservationId(id));
    }
    return context;
  }

  submit(queueName: string | undefined, reservationId: YarnReservationId | undefined,
    definition: YarnReservationDefinition | undefined, user: string): void {
    const plan = this.requirePlan(queueName);
    const id = this.requireReservationId(reservationId);
    const validated = this.validateDefinition(plan, definition);
    const reservationKey = formatReservationId(id);
    const existingPlanPath = this.#reservationPlans.get(reservationKey);
    if (existingPlanPath !== undefined) {
      const existing = this.#plans.get(existingPlanPath)?.reservations.get(reservationKey);
      if (existing !== undefined && existingPlanPath === plan.queue.path
        && isDeepStrictEqual(existing.reservationDefinition, validated)) return;
      throw new CapacityReservationPlanningError(
        `Reservation allocation already exists with a different definition: ${reservationKey}`,
      );
    }
    const stored = this.planReservation(plan, id, user, validated, undefined);
    plan.reservations.set(reservationKey, stored);
    this.#reservationPlans.set(reservationKey, plan.queue.path);
    this.synchronizePlanQueues();
  }

  update(reservationId: YarnReservationId | undefined,
    definition: YarnReservationDefinition | undefined, user: string, allowForeignOwner = false): void {
    const id = this.requireReservationId(reservationId);
    const reservationKey = formatReservationId(id);
    const planPath = this.#reservationPlans.get(reservationKey);
    if (planPath === undefined) {
      throw new CapacityReservationPlanningError(`Reservation does not exist: ${reservationKey}`);
    }
    const plan = this.#plans.get(planPath);
    const current = plan?.reservations.get(reservationKey);
    if (plan === undefined || current === undefined) {
      throw new CapacityReservationPlanningError(`Reservation does not exist: ${reservationKey}`);
    }
    if (this.reservationAclsEnabled && current.user !== user && !allowForeignOwner) {
      throw new CapacityReservationPlanningError(`User ${user} does not own reservation ${reservationKey}`);
    }
    const validated = this.validateDefinition(plan, definition);
    const replacement = this.planReservation(plan, id, user, validated, reservationKey);
    plan.reservations.set(reservationKey, replacement);
    this.synchronizePlanQueues();
  }

  delete(reservationId: YarnReservationId | undefined, user: string, allowForeignOwner = false): void {
    const id = this.requireReservationId(reservationId);
    const reservationKey = formatReservationId(id);
    const planPath = this.#reservationPlans.get(reservationKey);
    if (planPath === undefined) {
      throw new CapacityReservationPlanningError(`Reservation does not exist: ${reservationKey}`);
    }
    const plan = this.#plans.get(planPath);
    const current = plan?.reservations.get(reservationKey);
    if (plan === undefined || current === undefined) {
      throw new CapacityReservationPlanningError(`Reservation does not exist: ${reservationKey}`);
    }
    if (this.reservationAclsEnabled && current.user !== user && !allowForeignOwner) {
      throw new CapacityReservationPlanningError(`User ${user} does not own reservation ${reservationKey}`);
    }
    plan.reservations.delete(reservationKey);
    this.#reservationPlans.delete(reservationKey);
    this.synchronizePlanQueues();
  }

  list(
    request: YarnReservationListRequest,
    user?: string,
    allowAllReservations = false,
  ): readonly YarnReservationAllocationState[] {
    const requestedQueue = this.requirePlan(request.queue).queue.path;
    let requestedId: string | undefined;
    if (request.reservationId !== undefined && request.reservationId.length > 0) {
      requestedId = formatReservationId(parseReservationId(request.reservationId));
    }
    const startTime = request.startTime === undefined || request.startTime < 0n ? 0n : request.startTime;
    const endTime = request.endTime === undefined || request.endTime <= -1n
      ? 0x7fffffffffffffffn
      : request.endTime;
    if (endTime < startTime) {
      throw new CapacityReservationPlanningError('The specified end time must be greater than or equal to the specified start time');
    }
    const includeAllocations = request.includeResourceAllocations ?? false;
    const reservations = [...this.#plans.values()]
      .filter((plan) => plan.queue.path === requestedQueue)
      .flatMap((plan) => [...plan.reservations.values()])
      .filter((reservation) => requestedId === undefined
        || formatReservationId(reservation.reservationId) === requestedId)
      .filter((reservation) => !this.reservationAclsEnabled
        || allowAllReservations || (user !== undefined && reservation.user === user))
      .filter((reservation) => reservationMatchesTimeRange(reservation, startTime, endTime))
      .sort((left, right) => compareReservationIds(left.reservationId, right.reservationId));

    return reservations.map((reservation) => ({
      reservationDefinition: reservation.reservationDefinition,
      allocationRequests: includeAllocations
        ? reservation.allocationRequests.map((allocation) => ({
          startTime: allocation.startTime,
          endTime: allocation.endTime,
          resource: allocation.resource,
        }))
        : [],
      startTime: reservation.startTime,
      endTime: reservation.endTime,
      user: reservation.user,
      containsGangs: reservation.containsGangs,
      acceptanceTime: reservation.acceptanceTime,
      reservationId: reservation.reservationId,
    }));
  }

  synchronizePlanQueues(handleExpiredQueue = this.#handleExpiredReservationQueue): void {
    const now = roundUp(BigInt(Math.floor(this.#clock())), this.#stepMs);
    for (const plan of this.#plans.values()) {
      const planResources = scaleResource(this.#getClusterResources(), plan.queue.absoluteCapacity);
      const entitlements: CapacitySchedulerReservationEntitlement[] = [];
      for (const reservation of plan.reservations.values()) {
        const resource = resourceAt(reservation.allocationRequests, now, reservation.periodicity);
        if (!hasYarnResource(resource)) continue;
        const hasPlanResources = hasYarnResource(planResources);
        const capacity = hasPlanResources && this.resourceFits(resource, planResources)
          ? this.#resourceCalculator.ratio(resource, planResources)
          : 0;
        entitlements.push({
          reservationId: reservation.reservationId,
          capacity,
          maximumCapacity: reservation.containsGangs ? capacity : 1,
        });
      }
      this.#capacityScheduler.setReservationQueueEntitlements(
        plan.queue.path,
        entitlements,
        handleExpiredQueue,
      );
      this.archiveCompletedReservations(plan, now);
    }
  }

  private archiveCompletedReservations(plan: ReservationPlan, now: bigint): void {
    const window = this.#configuration.getLong(
      `yarn.scheduler.capacity.${plan.queue.path}.reservation-window`,
      defaultReservationWindowMs,
    );
    if (window < 0n) throw new CapacityReservationPlanningError('Reservation window must be non-negative');
    const archiveBefore = now - window;
    for (const [reservationKey, reservation] of plan.reservations) {
      if (reservation.periodicity > 0n || reservation.endTime >= archiveBefore) continue;
      plan.reservations.delete(reservationKey);
      this.#reservationPlans.delete(reservationKey);
    }
  }

  private requirePlan(queueName: string | undefined): ReservationPlan {
    if (queueName === undefined || queueName.trim().length === 0) {
      throw new CapacityReservationPlanningError('A reservable CapacityScheduler queue must be specified');
    }
    let queue: CapacitySchedulerQueue;
    try {
      queue = this.#capacityScheduler.resolveForPlacement(queueName);
    } catch (error) {
      if (error instanceof CapacitySchedulerQueueError) {
        throw new CapacityReservationPlanningError(error.message);
      }
      throw error;
    }
    const plan = this.#plans.get(queue.path);
    if (plan === undefined) {
      throw new CapacityReservationPlanningError(`CapacityScheduler queue is not a reservation plan: ${queue.path}`);
    }
    return plan;
  }

  private requireReservationId(reservationId: YarnReservationId | undefined): YarnReservationId {
    if (reservationId === undefined) {
      throw new CapacityReservationPlanningError('Reservation ID must be specified');
    }
    if (reservationId.clusterTimestamp !== this.#clusterTimestamp || reservationId.id <= 0n) {
      throw new CapacityReservationPlanningError(`Reservation ID is not valid for this ResourceManager: ${formatReservationId(reservationId)}`);
    }
    return reservationId;
  }

  private validateDefinition(plan: ReservationPlan,
    definition: YarnReservationDefinition | undefined): YarnReservationDefinition {
    if (definition === undefined) {
      throw new CapacityReservationPlanningError('Reservation definition must be specified');
    }
    if (definition.arrival === undefined || definition.deadline === undefined) {
      throw new CapacityReservationPlanningError('Reservation definition must include arrival and deadline times');
    }
    const now = BigInt(Math.floor(this.#clock()));
    if (definition.deadline <= now) {
      throw new CapacityReservationPlanningError(`Reservation deadline ${definition.deadline} must be in the future`);
    }
    if (definition.arrival >= definition.deadline) {
      throw new CapacityReservationPlanningError('Reservation arrival must be earlier than its deadline');
    }
    const reservationRequests = definition.reservationRequests;
    if (reservationRequests === undefined || reservationRequests.reservationResources.length === 0) {
      throw new CapacityReservationPlanningError('Reservation definition must include at least one resource request');
    }
    const interpreter = reservationRequests.interpreter ?? 1;
    if (!supportedInterpreters.has(interpreter)) {
      throw new CapacityReservationPlanningError(`Unsupported reservation request interpreter: ${interpreter}`);
    }

    let minDuration = 0n;
    let largestGang: YarnResource = { memory: 0n, virtualCores: 0 };
    for (const request of reservationRequests.reservationResources) {
      const normalized = this.validateRequest(request, plan.queue.path);
      minDuration = interpreter === 0 || interpreter === 1
        ? maxBigInt(minDuration, normalized.duration)
        : minDuration + normalized.duration;
      largestGang = maxResource(largestGang, multiplyResource(normalized.capability, normalized.concurrency));
    }
    const duration = definition.deadline - definition.arrival;
    if (interpreter !== 0 && duration < minDuration) {
      throw new CapacityReservationPlanningError(
        `The time difference (${duration}) between arrival (${definition.arrival}) and deadline (${definition.deadline}) must be greater than or equal to the minimum resource duration (${minDuration})`,
      );
    }
    const planCapacity = this.getPlanCapacity(plan);
    if (interpreter !== 0 && !this.resourceFits(largestGang, planCapacity)) {
      throw new CapacityReservationPlanningError('The largest reservation gang exceeds the capacity available in its plan');
    }

    const recurrence = parseRecurrence(definition.recurrenceExpression);
    if (recurrence > 0n) {
      if (duration > recurrence) {
        throw new CapacityReservationPlanningError(
          `Reservation duration ${duration} is greater than recurrence ${recurrence}`,
        );
      }
      if (this.#maximumPeriodicity <= 0n || this.#maximumPeriodicity % recurrence !== 0n) {
        throw new CapacityReservationPlanningError(
          `Reservation recurrence ${recurrence} must divide plan maximum periodicity ${this.#maximumPeriodicity}`,
        );
      }
    }
    return definition;
  }

  private validateRequest(request: YarnReservationRequest, planQueuePath: string): {
    readonly capability: YarnResource;
    readonly concurrency: number;
    readonly numContainers: number;
    readonly duration: bigint;
  } {
    if (request.capability === undefined) {
      throw new CapacityReservationPlanningError('Reservation request capability must be specified');
    }
    const requestedCapability = request.capability;
    if (requestedCapability.memory < 0n || requestedCapability.virtualCores < 0
      || !Number.isInteger(requestedCapability.virtualCores)) {
      throw new CapacityReservationPlanningError('Reservation request capability must be non-negative');
    }
    const configuredResourceNames = new Set(getYarnResourceTypes(this.#maximumAllocation));
    const suppliedResourceNames = new Set<string>();
    for (const information of requestedCapability.resourceValueMap ?? []) {
      if (information.name.trim().length === 0 || suppliedResourceNames.has(information.name)) {
        throw new CapacityReservationPlanningError('Reservation request contains an empty or duplicate resource type name');
      }
      if (!configuredResourceNames.has(information.name)) {
        throw new CapacityReservationPlanningError(`Reservation request uses unconfigured resource type ${information.name}`);
      }
      if (information.value < 0n) {
        throw new CapacityReservationPlanningError(`Reservation request resource ${information.name} must be non-negative`);
      }
      if (information.name === 'memory-mb' && information.value !== requestedCapability.memory) {
        throw new CapacityReservationPlanningError('Reservation request memory-mb must match the memory field');
      }
      if (information.name === 'vcores' && information.value !== BigInt(requestedCapability.virtualCores)) {
        throw new CapacityReservationPlanningError('Reservation request vcores must match the virtualCores field');
      }
      suppliedResourceNames.add(information.name);
    }
    const capability = createYarnResource(
      new Map(getYarnResourceTypes(this.#maximumAllocation, requestedCapability)
        .map((name) => [name, getYarnResourceValue(requestedCapability, name)])),
      this.#maximumAllocation,
      requestedCapability,
    );
    const numContainers = request.numContainers ?? 1;
    const concurrency = request.concurrency ?? 1;
    const duration = request.duration ?? -1n;
    if (!Number.isInteger(numContainers) || numContainers <= 0) {
      throw new CapacityReservationPlanningError('Reservation request must specify a positive container count');
    }
    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new CapacityReservationPlanningError('Reservation request concurrency must be at least one');
    }
    if (numContainers % concurrency !== 0) {
      throw new CapacityReservationPlanningError('Reservation request container count must be an exact multiple of concurrency');
    }
    if (duration <= 0n) {
      throw new CapacityReservationPlanningError('Reservation request duration must be positive');
    }
    if (!this.resourceFits(capability, this.#maximumAllocation)) {
      throw new CapacityReservationPlanningError(
        `Reservation request capability exceeds the maximum allocation for ${planQueuePath}`,
      );
    }
    return { capability, concurrency, numContainers, duration };
  }

  private planReservation(plan: ReservationPlan, reservationId: YarnReservationId, user: string,
    definition: YarnReservationDefinition, replacingKey: string | undefined): StoredReservation {
    const previous = [...plan.reservations.values()]
      .filter((reservation) => formatReservationId(reservation.reservationId) !== replacingKey);
    const planCapacity = this.getPlanCapacity(plan);
    const periodicity = parseRecurrence(definition.recurrenceExpression);
    const arrival = roundUp(definition.arrival!, this.#stepMs);
    const deadline = roundDown(definition.deadline!, this.#stepMs);
    if (arrival >= deadline) {
      throw new CapacityReservationPlanningError('Reservation arrival and deadline do not contain a plan time step');
    }
    const requests = definition.reservationRequests!.reservationResources;
    const interpreter = definition.reservationRequests!.interpreter ?? 1;
    const allocated = this.tryPlanDefinition(
      requests,
      interpreter,
      arrival,
      deadline,
      planCapacity,
      plan.queue.path,
      previous,
      user,
      true,
      periodicity,
    ) ?? this.tryPlanDefinition(
      requests,
      interpreter,
      arrival,
      deadline,
      planCapacity,
      plan.queue.path,
      previous,
      user,
      false,
      periodicity,
    );
    if (allocated === undefined || allocated.length === 0) {
      throw new CapacityReservationPlanningError('The reservation request cannot be satisfied');
    }
    this.validateAverageCapacity(plan, [...previous, {
      reservationId,
      queuePath: plan.queue.path,
      user,
      reservationDefinition: definition,
      allocationRequests: allocated,
      startTime: allocated.reduce((value, item) => item.startTime < value ? item.startTime : value, allocated[0]!.startTime),
      endTime: allocated.reduce((value, item) => item.endTime > value ? item.endTime : value, allocated[0]!.endTime),
      periodicity,
      acceptanceTime: BigInt(Math.floor(this.#clock())),
      containsGangs: requests.some((request) => (request.concurrency ?? 1) > 1),
    }], user, planCapacity);

    const startTime = allocated.reduce((value, item) => item.startTime < value ? item.startTime : value, allocated[0]!.startTime);
    const endTime = allocated.reduce((value, item) => item.endTime > value ? item.endTime : value, allocated[0]!.endTime);
    return {
      reservationId,
      queuePath: plan.queue.path,
      user,
      reservationDefinition: definition,
      allocationRequests: allocated,
      startTime,
      endTime,
      periodicity,
      acceptanceTime: BigInt(Math.floor(this.#clock())),
      containsGangs: requests.some((request) => (request.concurrency ?? 1) > 1),
    };
  }

  private tryPlanDefinition(requests: readonly YarnReservationRequest[],
    interpreter: YarnReservationRequestInterpreter, arrival: bigint, deadline: bigint,
    planCapacity: YarnResource, planQueuePath: string,
    existing: readonly StoredReservation[], user: string,
    aligned: boolean, periodicity: bigint): readonly ReservationIntervalAllocation[] | undefined {
    const allocations: ReservationIntervalAllocation[] = [];
    const indexOrder = requests.map((_request, index) => index);
    if (!this.#favorEarlyAllocation) indexOrder.reverse();
    if (interpreter === 0) {
      for (const index of indexOrder) {
        const candidate = this.allocateRequest(
          requests[index]!, arrival, deadline, planCapacity, planQueuePath,
          existing, allocations, user, aligned, periodicity,
        );
        if (candidate !== undefined) return candidate;
      }
      return undefined;
    }

    let stageBoundary = this.#favorEarlyAllocation ? arrival : deadline;
    for (const index of indexOrder) {
      const stage = this.normalizeRequest(requests[index]!);
      const stageArrival = interpreter >= 2 && this.#favorEarlyAllocation ? stageBoundary : arrival;
      const stageDeadline = interpreter >= 2 && !this.#favorEarlyAllocation ? stageBoundary : deadline;
      const executionInterval = interpreter >= 2
        ? this.getDemandWeightedStageInterval(
          requests,
          index,
          stageArrival,
          stageDeadline,
          this.#favorEarlyAllocation,
        )
        : { startTime: stageArrival, endTime: stageDeadline };
      const candidate = this.allocateRequest(
        requests[index]!, executionInterval.startTime, executionInterval.endTime,
        planCapacity, planQueuePath,
        existing, allocations, user, aligned, periodicity,
      );
      if (candidate === undefined) return undefined;
      if (interpreter === 3 && !isContiguous(candidate)) return undefined;
      allocations.push(...candidate);
      if (interpreter >= 2) {
        stageBoundary = this.#favorEarlyAllocation
          ? candidate.reduce((end, item) => item.endTime > end ? item.endTime : end, stageBoundary)
          : candidate.reduce((start, item) => item.startTime < start ? item.startTime : start, stageBoundary);
      }
    }
    if (interpreter === 3 && !isContiguous(allocations)) return undefined;
    return allocations;
  }

  private getDemandWeightedStageInterval(requests: readonly YarnReservationRequest[],
    currentIndex: number, stageArrival: bigint, stageDeadline: bigint,
    allocateLeft: boolean): { readonly startTime: bigint; readonly endTime: bigint } {
    let totalDuration = 0n;
    let totalWeight = 0;
    let currentWeight = 0;
    const firstIndex = allocateLeft ? currentIndex : 0;
    const lastIndex = allocateLeft ? requests.length - 1 : currentIndex;
    for (let index = firstIndex; index <= lastIndex; index++) {
      const request = requests[index]!;
      totalDuration += roundUp(request.duration!, this.#stepMs);
      const weight = Number(request.duration! * request.capability!.memory
        * BigInt(request.numContainers ?? 1));
      totalWeight += weight;
      if (index === currentIndex) currentWeight = weight;
    }

    const currentDuration = roundUp(requests[currentIndex]!.duration!, this.#stepMs);
    const windowRemainder = stageDeadline - stageArrival - totalDuration;
    const weightRatio = totalWeight > 0 ? currentWeight / totalWeight : 0;
    const weightedRemainder = Number(windowRemainder) * weightRatio;
    const stageRemainder = Number.isFinite(weightedRemainder)
      ? BigInt(Math.trunc(weightedRemainder))
      : 0n;

    if (allocateLeft) {
      return {
        startTime: stageArrival,
        endTime: roundDown(stageArrival + currentDuration + stageRemainder, this.#stepMs),
      };
    }
    return {
      startTime: roundUp(stageDeadline - currentDuration - stageRemainder, this.#stepMs),
      endTime: stageDeadline,
    };
  }

  private normalizeRequest(request: YarnReservationRequest): {
    readonly capability: YarnResource;
    readonly concurrency: number;
    readonly numContainers: number;
    readonly duration: bigint;
  } {
    return {
      capability: request.capability!,
      concurrency: request.concurrency ?? 1,
      numContainers: request.numContainers ?? 1,
      duration: roundUp(request.duration!, this.#stepMs),
    };
  }

  private allocateRequest(request: YarnReservationRequest, arrival: bigint, deadline: bigint,
    planCapacity: YarnResource, planQueuePath: string,
    existing: readonly StoredReservation[],
    staged: readonly ReservationIntervalAllocation[], user: string,
    aligned: boolean, periodicity: bigint): readonly ReservationIntervalAllocation[] | undefined {
    const normalized = this.normalizeRequest(request);
    const duration = normalized.duration;
    if (arrival + duration > deadline || periodicity > 0n && duration > periodicity) return undefined;
    let gangsRemaining = normalized.numContainers / normalized.concurrency;
    const allocations: ReservationIntervalAllocation[] = [];
    const allBooked: PlannedReservationInterval[] = [
      ...existing.flatMap((reservation) => reservation.allocationRequests.map((allocation) => ({
        ...allocation,
        user: reservation.user,
        periodicity: reservation.periodicity,
      }))),
      ...staged.map((allocation) => ({ ...allocation, user, periodicity })),
    ];
    const gangResource = multiplyResource(normalized.capability, normalized.concurrency);
    if (!aligned) {
      return this.allocateGreedyRle(
        gangsRemaining,
        duration,
        arrival,
        deadline,
        planCapacity,
        planQueuePath,
        user,
        gangResource,
        allBooked,
        periodicity,
      );
    }
    const windowSlots = Math.max(1, Number((deadline - arrival) / duration));
    const smoothBatch = Math.max(1, Math.floor(
      Math.max(1, Math.floor(gangsRemaining / windowSlots)) / this.#smoothnessFactor,
    ));

    while (gangsRemaining > 0) {
      let bestStart: bigint | undefined;
      let bestGangCount = 0;
      let bestCost = Number.POSITIVE_INFINITY;
      const candidateCount = (deadline - arrival - duration) / duration + 1n;
      for (let slot = 0n; slot < candidateCount; slot++) {
        const candidateStart = this.#favorEarlyAllocation
          ? arrival + slot * duration
          : deadline - duration - slot * duration;
        if (candidateStart < arrival || candidateStart + duration > deadline) continue;
        const available = this.getMinimumAvailableResource(
          planCapacity,
          allBooked,
          user,
          planQueuePath,
          candidateStart,
          candidateStart + duration,
          periodicity,
        );
        const gangCount = this.fitGangCount(available, gangResource, planCapacity);
        if (gangCount <= 0) continue;
        const cost = this.getLoadCost(
          planCapacity, allBooked, candidateStart, candidateStart + duration, periodicity,
        );
        const isPreferredTie = this.#favorEarlyAllocation
          ? bestStart === undefined || candidateStart < bestStart
          : bestStart === undefined || candidateStart > bestStart;
        if (cost < bestCost || cost === bestCost && isPreferredTie) {
          bestStart = candidateStart;
          bestGangCount = gangCount;
          bestCost = cost;
        }
      }
      if (bestStart === undefined || bestGangCount <= 0) return undefined;
      const gangs = Math.min(gangsRemaining, bestGangCount, aligned ? smoothBatch : gangsRemaining);
      const allocation: ReservationIntervalAllocation = {
        startTime: bestStart,
        endTime: bestStart + duration,
        resource: multiplyResource(gangResource, gangs),
      };
      allocations.push(allocation);
      allBooked.push({ ...allocation, user, periodicity });
      gangsRemaining -= gangs;
    }
    return gangsRemaining === 0 ? mergeAllocations(allocations) : undefined;
  }

  private allocateGreedyRle(gangsRemaining: number, duration: bigint,
    arrival: bigint, deadline: bigint, planCapacity: YarnResource,
    planQueuePath: string, user: string, gangResource: YarnResource,
    allBooked: PlannedReservationInterval[], periodicity: bigint): readonly ReservationIntervalAllocation[] | undefined {
    const allocations: ReservationIntervalAllocation[] = [];
    let stageArrival = arrival;
    let stageDeadline = deadline;
    while (gangsRemaining > 0 && stageArrival + duration <= stageDeadline) {
      const candidateStart = this.#favorEarlyAllocation ? stageArrival : stageDeadline - duration;
      const candidateEnd = candidateStart + duration;
      const availabilityProfile = this.getPeriodicAvailabilityProfile(
        allBooked, user, planCapacity, planQueuePath, candidateStart, candidateEnd, periodicity,
      );
      const events = availabilityProfile.map((point) => point.time);
      const availableByTime = new Map(availabilityProfile.map((point) => [point.time, point.resource]));
      let maxGangs = gangsRemaining;
      let limitingTime: bigint | undefined;

      if (this.#favorEarlyAllocation) {
        for (let index = 0; index < events.length - 1 && maxGangs > 0; index++) {
          const time = events[index]!;
          const available = availableByTime.get(time)!;
          const gangs = Math.min(gangsRemaining,
            this.fitGangCount(available, gangResource, planCapacity));
          if (gangs <= maxGangs) {
            maxGangs = gangs;
            limitingTime = time;
          }
        }
      } else {
        for (let index = events.length - 1; index > 0 && maxGangs > 0; index--) {
          const time = events[index]!;
          const segmentStart = events[index - 1]!;
          const available = availableByTime.get(segmentStart)!;
          const gangs = Math.min(gangsRemaining,
            this.fitGangCount(available, gangResource, planCapacity));
          if (gangs <= maxGangs) {
            maxGangs = gangs;
            limitingTime = time;
          }
        }
      }

      if (limitingTime === undefined) return undefined;
      if (maxGangs > 0) {
        const allocation: ReservationIntervalAllocation = {
          startTime: candidateStart,
          endTime: candidateEnd,
          resource: multiplyResource(gangResource, maxGangs),
        };
        allocations.push(allocation);
        allBooked.push({ ...allocation, user, periodicity });
        gangsRemaining -= maxGangs;
      }

      const limitingIndex = events.indexOf(limitingTime);
      if (this.#favorEarlyAllocation) {
        const nextEvent = events[limitingIndex + 1];
        stageArrival = nextEvent === undefined || nextEvent > candidateEnd
          ? candidateEnd
          : nextEvent;
      } else {
        const previousEvent = events[limitingIndex - 1];
        stageDeadline = previousEvent === undefined || previousEvent < candidateStart
          ? candidateStart
          : previousEvent;
      }
    }
    return gangsRemaining === 0 ? mergeAllocations(allocations) : undefined;
  }

  private getMinimumAvailableResource(planCapacity: YarnResource,
    allocations: readonly PlannedReservationInterval[], user: string, planQueuePath: string,
    startTime: bigint, endTime: bigint, periodicity: bigint): YarnResource {
    const profile = this.getPeriodicAvailabilityProfile(
      allocations, user, planCapacity, planQueuePath, startTime, endTime, periodicity,
    );
    const minimumMemory = profile.reduce(
      (minimum, point) => minBigInt(minimum, point.resource.memory), planCapacity.memory,
    );
    const minimumVirtualCores = profile.reduce(
      (minimum, point) => Math.min(minimum, point.resource.virtualCores), planCapacity.virtualCores,
    );
    return {
      memory: minimumMemory > 0n ? minimumMemory : 0n,
      virtualCores: minimumVirtualCores > 0 ? minimumVirtualCores : 0,
    };
  }

  private getPeriodicAvailabilityProfile(allocations: readonly PlannedReservationInterval[],
    user: string, planCapacity: YarnResource, planQueuePath: string,
    startTime: bigint, endTime: bigint, periodicity: bigint): {
      readonly time: bigint;
      readonly resource: YarnResource;
    }[] {
    const effectivePeriod = periodicity > 0n ? periodicity : 0n;
    const cycleCount = effectivePeriod > 0n
      ? this.#maximumPeriodicity / effectivePeriod
      : 1n;
    const availableByOffset = new Map<bigint, YarnResource>();
    const cycleBases = this.getPeriodicCandidateCycleStarts(
      allocations, startTime, endTime, effectivePeriod,
    );
    for (const cycleBase of cycleBases) {
      for (let cycle = 0n; cycle < cycleCount; cycle++) {
        const cycleOffset = effectivePeriod * cycle;
        const cycleStart = cycleBase + cycleOffset;
        const cycleEnd = cycleStart + endTime - startTime;
        const events = this.getAllocationEvents(allocations, cycleStart, cycleEnd);
        for (let index = 0; index < events.length - 1; index++) {
          const time = events[index]!;
          const offset = time - cycleStart;
          const available = this.getAvailableResourceAtTime(
            planCapacity, allocations, user, planQueuePath, time,
          );
          const previous = availableByOffset.get(offset);
          availableByOffset.set(offset, previous === undefined ? available : {
            memory: minBigInt(previous.memory, available.memory),
            virtualCores: Math.min(previous.virtualCores, available.virtualCores),
          });
        }
      }
    }
    if (endTime > startTime) {
      availableByOffset.set(endTime - startTime, {
        memory: planCapacity.memory,
        virtualCores: planCapacity.virtualCores,
      });
    }
    return [...availableByOffset].map(([offset, resource]) => ({
      time: startTime + offset,
      resource,
    }))
      .sort((left, right) => compareBigInt(left.time, right.time));
  }

  private getPeriodicCandidateCycleStarts(allocations: readonly PlannedReservationInterval[],
    startTime: bigint, endTime: bigint, periodicity: bigint): readonly bigint[] {
    if (periodicity <= 0n) return [startTime];
    const cycleStarts = new Set<bigint>([startTime]);
    const duration = endTime - startTime;
    for (const allocation of allocations) {
      const overlapStart = allocation.startTime - duration + 1n;
      cycleStarts.add(firstRecurringStartAtOrAfter(startTime, periodicity, overlapStart));
      if (allocation.periodicity <= 0n) {
        const overlapEnd = allocation.endTime - duration + 1n;
        cycleStarts.add(firstRecurringStartAtOrAfter(startTime, periodicity, overlapEnd));
      }
    }
    return [...cycleStarts].sort(compareBigInt);
  }

  private getAvailableResourceAtTime(planCapacity: YarnResource,
    allocations: readonly PlannedReservationInterval[], user: string,
    planQueuePath: string, time: bigint): YarnResource {
    const active = allocations.filter((allocation) => (
      allocationIsActiveAt(allocation, time)
    ));
    const used = sumResources(active.map((allocation) => allocation.resource));
    const usedByUser = sumResources(active
      .filter((allocation) => allocation.user === user)
      .map((allocation) => allocation.resource));
    const instantaneousLimit = this.getQueuePercentage(
      planQueuePath, 'instantaneous-max-capacity', 100,
    );
    const userCapacity = scaleResource(planCapacity, instantaneousLimit / 100);
    const names = getYarnResourceTypes(planCapacity, used, userCapacity, usedByUser);
    const values = new Map(names.map((name) => {
      const clusterAvailable = getYarnResourceValue(planCapacity, name) - getYarnResourceValue(used, name);
      const userAvailable = getYarnResourceValue(userCapacity, name) - getYarnResourceValue(usedByUser, name);
      const available = minBigInt(clusterAvailable, userAvailable);
      return [name, available > 0n ? available : 0n];
    }));
    return createYarnResource(values, planCapacity, used, userCapacity, usedByUser);
  }

  private getAllocationEvents(allocations: readonly PlannedReservationInterval[],
    startTime: bigint, endTime: bigint): bigint[] {
    const events = new Set<bigint>([startTime, endTime]);
    for (const allocation of expandAllocations(allocations, startTime, endTime)) {
      events.add(allocation.startTime > startTime ? allocation.startTime : startTime);
      events.add(allocation.endTime < endTime ? allocation.endTime : endTime);
    }
    return [...events].sort(compareBigInt);
  }

  private fitGangCount(available: YarnResource, gang: YarnResource,
    _planCapacity: YarnResource): number {
    return Math.max(0, Math.min(2_147_483_647,
      this.#resourceCalculator.computeAvailableContainers(available, gang)));
  }

  private getResourceRatio(resource: YarnResource, capacity: YarnResource): number {
    return this.#resourceCalculator.ratio(resource, capacity);
  }

  private resourceFits(resource: YarnResource, capacity: YarnResource): boolean {
    return this.#resourceCalculator.fitsIn(resource, capacity);
  }

  private getLoadCost(planCapacity: YarnResource,
    allocations: readonly PlannedReservationInterval[], startTime: bigint, endTime: bigint,
    periodicity: bigint): number {
    if (endTime <= startTime) return Number.POSITIVE_INFINITY;
    const effectivePeriod = periodicity > 0n ? periodicity : 0n;
    const cycleCount = effectivePeriod > 0n
      ? this.#maximumPeriodicity / effectivePeriod
      : 1n;
    const cycleBases = this.getPeriodicCandidateCycleStarts(
      allocations, startTime, endTime, effectivePeriod,
    );
    let cost = 0;
    for (const cycleBase of cycleBases) {
      for (let cycle = 0n; cycle < cycleCount; cycle++) {
        const cycleOffset = effectivePeriod * cycle;
        const cycleStart = cycleBase + cycleOffset;
        const cycleEnd = cycleStart + endTime - startTime;
        const orderedEvents = this.getAllocationEvents(allocations, cycleStart, cycleEnd);
        for (let index = 0; index < orderedEvents.length - 1; index++) {
          const time = orderedEvents[index]!;
          const span = Number(orderedEvents[index + 1]! - time);
          if (span <= 0) continue;
          const used = sumResources(allocations.filter((allocation) => (
            allocationIsActiveAt(allocation, time)
          )).map((allocation) => allocation.resource));
          cost += span / Number(this.#stepMs) * this.getResourceRatio(used, planCapacity);
        }
      }
    }
    return cost / Number(cycleCount * BigInt(cycleBases.length));
  }

  private validateAverageCapacity(plan: ReservationPlan,
    reservations: readonly StoredReservation[], user: string, planCapacity: YarnResource): void {
    const window = this.#configuration.getLong(
      `yarn.scheduler.capacity.${plan.queue.path}.reservation-window`,
      defaultReservationWindowMs,
    );
    if (window <= 0n) throw new CapacityReservationPlanningError('Reservation window must be positive');
    const averageCapacity = this.getQueuePercentage(plan.queue.path, 'average-capacity', 100);
    const userAllocations = reservations
      .filter((reservation) => reservation.user === user)
      .flatMap((reservation) => reservation.allocationRequests.map((allocation) => ({
        ...allocation,
        user: reservation.user,
        periodicity: reservation.periodicity,
      })));
    const hasPeriodicAllocations = userAllocations.some((allocation) => allocation.periodicity > 0n);
    const boundaries = new Set<bigint>();
    for (const allocation of userAllocations) {
      boundaries.add(allocation.startTime);
      boundaries.add(allocation.endTime);
      boundaries.add(allocation.startTime - window);
      boundaries.add(allocation.endTime - window);
    }
    const maximumAverageIntegral = multiplyYarnResourceBy(
      scaleResource(planCapacity, averageCapacity / 100),
      window,
    );
    const instantaneousCapacity = scaleResource(planCapacity,
      this.getQueuePercentage(plan.queue.path, 'instantaneous-max-capacity', 100) / 100);
    const failures = new Map<bigint, 'average' | 'instantaneous'>();
    const check = (allocations: readonly PlannedReservationInterval[], times: Iterable<bigint>): void => {
      for (const { time, integral, resource } of sampleUsage(allocations, times, window)) {
        if (!this.#resourceCalculator.fitsIn(integral, maximumAverageIntegral)) failures.set(time, 'average');
        else if (!this.#resourceCalculator.fitsIn(resource, instantaneousCapacity)) failures.set(time, 'instantaneous');
      }
    };
    if (!hasPeriodicAllocations) {
      check(userAllocations, boundaries);
      this.rejectCapacityFailure(failures, () => boundaries, window, plan.queue.path, averageCapacity);
      return;
    }

    const ranges = new Map<string, { readonly start: bigint; readonly end: bigint }>();
    const radius = this.#maximumPeriodicity + window;
    for (const allocation of userAllocations) {
      for (const boundary of [allocation.startTime, allocation.endTime]) {
        const start = boundary - window;
        const end = boundary + radius;
        ranges.set(`${start}:${end}`, { start, end });
      }
    }
    // The ranges overlap heavily, so each stretch of time is expanded and sampled only once.
    for (const range of mergeRanges([...ranges.values()], window)) {
      const expanded = expandAllocations(userAllocations, range.start, range.end);
      const times = new Set(range.requiredTimes);
      for (const time of rangeSampleTimes(expanded, range, window)) times.add(time);
      check(expanded, times);
    }
    this.rejectCapacityFailure(failures, function* () {
      for (const range of ranges.values()) {
        yield* rangeSampleTimes(expandAllocations(userAllocations, range.start, range.end), range, window);
      }
    }, window, plan.queue.path, averageCapacity);
  }

  /** Reports the failure at the first sample time; the order matters only when both limits are exceeded. */
  private rejectCapacityFailure(failures: ReadonlyMap<bigint, 'average' | 'instantaneous'>,
    orderedTimes: () => Iterable<bigint>, window: bigint, queuePath: string, averageCapacity: number): void {
    const kinds = new Set(failures.values());
    let [first] = kinds;
    if (first === undefined) return;
    if (kinds.size > 1) {
      for (const time of orderedTimes()) {
        const failure = failures.get(time);
        if (failure === undefined) continue;
        first = failure;
        break;
      }
    }
    throw new CapacityReservationPlanningError(first === 'average'
      ? `Reservation exceeds the average capacity of ${averageCapacity}% over a ${window} ms window for queue ${queuePath}`
      : `Reservation exceeds the instantaneous capacity of ${this.getQueuePercentage(queuePath, 'instantaneous-max-capacity', 100)}% for queue ${queuePath}`);
  }

  private getPlanCapacity(plan: ReservationPlan): YarnResource {
    return scaleResource(this.#getClusterResources(), plan.queue.absoluteCapacity);
  }

  private getQueuePercentage(queuePath: string, property: string, defaultValue: number): number {
    const value = this.#configuration.getFloat(`yarn.scheduler.capacity.${queuePath}.${property}`, defaultValue);
    if (!Number.isFinite(value) || value < 0 || value > 100) {
      throw new CapacityReservationPlanningError(`Invalid ${property} for reservation plan ${queuePath}: ${value}`);
    }
    return value;
  }
}

function parseRecurrence(value: string | undefined): bigint {
  const recurrence = value === undefined || value.length === 0 ? '0' : value;
  if (!/^-?\d+$/.test(recurrence)) {
    throw new CapacityReservationPlanningError(`Invalid reservation recurrence expression: ${recurrence}`);
  }
  const period = BigInt(recurrence);
  if (period < 0n) {
    throw new CapacityReservationPlanningError(
      `Negative reservation period ${recurrence}; expected a non-negative long value`,
    );
  }
  if (period > 0x7fffffffffffffffn) {
    throw new CapacityReservationPlanningError(
      `Invalid reservation period ${recurrence}; expected a non-negative long value`,
    );
  }
  return period;
}

function roundUp(value: bigint, step: bigint): bigint {
  const remainder = value % step;
  return remainder === 0n ? value : value + step - remainder;
}

function roundDown(value: bigint, step: bigint): bigint {
  return value - (value % step);
}

function firstRecurringStartAtOrAfter(firstStart: bigint, period: bigint, target: bigint): bigint {
  if (target <= firstStart) return firstStart;
  const elapsed = target - firstStart;
  const occurrences = (elapsed + period - 1n) / period;
  return firstStart + occurrences * period;
}

function compareBigInt(left: bigint, right: bigint): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function compareReservationIds(left: YarnReservationId, right: YarnReservationId): number {
  return left.clusterTimestamp === right.clusterTimestamp
    ? compareBigInt(left.id, right.id)
    : compareBigInt(left.clusterTimestamp, right.clusterTimestamp);
}

function maxBigInt(left: bigint, right: bigint): bigint {
  return left > right ? left : right;
}

function minBigInt(left: bigint, right: bigint): bigint {
  return left < right ? left : right;
}

function scaleResource(resource: YarnResource, factor: number): YarnResource {
  return scaleYarnResource(resource, factor);
}

function multiplyResource(resource: YarnResource, multiplier: number): YarnResource {
  return multiplyYarnResource(resource, multiplier);
}

function maxResource(left: YarnResource, right: YarnResource): YarnResource {
  return maxYarnResources(left, right);
}

function sumResources(resources: readonly YarnResource[]): YarnResource {
  return sumYarnResources(resources);
}

function resourceAt(allocations: readonly (ReservationIntervalAllocation & {
  readonly periodicity?: bigint;
})[], time: bigint, periodicity?: bigint): YarnResource {
  return sumResources(allocations
    .filter((allocation) => allocationIsActiveAt(
      allocation, time, periodicity ?? allocation.periodicity ?? 0n,
    ))
    .map((allocation) => allocation.resource));
}

function allocationIsActiveAt(allocation: ReservationIntervalAllocation & {
  readonly periodicity?: bigint;
}, time: bigint, periodicity = allocation.periodicity ?? 0n): boolean {
  if (periodicity <= 0n) {
    return allocation.startTime <= time && allocation.endTime > time;
  }
  if (time < allocation.startTime) return false;
  return (time - allocation.startTime) % periodicity < allocation.endTime - allocation.startTime;
}

function expandAllocations(allocations: readonly PlannedReservationInterval[],
  startTime: bigint, endTime: bigint): PlannedReservationInterval[] {
  const expanded: PlannedReservationInterval[] = [];
  for (const allocation of allocations) {
    if (allocation.periodicity <= 0n) {
      const start = allocation.startTime > startTime ? allocation.startTime : startTime;
      const end = allocation.endTime < endTime ? allocation.endTime : endTime;
      if (start < end) expanded.push({ ...allocation, startTime: start, endTime: end, periodicity: 0n });
      continue;
    }

    const duration = allocation.endTime - allocation.startTime;
    let occurrenceStart = allocation.startTime;
    if (occurrenceStart + duration <= startTime) {
      const elapsedAfterEnd = startTime - (occurrenceStart + duration);
      occurrenceStart += (elapsedAfterEnd / allocation.periodicity + 1n) * allocation.periodicity;
    }
    while (occurrenceStart < endTime) {
      const occurrenceEnd = occurrenceStart + duration;
      const start = occurrenceStart > startTime ? occurrenceStart : startTime;
      const end = occurrenceEnd < endTime ? occurrenceEnd : endTime;
      if (start < end) expanded.push({ ...allocation, startTime: start, endTime: end, periodicity: 0n });
      occurrenceStart += allocation.periodicity;
    }
  }
  return expanded;
}

function reservationMatchesTimeRange(reservation: StoredReservation,
  startTime: bigint, endTime: bigint): boolean {
  if (reservation.periodicity <= 0n) {
    return reservation.endTime > startTime && reservation.startTime <= endTime;
  }
  if (reservation.startTime > endTime) return false;
  const duration = reservation.endTime - reservation.startTime;
  let occurrenceStart = reservation.startTime;
  if (occurrenceStart + duration <= startTime) {
    const elapsedAfterEnd = startTime - (occurrenceStart + duration);
    occurrenceStart += (elapsedAfterEnd / reservation.periodicity + 1n) * reservation.periodicity;
  }
  return occurrenceStart <= endTime && occurrenceStart + duration > startTime;
}

function isContiguous(allocations: readonly ReservationIntervalAllocation[]): boolean {
  if (allocations.length === 0) return false;
  const sorted = mergeAllocations(allocations)
    .sort((left, right) => compareBigInt(left.startTime, right.startTime));
  for (let index = 1; index < sorted.length; index++) {
    if (sorted[index - 1]!.endTime !== sorted[index]!.startTime) return false;
  }
  return true;
}

function mergeAllocations(allocations: readonly ReservationIntervalAllocation[]): ReservationIntervalAllocation[] {
  const merged = new Map<string, ReservationIntervalAllocation>();
  for (const allocation of allocations) {
    const key = `${allocation.startTime}:${allocation.endTime}`;
    const current = merged.get(key);
    merged.set(key, current === undefined ? allocation : {
      startTime: allocation.startTime,
      endTime: allocation.endTime,
      resource: addResources(current.resource, allocation.resource),
    });
  }
  return [...merged.values()].sort((left, right) => compareBigInt(left.startTime, right.startTime));
}

function addResources(left: YarnResource, right: YarnResource): YarnResource {
  return addYarnResources(left, right);
}

/** Joins ranges whose sample times overlap; the ends of every joined range must still be sampled. */
function mergeRanges(ranges: readonly { readonly start: bigint; readonly end: bigint }[], window: bigint): {
  readonly start: bigint; readonly end: bigint; readonly requiredTimes: readonly bigint[];
}[] {
  const merged: { start: bigint; end: bigint; requiredTimes: bigint[] }[] = [];
  for (const { start, end } of [...ranges].sort((left, right) => compareBigInt(left.start, right.start))) {
    let current = merged.at(-1);
    if (current === undefined || start > current.end - window) {
      current = { start, end, requiredTimes: [] };
      merged.push(current);
    }
    current.end = maxBigInt(current.end, end);
    current.requiredTimes.push(start, end - window);
  }
  return merged;
}

/** Yields the times at which the usage of a window inside the range can peak. */
function* rangeSampleTimes(expanded: readonly PlannedReservationInterval[],
  range: { readonly start: bigint; readonly end: bigint }, window: bigint): Generator<bigint> {
  const lastTime = range.end - window;
  yield range.start;
  yield lastTime;
  for (const { startTime, endTime } of expanded) {
    for (const time of [startTime, endTime, startTime - window, endTime - window]) {
      if (time >= range.start && time <= lastTime) yield time;
    }
  }
}

/** Computes usage at each time, and its integral over the window that follows, in one pass over the allocations. */
function* sampleUsage(allocations: readonly PlannedReservationInterval[], times: Iterable<bigint>, window: bigint): Generator<{
  readonly time: bigint; readonly integral: YarnResource; readonly resource: YarnResource;
}> {
  const resources = [...new Set(allocations.map((allocation) => allocation.resource))];
  const names = getYarnResourceTypes(...resources);
  const amounts = new Map(resources.map((resource) => [resource, names.map((name) => getYarnResourceValue(resource, name))]));
  const changes = new Map<bigint, bigint[]>();
  const addChange = (time: bigint, amount: readonly bigint[], sign: bigint): void => {
    const change = changes.get(time) ?? names.map(() => 0n);
    amount.forEach((value, index) => { change[index]! += sign * value; });
    changes.set(time, change);
  };
  for (const { startTime, endTime, resource } of allocations) {
    if (endTime <= startTime) continue;
    addChange(startTime, amounts.get(resource)!, 1n);
    addChange(endTime, amounts.get(resource)!, -1n);
  }
  const events = [...changes].sort(([left], [right]) => compareBigInt(left, right));
  // Each cursor moves forward only, because the sample times are visited in order.
  const createCursor = () => {
    let next = 0;
    let position = events[0]?.[0] ?? 0n;
    const usage = names.map(() => 0n);
    const integral = names.map(() => 0n);
    const advance = (time: bigint): void => {
      if (time <= position) return;
      usage.forEach((value, index) => { integral[index]! += value * (time - position); });
      position = time;
    };
    return {
      usage, integral,
      moveTo(time: bigint): void {
        for (let event = events[next]; event !== undefined && event[0] <= time; event = events[++next]) {
          advance(event[0]);
          event[1].forEach((value, index) => { usage[index]! += value; });
        }
        advance(time);
      },
    };
  };
  const template = createYarnResource(new Map(names.map((name) => [name, 0n])), ...resources);
  const toResource = (values: readonly bigint[]): YarnResource =>
    createYarnResource(new Map(names.map((name, index) => [name, values[index]!])), template);
  const start = createCursor();
  const end = createCursor();
  for (const time of [...new Set(times)].sort(compareBigInt)) {
    start.moveTo(time);
    end.moveTo(time + window);
    yield {
      time,
      integral: toResource(end.integral.map((value, index) => value - start.integral[index]!)),
      resource: toResource(start.usage),
    };
  }
}

