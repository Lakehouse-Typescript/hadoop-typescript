import { ConfigurationError, type YarnConfiguration } from '../../common/config/index.js';
import type { YarnReservationId } from '../protocol/reservation-id.js';
import { formatReservationId, parseReservationId } from '../protocol/reservation-protocol.js';
import type { YarnResource } from '../protocol/application-client-protocol.js';
import {
  DefaultYarnResourceCalculator,
  addYarnResources,
  sumYarnResources,
  type YarnResourceCalculator,
} from '../resource-calculator.js';

const propertyPrefix = 'yarn.scheduler.capacity.';
const rootPath = 'root';
const defaultDynamicQueueManagementPolicy =
  'org.apache.hadoop.yarn.server.resourcemanager.scheduler.capacity.queuemanagement.GuaranteedOrZeroCapacityOverTimePolicy';
const resourceScale = 1_000_000_000n;
const capacityTolerance = 0.0001;
const defaultAutoCreatedQueueMaximumDepth = 2;
const defaultAutoCreatedQueueMaximumChildren = 1000;
const defaultAutoCreatedQueueExpirationSeconds = 300;

type CapacityMode = 'percentage' | 'weight';
type DynamicQueueMode = 'legacy' | 'flexible' | 'reservation';

export type CapacitySchedulerReservationAcl = 'submit' | 'list' | 'administer';

interface CapacityConfiguration {
  readonly mode: CapacityMode;
  readonly value: number;
}

export interface CapacitySchedulerQueue {
  readonly name: string;
  readonly path: string;
  readonly parentPath: string | undefined;
  capacity: number;
  readonly capacityMode: CapacityMode;
  readonly configuredCapacity: number;
  maximumCapacity: number;
  absoluteCapacity: number;
  absoluteMaximumCapacity: number;
  readonly state: 'RUNNING' | 'STOPPED';
  readonly running: boolean;
  readonly aclSubmitApplications: string;
  readonly aclAdministerQueue: string;
  readonly accessibleNodeLabels: readonly string[];
  readonly defaultNodeLabelExpression: string;
  readonly minimumUserLimitPercent: number;
  readonly userLimitFactor: number;
  readonly reservable: boolean;
  readonly autoCreateChildQueue: boolean;
  readonly autoQueueCreationV2: boolean;
  readonly autoQueueCreationMaxQueues: number;
  readonly maximumAutoCreatedQueueDepth: number;
  readonly isParent: boolean;
  readonly autoCreated: boolean;
  readonly children: CapacitySchedulerQueue[];
}

export interface CapacitySchedulerReservationEntitlement {
  readonly reservationId: YarnReservationId;
  readonly capacity: number;
  readonly maximumCapacity: number;
}

export type CapacitySchedulerExpiredReservationQueueHandler = (
  expiredQueuePath: string,
  defaultQueuePath: string,
  applicationKeys: readonly string[],
) => void;

interface DynamicQueueTemplate {
  readonly capacity: number;
  readonly maximumCapacity: number;
  readonly aclSubmitApplications: string;
  readonly aclAdministerQueue: string;
  readonly minimumUserLimitPercent: number;
  readonly userLimitFactor: number;
}

interface ActiveQueueApplication {
  readonly queuePath: string;
  readonly submitTime: bigint;
}

interface DynamicQueueParentState {
  readonly queue: CapacitySchedulerQueue;
  readonly template: DynamicQueueTemplate;
  readonly applications: Map<string, ActiveQueueApplication>;
}

interface DynamicQueueState {
  readonly mode: DynamicQueueMode;
  readonly activeApplications: Set<string>;
  readonly autoRemovalEnabled: boolean;
  lastSubmittedAt: number;
}

interface FlexibleQueueTemplate {
  readonly capacity: CapacityConfiguration;
  readonly maximumCapacity: number;
  readonly aclSubmitApplications: string;
  readonly aclAdministerQueue: string;
  readonly minimumUserLimitPercent: number;
  readonly userLimitFactor: number;
  readonly maximumChildren: number;
  readonly maximumDepth: number;
  readonly autoRemovalEnabled: boolean;
}

export class CapacitySchedulerQueueError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'CapacitySchedulerQueueError';
  }
}

export class CapacitySchedulerQueues {
  readonly #configuration: YarnConfiguration;
  readonly #resourceCalculator: YarnResourceCalculator;
  readonly #queuesByPath = new Map<string, CapacitySchedulerQueue>();
  readonly #queuesByName = new Map<string, CapacitySchedulerQueue[]>();
  readonly #dynamicQueueParents = new Map<string, DynamicQueueParentState>();
  readonly #dynamicApplicationParents = new Map<string, string>();
  readonly #dynamicQueueStates = new Map<string, DynamicQueueState>();
  readonly #dynamicApplicationQueues = new Map<string, string>();
  readonly #root: CapacitySchedulerQueue;
  #maximumApplicationPriority: number;

  constructor(
    configuration: YarnConfiguration,
    resourceCalculator: YarnResourceCalculator = new DefaultYarnResourceCalculator(),
  ) {
    this.#configuration = configuration;
    this.#resourceCalculator = resourceCalculator;
    this.#maximumApplicationPriority = readMaximumApplicationPriority(configuration);
    const root = this.createQueue({
      name: rootPath,
      path: rootPath,
      parentPath: undefined,
      capacity: 100,
      capacityMode: 'percentage',
      configuredCapacity: 100,
      maximumCapacity: 100,
      absoluteCapacity: 1,
      absoluteMaximumCapacity: 1,
      parentRunning: true,
      aclSubmitApplications: this.#configuration.get(`${propertyPrefix}root.acl_submit_applications`) ?? '*',
      aclAdministerQueue: this.#configuration.get(`${propertyPrefix}root.acl_administer_queue`) ?? '*',
      accessibleNodeLabels: ['*'],
      defaultNodeLabelExpression: '',
      autoCreateChildQueue: false,
      autoQueueCreationV2: false,
      autoQueueCreationMaxQueues: defaultAutoCreatedQueueMaximumChildren,
      maximumAutoCreatedQueueDepth: defaultAutoCreatedQueueMaximumDepth,
      isParent: true,
      autoCreated: false,
    });
    this.#root = root;
    this.#queuesByPath.set(this.#root.path, this.#root);
    this.buildChildren(this.#root, configuration.getTrimmedStrings(`${propertyPrefix}root.queues`));
  }

  /** Builds a replacement from new settings while retaining live queue state. */
  reconfigured(
    configuration: YarnConfiguration,
    applications: readonly { readonly queuePath: string; readonly applicationKey: string; readonly submitTime: bigint }[],
  ): CapacitySchedulerQueues {
    const replacement = new CapacitySchedulerQueues(configuration, this.#resourceCalculator);
    replacement.#maximumApplicationPriority = this.#maximumApplicationPriority;
    const dynamicQueues = [...this.#dynamicQueueStates.entries()]
      .sort(([left], [right]) => pathDepth(left) - pathDepth(right));
    for (const [path, state] of dynamicQueues) {
      if (replacement.#queuesByPath.has(path)) continue;
      const queue = this.#queuesByPath.get(path);
      if (queue === undefined) continue;
      if (state.mode === 'legacy') {
        replacement.createAutoCreatedLeafQueue(path, true, state.lastSubmittedAt);
      } else if (state.mode === 'flexible') {
        replacement.createAutoCreatedQueuePath(path, true, state.lastSubmittedAt, queue.isParent);
      } else if (queue.parentPath !== undefined && replacement.#queuesByPath.get(queue.parentPath)?.reservable) {
        replacement.setReservationQueueEntitlement(
          queue.parentPath, parseReservationId(queue.name), queue.capacity / 100, queue.maximumCapacity / 100,
        );
      }
    }
    for (const application of [...applications].sort((left, right) => (
      left.submitTime < right.submitTime ? -1 : left.submitTime > right.submitTime ? 1 : 0
    ))) {
      const queue = replacement.#queuesByPath.get(application.queuePath);
      if (queue === undefined || queue.isParent) {
        throw new CapacitySchedulerQueueError(`Live applications require leaf queue ${application.queuePath}`);
      }
      replacement.registerApplication(application.queuePath, application.applicationKey, application.submitTime);
    }
    for (const [path, state] of dynamicQueues) {
      const updated = replacement.#dynamicQueueStates.get(path);
      if (updated !== undefined) updated.lastSubmittedAt = state.lastSubmittedAt;
    }
    return replacement;
  }

  resolve(queueName: string): CapacitySchedulerQueue {
    const queue = this.resolveForPlacement(queueName);
    if (queue.isParent) {
      throw new CapacitySchedulerQueueError(`Applications cannot be submitted to parent queue: ${queue.path}`);
    }
    return queue;
  }

  resolveForPlacement(queueName: string): CapacitySchedulerQueue {
    const submittedName = queueName.trim() || 'default';
    const queue = this.getConfiguredQueue(submittedName);
    if (queue === undefined) {
      const matches = this.#queuesByName.get(submittedName) ?? [];
      if (matches.length > 1) {
        throw new CapacitySchedulerQueueError(`CapacityScheduler queue name is ambiguous: ${submittedName}`);
      }
      throw new CapacitySchedulerQueueError(`Unknown CapacityScheduler queue: ${submittedName}`);
    }
    if (queue.isParent && !queue.reservable) {
      throw new CapacitySchedulerQueueError(`Applications cannot be submitted to parent queue: ${queue.path}`);
    }
    if (!queue.running) {
      throw new CapacitySchedulerQueueError(`Applications cannot be submitted to stopped queue: ${queue.path}`);
    }
    return queue;
  }

  resolveSubmissionQueue(queueName: string, reservationId?: YarnReservationId): CapacitySchedulerQueue {
    const queue = this.resolveForPlacement(queueName);
    if (!queue.reservable) {
      if (queue.isParent) {
        throw new CapacitySchedulerQueueError(`Applications cannot be submitted to parent queue: ${queue.path}`);
      }
      return queue;
    }

    const reservationQueueName = reservationId === undefined
      ? `${queue.name}-default`
      : formatReservationId(reservationId);
    const reservationQueue = this.#queuesByPath.get(`${queue.path}.${reservationQueueName}`);
    if (reservationQueue === undefined || reservationQueue.parentPath !== queue.path) {
      throw new CapacitySchedulerQueueError(reservationId === undefined
        ? `CapacityScheduler default reservation queue is unavailable for ${queue.path}`
        : `Application reservation is not active in queue ${queue.path}: ${reservationQueueName}`);
    }
    if (!reservationQueue.running) {
      throw new CapacitySchedulerQueueError(`Applications cannot be submitted to stopped queue: ${reservationQueue.path}`);
    }
    if (reservationId !== undefined && reservationQueue.capacity <= 0) {
      throw new CapacitySchedulerQueueError(`Application reservation is not active in queue ${queue.path}: ${reservationQueueName}`);
    }
    return reservationQueue;
  }

  setReservationQueueEntitlement(
    planQueuePath: string,
    reservationId: YarnReservationId,
    capacity: number,
    maximumCapacity: number,
  ): CapacitySchedulerQueue {
    const plan = this.#queuesByPath.get(planQueuePath);
    if (plan === undefined || !plan.reservable) {
      throw new CapacitySchedulerQueueError(`CapacityScheduler queue is not a reservation plan: ${planQueuePath}`);
    }
    if (!Number.isFinite(capacity) || capacity < 0 || capacity > 1
      || !Number.isFinite(maximumCapacity) || maximumCapacity < capacity || maximumCapacity > 1) {
      throw new CapacitySchedulerQueueError(
        'Reservation queue entitlements must satisfy 0 <= capacity <= maximumCapacity <= 1',
      );
    }

    const reservationQueueName = formatReservationId(reservationId);
    const reservationQueuePath = `${plan.path}.${reservationQueueName}`;
    let reservationQueue = this.#queuesByPath.get(reservationQueuePath);
    if (reservationQueue !== undefined && reservationQueue.parentPath !== plan.path) {
      throw new CapacitySchedulerQueueError(`Reservation queue belongs to a different plan: ${reservationQueueName}`);
    }
    const defaultQueueName = `${plan.name}-default`;
    const assignedCapacity = plan.children.reduce((total, child) => (
      child.path === reservationQueuePath || child.name === defaultQueueName ? total : total + child.capacity / 100
    ), capacity);
    if (assignedCapacity > 1 + capacityTolerance) {
      throw new CapacitySchedulerQueueError(`Reservation queue entitlements exceed plan capacity for ${plan.path}`);
    }

    if (reservationQueue === undefined) {
      reservationQueue = this.createQueue({
        name: reservationQueueName,
        path: reservationQueuePath,
        parentPath: plan.path,
        capacity: 0,
        capacityMode: 'percentage',
        configuredCapacity: 0,
        maximumCapacity: 100,
        absoluteCapacity: 0,
        absoluteMaximumCapacity: plan.absoluteMaximumCapacity,
        parentRunning: plan.running,
        aclSubmitApplications: plan.aclSubmitApplications,
        aclAdministerQueue: plan.aclAdministerQueue,
        accessibleNodeLabels: plan.accessibleNodeLabels,
        defaultNodeLabelExpression: plan.defaultNodeLabelExpression,
        minimumUserLimitPercent: plan.minimumUserLimitPercent,
        userLimitFactor: plan.userLimitFactor,
        autoCreateChildQueue: false,
        autoQueueCreationV2: false,
        autoQueueCreationMaxQueues: defaultAutoCreatedQueueMaximumChildren,
        maximumAutoCreatedQueueDepth: defaultAutoCreatedQueueMaximumDepth,
        isParent: false,
        autoCreated: true,
      });
      plan.children.push(reservationQueue);
      this.#queuesByPath.set(reservationQueuePath, reservationQueue);
      const byName = this.#queuesByName.get(reservationQueueName) ?? [];
      byName.push(reservationQueue);
      this.#queuesByName.set(reservationQueueName, byName);
      this.#dynamicQueueStates.set(reservationQueuePath, {
        mode: 'reservation',
        activeApplications: new Set(),
        autoRemovalEnabled: false,
        lastSubmittedAt: Date.now(),
      });
    }

    reservationQueue.capacity = capacity * 100;
    reservationQueue.maximumCapacity = maximumCapacity * 100;
    reservationQueue.absoluteCapacity = plan.absoluteCapacity * capacity;
    reservationQueue.absoluteMaximumCapacity = plan.absoluteMaximumCapacity * maximumCapacity;
    this.updateDefaultReservationQueueCapacity(plan);
    return reservationQueue;
  }

  getReservationQueues(planQueuePath: string): readonly CapacitySchedulerQueue[] {
    const plan = this.#queuesByPath.get(planQueuePath);
    if (plan === undefined || !plan.reservable) return [];
    return plan.children
      .filter((queue) => this.#dynamicQueueStates.get(queue.path)?.mode === 'reservation')
      .sort((left, right) => left.name.localeCompare(right.name));
  }

  setReservationQueueEntitlements(
    planQueuePath: string,
    entitlements: readonly CapacitySchedulerReservationEntitlement[],
    handleExpiredQueue: CapacitySchedulerExpiredReservationQueueHandler,
  ): void {
    const plan = this.#queuesByPath.get(planQueuePath);
    if (plan === undefined || !plan.reservable) {
      throw new CapacitySchedulerQueueError(`CapacityScheduler queue is not a reservation plan: ${planQueuePath}`);
    }
    const desired = new Map<string, CapacitySchedulerReservationEntitlement>();
    let totalCapacity = 0;
    for (const entitlement of entitlements) {
      const name = formatReservationId(entitlement.reservationId);
      if (desired.has(name)) {
        throw new CapacitySchedulerQueueError(`Duplicate reservation queue entitlement: ${name}`);
      }
      if (!Number.isFinite(entitlement.capacity) || entitlement.capacity < 0 || entitlement.capacity > 1
        || !Number.isFinite(entitlement.maximumCapacity)
        || entitlement.maximumCapacity < entitlement.capacity || entitlement.maximumCapacity > 1) {
        throw new CapacitySchedulerQueueError(
          'Reservation queue entitlements must satisfy 0 <= capacity <= maximumCapacity <= 1',
        );
      }
      totalCapacity += entitlement.capacity;
      desired.set(name, entitlement);
    }
    if (totalCapacity > 1 + capacityTolerance) {
      throw new CapacitySchedulerQueueError(`Reservation queue entitlements exceed plan capacity for ${plan.path}`);
    }

    const defaultQueue = plan.children.find((queue) => queue.name === `${plan.name}-default`);
    if (defaultQueue === undefined) {
      throw new CapacitySchedulerQueueError(`CapacityScheduler default reservation queue is unavailable for ${plan.path}`);
    }
    for (const queue of this.getReservationQueues(plan.path)) {
      queue.capacity = 0;
      queue.maximumCapacity = 0;
      queue.absoluteCapacity = 0;
      queue.absoluteMaximumCapacity = 0;
    }
    defaultQueue.capacity = 100;
    defaultQueue.absoluteCapacity = plan.absoluteCapacity;

    for (const queue of this.getReservationQueues(plan.path)) {
      if (desired.has(queue.name)) continue;
      const state = this.#dynamicQueueStates.get(queue.path);
      const applicationKeys = [...(state?.activeApplications ?? [])];
      if (applicationKeys.length > 0) {
        handleExpiredQueue(queue.path, defaultQueue.path, applicationKeys);
      }
      if ((state?.activeApplications.size ?? 0) > 0) {
        throw new CapacitySchedulerQueueError(
          'Applications remain in expired reservation queue: ' + queue.path,
        );
      }
      this.removeReservationQueue(plan.path, parseReservationId(queue.name));
    }
    for (const entitlement of desired.values()) {
      this.setReservationQueueEntitlement(
        plan.path,
        entitlement.reservationId,
        entitlement.capacity,
        entitlement.maximumCapacity,
      );
    }
  }

  removeReservationQueue(planQueuePath: string, reservationId: YarnReservationId): boolean {
    const plan = this.#queuesByPath.get(planQueuePath);
    if (plan === undefined || !plan.reservable) return false;
    const queuePath = `${plan.path}.${formatReservationId(reservationId)}`;
    const queue = this.#queuesByPath.get(queuePath);
    if (queue === undefined || queue.parentPath !== plan.path) return false;
    if ((this.#dynamicQueueStates.get(queuePath)?.activeApplications.size ?? 0) > 0) return false;

    const index = plan.children.indexOf(queue);
    if (index < 0) return false;
    plan.children.splice(index, 1);
    this.#queuesByPath.delete(queuePath);
    this.#dynamicQueueStates.delete(queuePath);
    const nameMatches = this.#queuesByName.get(queue.name) ?? [];
    const remainingMatches = nameMatches.filter((match) => match !== queue);
    if (remainingMatches.length === 0) this.#queuesByName.delete(queue.name);
    else this.#queuesByName.set(queue.name, remainingMatches);
    this.updateDefaultReservationQueueCapacity(plan);
    return true;
  }

  createAutoCreatedLeafQueue(
    queuePath: string,
    allowCreate: boolean,
    now = Date.now(),
  ): CapacitySchedulerQueue | undefined {
    const existing = this.#queuesByPath.get(queuePath);
    if (existing !== undefined) return existing;
    if (!allowCreate) return undefined;

    const separator = queuePath.lastIndexOf('.');
    if (separator < 0) return undefined;
    const parentPath = queuePath.slice(0, separator);
    const name = queuePath.slice(separator + 1);
    const parent = this.#queuesByPath.get(parentPath);
    const state = this.#dynamicQueueParents.get(parentPath);
    if (parent === undefined || state === undefined || !isValidQueueName(name)) return undefined;
    if (parent.children.length >= parent.autoQueueCreationMaxQueues) return undefined;

    const path = `${parent.path}.${name}`;
    const queue = this.createQueue({
      name,
      path,
      parentPath: parent.path,
      capacity: 0,
      capacityMode: 'percentage',
      configuredCapacity: 0,
      maximumCapacity: state.template.maximumCapacity,
      absoluteCapacity: 0,
      absoluteMaximumCapacity: parent.absoluteMaximumCapacity * state.template.maximumCapacity / 100,
      parentRunning: parent.running,
      aclSubmitApplications: state.template.aclSubmitApplications,
      aclAdministerQueue: state.template.aclAdministerQueue,
      accessibleNodeLabels: parent.accessibleNodeLabels,
      defaultNodeLabelExpression: parent.defaultNodeLabelExpression,
      minimumUserLimitPercent: state.template.minimumUserLimitPercent,
      userLimitFactor: state.template.userLimitFactor,
      autoCreateChildQueue: false,
      autoQueueCreationV2: false,
      autoQueueCreationMaxQueues: defaultAutoCreatedQueueMaximumChildren,
      maximumAutoCreatedQueueDepth: defaultAutoCreatedQueueMaximumDepth,
      isParent: false,
      autoCreated: true,
    });
    parent.children.push(queue);
    this.#queuesByPath.set(path, queue);
    const byName = this.#queuesByName.get(name) ?? [];
    byName.push(queue);
    this.#queuesByName.set(name, byName);
    this.#dynamicQueueStates.set(path, {
      mode: 'legacy',
      activeApplications: new Set(),
      autoRemovalEnabled: false,
      lastSubmittedAt: now,
    });
    return queue;
  }

  createAutoCreatedQueuePath(
    queuePath: string,
    allowCreate: boolean,
    now = Date.now(),
    asParent = false,
  ): CapacitySchedulerQueue | undefined {
    const existing = this.#queuesByPath.get(queuePath);
    if (existing !== undefined) return existing;
    if (!allowCreate) return undefined;

    const parts = queuePath.split('.');
    if (parts.length < 2 || parts[0] !== rootPath || parts.some((part) => !isValidQueueName(part))) {
      return undefined;
    }

    let firstMissingIndex = 1;
    let parent = this.#queuesByPath.get(rootPath);
    for (let count = parts.length - 1; count > 0; count--) {
      const candidate = this.#queuesByPath.get(parts.slice(0, count).join('.'));
      if (candidate !== undefined) {
        parent = candidate;
        firstMissingIndex = count;
        break;
      }
    }
    if (parent === undefined || !parent.isParent) return undefined;

    const parentMode = this.#dynamicQueueStates.get(parent.path)?.mode;
    let staticParent = parent;
    while (this.#dynamicQueueStates.get(staticParent.path)?.mode === 'flexible') {
      if (staticParent.parentPath === undefined) return undefined;
      const ancestor = this.#queuesByPath.get(staticParent.parentPath);
      if (ancestor === undefined) return undefined;
      staticParent = ancestor;
    }
    if (parentMode !== 'flexible' && !staticParent.autoQueueCreationV2) return undefined;

    const maximumDepth = readMaximumAutoCreatedQueueDepth(this.#configuration, staticParent.path);
    if (parts.length - staticParent.path.split('.').length > maximumDepth) return undefined;

    const planned: Array<{
      readonly path: string;
      readonly parentPath: string;
      readonly isLeaf: boolean;
      readonly template: FlexibleQueueTemplate;
    }> = [];
    let planningParent = parent;
    for (let index = firstMissingIndex; index < parts.length; index++) {
      if (!planningParent.isParent
        || !isFlexibleAutoCreationEnabled(planningParent, this.#dynamicQueueStates)) return undefined;
      const isLeaf = index === parts.length - 1 && !asParent;
      if (planningParent.children.length >= planningParent.autoQueueCreationMaxQueues) return undefined;
      if (planningParent.children.some((child) => child.capacityMode !== 'weight')) return undefined;
      const path = parts.slice(0, index + 1).join('.');
      const template = this.readFlexibleQueueTemplate(
        planningParent.path,
        path,
        isLeaf,
        planningParent.maximumAutoCreatedQueueDepth,
        planningParent.aclSubmitApplications,
        planningParent.aclAdministerQueue,
      );
      if (template.capacity.mode !== 'weight') return undefined;
      const totalWeight = planningParent.children.reduce(
        (total, child) => total + child.configuredCapacity,
        template.capacity.value,
      );
      if (!Number.isFinite(totalWeight) || totalWeight <= 0
        || template.maximumCapacity + capacityTolerance < template.capacity.value / totalWeight * 100) {
        return undefined;
      }
      planned.push({ path, parentPath: planningParent.path, isLeaf, template });
      planningParent = {
        ...planningParent,
        path,
        parentPath: planningParent.path,
        capacityMode: 'weight',
        configuredCapacity: template.capacity.value,
        autoQueueCreationMaxQueues: template.maximumChildren,
        maximumAutoCreatedQueueDepth: template.maximumDepth,
        aclSubmitApplications: template.aclSubmitApplications,
        aclAdministerQueue: template.aclAdministerQueue,
        accessibleNodeLabels: planningParent.accessibleNodeLabels,
        defaultNodeLabelExpression: planningParent.defaultNodeLabelExpression,
        autoQueueCreationV2: !isLeaf,
        isParent: !isLeaf,
        autoCreated: true,
        children: [],
      };
    }

    let created: CapacitySchedulerQueue | undefined;
    for (const item of planned) {
      const isLeaf = item.isLeaf;
      const actualParent = this.#queuesByPath.get(item.parentPath);
      if (actualParent === undefined) return undefined;
      const template = item.template;
      if (actualParent.children.some((child) => child.capacityMode !== 'weight')) return undefined;

      const name = item.path.slice(item.path.lastIndexOf('.') + 1);
      const queue = this.createQueue({
        name,
        path: item.path,
        parentPath: actualParent.path,
        capacity: 0,
        capacityMode: 'weight',
        configuredCapacity: template.capacity.value,
        maximumCapacity: template.maximumCapacity,
        absoluteCapacity: 0,
        absoluteMaximumCapacity: actualParent.absoluteMaximumCapacity * template.maximumCapacity / 100,
        parentRunning: actualParent.running,
        aclSubmitApplications: template.aclSubmitApplications,
        aclAdministerQueue: template.aclAdministerQueue,
        accessibleNodeLabels: actualParent.accessibleNodeLabels,
        defaultNodeLabelExpression: actualParent.defaultNodeLabelExpression,
        minimumUserLimitPercent: template.minimumUserLimitPercent,
        userLimitFactor: template.userLimitFactor,
        autoCreateChildQueue: false,
        autoQueueCreationV2: !isLeaf,
        autoQueueCreationMaxQueues: template.maximumChildren,
        maximumAutoCreatedQueueDepth: template.maximumDepth,
        isParent: !isLeaf,
        autoCreated: true,
      });
      actualParent.children.push(queue);
      this.#queuesByPath.set(queue.path, queue);
      const byName = this.#queuesByName.get(name) ?? [];
      byName.push(queue);
      this.#queuesByName.set(name, byName);
      this.#dynamicQueueStates.set(queue.path, {
        mode: 'flexible',
        activeApplications: new Set(),
        autoRemovalEnabled: template.autoRemovalEnabled,
        lastSubmittedAt: now,
      });
      const parentState = this.#dynamicQueueStates.get(actualParent.path);
      if (parentState?.mode === 'flexible') parentState.lastSubmittedAt = now;
      this.recalculateQueueCapacities(actualParent);
      created = queue;
    }

    return created;
  }

  registerApplication(queuePath: string, applicationKey: string, submitTime: bigint): void {
    const queue = this.#queuesByPath.get(queuePath);
    if (queue?.autoCreated !== true) return;
    const state = this.#dynamicQueueStates.get(queuePath);
    if (state !== undefined) {
      state.activeApplications.add(applicationKey);
      state.lastSubmittedAt = Number(submitTime);
      this.#dynamicApplicationQueues.set(applicationKey, queuePath);
    }
    if (queue.parentPath === undefined) return;
    const parentState = this.#dynamicQueueParents.get(queue.parentPath);
    if (parentState === undefined) return;

    parentState.applications.set(applicationKey, { queuePath, submitTime });
    this.#dynamicApplicationParents.set(applicationKey, queue.parentPath);
    this.updateDynamicQueueCapacities(parentState);
  }

  unregisterApplication(applicationKey: string): void {
    const dynamicQueuePath = this.#dynamicApplicationQueues.get(applicationKey);
    if (dynamicQueuePath !== undefined) {
      this.#dynamicApplicationQueues.delete(applicationKey);
      this.#dynamicQueueStates.get(dynamicQueuePath)?.activeApplications.delete(applicationKey);
    }
    const parentPath = this.#dynamicApplicationParents.get(applicationKey);
    if (parentPath === undefined) return;
    this.#dynamicApplicationParents.delete(applicationKey);
    const parentState = this.#dynamicQueueParents.get(parentPath);
    if (parentState === undefined) return;
    parentState.applications.delete(applicationKey);
    this.updateDynamicQueueCapacities(parentState);
  }

  removeExpiredDynamicQueues(now = Date.now()): void {
    const expirationSeconds = this.#configuration.getLong(
      `${propertyPrefix}auto-queue-creation-v2.queue-expiration-time`,
      BigInt(defaultAutoCreatedQueueExpirationSeconds),
    );
    if (expirationSeconds < 0n) return;
    const expirationMs = Number(expirationSeconds * 1000n);
    const candidates = [...this.#dynamicQueueStates.entries()]
      .filter(([, state]) => state.mode === 'flexible')
      .sort((left, right) => pathDepth(right[0]) - pathDepth(left[0]));

    for (const [queuePath, state] of candidates) {
      const queue = this.#queuesByPath.get(queuePath);
      if (queue === undefined || !state.autoRemovalEnabled || queue.children.length > 0
        || state.activeApplications.size > 0 || now - state.lastSubmittedAt <= expirationMs) {
        continue;
      }
      this.removeDynamicQueue(queue);
    }
  }

  getConfiguredQueue(queueName: string): CapacitySchedulerQueue | undefined {
    const submittedName = queueName.trim();
    const exactPath = this.#queuesByPath.get(submittedName);
    const matches = exactPath === undefined
      ? this.#queuesByName.get(submittedName) ?? []
      : [exactPath];
    return matches.length === 1 ? matches[0] : undefined;
  }

  getRootQueue(): CapacitySchedulerQueue {
    return this.#root;
  }

  getQueuePropertyKey(queue: CapacitySchedulerQueue, property: string): string {
    const direct = propertyPrefix + queue.path + '.' + property;
    if (this.#configuration.get(direct) !== undefined || !queue.autoCreated || queue.parentPath === undefined) return direct;
    const parent = this.#queuesByPath.get(queue.parentPath);
    if (parent === undefined) return direct;
    const mode = this.#dynamicQueueStates.get(queue.path)?.mode;
    const templates = mode === 'legacy' ? [propertyPrefix + parent.path + '.leaf-queue-template.' + property]
      : mode === 'flexible' ? [
        ...getTemplateQueuePaths(parent.path, parent.maximumAutoCreatedQueueDepth).map((path) =>
          propertyPrefix + path + '.auto-queue-creation-v2.' + (queue.isParent ? 'parent' : 'leaf') + '-template.' + property),
        ...getTemplateQueuePaths(parent.path, parent.maximumAutoCreatedQueueDepth).map((path) =>
          propertyPrefix + path + '.auto-queue-creation-v2.template.' + property),
      ] : [];
    return templates.find((key) => this.#configuration.get(key) !== undefined) ?? direct;
  }

  getApplicationLifetimeLimits(queuePath: string): { readonly maximum: bigint; readonly defaultLifetime: bigint } {
    const ancestors = this.ancestors(queuePath).reverse();
    let maximum = -1n, defaultLifetime = -1n, defaultSpecified = false;
    for (const [index, queue] of ancestors.entries()) {
      const configuredMaximum = this.#configuration.getLong(this.getQueuePropertyKey(queue, 'maximum-application-lifetime'), -1n);
      const configuredDefault = this.#configuration.getLong(this.getQueuePropertyKey(queue, 'default-application-lifetime'), -1n);
      if (index === 0) {
        maximum = configuredMaximum;
        defaultLifetime = configuredDefault;
        defaultSpecified = configuredDefault >= 0n;
        continue;
      }
      if (configuredMaximum >= 0n) maximum = configuredMaximum;
      const specifiedHere = configuredDefault >= 0n;
      defaultLifetime = specifiedHere ? configuredDefault
        : defaultSpecified ? (defaultLifetime < maximum ? defaultLifetime : maximum) : maximum;
      if (maximum > 0n && defaultLifetime > maximum) {
        throw new ConfigurationError('Default application lifetime exceeds the maximum for ' + queue.path);
      }
      if (defaultLifetime <= 0n) defaultLifetime = maximum;
      defaultSpecified ||= specifiedHere;
    }
    return { maximum, defaultLifetime };
  }

  getQueueCreationMethod(queue: CapacitySchedulerQueue): 'static' | 'dynamicLegacy' | 'dynamicFlexible' {
    const mode = this.#dynamicQueueStates.get(queue.path)?.mode;
    if (mode === 'legacy') return 'dynamicLegacy';
    if (mode === 'flexible') return 'dynamicFlexible';
    return 'static';
  }

  getPartitionCapacities(queue: CapacitySchedulerQueue, partition: string): {
    readonly capacity: number; readonly maximumCapacity: number;
    readonly absoluteCapacity: number; readonly absoluteMaximumCapacity: number;
    readonly weight: number; readonly normalizedWeight: number;
  } {
    if (partition.length === 0 || queue.path === rootPath) {
      return {
        capacity: queue.capacity, maximumCapacity: queue.maximumCapacity,
        absoluteCapacity: queue.absoluteCapacity, absoluteMaximumCapacity: queue.absoluteMaximumCapacity,
        weight: queue.capacityMode === 'weight' ? queue.configuredCapacity : -1,
        normalizedWeight: queue.capacityMode === 'weight' ? queue.capacity / 100 : 0,
      };
    }
    const absolute = this.getNodeLabelPartitionCapacity(queue.path, partition);
    const prefix = propertyPrefix + queue.path + '.accessible-node-labels.' + partition + '.';
    const maximum = readCapacity(this.#configuration, prefix + 'maximum-capacity', 100, true);
    return {
      capacity: readCapacity(this.#configuration, prefix + 'capacity', 0),
      maximumCapacity: maximum === -1 ? 100 : maximum,
      ...absolute, weight: -1, normalizedWeight: 0,
    };
  }

  getReservableQueues(): readonly CapacitySchedulerQueue[] {
    return [...this.#queuesByPath.values()].filter((queue) => queue.reservable);
  }

  isAccessAllowed(
    queuePath: string,
    access: 'submit' | 'administer',
    user: string,
    groups: readonly string[],
    realUser?: string,
  ): boolean {
    if (!this.#configuration.getBoolean('yarn.acl.enable', false)) return true;
    const aclProperty = access === 'submit' ? 'aclSubmitApplications' : 'aclAdministerQueue';
    return this.ancestors(queuePath).some((queue) => aclAllows(queue[aclProperty], user, groups, realUser));
  }

  refreshClusterMaxPriority(configuration: YarnConfiguration = this.#configuration.reloaded()): void {
    this.#maximumApplicationPriority = readMaximumApplicationPriority(configuration);
  }

  resolveApplicationPriority(
    queuePath: string, requested: number | undefined, user: string, groups: readonly string[], realUser?: string,
  ): number | undefined {
    const maximum = this.#maximumApplicationPriority;
    if (requested !== undefined && (!Number.isInteger(requested) || requested < -0x80000000 || requested > 0x7fffffff)) {
      throw new CapacitySchedulerQueueError('Invalid application priority');
    }
    const prefix = propertyPrefix + queuePath + '.';
    const queueDefault = this.#configuration.getInt(prefix + 'default-application-priority', 0);
    const configured = this.#configuration.getTrimmed(prefix + 'acl_application_max_priority', '*');
    const rules = this.#configuration.getBoolean('yarn.acl.enable', false)
      ? parseApplicationPriorityAcls(configured, maximum) : [];
    const matching = rules.filter((rule) => aclAllows(rule.acl, user, groups, realUser));
    const defaultRule = matching.at(-1);
    const priority = Math.min(requested ?? defaultRule?.defaultPriority ?? queueDefault, maximum);
    if (rules.length > 0 && !matching.some((rule) => priority <= rule.maximum)) return undefined;
    return priority;
  }

  isReservationAccessAllowed(
    queuePath: string,
    access: CapacitySchedulerReservationAcl,
    user: string,
    groups: readonly string[],
    realUser?: string,
  ): boolean {
    if (!this.#configuration.getBoolean('yarn.acl.enable', false)
      || !this.#configuration.getBoolean('yarn.acl.reservation-enable', false)) {
      return true;
    }
    const queue = this.#queuesByPath.get(queuePath);
    if (queue === undefined || !queue.reservable) return false;
    const acl = this.#configuration.get(
      propertyPrefix + queuePath + '.acl_' + access + '_reservations',
      '*',
    );
    return aclAllows(acl, user, groups, realUser);
  }

  ancestors(queuePath: string): CapacitySchedulerQueue[] {
    const ancestors: CapacitySchedulerQueue[] = [];
    let queue = this.#queuesByPath.get(queuePath);
    while (queue !== undefined) {
      ancestors.push(queue);
      queue = queue.parentPath === undefined ? undefined : this.#queuesByPath.get(queue.parentPath);
    }
    return ancestors;
  }

  getMaximumCapacityMemory(queuePath: string, clusterMemory: bigint): bigint {
    const queue = this.#queuesByPath.get(queuePath);
    return queue === undefined
      ? 0n
      : multiplyAndRoundDown(clusterMemory, queue.absoluteMaximumCapacity);
  }

  getMaximumAllocationMemory(
    queuePath: string,
    clusterMaximumAllocation: bigint,
    minimumAllocation: bigint,
  ): bigint {
    const queue = this.#queuesByPath.get(queuePath);
    if (queue === undefined) return clusterMaximumAllocation;
    for (const ancestor of this.ancestors(queuePath)) {
      const key = `${propertyPrefix}${ancestor.path}.maximum-allocation-mb`;
      if (this.#configuration.get(key) === undefined) continue;
      const maximumAllocation = BigInt(this.#configuration.getInt(key, Number(clusterMaximumAllocation)));
      if (maximumAllocation <= 0n || maximumAllocation < minimumAllocation
        || maximumAllocation > clusterMaximumAllocation) {
        throw new ConfigurationError(
          `CapacityScheduler maximum allocation for ${ancestor.path} must be between `
            + `${minimumAllocation} and ${clusterMaximumAllocation} MB`,
        );
      }
      return maximumAllocation;
    }
    return clusterMaximumAllocation;
  }

  getMaximumCapacityMemoryForNodeLabel(
    queuePath: string,
    clusterMemory: bigint,
    nodeLabel: string,
    ignorePartitionExclusivity = false,
  ): bigint {
    if (ignorePartitionExclusivity && nodeLabel.length > 0) return clusterMemory;
    if (nodeLabel.length === 0) return this.getMaximumCapacityMemory(queuePath, clusterMemory);
    return multiplyAndRoundDown(
      clusterMemory,
      this.getNodeLabelPartitionCapacity(queuePath, nodeLabel).absoluteMaximumCapacity,
    );
  }

  getMaximumCapacityResourceForNodeLabel(
    queuePath: string,
    clusterResources: YarnResource,
    minimumAllocation: YarnResource,
    nodeLabel: string,
    ignorePartitionExclusivity = false,
  ): YarnResource {
    const queue = this.#queuesByPath.get(queuePath);
    if (queue === undefined) return { memory: 0n, virtualCores: 0 };
    const maximumCapacity = ignorePartitionExclusivity && nodeLabel.length > 0
      ? 1
      : nodeLabel.length === 0
      ? queue.absoluteMaximumCapacity
      : this.getNodeLabelPartitionCapacity(queuePath, nodeLabel).absoluteMaximumCapacity;
    return this.#resourceCalculator.multiplyAndNormalizeDown(
      clusterResources,
      maximumCapacity,
      minimumAllocation,
    );
  }

  getAbsoluteCapacity(queuePath: string, nodeLabel = ''): number {
    const queue = this.#queuesByPath.get(queuePath);
    if (queue === undefined) return 0;
    return nodeLabel.length === 0
      ? queue.absoluteCapacity
      : this.getNodeLabelPartitionCapacity(queuePath, nodeLabel).absoluteCapacity;
  }

  isNodeLabelAccessible(queuePath: string, nodeLabel: string): boolean {
    if (nodeLabel.length === 0) return true;
    const queue = this.#queuesByPath.get(queuePath);
    return queue !== undefined
      && (queue.accessibleNodeLabels.includes('*') || queue.accessibleNodeLabels.includes(nodeLabel));
  }

  isNodeLabelUsedByQueue(nodeLabel: string): boolean {
    return [...this.#queuesByPath.values()].some((queue) => queue.path !== rootPath
      && (queue.accessibleNodeLabels.includes(nodeLabel)
        || queue.defaultNodeLabelExpression.split(/\s*(?:&&|\|\|)\s*/u).includes(nodeLabel)));
  }

  compareForScheduling(
    leftPath: string,
    rightPath: string,
    getUsedMemory: (queuePath: string) => bigint,
    nodeLabel = '',
  ): number {
    if (leftPath === rightPath) return 0;
    const leftParts = leftPath.split('.');
    const rightParts = rightPath.split('.');
    let commonLength = 0;
    while (commonLength < leftParts.length && commonLength < rightParts.length
      && leftParts[commonLength] === rightParts[commonLength]) {
      commonLength++;
    }

    const leftQueue = this.#queuesByPath.get(leftParts.slice(0, commonLength + 1).join('.'));
    const rightQueue = this.#queuesByPath.get(rightParts.slice(0, commonLength + 1).join('.'));
    if (leftQueue === undefined || rightQueue === undefined) return 0;
    const leftUsed = getUsedMemory(leftQueue.path);
    const rightUsed = getUsedMemory(rightQueue.path);
    const leftAbsoluteCapacity = this.getAbsoluteCapacity(leftQueue.path, nodeLabel);
    const rightAbsoluteCapacity = this.getAbsoluteCapacity(rightQueue.path, nodeLabel);
    const leftCapacity = scaledCapacity(leftAbsoluteCapacity);
    const rightCapacity = scaledCapacity(rightAbsoluteCapacity);

    if (leftCapacity === 0n || rightCapacity === 0n) {
      if (leftCapacity !== rightCapacity) return leftCapacity === 0n ? 1 : -1;
      if (leftUsed !== rightUsed) return leftUsed < rightUsed ? -1 : 1;
    } else {
      const leftRelativeUse = leftUsed * rightCapacity;
      const rightRelativeUse = rightUsed * leftCapacity;
      if (leftRelativeUse !== rightRelativeUse) return leftRelativeUse < rightRelativeUse ? -1 : 1;
    }
    if (leftAbsoluteCapacity !== rightAbsoluteCapacity) {
      return leftAbsoluteCapacity > rightAbsoluteCapacity ? -1 : 1;
    }
    return 0;
  }

  compareForSchedulingResources(
    leftPath: string,
    rightPath: string,
    getUsedResources: (queuePath: string) => YarnResource,
    clusterResources: YarnResource,
    minimumAllocation: YarnResource,
    nodeLabel = '',
  ): number {
    if (leftPath === rightPath) return 0;
    const leftParts = leftPath.split('.');
    const rightParts = rightPath.split('.');
    let commonLength = 0;
    while (commonLength < leftParts.length && commonLength < rightParts.length
      && leftParts[commonLength] === rightParts[commonLength]) {
      commonLength++;
    }
    const leftQueue = this.#queuesByPath.get(leftParts.slice(0, commonLength + 1).join('.'));
    const rightQueue = this.#queuesByPath.get(rightParts.slice(0, commonLength + 1).join('.'));
    if (leftQueue === undefined || rightQueue === undefined) return 0;
    const leftAbsoluteCapacity = this.getAbsoluteCapacity(leftQueue.path, nodeLabel);
    const rightAbsoluteCapacity = this.getAbsoluteCapacity(rightQueue.path, nodeLabel);
    const leftCapacity = this.#resourceCalculator.multiplyAndNormalizeUp(
      clusterResources,
      leftAbsoluteCapacity,
      minimumAllocation,
    );
    const rightCapacity = this.#resourceCalculator.multiplyAndNormalizeUp(
      clusterResources,
      rightAbsoluteCapacity,
      minimumAllocation,
    );
    const leftRelativeUse = this.#resourceCalculator.ratio(getUsedResources(leftQueue.path), leftCapacity);
    const rightRelativeUse = this.#resourceCalculator.ratio(getUsedResources(rightQueue.path), rightCapacity);
    if (leftRelativeUse !== rightRelativeUse) return leftRelativeUse < rightRelativeUse ? -1 : 1;
    if (leftAbsoluteCapacity !== rightAbsoluteCapacity) {
      return leftAbsoluteCapacity > rightAbsoluteCapacity ? -1 : 1;
    }
    return 0;
  }

  getUserLimitMemory(
    queue: CapacitySchedulerQueue,
    clusterMemory: bigint,
    queueUsedMemory: bigint,
    activeUserCount: number,
    minimumAllocationMemory: bigint,
    nodeLabel = '',
    ignorePartitionExclusivity = false,
  ): bigint {
    const absoluteCapacity = this.getAbsoluteCapacity(queue.path, nodeLabel);
    const absoluteMaximumCapacity = ignorePartitionExclusivity && nodeLabel.length > 0
      ? 100
      : nodeLabel.length === 0
      ? queue.absoluteMaximumCapacity
      : this.getNodeLabelPartitionCapacity(queue.path, nodeLabel).absoluteMaximumCapacity;
    if (queue.minimumUserLimitPercent === -1) {
      return multiplyAndRoundDown(clusterMemory, absoluteMaximumCapacity);
    }
    const guaranteedCapacity = maxBigInt(
      multiplyAndRoundUp(clusterMemory, absoluteCapacity, minimumAllocationMemory),
      minimumAllocationMemory,
    );
    const currentCapacity = queueUsedMemory < guaranteedCapacity
      ? guaranteedCapacity
      : queueUsedMemory + minimumAllocationMemory;
    const resourcesUsed = queueUsedMemory + minimumAllocationMemory;
    const userCount = BigInt(Math.max(1, activeUserCount));
    const perUserCapacity = divideAndRoundUp(resourcesUsed, userCount);
    const configuredMinimum = multiplyAndRoundDown(
      currentCapacity,
      queue.minimumUserLimitPercent / 100,
    );
    let userLimit = maxBigInt(perUserCapacity, configuredMinimum);
    const maximumUserCapacity = ignorePartitionExclusivity && nodeLabel.length > 0
      ? clusterMemory
      : queue.userLimitFactor === -1 || absoluteCapacity === 0
      ? multiplyAndRoundDown(clusterMemory, absoluteMaximumCapacity)
      : multiplyAndRoundDown(guaranteedCapacity, queue.userLimitFactor);
    userLimit = roundUpResource(minBigInt(userLimit, maximumUserCapacity), minimumAllocationMemory);
    return userLimit;
  }

  getUserLimitResource(
    queue: CapacitySchedulerQueue,
    clusterResources: YarnResource,
    queueUsedResources: YarnResource,
    activeUserCount: number,
    minimumAllocation: YarnResource,
    nodeLabel = '',
    ignorePartitionExclusivity = false,
  ): YarnResource {
    const absoluteCapacity = this.getAbsoluteCapacity(queue.path, nodeLabel);
    const absoluteMaximumCapacity = ignorePartitionExclusivity && nodeLabel.length > 0
      ? 1
      : nodeLabel.length === 0
      ? queue.absoluteMaximumCapacity
      : this.getNodeLabelPartitionCapacity(queue.path, nodeLabel).absoluteMaximumCapacity;
    if (queue.minimumUserLimitPercent === -1) {
      return this.#resourceCalculator.multiplyAndNormalizeDown(
        clusterResources,
        absoluteMaximumCapacity,
        minimumAllocation,
      );
    }

    const minimumGuaranteed = this.#resourceCalculator.multiplyAndNormalizeUp(
      clusterResources,
      absoluteCapacity,
      minimumAllocation,
    );
    const guaranteedCapacity = this.#resourceCalculator.compare(
      clusterResources,
      minimumGuaranteed,
      minimumAllocation,
      false,
    ) >= 0 ? minimumGuaranteed : minimumAllocation;
    const currentCapacity = this.#resourceCalculator.compare(
      clusterResources,
      queueUsedResources,
      guaranteedCapacity,
      false,
    ) < 0
      ? guaranteedCapacity
      : addYarnResources(queueUsedResources, minimumAllocation);
    const resourcesUsed = addYarnResources(queueUsedResources, minimumAllocation);
    const perUserCapacity = this.#resourceCalculator.divideAndCeil(
      resourcesUsed,
      Math.max(1, activeUserCount),
    );
    const configuredMinimum = this.#resourceCalculator.multiplyAndNormalizeDown(
      currentCapacity,
      queue.minimumUserLimitPercent / 100,
      minimumAllocation,
    );
    const userLimit = this.#resourceCalculator.compare(
      clusterResources,
      perUserCapacity,
      configuredMinimum,
      false,
    ) >= 0 ? perUserCapacity : configuredMinimum;
    const maximumUserCapacity = ignorePartitionExclusivity && nodeLabel.length > 0
      ? clusterResources
      : queue.userLimitFactor === -1 || absoluteCapacity === 0
      ? this.#resourceCalculator.multiplyAndNormalizeDown(
        clusterResources,
        absoluteMaximumCapacity,
        minimumAllocation,
      )
      : this.#resourceCalculator.multiplyAndNormalizeDown(
        guaranteedCapacity,
        queue.userLimitFactor,
        minimumAllocation,
      );
    const boundedUserLimit = this.#resourceCalculator.compare(
      clusterResources,
      userLimit,
      maximumUserCapacity,
      false,
    ) <= 0 ? userLimit : maximumUserCapacity;
    return this.#resourceCalculator.roundUp(boundedUserLimit, minimumAllocation);
  }

  private getNodeLabelPartitionCapacity(
    queuePath: string,
    nodeLabel: string,
  ): { readonly absoluteCapacity: number; readonly absoluteMaximumCapacity: number } {
    const ancestors = this.ancestors(queuePath).reverse();
    if (ancestors.length === 0) return { absoluteCapacity: 0, absoluteMaximumCapacity: 0 };
    let absoluteCapacity = 1;
    let absoluteMaximumCapacity = 1;
    for (const queue of ancestors) {
      if (queue.path === rootPath) continue;
      if (!queue.accessibleNodeLabels.includes('*') && !queue.accessibleNodeLabels.includes(nodeLabel)) {
        return { absoluteCapacity: 0, absoluteMaximumCapacity: 0 };
      }
      const capacityKey = `${propertyPrefix}${queue.path}.accessible-node-labels.${nodeLabel}.capacity`;
      const maximumKey = `${propertyPrefix}${queue.path}.accessible-node-labels.${nodeLabel}.maximum-capacity`;
      const capacity = readCapacity(this.#configuration, capacityKey, 0);
      const configuredMaximumCapacity = readCapacity(this.#configuration, maximumKey, 100, true);
      const maximumCapacity = configuredMaximumCapacity === -1 ? 100 : configuredMaximumCapacity;
      if (maximumCapacity + capacityTolerance < capacity) {
        throw new ConfigurationError(`CapacityScheduler maximum capacity for ${queue.path} on ${nodeLabel} is lower than its capacity`);
      }
      absoluteCapacity *= capacity / 100;
      absoluteMaximumCapacity *= maximumCapacity / 100;
    }
    return { absoluteCapacity, absoluteMaximumCapacity };
  }

  private buildChildren(parent: CapacitySchedulerQueue, configuredNames: readonly string[]): void {
    if (parent.reservable) {
      if (configuredNames.length > 0 || parent.autoCreateChildQueue || parent.autoQueueCreationV2) {
        throw new ConfigurationError(`Reservable CapacityScheduler queue ${parent.path} cannot have configured child queues`);
      }
      this.createDefaultReservationQueue(parent);
      return;
    }
    const names = configuredNames.length === 0 && parent.path === rootPath
      ? ['default']
      : [...configuredNames];
    const seenNames = new Set<string>();
    for (const name of names) {
      if (!isValidQueueName(name)) {
        throw new ConfigurationError(`Invalid CapacityScheduler queue name under ${parent.path}: ${name}`);
      }
      if (seenNames.has(name)) {
        throw new ConfigurationError(`Duplicate CapacityScheduler queue under ${parent.path}: ${name}`);
      }
      seenNames.add(name);
      const path = `${parent.path}.${name}`;
      const childQueueNames = this.#configuration.getTrimmedStrings(`${propertyPrefix}${path}.queues`);
      const defaultCapacity = parent.path === rootPath && names.length === 1 && name === 'default' ? 100 : 0;
      const capacityConfiguration = readCapacityConfiguration(
        this.#configuration,
        `${propertyPrefix}${path}.capacity`,
        defaultCapacity,
      );
      const configuredMaximumCapacity = readCapacity(
        this.#configuration,
        `${propertyPrefix}${path}.maximum-capacity`,
        100,
        true,
      );
      const maximumCapacity = configuredMaximumCapacity === -1 ? 100 : configuredMaximumCapacity;
      if (capacityConfiguration.mode === 'percentage' && maximumCapacity < capacityConfiguration.value) {
        throw new ConfigurationError(
          `CapacityScheduler maximum capacity for ${path} is lower than its configured capacity`,
        );
      }
      const stateName = this.#configuration.getTrimmed(`${propertyPrefix}${path}.state`, 'RUNNING');
      if (stateName !== 'RUNNING' && stateName !== 'STOPPED') {
        throw new ConfigurationError(`Invalid CapacityScheduler queue state for ${path}: ${stateName}`);
      }
      const minimumUserLimitPercent = readUserLimitPercent(
        this.#configuration,
        `${propertyPrefix}${path}.minimum-user-limit-percent`,
      );
      const userLimitFactor = readUserLimitFactor(this.#configuration, path);
      const reservable = this.#configuration.getBoolean(`${propertyPrefix}${path}.reservable`, false);
      const aclSubmitApplications = this.#configuration.get(`${propertyPrefix}${path}.acl_submit_applications`)
        ?? parent.aclSubmitApplications;
      const aclAdministerQueue = this.#configuration.get(`${propertyPrefix}${path}.acl_administer_queue`)
        ?? parent.aclAdministerQueue;
      const accessibleNodeLabels = readAccessibleNodeLabels(
        this.#configuration,
        `${propertyPrefix}${path}.accessible-node-labels`,
        parent.accessibleNodeLabels,
      );
      if (!accessibleNodeLabelsAreSubset(accessibleNodeLabels, parent.accessibleNodeLabels)) {
        throw new ConfigurationError(
          `CapacityScheduler queue ${path} cannot access node labels outside its parent ${parent.path}`,
        );
      }
      const defaultNodeLabelExpression = readDefaultNodeLabelExpression(
        this.#configuration,
        `${propertyPrefix}${path}.default-node-label-expression`,
        accessibleNodeLabels,
        parent,
      );
      const autoCreateChildQueue = this.#configuration.getBoolean(
        `${propertyPrefix}${path}.auto-create-child-queue.enabled`,
        false,
      );
      const flexibleQueueCreation = this.#configuration.getBoolean(
        `${propertyPrefix}${path}.auto-queue-creation-v2.enabled`,
        false,
      );
      if (autoCreateChildQueue && childQueueNames.length > 0) {
        throw new ConfigurationError(
          `CapacityScheduler auto-created leaf queue parent ${path} cannot have configured child queues`,
        );
      }
      const dynamicQueueTemplate = autoCreateChildQueue
        ? this.readDynamicQueueTemplate(path, aclSubmitApplications, aclAdministerQueue)
        : undefined;
      const queue = this.createQueue({
        name,
        path,
        parentPath: parent.path,
        capacity: capacityConfiguration.mode === 'percentage' ? capacityConfiguration.value : 0,
        capacityMode: capacityConfiguration.mode,
        configuredCapacity: capacityConfiguration.value,
        maximumCapacity,
        absoluteCapacity: parent.absoluteCapacity
          * (capacityConfiguration.mode === 'percentage' ? capacityConfiguration.value : 0) / 100,
        absoluteMaximumCapacity: parent.absoluteMaximumCapacity * maximumCapacity / 100,
        parentRunning: parent.running && stateName === 'RUNNING',
        aclSubmitApplications,
        aclAdministerQueue,
        accessibleNodeLabels,
        defaultNodeLabelExpression,
        state: stateName,
        minimumUserLimitPercent,
        userLimitFactor,
        reservable,
        autoCreateChildQueue,
        autoQueueCreationV2: flexibleQueueCreation,
        autoQueueCreationMaxQueues: readAutoCreatedQueueMaximumChildren(
          this.#configuration,
          path,
          flexibleQueueCreation,
        ),
        maximumAutoCreatedQueueDepth: readMaximumAutoCreatedQueueDepth(this.#configuration, path),
        isParent: reservable || childQueueNames.length > 0 || autoCreateChildQueue || flexibleQueueCreation,
        autoCreated: false,
      });
      parent.children.push(queue);
      this.#queuesByPath.set(path, queue);
      const byName = this.#queuesByName.get(name) ?? [];
      byName.push(queue);
      this.#queuesByName.set(name, byName);
      if (dynamicQueueTemplate !== undefined) {
        this.#dynamicQueueParents.set(path, {
          queue,
          template: dynamicQueueTemplate,
          applications: new Map(),
        });
      }
      this.buildChildren(queue, childQueueNames);
    }

    if (parent.children.length > 0) this.validateSiblingCapacities(parent);
  }

  private createQueue(input: {
    readonly name: string;
    readonly path: string;
    readonly parentPath: string | undefined;
    readonly capacity: number;
    readonly capacityMode: CapacityMode;
    readonly configuredCapacity: number;
    readonly maximumCapacity: number;
    readonly absoluteCapacity: number;
    readonly absoluteMaximumCapacity: number;
    readonly parentRunning: boolean;
    readonly aclSubmitApplications?: string;
    readonly aclAdministerQueue?: string;
    readonly accessibleNodeLabels?: readonly string[];
    readonly defaultNodeLabelExpression?: string;
    readonly autoCreateChildQueue: boolean;
    readonly autoQueueCreationV2: boolean;
    readonly autoQueueCreationMaxQueues: number;
    readonly maximumAutoCreatedQueueDepth: number;
    readonly isParent: boolean;
    readonly autoCreated: boolean;
    readonly reservable?: boolean;
    readonly state?: 'RUNNING' | 'STOPPED';
    readonly minimumUserLimitPercent?: number;
    readonly userLimitFactor?: number;
  }): CapacitySchedulerQueue {
    return {
      name: input.name,
      path: input.path,
      parentPath: input.parentPath,
      capacity: input.capacity,
      capacityMode: input.capacityMode,
      configuredCapacity: input.configuredCapacity,
      maximumCapacity: input.maximumCapacity,
      absoluteCapacity: input.absoluteCapacity,
      absoluteMaximumCapacity: input.absoluteMaximumCapacity,
      state: input.state ?? 'RUNNING',
      running: input.parentRunning,
      aclSubmitApplications: input.aclSubmitApplications ?? '*',
      aclAdministerQueue: input.aclAdministerQueue ?? '*',
      accessibleNodeLabels: [...(input.accessibleNodeLabels ?? ['*'])],
      defaultNodeLabelExpression: input.defaultNodeLabelExpression ?? '',
      minimumUserLimitPercent: input.minimumUserLimitPercent ?? 100,
      userLimitFactor: input.userLimitFactor ?? 1,
      reservable: input.reservable ?? false,
      autoCreateChildQueue: input.autoCreateChildQueue,
      autoQueueCreationV2: input.autoQueueCreationV2,
      autoQueueCreationMaxQueues: input.autoQueueCreationMaxQueues,
      maximumAutoCreatedQueueDepth: input.maximumAutoCreatedQueueDepth,
      isParent: input.isParent,
      autoCreated: input.autoCreated,
      children: [],
    };
  }

  private createDefaultReservationQueue(plan: CapacitySchedulerQueue): void {
    const name = `${plan.name}-default`;
    const path = `${plan.path}.${name}`;
    const queue = this.createQueue({
      name,
      path,
      parentPath: plan.path,
      capacity: 100,
      capacityMode: 'percentage',
      configuredCapacity: 0,
      maximumCapacity: 100,
      absoluteCapacity: plan.absoluteCapacity,
      absoluteMaximumCapacity: plan.absoluteMaximumCapacity,
      parentRunning: plan.running,
      aclSubmitApplications: plan.aclSubmitApplications,
      aclAdministerQueue: plan.aclAdministerQueue,
      accessibleNodeLabels: plan.accessibleNodeLabels,
      defaultNodeLabelExpression: plan.defaultNodeLabelExpression,
      minimumUserLimitPercent: plan.minimumUserLimitPercent,
      userLimitFactor: plan.userLimitFactor,
      autoCreateChildQueue: false,
      autoQueueCreationV2: false,
      autoQueueCreationMaxQueues: defaultAutoCreatedQueueMaximumChildren,
      maximumAutoCreatedQueueDepth: defaultAutoCreatedQueueMaximumDepth,
      isParent: false,
      autoCreated: false,
    });
    plan.children.push(queue);
    this.#queuesByPath.set(path, queue);
    const byName = this.#queuesByName.get(name) ?? [];
    byName.push(queue);
    this.#queuesByName.set(name, byName);
  }

  private updateDefaultReservationQueueCapacity(plan: CapacitySchedulerQueue): void {
    const defaultQueueName = `${plan.name}-default`;
    const defaultQueue = plan.children.find((queue) => queue.name === defaultQueueName);
    if (defaultQueue === undefined) {
      throw new CapacitySchedulerQueueError(`CapacityScheduler default reservation queue is unavailable for ${plan.path}`);
    }
    const reservedCapacity = plan.children.reduce((total, child) => (
      child === defaultQueue ? total : total + child.capacity
    ), 0);
    defaultQueue.capacity = Math.max(0, 100 - reservedCapacity);
    defaultQueue.absoluteCapacity = plan.absoluteCapacity * defaultQueue.capacity / 100;
  }

  private validateSiblingCapacities(parent: CapacitySchedulerQueue): void {
    if (parent.autoCreateChildQueue) return;
    if (parent.children.length === 0) return;
    this.validateNodeLabelSiblingCapacities(parent);
    const mode = parent.children[0]!.capacityMode;
    if (parent.children.some((queue) => queue.capacityMode !== mode)) {
      throw new ConfigurationError(
        `CapacityScheduler child queues under ${parent.path} must use the same capacity mode`,
      );
    }
    if (parent.autoQueueCreationV2 && mode !== 'weight') {
      throw new ConfigurationError(
        `CapacityScheduler flexible queue creation requires weight capacities under ${parent.path}`,
      );
    }
    if (mode === 'weight') {
      const totalWeight = parent.children.reduce((sum, queue) => sum + queue.configuredCapacity, 0);
      if (!Number.isFinite(totalWeight) || totalWeight <= 0) {
        throw new ConfigurationError(`CapacityScheduler child weights for ${parent.path} must sum to a positive value`);
      }
      this.recalculateQueueCapacities(parent);
      return;
    }
    const total = parent.children.reduce((sum, queue) => sum + queue.configuredCapacity, 0);
    if (total === 0 && this.#configuration.getBoolean(`${propertyPrefix}allow-zero-capacity-sum`, false)) return;
    if (Math.abs(total - 100) > capacityTolerance) {
      throw new ConfigurationError(
        `CapacityScheduler child capacities for ${parent.path} must sum to 100; configured ${total}`,
      );
    }
    this.recalculateQueueCapacities(parent);
  }

  private validateNodeLabelSiblingCapacities(parent: CapacitySchedulerQueue): void {
    const labels = new Set<string>();
    for (const child of parent.children) {
      for (const label of child.accessibleNodeLabels) {
        if (label !== '*') labels.add(label);
      }
      const propertyPrefixForChild = `${propertyPrefix}${child.path}.accessible-node-labels.`;
      for (const entry of this.#configuration) {
        if (!entry.name.startsWith(propertyPrefixForChild)) continue;
        const label = entry.name.slice(propertyPrefixForChild.length).split('.', 1)[0];
        if (label !== undefined && label.length > 0) labels.add(label);
      }
    }
    for (const label of labels) {
      const total = parent.children.reduce((sum, child) => {
        if (!this.isNodeLabelAccessible(child.path, label)) return sum;
        const capacityKey = `${propertyPrefix}${child.path}.accessible-node-labels.${label}.capacity`;
        return sum + readCapacity(this.#configuration, capacityKey, 0);
      }, 0);
      if (total === 0 && this.#configuration.getBoolean(`${propertyPrefix}allow-zero-capacity-sum`, false)) continue;
      if (Math.abs(total - 100) > capacityTolerance) {
        throw new ConfigurationError(
          `CapacityScheduler node-label capacities for ${label} under ${parent.path} must sum to 100; configured ${total}`,
        );
      }
    }
  }

  private recalculateQueueCapacities(parent: CapacitySchedulerQueue): void {
    if (parent.autoCreateChildQueue || parent.children.length === 0) return;
    const mode = parent.children[0]!.capacityMode;
    if (mode === 'weight') {
      const totalWeight = parent.children.reduce((sum, queue) => sum + queue.configuredCapacity, 0);
      if (totalWeight <= 0) return;
      for (const child of parent.children) {
        child.capacity = child.configuredCapacity / totalWeight * 100;
      }
    } else {
      for (const child of parent.children) child.capacity = child.configuredCapacity;
    }
    for (const child of parent.children) {
      child.absoluteCapacity = parent.absoluteCapacity * child.capacity / 100;
      child.absoluteMaximumCapacity = parent.absoluteMaximumCapacity * child.maximumCapacity / 100;
      if (child.maximumCapacity + capacityTolerance < child.capacity) {
        throw new ConfigurationError(
          `CapacityScheduler maximum capacity for ${child.path} is lower than its effective capacity`,
        );
      }
      this.recalculateQueueCapacities(child);
    }
  }

  private readDynamicQueueTemplate(
    queuePath: string,
    inheritedSubmitAcl: string,
    inheritedAdministerAcl: string,
  ): DynamicQueueTemplate {
    const templatePath = `${queuePath}.leaf-queue-template`;
    const managementPolicyKey = `${propertyPrefix}${queuePath}.auto-create-child-queue.management-policy`;
    const managementPolicy = this.#configuration.getTrimmed(
      managementPolicyKey,
      defaultDynamicQueueManagementPolicy,
    );
    if (managementPolicy !== defaultDynamicQueueManagementPolicy) {
      throw new ConfigurationError(
        `CapacityScheduler auto-created leaf queues use ${defaultDynamicQueueManagementPolicy}: ${managementPolicy}`,
      );
    }
    const capacityKey = `${propertyPrefix}${templatePath}.capacity`;
    const configuredCapacity = this.#configuration.getTrimmed(capacityKey);
    if (configuredCapacity === undefined || configuredCapacity.length === 0) {
      throw new ConfigurationError(`CapacityScheduler auto-created leaf queue template requires ${capacityKey}`);
    }
    const capacity = readCapacity(this.#configuration, capacityKey, Number.NaN);
    const maximumCapacity = readCapacity(
      this.#configuration,
      `${propertyPrefix}${templatePath}.maximum-capacity`,
      100,
      true,
    );
    const normalizedMaximumCapacity = maximumCapacity === -1 ? 100 : maximumCapacity;
    if (normalizedMaximumCapacity < capacity) {
      throw new ConfigurationError(
        `CapacityScheduler maximum capacity for ${templatePath} is lower than its configured capacity`,
      );
    }
    return {
      capacity,
      maximumCapacity: normalizedMaximumCapacity,
      aclSubmitApplications: this.#configuration.get(
        `${propertyPrefix}${templatePath}.acl_submit_applications`,
      ) ?? inheritedSubmitAcl,
      aclAdministerQueue: this.#configuration.get(
        `${propertyPrefix}${templatePath}.acl_administer_queue`,
      ) ?? inheritedAdministerAcl,
      minimumUserLimitPercent: readUserLimitPercent(
        this.#configuration,
        `${propertyPrefix}${templatePath}.minimum-user-limit-percent`,
      ),
      userLimitFactor: readUserLimitFactor(this.#configuration, templatePath),
    };
  }

  private readFlexibleQueueTemplate(
    parentPath: string,
    childPath: string,
    isLeaf: boolean,
    wildcardDepth: number,
    inheritedSubmitAcl: string,
    inheritedAdministerAcl: string,
  ): FlexibleQueueTemplate {
    const properties = [
      'capacity',
      'maximum-capacity',
      'minimum-user-limit-percent',
      'user-limit-factor',
      'acl_submit_applications',
      'acl_administer_queue',
      'auto-queue-creation-v2.max-queues',
      'auto-queue-creation-v2.maximum-queue-depth',
      'auto-queue-creation-v2.queue-auto-removal.enable',
    ] as const;
    const common = new Map<string, string>();
    const parentOnly = new Map<string, string>();
    const leafOnly = new Map<string, string>();
    const readTemplateValue = (key: string, property: string): string | undefined => (
      property === 'acl_submit_applications' || property === 'acl_administer_queue'
        ? this.#configuration.get(key)
        : this.#configuration.getTrimmed(key)
    );
    for (const templatePath of getTemplateQueuePaths(parentPath, wildcardDepth)) {
      const prefix = `${propertyPrefix}${templatePath}.auto-queue-creation-v2.`;
      for (const property of properties) {
        const commonValue = readTemplateValue(`${prefix}template.${property}`, property);
        if (commonValue !== undefined && !common.has(property)) common.set(property, commonValue);
        const parentValue = readTemplateValue(`${prefix}parent-template.${property}`, property);
        if (parentValue !== undefined && !parentOnly.has(property)) parentOnly.set(property, parentValue);
        const leafValue = readTemplateValue(`${prefix}leaf-template.${property}`, property);
        if (leafValue !== undefined && !leafOnly.has(property)) leafOnly.set(property, leafValue);
      }
    }

    const typeSpecific = isLeaf ? leafOnly : parentOnly;
    const propertyValue = (name: string): string | undefined => (
      readTemplateValue(`${propertyPrefix}${childPath}.${name}`, name)
      ?? typeSpecific.get(name)
      ?? common.get(name)
    );
    const capacityRaw = propertyValue('capacity');
    const capacity = capacityRaw === undefined
      ? { mode: 'weight' as const, value: 1 }
      : parseCapacityConfigurationValue(capacityRaw, `${propertyPrefix}${childPath}.capacity`);
    const maximumCapacity = parseMaximumCapacity(
      propertyValue('maximum-capacity'),
      `${propertyPrefix}${childPath}.maximum-capacity`,
    );
    if (capacity.mode === 'percentage' && maximumCapacity < capacity.value) {
      throw new ConfigurationError(
        `CapacityScheduler maximum capacity for ${childPath} is lower than its configured capacity`,
      );
    }
    const minimumUserLimitRaw = propertyValue('minimum-user-limit-percent');
    const minimumUserLimitPercent = minimumUserLimitRaw === undefined
      ? capacity.mode === 'weight'
        ? -1
        : readUserLimitPercent(this.#configuration, `${propertyPrefix}${childPath}.minimum-user-limit-percent`)
      : parseUserLimitPercentValue(
        minimumUserLimitRaw,
        `${propertyPrefix}${childPath}.minimum-user-limit-percent`,
      );
    const userLimitFactor = parseUserLimitFactor(
      propertyValue('user-limit-factor')
        ?? this.#configuration.getTrimmed(`${propertyPrefix}user-limit-factor`)
        ?? '1',
      `${propertyPrefix}${childPath}.user-limit-factor`,
    );
    const maximumChildren = readAutoCreatedQueueMaximumChildren(
      this.#configuration,
      childPath,
      true,
      propertyValue('auto-queue-creation-v2.max-queues'),
    );
    const maximumDepth = readMaximumAutoCreatedQueueDepth(
      this.#configuration,
      childPath,
      propertyValue('auto-queue-creation-v2.maximum-queue-depth'),
    );
    const removalRaw = propertyValue('auto-queue-creation-v2.queue-auto-removal.enable');
    const autoRemovalEnabled = removalRaw === undefined
      ? true
      : parseBooleanValue(removalRaw, `${propertyPrefix}${childPath}.auto-queue-creation-v2.queue-auto-removal.enable`);

    return {
      capacity,
      maximumCapacity,
      aclSubmitApplications: propertyValue('acl_submit_applications') ?? inheritedSubmitAcl,
      aclAdministerQueue: propertyValue('acl_administer_queue') ?? inheritedAdministerAcl,
      minimumUserLimitPercent,
      userLimitFactor,
      maximumChildren,
      maximumDepth,
      autoRemovalEnabled,
    };
  }

  private removeDynamicQueue(queue: CapacitySchedulerQueue): void {
    if (queue.parentPath === undefined || queue.children.length > 0) return;
    const parent = this.#queuesByPath.get(queue.parentPath);
    if (parent === undefined) return;
    const index = parent.children.indexOf(queue);
    if (index < 0) return;
    parent.children.splice(index, 1);
    this.#queuesByPath.delete(queue.path);
    this.#dynamicQueueStates.delete(queue.path);
    const nameMatches = this.#queuesByName.get(queue.name);
    if (nameMatches !== undefined) {
      const remainingMatches = nameMatches.filter((match) => match !== queue);
      if (remainingMatches.length === 0) this.#queuesByName.delete(queue.name);
      else this.#queuesByName.set(queue.name, remainingMatches);
    }
    this.recalculateQueueCapacities(parent);
  }

  private updateDynamicQueueCapacities(parentState: DynamicQueueParentState): void {
    const priorityByQueue = new Map<string, ActiveQueueApplication>();
    for (const application of parentState.applications.values()) {
      const current = priorityByQueue.get(application.queuePath);
      if (current === undefined
        || application.submitTime < current.submitTime) {
        priorityByQueue.set(application.queuePath, application);
      }
    }

    const activeQueues = [...priorityByQueue.entries()]
      .sort((left, right) => {
        if (left[1].submitTime !== right[1].submitTime) return left[1].submitTime < right[1].submitTime ? -1 : 1;
        return left[0].localeCompare(right[0]);
      });
    const capacityByQueue = new Map<string, number>();
    let allocatedCapacity = 0;
    for (const [queuePath] of activeQueues) {
      const templateCapacity = parentState.template.capacity;
      if (allocatedCapacity + templateCapacity <= 100 + capacityTolerance) {
        capacityByQueue.set(queuePath, templateCapacity);
        allocatedCapacity += templateCapacity;
      } else {
        capacityByQueue.set(queuePath, 0);
      }
    }

    for (const queue of parentState.queue.children) {
      const capacity = capacityByQueue.get(queue.path) ?? 0;
      queue.capacity = capacity;
      queue.absoluteCapacity = parentState.queue.absoluteCapacity * capacity / 100;
    }
  }
}

function readCapacity(
  configuration: YarnConfiguration,
  key: string,
  defaultValue: number,
  allowUnlimited = false,
): number {
  const value = configuration.getFloat(key, defaultValue);
  if (!Number.isFinite(value) || value < 0 && !(allowUnlimited && value === -1) || value > 100) {
    throw new ConfigurationError(`CapacityScheduler value for ${key} must be between 0 and 100`);
  }
  return value;
}

function readCapacityConfiguration(
  configuration: YarnConfiguration,
  key: string,
  defaultValue: number,
): CapacityConfiguration {
  const value = configuration.getTrimmed(key);
  return value === undefined
    ? { mode: 'percentage', value: defaultValue }
    : parseCapacityConfigurationValue(value, key);
}

function parseCapacityConfigurationValue(value: string, key: string): CapacityConfiguration {
  const trimmed = value.trim();
  if (trimmed.endsWith('w')) {
    const weight = Number(trimmed.slice(0, -1));
    if (!Number.isFinite(weight) || weight <= 0) {
      throw new ConfigurationError(`CapacityScheduler weight for ${key} must be positive`);
    }
    return { mode: 'weight', value: weight };
  }
  const percentage = Number(trimmed);
  if (!Number.isFinite(percentage) || percentage < 0 || percentage > 100) {
    throw new ConfigurationError(`CapacityScheduler percentage for ${key} must be between 0 and 100`);
  }
  return { mode: 'percentage', value: percentage };
}

function parseMaximumCapacity(value: string | undefined, key: string): number {
  if (value === undefined) return 100;
  const parsed = Number(value.trim());
  if (!Number.isFinite(parsed) || parsed < 0 && parsed !== -1 || parsed > 100) {
    throw new ConfigurationError(`CapacityScheduler value for ${key} must be between 0 and 100`);
  }
  return parsed === -1 ? 100 : parsed;
}

function parseUserLimitPercentValue(value: string, key: string): number {
  const parsed = Number(value.trim());
  if (!Number.isInteger(parsed) || parsed < -1 || parsed > 100) {
    throw new ConfigurationError(`CapacityScheduler value for ${key} must be -1 or between 0 and 100`);
  }
  return parsed;
}

function parseUserLimitFactor(value: string, key: string): number {
  const parsed = Number(value.trim());
  if (!Number.isFinite(parsed) || parsed < 0 && parsed !== -1) {
    throw new ConfigurationError(`CapacityScheduler value for ${key} must be non-negative or -1`);
  }
  return parsed;
}

function parseBooleanValue(value: string, key: string): boolean {
  const normalized = value.trim().toLowerCase();
  if (normalized === 'true') return true;
  if (normalized === 'false') return false;
  throw new ConfigurationError(`CapacityScheduler value for ${key} must be true or false`);
}

function readAutoCreatedQueueMaximumChildren(
  configuration: YarnConfiguration,
  queuePath: string,
  flexible: boolean,
  templateValue?: string,
): number {
  const key = `${propertyPrefix}${queuePath}.${flexible ? 'auto-queue-creation-v2.max-queues' : 'auto-create-child-queue.max-queues'}`;
  const rawValue = templateValue ?? configuration.getTrimmed(key);
  if (rawValue === undefined) {
    return defaultAutoCreatedQueueMaximumChildren;
  }
  const value = Number(rawValue.trim());
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new ConfigurationError(`CapacityScheduler value for ${key} must be a non-negative integer`);
  }
  return value;
}

function readMaximumAutoCreatedQueueDepth(
  configuration: YarnConfiguration,
  queuePath: string,
  templateValue?: string,
): number {
  const key = `${propertyPrefix}${queuePath}.auto-queue-creation-v2.maximum-queue-depth`;
  const value = templateValue === undefined
    ? configuration.getInt(key, defaultAutoCreatedQueueMaximumDepth)
    : Number(templateValue.trim());
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new ConfigurationError(`CapacityScheduler value for ${key} must be a non-negative integer`);
  }
  return value;
}

export function getTemplateQueuePaths(parentPath: string, maximumDepth: number): string[] {
  const parts = parentPath.split('.');
  const paths = [parentPath];
  const wildcardParts = [...parts];
  const maximumWildcardLevels = Math.min(maximumDepth, parts.length - 1);
  for (let level = 1; level <= maximumWildcardLevels; level++) {
    wildcardParts[wildcardParts.length - level] = '*';
    paths.push(wildcardParts.join('.'));
  }
  return paths;
}

function isFlexibleAutoCreationEnabled(
  queue: CapacitySchedulerQueue,
  states: ReadonlyMap<string, DynamicQueueState>,
): boolean {
  return queue.autoQueueCreationV2 || states.get(queue.path)?.mode === 'flexible';
}

function readAccessibleNodeLabels(
  configuration: YarnConfiguration,
  key: string,
  inherited: readonly string[],
): readonly string[] {
  const raw = configuration.get(key);
  if (raw === undefined) return [...inherited];
  const trimmed = raw.trim();
  if (trimmed.length === 0) return [];
  const labels = trimmed.split(',').map((label) => label.trim());
  if (labels.some((label) => label.length === 0)) {
    throw new ConfigurationError(`CapacityScheduler value for ${key} contains an empty node label`);
  }
  if (labels.includes('*') && labels.length > 1) {
    throw new ConfigurationError(`CapacityScheduler value for ${key} cannot combine * with named node labels`);
  }
  return [...new Set(labels)];
}

function accessibleNodeLabelsAreSubset(
  childLabels: readonly string[],
  parentLabels: readonly string[],
): boolean {
  if (parentLabels.includes('*')) return true;
  if (childLabels.includes('*')) return false;
  return childLabels.every((label) => parentLabels.includes(label));
}

function readDefaultNodeLabelExpression(
  configuration: YarnConfiguration,
  key: string,
  accessibleNodeLabels: readonly string[],
  parent: CapacitySchedulerQueue,
): string {
  const configured = configuration.getTrimmed(key);
  if (configured !== undefined) return configured;
  const parentLabelsAreAccessible = parent.accessibleNodeLabels.includes('*')
    ? accessibleNodeLabels.includes('*')
    : parent.accessibleNodeLabels.every((label) => accessibleNodeLabels.includes('*')
      || accessibleNodeLabels.includes(label));
  return parentLabelsAreAccessible ? parent.defaultNodeLabelExpression : '';
}

function readMaximumApplicationPriority(configuration: YarnConfiguration): number {
  const maximum = configuration.getInt('yarn.cluster.max-application-priority', 0);
  if (maximum < 0) throw new ConfigurationError('Maximum application priority must be non-negative');
  return maximum;
}

function parseApplicationPriorityAcls(
  value: string, clusterMaximum: number,
): { readonly acl: string; readonly maximum: number; readonly defaultPriority: number }[] {
  if (value === '*' || value.length === 0) return [];
  const rules: { acl: string; maximum: number; defaultPriority: number }[] = [];
  for (const match of value.matchAll(/\[([^\]]+)\]/g)) {
    const fields = new Map<string, string>();
    for (const token of match[1]!.trim().split(/\s+/u)) {
      const separator = token.indexOf('=');
      if (separator < 1) throw new ConfigurationError('Invalid application priority ACL');
      const key = token.slice(0, separator).toLowerCase();
      if (!['user', 'group', 'max_priority', 'default_priority'].includes(key) || fields.has(key)) {
        throw new ConfigurationError('Invalid application priority ACL');
      }
      fields.set(key, token.slice(separator + 1));
    }
    const integer = (key: string, fallback?: number): number => {
      const raw = fields.get(key);
      if (raw === undefined && fallback !== undefined) return fallback;
      if (raw === undefined || !/^-?\d{1,10}$/.test(raw)) throw new ConfigurationError('Invalid application priority ACL');
      const parsed = Number(raw);
      if (parsed < -0x80000000 || parsed > 0x7fffffff) throw new ConfigurationError('Invalid application priority ACL');
      return parsed;
    };
    const users = fields.get('user') ?? '';
    const groups = fields.get('group') ?? '';
    rules.push({
      acl: users === '*' || groups === '*' ? '*' : users + ' ' + groups,
      maximum: Math.min(integer('max_priority'), clusterMaximum),
      defaultPriority: Math.max(0, integer('default_priority', 0)),
    });
  }
  if (rules.length === 0) throw new ConfigurationError('Invalid application priority ACL');
  return rules.sort((left, right) => right.maximum - left.maximum);
}

function aclAllows(acl: string, user: string, groups: readonly string[], realUser?: string): boolean {
  const trimmedAcl = acl.trim();
  if (trimmedAcl === '*') return true;
  if (trimmedAcl.length === 0) return false;

  const separator = acl.search(/\s/u);
  const users = (separator < 0 ? acl : acl.slice(0, separator))
    .split(',')
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
  const allowedGroups = (separator < 0 ? '' : acl.slice(separator + 1))
    .split(',')
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
  return users.includes(user)
    || (realUser !== undefined && users.includes(`~${realUser}`))
    || groups.some((group) => allowedGroups.includes(group));
}

function pathDepth(queuePath: string): number {
  return queuePath.split('.').length;
}

function readUserLimitPercent(configuration: YarnConfiguration, key: string): number {
  const value = configuration.getInt(key, configuration.getInt(`${propertyPrefix}minimum-user-limit-percent`, 100));
  if (value < -1 || value > 100) {
    throw new ConfigurationError(`CapacityScheduler value for ${key} must be -1 or between 0 and 100`);
  }
  return value;
}

function readUserLimitFactor(configuration: YarnConfiguration, queuePath: string): number {
  const value = configuration.getFloat(
    `${propertyPrefix}${queuePath}.user-limit-factor`,
    configuration.getFloat(`${propertyPrefix}user-limit-factor`, 1),
  );
  if (!Number.isFinite(value) || value < 0 && value !== -1) {
    throw new ConfigurationError(
      `CapacityScheduler value for ${propertyPrefix}${queuePath}.user-limit-factor must be non-negative or -1`,
    );
  }
  return value;
}

function isValidQueueName(name: string): boolean {
  return name.length > 0 && !/[.,\s]/u.test(name);
}

function scaledCapacity(value: number): bigint {
  return BigInt(Math.round(value * Number(resourceScale)));
}

function multiplyAndRoundDown(value: bigint, factor: number): bigint {
  return value * scaledCapacity(factor) / resourceScale;
}

function multiplyAndRoundUp(value: bigint, factor: number, increment: bigint): bigint {
  return roundUpResource(multiplyAndRoundUpToInteger(value, factor), increment);
}

function multiplyAndRoundUpToInteger(value: bigint, factor: number): bigint {
  const product = value * scaledCapacity(factor);
  return (product + resourceScale - 1n) / resourceScale;
}

function divideAndRoundUp(value: bigint, divisor: bigint): bigint {
  return (value + divisor - 1n) / divisor;
}

function roundUpResource(value: bigint, increment: bigint): bigint {
  if (increment <= 0n) return value;
  return divideAndRoundUp(value, increment) * increment;
}

function maxBigInt(left: bigint, right: bigint): bigint {
  return left > right ? left : right;
}

function minBigInt(left: bigint, right: bigint): bigint {
  return left < right ? left : right;
}
