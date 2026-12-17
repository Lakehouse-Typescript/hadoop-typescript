import type { YarnConfiguration } from '../../common/config/index.js';
import type { YarnResource } from '../protocol/application-client-protocol.js';
import {
  addYarnResources, componentwiseMinYarnResources, getYarnResourceTypes, scaleYarnResource,
  type YarnResourceCalculator,
} from '../resource-calculator.js';
import { getTemplateQueuePaths, type CapacitySchedulerQueue } from './capacity-scheduler-queues.js';
import { buildYarnSchedulerQueueUsage, createYarnSchedulerUsage, type YarnSchedulerUsage, type YarnSchedulerUsageOptions } from './scheduler-usage.js';
import { yarnWebResource, type YarnWebObject } from './resource-manager-web-data.js';

export interface YarnWebSchedulerOptions extends YarnSchedulerUsageOptions {
  readonly configuration: YarnConfiguration;
  readonly calculator: YarnResourceCalculator;
  readonly minimumAllocation: YarnResource;
  readonly maximumAllocation: YarnResource;
  readonly cluster: ReadonlyMap<string, YarnResource>;
  readonly health: YarnWebObject;
}

const zero: YarnResource = { memory: 0n, virtualCores: 0 };

type SchedulerOperation = 'allocation' | 'release' | 'reservation' | 'preemption';

interface OperationDetails {
  readonly nodeId: string;
  readonly containerId: string;
  readonly queue: string;
  readonly count: number;
  readonly resource: YarnResource;
}

/** Tracks the latest scheduler operations for the web interface. */
export class YarnWebSchedulerHealth {
  readonly #operations = new Map<SchedulerOperation, OperationDetails>();
  #lastRun = 0n;

  record(
    operation: Exclude<SchedulerOperation, 'preemption'>, timestamp: bigint,
    nodeId: string, containerId: string | undefined, queue: string, resource: YarnResource,
  ): void {
    this.#lastRun = timestamp;
    if (operation !== 'release') {
      for (const name of ['allocation', 'reservation'] as const) {
        const previous = this.#operations.get(name);
        if (previous !== undefined) this.#operations.set(name, { ...previous, count: 0, resource: zero });
      }
    }
    this.#operations.set(operation, { nodeId, containerId: containerId ?? 'N/A', queue, count: 1, resource });
  }

  snapshot(resourceTemplate: YarnResource): YarnWebObject {
    const names = ['allocation', 'release', 'preemption', 'reservation'] as const;
    const empty = scaleYarnResource(resourceTemplate, 0);
    return {
      lastrun: this.#lastRun,
      operationsInfo: names.map((name) => {
        const detail = this.#operations.get(name);
        return {
          operation: 'last-' + name, nodeId: detail?.nodeId ?? 'N/A',
          containerId: detail?.containerId ?? 'N/A', queue: detail?.queue ?? 'N/A',
        };
      }),
      lastRunDetails: (['release', 'allocation', 'reservation'] as const).map((name) => ({
        operation: name + 's', count: this.#operations.get(name)?.count ?? 0,
        resources: yarnWebResource(addYarnResources(empty, this.#operations.get(name)?.resource ?? zero)),
      })),
    };
  }
}

function decimal(value: number): string {
  return Number.isInteger(value) ? value.toFixed(1) : String(value);
}

function capacityVector(resource: YarnResource, amount: number, weighted: boolean): YarnWebObject {
  const value = decimal(amount) + (weighted ? 'w' : '%');
  const entries = getYarnResourceTypes(resource).map((resourceName) => ({ resourceName, resourceValue: value }));
  return {
    configuredCapacityVector: '[' + entries.map((entry) => entry.resourceName + '=' + value).join(',') + ']',
    capacityVectorEntries: entries,
  };
}

function percentage(
  calculator: YarnResourceCalculator, cluster: YarnResource, used: YarnResource, denominator: YarnResource,
): number {
  if (calculator.isInvalidDivisor(denominator)) return 0;
  const value = calculator.divide(cluster, used, denominator) * 100;
  return Number.isFinite(value) ? Math.max(0, value) : 0;
}

/** Builds the CapacityScheduler view from the current queue and resource state. */
export function yarnWebScheduler(options: YarnWebSchedulerOptions): YarnWebObject {
  const snapshot = buildYarnSchedulerQueueUsage(options);
  const { queues, configuration: config, calculator, minimumAllocation, maximumAllocation } = options;
  const empty = scaleYarnResource(maximumAllocation, 0);
  const webResource = (resource: YarnResource): YarnWebObject => yarnWebResource(addYarnResources(empty, resource));
  const partitions = [...new Set(['', ...options.cluster.keys()])].sort();
  const maxAm = config.getFloat('yarn.scheduler.capacity.maximum-am-resource-percent', 0.1);
  const globalMaxApps = config.getInt('yarn.scheduler.capacity.maximum-applications', 10000);
  const globalQueueMax = config.getInt('yarn.scheduler.capacity.global-queue-max-application', -1);
  const templates = new Map<string, Map<string, string>>();
  for (const { name, value } of config) {
    const match = /^(yarn\.scheduler\.capacity\..+?)\.(auto-queue-creation-v2\.(?:template|parent-template|leaf-template)|leaf-queue-template)\.(.+)$/u.exec(name);
    if (match === null) continue;
    const key = match[1] + '.' + match[2];
    const properties = templates.get(key) ?? new Map<string, string>();
    properties.set(match[3]!, value);
    templates.set(key, properties);
  }
  const templateInfo = (queue: CapacitySchedulerQueue, kind: string, legacy = false): YarnWebObject => {
    const properties = new Map<string, string>();
    const paths = legacy ? [queue.path] : getTemplateQueuePaths(queue.path, queue.maximumAutoCreatedQueueDepth);
    for (const path of paths) {
      const configured = templates.get('yarn.scheduler.capacity.' + path + '.' + kind);
      for (const [name, value] of configured ?? []) {
        if (!properties.has(name)) properties.set(name, value);
      }
    }
    return properties.size === 0 ? {} : {
      property: [...properties].map(([name, value]) => ({ name: legacy ? 'leaf-queue-template.' + name : name, value })),
    };
  };
  const build = (queue: CapacitySchedulerQueue, root: boolean): YarnWebObject => {
    const usage = snapshot.get(queue.path) ?? { ...createYarnSchedulerUsage(), users: new Map<string, YarnSchedulerUsage>() };
    const prefix = 'yarn.scheduler.capacity.' + queue.path + '.';
    const names = partitions.filter((partition) => queues.isNodeLabelAccessible(queue.path, partition));
    const queueMaxMemory = queues.getMaximumAllocationMemory(queue.path, maximumAllocation.memory, minimumAllocation.memory);
    const queueMaximumAllocation = { ...maximumAllocation, memory: queueMaxMemory };
    const maximumAppsSetting = config.getInt(prefix + 'maximum-applications', -1);
    const maxApplications = maximumAppsSetting >= 0 ? maximumAppsSetting
      : globalQueueMax > 0 ? Math.min(globalQueueMax, globalMaxApps)
        : Math.max(...names.map((name) => Math.floor(globalMaxApps * queues.getPartitionCapacities(queue, name).absoluteCapacity)));
    const maxApplicationsPerUser = queue.userLimitFactor === -1 || queue.minimumUserLimitPercent === -1 ? maxApplications : Math.min(
      maxApplications, Math.max(0, Math.floor(maxApplications * queue.minimumUserLimitPercent / 100 * queue.userLimitFactor)),
    );
    const amPercent = config.getFloat(prefix + 'maximum-am-resource-percent', maxAm);
    const amFactor = amPercent < 0 ? 1 : amPercent;
    const capacities: YarnWebObject[] = [];
    const resources: YarnWebObject[] = [];
    const amLimits = new Map<string, { readonly minimum: YarnResource; readonly limit: YarnResource; readonly percent: number }>();
    let defaultAmLimit = zero;
    let defaultAmUsed = zero;
    for (const name of names) {
      const cluster = options.cluster.get(name) ?? zero;
      const partition = usage.partitions.get(name);
      const used = partition?.used ?? zero;
      const reserved = partition?.reserved ?? zero;
      const pending = partition?.pending ?? zero;
      const amUsed = partition?.amUsed ?? zero;
      const capacity = queues.getPartitionCapacities(queue, name);
      const minResource = calculator.multiplyAndNormalizeDown(cluster, capacity.absoluteCapacity, minimumAllocation);
      const maxResource = calculator.multiplyAndNormalizeDown(cluster, capacity.absoluteMaximumCapacity, minimumAllocation);
      const partitionAmPercent = name === '' ? amFactor : config.getFloat(
        prefix + 'accessible-node-labels.' + name + '.maximum-am-resource-percent', amFactor,
      );
      const amLimit = calculator.multiplyAndNormalizeUp(minResource, Math.max(0, partitionAmPercent), minimumAllocation);
      amLimits.set(name, { minimum: minResource, limit: amLimit, percent: partitionAmPercent });
      if (name === '') { defaultAmLimit = amLimit; defaultAmUsed = amUsed; }
      const weighted = capacity.weight !== -1;
      capacities.push({
        partitionName: name,
        queueCapacityVectorInfo: capacityVector(cluster.resourceValueMap === undefined ? maximumAllocation : cluster,
          weighted ? capacity.weight : capacity.capacity, weighted),
        capacity: capacity.capacity,
        usedCapacity: percentage(calculator, cluster, used, scaleYarnResource(cluster, capacity.absoluteCapacity)),
        maxCapacity: capacity.maximumCapacity,
        absoluteCapacity: capacity.absoluteCapacity * 100,
        absoluteUsedCapacity: Math.min(100, percentage(calculator, cluster, used, cluster)),
        absoluteMaxCapacity: capacity.absoluteMaximumCapacity * 100,
        maxAMLimitPercentage: queue.isParent ? 0 : partitionAmPercent * 100,
        weight: capacity.weight, normalizedWeight: capacity.normalizedWeight,
        configuredMinResource: webResource(zero), configuredMaxResource: webResource(zero),
        effectiveMinResource: webResource(minResource), effectiveMaxResource: webResource(maxResource),
      });
      resources.push({
        partitionName: name, used: webResource(used), reserved: webResource(reserved),
        pending: webResource(pending),
        ...(queue.isParent ? {} : {
          amUsed: webResource(amUsed), amLimit: webResource(amLimit),
          userAmLimit: webResource(amLimit),
        }),
      });
    }
    const defaultPartition = usage.partitions.get('');
    const cluster = options.cluster.get('') ?? zero;
    const used = defaultPartition?.used ?? zero;
    const capacity = queues.getPartitionCapacities(queue, '');
    const usedCapacity = percentage(calculator, cluster, used, scaleYarnResource(cluster, capacity.absoluteCapacity));
    const acl = [
      { accessType: 'ADMINISTER_QUEUE', accessControlList: queue.aclAdministerQueue },
      { accessType: 'APPLICATION_MAX_PRIORITY', accessControlList: config.get(prefix + 'acl_application_max_priority', '*') },
      { accessType: 'SUBMIT_APP', accessControlList: queue.aclSubmitApplications },
    ];
    const info: YarnWebObject = {
      type: root ? 'capacityScheduler' : queue.isParent ? 'capacitySchedulerQueueInfo' : 'capacitySchedulerLeafQueueInfo',
      queuePath: queue.path, capacity: queue.capacity, usedCapacity, maxCapacity: queue.maximumCapacity,
      ...(root ? {} : {
        absoluteCapacity: queue.absoluteCapacity * 100, absoluteMaxCapacity: queue.absoluteMaximumCapacity * 100,
        absoluteUsedCapacity: Math.min(100, percentage(calculator, cluster, used, cluster)),
        numApplications: usage.active + usage.pending, state: queue.state,
        hideReservationQueues: queue.reservable && !config.getBoolean(prefix + 'show-reservations-as-queues', false),
        autoCreateChildQueueEnabled: queue.autoCreateChildQueue, leafQueueTemplate: templateInfo(queue, 'leaf-queue-template', true),
        resourcesUsed: webResource(used), nodeLabels: [...queue.accessibleNodeLabels].sort(),
        allocatedContainers: usage.allocatedContainers, reservedContainers: usage.reservedContainers,
        pendingContainers: usage.pendingContainers, resources: { resourceUsagesByPartition: resources },
        minEffectiveCapacity: webResource(calculator.multiplyAndNormalizeDown(cluster, queue.absoluteCapacity, minimumAllocation)),
        maxEffectiveCapacity: webResource(calculator.multiplyAndNormalizeDown(cluster, queue.absoluteMaximumCapacity, minimumAllocation)),
      }),
      weight: capacity.weight, normalizedWeight: capacity.normalizedWeight,
      ...(root ? { queueCapacityVectorInfo: capacityVector(maximumAllocation,
        capacity.weight === -1 ? queue.capacity : capacity.weight, capacity.weight !== -1) } : {}),
      queueName: queue.name, maxParallelApps: config.getInt(prefix + 'max-parallel-apps',
        config.getInt('yarn.scheduler.capacity.max-parallel-apps', 0x7fffffff)),
      isAbsoluteResource: false, capacities: { queueCapacitiesByPartition: capacities },
      maximumAllocation: webResource(queueMaximumAllocation), queueAcls: { queueAcl: acl },
      queuePriority: config.getInt(prefix + 'priority', 0),
      orderingPolicyInfo: config.getTrimmed(prefix + 'ordering-policy', queue.isParent ? 'utilization' : 'fifo'),
      mode: queue.capacityMode, queueType: queue.isParent ? 'parent' : 'leaf',
      creationMethod: queues.getQueueCreationMethod(queue),
      autoCreationEligibility: queue.isParent && queue.autoQueueCreationV2 ? 'flexible'
        : queue.isParent && queue.autoCreateChildQueue ? 'legacy' : 'off',
      defaultNodeLabelExpression: queue.defaultNodeLabelExpression,
      autoQueueTemplateProperties: queue.isParent ? templateInfo(queue, 'auto-queue-creation-v2.template') : {},
      autoQueueParentTemplateProperties: queue.isParent ? templateInfo(queue, 'auto-queue-creation-v2.parent-template') : {},
      autoQueueLeafTemplateProperties: queue.isParent ? templateInfo(queue, 'auto-queue-creation-v2.leaf-template') : {},
      ...(root ? { health: options.health, schedulerName: 'Capacity Scheduler' } : {}),
    };
    if (queue.isParent) {
      const children = [...queue.children].sort((left, right) => Number(left.isParent) - Number(right.isParent));
      return { ...info, queues: { queue: children.map((child) => build(child, false)) } };
    }
    const activeUsers = Math.max(1, [...usage.users.values()].filter((user) => user.active > 0).length);
    const users = [...usage.users.entries()].map(([username, user]) => {
      const partition = user.partitions.get('');
      const userUsed = partition?.used ?? zero;
      const userAm = partition?.amUsed ?? zero;
      const userWeight = config.getFloat(prefix + 'user-settings.' + username + '.weight', 1);
      const limit = queues.getUserLimitResource(queue, cluster,
        addYarnResources(used, defaultPartition?.reserved ?? zero), activeUsers, minimumAllocation);
      const userResources = names.map((name) => {
        const part = user.partitions.get(name);
        const am = amLimits.get(name)!;
        const userFactor = queue.userLimitFactor === -1 ? 1 : Math.min(
          1, Math.max(queue.minimumUserLimitPercent / 100, 1 / activeUsers) * userWeight,
        ) * queue.userLimitFactor;
        const userLimit = componentwiseMinYarnResources(am.limit,
          calculator.multiplyAndNormalizeUp(am.minimum, Math.max(0, am.percent * userFactor), minimumAllocation));
        return {
          partitionName: name, used: webResource(part?.used ?? zero), reserved: webResource(part?.reserved ?? zero),
          pending: webResource(part?.pending ?? zero), amUsed: webResource(part?.amUsed ?? zero),
          amLimit: webResource(am.limit), userAmLimit: webResource(userLimit),
        };
      });
      return {
        username, resourcesUsed: webResource(userUsed), numPendingApplications: user.pending,
        numActiveApplications: user.active, AMResourceUsed: webResource(userAm),
        userResourceLimit: webResource(limit), resources: { resourceUsagesByPartition: userResources },
        userWeight, isActive: user.active + user.pending > 0,
      };
    });
    const firstUserLimit = users[0]?.resources.resourceUsagesByPartition.find((part) => part.partitionName === '');
    const userAmLimit = firstUserLimit?.userAmLimit ?? webResource(defaultAmLimit);
    const preemption = config.getBoolean('yarn.resourcemanager.scheduler.monitor.enable', false);
    const disabled = config.getBoolean(prefix + 'disable_preemption', !preemption);
    return {
      ...info,
      numActiveApplications: usage.active, numPendingApplications: usage.pending, numContainers: usage.allocatedContainers,
      maxApplications, maxApplicationsPerUser, userLimit: queue.minimumUserLimitPercent,
      users: users.length === 0 ? {} : { user: users }, userLimitFactor: queue.userLimitFactor,
      configuredMaxAMResourceLimit: amFactor, AMResourceLimit: webResource(defaultAmLimit),
      usedAMResource: webResource(defaultAmUsed), userAMResourceLimit: userAmLimit,
      preemptionDisabled: disabled, intraQueuePreemptionDisabled: config.getBoolean(prefix + 'intra-queue-preemption.disable_preemption', disabled),
      defaultPriority: config.getInt(prefix + 'default-application-priority', 0),
      isAutoCreatedLeafQueue: queues.getQueueCreationMethod(queue) === 'dynamicLegacy',
      maxApplicationLifetime: config.getLong(prefix + 'maximum-application-lifetime', -1n),
      defaultApplicationLifetime: config.getLong(prefix + 'default-application-lifetime', -1n),
    };
  };
  return { schedulerInfo: build(queues.getRootQueue(), true) };
}
