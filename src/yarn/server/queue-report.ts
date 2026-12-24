import type { YarnConfiguration } from '../../common/config/index.js';
import { YarnApplicationState, type YarnApplicationReport, type YarnResource } from '../protocol/application-client-protocol.js';
import {
  YarnQueueState, type YarnQueueConfiguration, type YarnQueueInfo, type YarnQueueInfoRequest, type YarnQueueStatistics,
} from '../protocol/queue-protocol.js';
import { scaleYarnResource, subtractNonNegativeYarnResources, type YarnResourceCalculator } from '../resource-calculator.js';
import type { CapacitySchedulerQueue } from './capacity-scheduler-queues.js';
import { buildYarnSchedulerQueueUsage, type YarnSchedulerUsageOptions } from './scheduler-usage.js';

export interface YarnQueueApplicationHistory {
  readonly queue: string;
  readonly submissionQueue: string;
  readonly state: YarnApplicationState;
  readonly schedulerRunning: boolean;
  /** Number of applications that this entry describes. */
  readonly count: number;
}

export interface YarnQueueReportOptions extends YarnSchedulerUsageOptions {
  readonly configuration: YarnConfiguration;
  readonly calculator: YarnResourceCalculator;
  readonly minimumAllocation: YarnResource;
  readonly cluster: ReadonlyMap<string, YarnResource>;
  readonly history: readonly YarnQueueApplicationHistory[];
  readonly applicationReports: readonly YarnApplicationReport[];
}

const zero: YarnResource = { memory: 0n, virtualCores: 0 };

function within(queue: string, parent: string): boolean {
  return queue === parent || queue.startsWith(parent + '.');
}

/** Builds the CapacityScheduler queue record returned by the client protocol. */
export function buildYarnQueueInfo(
  queue: CapacitySchedulerQueue, request: YarnQueueInfoRequest, options: YarnQueueReportOptions,
): YarnQueueInfo {
  const usageByQueue = buildYarnSchedulerQueueUsage(options);
  const { queues, configuration: config, calculator, minimumAllocation } = options;
  const monitorEnabled = config.getBoolean('yarn.resourcemanager.scheduler.monitor.enable', false);
  const intraQueueEnabled = config.getBoolean(
    'yarn.resourcemanager.monitor.capacity.preemption.intra-queue-preemption.enabled', false,
  );

  const build = (current: CapacitySchedulerQueue, includeChildren: boolean, root: boolean): YarnQueueInfo => {
    const usage = usageByQueue.get(current.path);
    const defaultCluster = options.cluster.get('') ?? zero;
    const defaultUsed = usage?.partitions.get('')?.used ?? zero;
    const capacity = queues.getPartitionCapacities(current, '');
    const guaranteed = calculator.multiplyAndNormalizeDown(defaultCluster, capacity.absoluteCapacity, minimumAllocation);
    const divisor = calculator.compare(defaultCluster, guaranteed, minimumAllocation, false) >= 0 ? guaranteed : minimumAllocation;
    const currentCapacity = calculator.compare(defaultCluster, defaultCluster, zero, false) > 0
      ? calculator.divide(defaultCluster, defaultUsed, divisor) : 0;
    const available = calculator.compare(defaultCluster, guaranteed, defaultUsed, false) > 0
      ? subtractNonNegativeYarnResources(guaranteed, defaultUsed) : zero;

    const labels = new Set(['', ...current.accessibleNodeLabels.filter((label) => label !== '*')]);
    for (const label of options.cluster.keys()) {
      if (queues.isNodeLabelAccessible(current.path, label)) labels.add(label);
    }
    for (const label of usage?.partitions.keys() ?? []) labels.add(label);
    const configurations = new Map<string, YarnQueueConfiguration>();
    for (const label of labels) {
      const partition = queues.getPartitionCapacities(current, label);
      const cluster = options.cluster.get(label) ?? zero;
      const maxAm = config.getFloat(queues.getQueuePropertyKey(current, 'maximum-am-resource-percent'),
        config.getFloat('yarn.scheduler.capacity.maximum-am-resource-percent', 0.1));
      const partitionAm = label === '' ? maxAm : config.getFloat(
        queues.getQueuePropertyKey(current, 'accessible-node-labels.' + label + '.maximum-am-resource-percent'), maxAm,
      );
      configurations.set(label, {
        capacity: partition.capacity / 100, absoluteCapacity: partition.absoluteCapacity,
        maxCapacity: partition.maximumCapacity / 100, absoluteMaxCapacity: partition.absoluteMaximumCapacity,
        maxAMPercentage: partitionAm,
        effectiveMinCapacity: calculator.multiplyAndNormalizeDown(cluster, partition.absoluteCapacity, minimumAllocation),
        effectiveMaxCapacity: calculator.multiplyAndNormalizeDown(cluster, partition.absoluteMaximumCapacity, minimumAllocation),
        configuredMinCapacity: scaleYarnResource(minimumAllocation, 0),
        configuredMaxCapacity: scaleYarnResource(minimumAllocation, 0),
      });
    }

    let submitted = 0, running = 0, pending = 0, completed = 0, killed = 0, failed = 0;
    for (const app of options.history) {
      if (within(app.submissionQueue, current.path)) submitted += app.count;
      if (!within(app.queue, current.path)) continue;
      if (app.state === YarnApplicationState.FINISHED) completed += app.count;
      else if (app.state === YarnApplicationState.KILLED) killed += app.count;
      else if (app.state === YarnApplicationState.FAILED) failed += app.count;
      else if (app.schedulerRunning) running += app.count;
      else pending += app.count;
    }
    const activeUsers = new Set(options.activities
      .filter((activity) => activity.kind === 'pending' && activity.count > 0 && within(activity.queue, current.path))
      .map((activity) => activity.user));
    const defaultUsage = usage?.partitions.get('');
    const reserved = defaultUsage?.reserved ?? zero, pendingResource = defaultUsage?.pending ?? zero;
    const statistics: YarnQueueStatistics = {
      numAppsSubmitted: BigInt(submitted), numAppsRunning: BigInt(running), numAppsPending: BigInt(pending),
      numAppsCompleted: BigInt(completed), numAppsKilled: BigInt(killed), numAppsFailed: BigInt(failed),
      numActiveUsers: BigInt(activeUsers.size), availableMemoryMB: available.memory,
      allocatedMemoryMB: defaultUsed.memory, pendingMemoryMB: pendingResource.memory, reservedMemoryMB: reserved.memory,
      availableVCores: BigInt(available.virtualCores), allocatedVCores: BigInt(defaultUsed.virtualCores),
      pendingVCores: BigInt(pendingResource.virtualCores), reservedVCores: BigInt(reserved.virtualCores),
      allocatedContainers: BigInt(defaultUsage?.allocatedContainers ?? 0),
      pendingContainers: BigInt(defaultUsage?.pendingContainers ?? 0),
      reservedContainers: BigInt(defaultUsage?.reservedContainers ?? 0),
    };

    let preemptionDisabled = false, intraQueueDisabled = false;
    for (const ancestor of queues.ancestors(current.path).reverse()) {
      preemptionDisabled = config.getBoolean(queues.getQueuePropertyKey(ancestor, 'disable_preemption'), preemptionDisabled);
      intraQueueDisabled = config.getBoolean(
        queues.getQueuePropertyKey(ancestor, 'intra-queue-preemption.disable_preemption'), intraQueueDisabled,
      );
    }
    preemptionDisabled ||= !monitorEnabled;
    intraQueueDisabled ||= !intraQueueEnabled || preemptionDisabled;
    const active = running + pending > 0;
    return {
      queueName: current.name, queuePath: current.path, schedulerType: 'CapacityScheduler',
      capacity: capacity.capacity / 100, maximumCapacity: capacity.maximumCapacity / 100,
      currentCapacity: Number.isFinite(currentCapacity) ? currentCapacity : 0,
      state: current.running ? YarnQueueState.RUNNING : active ? YarnQueueState.DRAINING : YarnQueueState.STOPPED,
      childQueues: includeChildren ? current.children.map((child) => build(child, request.recursive === true, false)) : [],
      applications: root ? options.applicationReports : [], accessibleNodeLabels: current.accessibleNodeLabels,
      defaultNodeLabelExpression: current.defaultNodeLabelExpression, statistics, configurations,
      preemptionDisabled, intraQueuePreemptionDisabled: intraQueueDisabled, weight: capacity.weight,
      maxParallelApps: config.getInt(queues.getQueuePropertyKey(current, 'max-parallel-apps'),
        config.getInt('yarn.scheduler.capacity.max-parallel-apps', 0x7fffffff)),
    };
  };
  return build(queue, request.includeChildQueues === true, true);
}
