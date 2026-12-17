import type { YarnResource } from '../protocol/application-client-protocol.js';
import { addYarnResources } from '../resource-calculator.js';
import type { CapacitySchedulerQueues } from './capacity-scheduler-queues.js';

export interface YarnSchedulerApplication {
  readonly queue: string;
  readonly user: string;
  readonly active: boolean;
}

export interface YarnSchedulerActivity {
  readonly queue: string;
  readonly user: string;
  readonly partition: string;
  readonly kind: 'used' | 'reserved' | 'pending';
  readonly resource: YarnResource;
  readonly count: number;
  readonly applicationMaster?: boolean;
}

export interface YarnSchedulerPartitionUsage {
  used: YarnResource;
  reserved: YarnResource;
  pending: YarnResource;
  amUsed: YarnResource;
  allocatedContainers: number;
  reservedContainers: number;
  pendingContainers: number;
}

export interface YarnSchedulerUsage {
  readonly partitions: Map<string, YarnSchedulerPartitionUsage>;
  active: number;
  pending: number;
  allocatedContainers: number;
  reservedContainers: number;
  pendingContainers: number;
}

export interface YarnSchedulerQueueUsage extends YarnSchedulerUsage {
  readonly users: Map<string, YarnSchedulerUsage>;
}

export interface YarnSchedulerUsageOptions {
  readonly queues: CapacitySchedulerQueues;
  readonly applications: readonly YarnSchedulerApplication[];
  readonly activities: readonly YarnSchedulerActivity[];
}

const zero: YarnResource = { memory: 0n, virtualCores: 0 };

export function createYarnSchedulerUsage(): YarnSchedulerUsage {
  return { partitions: new Map(), active: 0, pending: 0, allocatedContainers: 0, reservedContainers: 0, pendingContainers: 0 };
}

function addActivity(usage: YarnSchedulerUsage, activity: YarnSchedulerActivity): void {
  let partition = usage.partitions.get(activity.partition);
  if (partition === undefined) {
    partition = {
      used: zero, reserved: zero, pending: zero, amUsed: zero,
      allocatedContainers: 0, reservedContainers: 0, pendingContainers: 0,
    };
    usage.partitions.set(activity.partition, partition);
  }
  partition[activity.kind] = addYarnResources(partition[activity.kind], activity.resource);
  if (activity.kind === 'used') {
    usage.allocatedContainers += activity.count;
    partition.allocatedContainers += activity.count;
    if (activity.applicationMaster) partition.amUsed = addYarnResources(partition.amUsed, activity.resource);
  } else if (activity.kind === 'reserved') {
    usage.reservedContainers += activity.count;
    partition.reservedContainers += activity.count;
  } else {
    usage.pendingContainers += activity.count;
    partition.pendingContainers += activity.count;
  }
}

export function buildYarnSchedulerQueueUsage(options: YarnSchedulerUsageOptions): Map<string, YarnSchedulerQueueUsage> {
  const result = new Map<string, YarnSchedulerQueueUsage>();
  const forQueue = (path: string): YarnSchedulerQueueUsage => {
    let usage = result.get(path);
    if (usage === undefined) {
      usage = { ...createYarnSchedulerUsage(), users: new Map() };
      result.set(path, usage);
    }
    return usage;
  };
  const forUser = (usage: YarnSchedulerQueueUsage, user: string): YarnSchedulerUsage => {
    let result = usage.users.get(user);
    if (result === undefined) {
      result = createYarnSchedulerUsage();
      usage.users.set(user, result);
    }
    return result;
  };
  for (const application of options.applications) {
    for (const queue of options.queues.ancestors(application.queue)) {
      const usage = forQueue(queue.path);
      const user = forUser(usage, application.user);
      if (application.active) { usage.active++; user.active++; }
      else { usage.pending++; user.pending++; }
    }
  }
  for (const activity of options.activities) {
    for (const queue of options.queues.ancestors(activity.queue)) {
      const usage = forQueue(queue.path);
      addActivity(usage, activity);
      addActivity(forUser(usage, activity.user), activity);
    }
  }
  return result;
}
