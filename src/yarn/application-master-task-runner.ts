import { hostname } from 'node:os';
import { setTimeout as delay } from 'node:timers/promises';
import { IOException } from '../common/io/index.js';
import type { HadoopRpcToken } from '../common/ipc/index.js';
import { YarnConfiguration } from '../common/config/index.js';
import { YarnApplicationMasterClient } from './client/application-master-client.js';
import { YarnContainerManagementClient } from './client/container-management-client.js';
import {
  YarnFinalApplicationStatus,
  formatApplicationAttemptId,
  type YarnApplicationAttemptId,
  type YarnResource,
} from './protocol/application-client-protocol.js';
import {
  decodeContainer,
  decodeContainerStatus,
  encodeContainerId,
  encodeResourceRequest,
  YarnContainerState,
  type YarnContainer,
  type YarnContainerId,
  type YarnContainerStatus,
} from './protocol/scheduling-protocol.js';
import {
  encodeYarnContainerLaunchContext,
  type YarnContainerLaunchContext,
} from './protocol/container-management-protocol.js';
import {
  YARN_NM_TOKEN_KIND,
  decodeYarnNMToken,
  decodeYarnNMTokenIdentifier,
} from './protocol/nm-token.js';
import { decodeYarnAMRMTokenIdentifier } from './protocol/amrm-token.js';

const defaultHeartbeatIntervalMs = 1_000;
const defaultMaximumTaskAttempts = 4;
const defaultTaskPriority = 1;

export type YarnApplicationTaskState = 'PENDING' | 'RUNNING' | 'SUCCEEDED' | 'FAILED' | 'KILLED';

export interface YarnApplicationTaskLaunchInput {
  readonly taskId: string;
  readonly attempt: number;
  readonly container: YarnContainer;
}

export interface YarnApplicationTaskDefinition {
  readonly id: string;
  readonly createLaunchContext: (
    input: YarnApplicationTaskLaunchInput,
  ) => YarnContainerLaunchContext | Promise<YarnContainerLaunchContext>;
}

export interface YarnApplicationTaskStatus {
  readonly taskId: string;
  readonly state: YarnApplicationTaskState;
  readonly attempts: number;
  readonly containerId?: YarnContainerId;
  readonly diagnostics?: string;
}

export interface YarnApplicationMasterTaskProgress {
  readonly totalTasks: number;
  readonly succeededTasks: number;
  readonly failedTasks: number;
  readonly runningTasks: number;
  readonly progress: number;
}

export interface YarnApplicationMasterTaskRunnerOptions {
  readonly applicationAttemptId: YarnApplicationAttemptId;
  readonly amrmToken: HadoopRpcToken;
  readonly resource: YarnResource;
  readonly configuration?: YarnConfiguration;
  readonly priority?: number;
  readonly maximumAttempts?: number;
  readonly heartbeatIntervalMs?: number;
  readonly trackingUrl?: string;
  readonly signal?: AbortSignal;
  readonly onTaskStatus?: (status: YarnApplicationTaskStatus) => void | Promise<void>;
  readonly onProgress?: (progress: YarnApplicationMasterTaskProgress) => void | Promise<void>;
}

export interface YarnApplicationMasterTaskRunResult {
  readonly finalStatus: YarnFinalApplicationStatus;
  readonly diagnostics: string;
  readonly tasks: readonly YarnApplicationTaskStatus[];
}

interface MutableTaskStatus {
  readonly definition: YarnApplicationTaskDefinition;
  attempts: number;
  state: YarnApplicationTaskState;
  containerId: YarnContainerId | undefined;
  diagnostics: string | undefined;
}

interface TaskAssignment {
  readonly task: MutableTaskStatus;
  readonly container: YarnContainer;
}

/** Allocates, launches, monitors, and retries a uniform set of YARN task containers. */
export class YarnApplicationMasterTaskRunner {
  readonly #applicationAttemptId: YarnApplicationAttemptId;
  readonly #amrmToken: HadoopRpcToken;
  readonly #resource: YarnResource;
  readonly #configuration: YarnConfiguration;
  readonly #priority: number;
  readonly #maximumAttempts: number;
  readonly #heartbeatIntervalMs: number;
  readonly #trackingUrl: string | undefined;
  readonly #signal: AbortSignal | undefined;
  readonly #onTaskStatus: YarnApplicationMasterTaskRunnerOptions['onTaskStatus'];
  readonly #onProgress: YarnApplicationMasterTaskRunnerOptions['onProgress'];
  #started = false;

  constructor(options: YarnApplicationMasterTaskRunnerOptions) {
    this.#applicationAttemptId = options.applicationAttemptId;
    this.#amrmToken = options.amrmToken;
    this.#resource = options.resource;
    this.#configuration = options.configuration ?? new YarnConfiguration();
    this.#priority = options.priority ?? defaultTaskPriority;
    this.#maximumAttempts = options.maximumAttempts ?? defaultMaximumTaskAttempts;
    const configuredHeartbeatInterval = this.#configuration.getLong(
      'yarn.app.mapreduce.am.scheduler.heartbeat.interval-ms',
      BigInt(defaultHeartbeatIntervalMs),
    );
    this.#heartbeatIntervalMs = options.heartbeatIntervalMs ?? Number(configuredHeartbeatInterval);
    this.#trackingUrl = options.trackingUrl;
    this.#signal = options.signal;
    this.#onTaskStatus = options.onTaskStatus;
    this.#onProgress = options.onProgress;
    this.validateOptions();
  }

  async run(tasks: readonly YarnApplicationTaskDefinition[]): Promise<YarnApplicationMasterTaskRunResult> {
    if (this.#started) throw new IOException('A YARN ApplicationMaster task runner can only run once');
    this.#started = true;
    const taskStatuses = new Map<string, MutableTaskStatus>();
    for (const definition of tasks) {
      const taskId = definition.id.trim();
      if (taskId.length === 0) throw new RangeError('YARN application task ID must not be empty');
      if (taskId !== definition.id) throw new RangeError(`YARN application task ID has surrounding whitespace: ${definition.id}`);
      if (taskStatuses.has(taskId)) throw new RangeError(`YARN application task ID is repeated: ${taskId}`);
      if (typeof definition.createLaunchContext !== 'function') {
        throw new TypeError(`YARN application task ${taskId} is missing its launch-context factory`);
      }
      taskStatuses.set(taskId, {
        definition,
        attempts: 0,
        state: 'PENDING',
        containerId: undefined,
        diagnostics: undefined,
      });
    }

    const runningTasks = new Map<string, MutableTaskStatus>();
    const nodeTokens = new Map<string, HadoopRpcToken>();
    const containersToRelease = new Map<string, YarnContainerId>();
    let client: YarnApplicationMasterClient | undefined;
    let registered = false;
    let responseId = 0;
    let finalStatus = YarnFinalApplicationStatus.FAILED;
    let diagnostics = '';

    try {
      if (this.#signal?.aborted) throw new Error('ApplicationMaster task run was cancelled');
      client = await YarnApplicationMasterClient.connect({
        configuration: this.#configuration,
        token: this.#amrmToken,
      });
      const registration = await client.registerApplicationMaster({
        host: hostname(),
        rpcPort: 0,
        ...(this.#trackingUrl === undefined ? {} : { trackingUrl: this.#trackingUrl }),
      });
      registered = true;
      this.cacheNodeManagerTokens(registration.nmTokensFromPreviousAttempts, nodeTokens);
      if (registration.containersFromPreviousAttempts.length > 0) {
        throw new IOException(
          'ApplicationMaster task recovery requires a task-state store for containers from previous attempts',
        );
      }
      this.validateMaximumCapability(registration.maximumCapability);
      for (const task of taskStatuses.values()) await this.notifyTaskStatus(task);

      while (true) {
        if (this.#signal?.aborted) throw new Error('ApplicationMaster task run was cancelled');
        const pendingCount = countTaskState(taskStatuses, 'PENDING');
        const allocateResponse = await client.allocate({
          asks: [encodeResourceRequest({
            priority: this.#priority,
            resourceName: '*',
            capability: this.#resource,
            numContainers: pendingCount,
            relaxLocality: true,
            allocationRequestId: -1n,
          })],
          releases: [...containersToRelease.values()].map(encodeContainerId),
          responseId,
          progress: getTaskProgress(taskStatuses).progress,
          ...(this.#trackingUrl === undefined ? {} : { trackingUrl: this.#trackingUrl }),
        });
        responseId = allocateResponse.responseId;
        containersToRelease.clear();
        this.cacheNodeManagerTokens(allocateResponse.nmTokens, nodeTokens);

        await this.processCompletedContainers(
          allocateResponse.completedContainerStatuses,
          taskStatuses,
          runningTasks,
        );
        if (hasFailedTask(taskStatuses)) {
          this.releaseUnassignedContainers(allocateResponse.allocatedContainers, containersToRelease);
          break;
        }

        await this.startAllocatedContainers(
          allocateResponse.allocatedContainers,
          taskStatuses,
          runningTasks,
          nodeTokens,
          containersToRelease,
        );
        await this.#onProgress?.(getTaskProgress(taskStatuses));

        if (hasFailedTask(taskStatuses)) break;
        if (countTaskState(taskStatuses, 'SUCCEEDED') === taskStatuses.size) {
          finalStatus = YarnFinalApplicationStatus.SUCCEEDED;
          break;
        }
        await waitForHeartbeat(this.#heartbeatIntervalMs, this.#signal);
      }

      if (finalStatus !== YarnFinalApplicationStatus.SUCCEEDED) {
        finalStatus = YarnFinalApplicationStatus.FAILED;
        diagnostics = getFailedTaskDiagnostics(taskStatuses);
      }
    } catch (error) {
      finalStatus = this.#signal?.aborted
        ? YarnFinalApplicationStatus.KILLED
        : YarnFinalApplicationStatus.FAILED;
      diagnostics = errorMessage(error);
    } finally {
      if (client !== undefined && registered) {
        if (finalStatus !== YarnFinalApplicationStatus.SUCCEEDED) {
          const outstandingContainerIds = [
            ...containersToRelease.values(),
            ...[...runningTasks.values()]
              .map((task) => task.containerId)
              .filter((containerId): containerId is YarnContainerId => containerId !== undefined),
          ];
          this.markUnfinishedTasksKilled(taskStatuses, runningTasks);
          try {
            await client.allocate({
              asks: [encodeResourceRequest({
                priority: this.#priority,
                resourceName: '*',
                capability: this.#resource,
                numContainers: 0,
                relaxLocality: true,
                allocationRequestId: -1n,
              })],
              releases: uniqueContainerIds(outstandingContainerIds).map(encodeContainerId),
              responseId,
              progress: getTaskProgress(taskStatuses).progress,
              ...(this.#trackingUrl === undefined ? {} : { trackingUrl: this.#trackingUrl }),
            });
          } catch (error) {
            diagnostics = appendDiagnostic(diagnostics, `Could not release task containers: ${errorMessage(error)}`);
          }
        }
        try {
          const finishResponse = await client.finishApplicationMaster({
            finalStatus,
            ...(diagnostics.length === 0 ? {} : { diagnostics }),
            ...(this.#trackingUrl === undefined ? {} : { trackingUrl: this.#trackingUrl }),
          });
          if (!finishResponse.isUnregistered) {
            diagnostics = appendDiagnostic(diagnostics, 'ResourceManager did not confirm ApplicationMaster unregistration');
            if (finalStatus === YarnFinalApplicationStatus.SUCCEEDED) finalStatus = YarnFinalApplicationStatus.FAILED;
          }
        } catch (error) {
          diagnostics = appendDiagnostic(diagnostics, `Could not unregister ApplicationMaster: ${errorMessage(error)}`);
          if (finalStatus === YarnFinalApplicationStatus.SUCCEEDED) finalStatus = YarnFinalApplicationStatus.FAILED;
        }
      }
      client?.close();
    }

    return {
      finalStatus,
      diagnostics,
      tasks: [...taskStatuses.values()].map(toTaskStatus),
    };
  }

  private validateOptions(): void {
    if (!Number.isSafeInteger(this.#priority) || this.#priority < 0) {
      throw new RangeError(`YARN task priority must be a non-negative safe integer: ${this.#priority}`);
    }
    if (!Number.isSafeInteger(this.#maximumAttempts) || this.#maximumAttempts < 1) {
      throw new RangeError(`Maximum YARN task attempts must be a positive safe integer: ${this.#maximumAttempts}`);
    }
    if (!Number.isSafeInteger(this.#heartbeatIntervalMs) || this.#heartbeatIntervalMs < 1) {
      throw new RangeError(`YARN ApplicationMaster heartbeat interval must be positive: ${this.#heartbeatIntervalMs}`);
    }
    if (this.#resource.memory <= 0n || !Number.isSafeInteger(this.#resource.virtualCores)
      || this.#resource.virtualCores <= 0) {
      throw new RangeError('YARN task container resource must include positive memory and virtual cores');
    }
    const tokenAttempt = decodeYarnAMRMTokenIdentifier(this.#amrmToken.identifier).applicationAttemptId;
    if (!sameApplicationAttempt(tokenAttempt, this.#applicationAttemptId)) {
      throw new IOException(
        `AMRM token belongs to ${formatApplicationAttemptId(tokenAttempt)}, expected `
          + formatApplicationAttemptId(this.#applicationAttemptId),
      );
    }
  }

  private validateMaximumCapability(maximumCapability: YarnResource | undefined): void {
    if (maximumCapability === undefined) return;
    if (this.#resource.memory > maximumCapability.memory
      || this.#resource.virtualCores > maximumCapability.virtualCores) {
      throw new IOException(
        `Requested task resource ${this.#resource.memory} MB/${this.#resource.virtualCores} vcores exceeds `
          + `the ResourceManager maximum ${maximumCapability.memory} MB/${maximumCapability.virtualCores} vcores`,
      );
    }
  }

  private cacheNodeManagerTokens(
    encodedTokens: readonly Uint8Array[],
    nodeTokens: Map<string, HadoopRpcToken>,
  ): void {
    for (const encodedToken of encodedTokens) {
      const token = decodeYarnNMToken(encodedToken);
      if (token.token.kind !== YARN_NM_TOKEN_KIND) continue;
      const identifier = decodeYarnNMTokenIdentifier(token.token.identifier);
      if (identifier.nodeId.host !== token.nodeId.host || identifier.nodeId.port !== token.nodeId.port) {
        throw new IOException('YARN NodeManager token identifier does not match its NodeManager address');
      }
      nodeTokens.set(nodeManagerKey(token.nodeId), {
        identifier: Buffer.from(token.token.identifier),
        password: Buffer.from(token.token.password),
        effectiveUser: formatApplicationAttemptId(identifier.applicationAttemptId),
      });
    }
  }

  private async processCompletedContainers(
    encodedStatuses: readonly Uint8Array[],
    taskStatuses: Map<string, MutableTaskStatus>,
    runningTasks: Map<string, MutableTaskStatus>,
  ): Promise<void> {
    for (const encodedStatus of encodedStatuses) {
      const status = decodeContainerStatus(encodedStatus);
      if (status.state !== YarnContainerState.COMPLETE) continue;
      const key = containerKey(status.containerId);
      const task = runningTasks.get(key);
      if (task === undefined) continue;
      runningTasks.delete(key);
      task.containerId = undefined;
      if (status.exitStatus === 0) {
        task.state = 'SUCCEEDED';
        task.diagnostics = status.diagnostics;
      } else {
        this.markAttemptFailed(task, status, `Container exited with status ${status.exitStatus ?? 'unknown'}`);
      }
      await this.notifyTaskStatus(task);
    }
  }

  private async startAllocatedContainers(
    encodedContainers: readonly Uint8Array[],
    taskStatuses: Map<string, MutableTaskStatus>,
    runningTasks: Map<string, MutableTaskStatus>,
    nodeTokens: ReadonlyMap<string, HadoopRpcToken>,
    containersToRelease: Map<string, YarnContainerId>,
  ): Promise<void> {
    const pendingTasks = [...taskStatuses.values()].filter((task) => task.state === 'PENDING');
    const assignments: TaskAssignment[] = [];
    for (const encodedContainer of encodedContainers) {
      const container = decodeContainer(encodedContainer);
      if (!sameApplicationAttempt(container.id.applicationAttemptId, this.#applicationAttemptId)) {
        throw new IOException(`ResourceManager allocated a container from an unexpected attempt: ${containerKey(container.id)}`);
      }
      const task = pendingTasks.shift();
      if (task === undefined) {
        containersToRelease.set(containerKey(container.id), container.id);
        continue;
      }
      task.attempts += 1;
      task.state = 'RUNNING';
      task.containerId = container.id;
      task.diagnostics = undefined;
      runningTasks.set(containerKey(container.id), task);
      assignments.push({ task, container });
      await this.notifyTaskStatus(task);
    }

    const assignmentsByNode = groupByNodeManager(assignments);
    for (const [nodeKey, nodeAssignments] of assignmentsByNode) {
      const nodeToken = nodeTokens.get(nodeKey);
      if (nodeToken === undefined) {
        for (const assignment of nodeAssignments) {
          await this.failLaunch(assignment, runningTasks, containersToRelease,
            `ResourceManager did not provide a NodeManager token for ${nodeKey}`);
        }
        continue;
      }
      await this.startContainersOnNode(nodeAssignments, nodeToken, runningTasks, containersToRelease);
    }
  }

  private async startContainersOnNode(
    assignments: readonly TaskAssignment[],
    nodeToken: HadoopRpcToken,
    runningTasks: Map<string, MutableTaskStatus>,
    containersToRelease: Map<string, YarnContainerId>,
  ): Promise<void> {
    const first = assignments[0];
    if (first === undefined) return;
    const nodeId = first.container.nodeId;
    const requests: {
      readonly assignment: TaskAssignment;
      readonly launchContext: Buffer;
      readonly containerToken: NonNullable<YarnContainer['containerToken']>;
    }[] = [];
    for (const assignment of assignments) {
      const containerToken = assignment.container.containerToken;
      if (containerToken === undefined) {
        await this.failLaunch(assignment, runningTasks, containersToRelease,
          `Allocated container ${containerKey(assignment.container.id)} has no container token`);
        continue;
      }
      try {
        const launchContext = await assignment.task.definition.createLaunchContext({
          taskId: assignment.task.definition.id,
          attempt: assignment.task.attempts,
          container: assignment.container,
        });
        requests.push({
          assignment,
          launchContext: encodeYarnContainerLaunchContext(launchContext),
          containerToken,
        });
      } catch (error) {
        await this.failLaunch(assignment, runningTasks, containersToRelease, errorMessage(error));
      }
    }
    if (requests.length === 0) return;

    let client: YarnContainerManagementClient | undefined;
    try {
      client = await YarnContainerManagementClient.connect({
        host: nodeId.host,
        port: nodeId.port,
        token: nodeToken,
      });
      const response = await client.startContainers(requests.map((request) => ({
        launchContext: request.launchContext,
        containerToken: request.containerToken,
      })));
      const succeeded = new Set(response.succeededRequests.map(containerKey));
      const failures = new Map(response.failedRequests.map((failure) => [
        containerKey(failure.containerId),
        `${failure.exceptionClass}: ${failure.message}`,
      ] as const));
      for (const request of requests) {
        const key = containerKey(request.assignment.container.id);
        if (failures.has(key)) {
          await this.failLaunch(request.assignment, runningTasks, containersToRelease, failures.get(key)!);
        } else if (!succeeded.has(key)) {
          await this.failLaunch(request.assignment, runningTasks, containersToRelease,
            `NodeManager did not confirm container ${key} startup`);
        }
      }
    } catch (error) {
      for (const request of requests) {
        await this.failLaunch(request.assignment, runningTasks, containersToRelease, errorMessage(error));
      }
    } finally {
      client?.close();
    }
  }

  private async failLaunch(
    assignment: TaskAssignment,
    runningTasks: Map<string, MutableTaskStatus>,
    containersToRelease: Map<string, YarnContainerId>,
    diagnostic: string,
  ): Promise<void> {
    const containerId = assignment.container.id;
    const key = containerKey(containerId);
    runningTasks.delete(key);
    containersToRelease.set(key, containerId);
    assignment.task.containerId = undefined;
    this.markAttemptFailed(assignment.task, undefined, diagnostic);
    await this.notifyTaskStatus(assignment.task);
  }

  private markAttemptFailed(task: MutableTaskStatus, status: YarnContainerStatus | undefined, diagnostic: string): void {
    const detail = status?.diagnostics;
    task.diagnostics = detail === undefined || detail.length === 0
      ? diagnostic
      : `${diagnostic}: ${detail}`;
    task.state = task.attempts < this.#maximumAttempts ? 'PENDING' : 'FAILED';
  }

  private releaseUnassignedContainers(
    encodedContainers: readonly Uint8Array[],
    containersToRelease: Map<string, YarnContainerId>,
  ): void {
    for (const encodedContainer of encodedContainers) {
      const containerId = decodeContainer(encodedContainer).id;
      containersToRelease.set(containerKey(containerId), containerId);
    }
  }

  private markUnfinishedTasksKilled(
    taskStatuses: Map<string, MutableTaskStatus>,
    runningTasks: Map<string, MutableTaskStatus>,
  ): void {
    for (const task of taskStatuses.values()) {
      if (task.state === 'PENDING' || task.state === 'RUNNING') task.state = 'KILLED';
    }
    runningTasks.clear();
  }

  private async notifyTaskStatus(task: MutableTaskStatus): Promise<void> {
    await this.#onTaskStatus?.(toTaskStatus(task));
  }
}

function countTaskState(tasks: ReadonlyMap<string, MutableTaskStatus>, state: YarnApplicationTaskState): number {
  let count = 0;
  for (const task of tasks.values()) if (task.state === state) count += 1;
  return count;
}

function getTaskProgress(tasks: ReadonlyMap<string, MutableTaskStatus>): YarnApplicationMasterTaskProgress {
  const succeededTasks = countTaskState(tasks, 'SUCCEEDED');
  const totalTasks = tasks.size;
  return {
    totalTasks,
    succeededTasks,
    failedTasks: countTaskState(tasks, 'FAILED'),
    runningTasks: countTaskState(tasks, 'RUNNING'),
    progress: totalTasks === 0 ? 1 : succeededTasks / totalTasks,
  };
}

function hasFailedTask(tasks: ReadonlyMap<string, MutableTaskStatus>): boolean {
  return countTaskState(tasks, 'FAILED') > 0;
}

function getFailedTaskDiagnostics(tasks: ReadonlyMap<string, MutableTaskStatus>): string {
  return [...tasks.values()]
    .filter((task) => task.state === 'FAILED')
    .map((task) => `${task.definition.id}: ${task.diagnostics ?? 'task failed after all attempts'}`)
    .join('\n');
}

function toTaskStatus(task: MutableTaskStatus): YarnApplicationTaskStatus {
  return {
    taskId: task.definition.id,
    state: task.state,
    attempts: task.attempts,
    ...(task.containerId === undefined ? {} : { containerId: task.containerId }),
    ...(task.diagnostics === undefined ? {} : { diagnostics: task.diagnostics }),
  };
}

function groupByNodeManager(assignments: readonly TaskAssignment[]): Map<string, TaskAssignment[]> {
  const groups = new Map<string, TaskAssignment[]>();
  for (const assignment of assignments) {
    const key = nodeManagerKey(assignment.container.nodeId);
    const group = groups.get(key);
    if (group === undefined) groups.set(key, [assignment]);
    else group.push(assignment);
  }
  return groups;
}

function nodeManagerKey(nodeId: { readonly host: string; readonly port: number }): string {
  return `${nodeId.host}:${nodeId.port}`;
}

function containerKey(containerId: YarnContainerId): string {
  return `${formatApplicationAttemptId(containerId.applicationAttemptId)}_${containerId.id}`;
}

function uniqueContainerIds(containerIds: readonly YarnContainerId[]): YarnContainerId[] {
  const unique = new Map<string, YarnContainerId>();
  for (const containerId of containerIds) unique.set(containerKey(containerId), containerId);
  return [...unique.values()];
}

function sameApplicationAttempt(left: YarnApplicationAttemptId, right: YarnApplicationAttemptId): boolean {
  return left.attemptId === right.attemptId
    && left.applicationId.id === right.applicationId.id
    && left.applicationId.clusterTimestamp === right.applicationId.clusterTimestamp;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function appendDiagnostic(current: string, additional: string): string {
  return current.length === 0 ? additional : `${current}\n${additional}`;
}

async function waitForHeartbeat(intervalMs: number, signal: AbortSignal | undefined): Promise<void> {
  if (signal === undefined) {
    await delay(intervalMs);
    return;
  }
  if (signal.aborted) return;
  await new Promise<void>((resolve) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener('abort', finish);
      resolve();
    };
    const timer = setTimeout(finish, intervalMs);
    signal.addEventListener('abort', finish, { once: true });
    if (signal.aborted) finish();
  });
}
