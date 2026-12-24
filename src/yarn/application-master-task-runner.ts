import { hostname } from 'node:os';
import { performance } from 'node:perf_hooks';
import { setTimeout as delay } from 'node:timers/promises';
import { IOException } from '../common/io/index.js';
import {
  HadoopRpcAuthenticationException,
  RemoteRpcException,
  type HadoopRpcToken,
} from '../common/ipc/index.js';
import { YarnConfiguration } from '../common/config/index.js';
import { YarnApplicationMasterClient } from './client/application-master-client.js';
import { YarnContainerManagementClient } from './client/container-management-client.js';
import {
  YarnApplicationMasterCommand,
  type YarnAllocateRequest,
  type YarnAllocateResponse,
} from './protocol/application-master-protocol.js';
import {
  YarnFinalApplicationStatus,
  formatApplicationAttemptId,
  type YarnApplicationAttemptId,
  type YarnResource,
} from './protocol/application-client-protocol.js';
import {
  decodeContainer,
  decodeContainerStatus,
  decodeYarnContainerToken,
  encodeContainerId,
  encodeResourceRequest,
  YarnContainerExitStatus,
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
import { decodeYarnAMRMTokenIdentifier, YARN_AMRM_TOKEN_KIND } from './protocol/amrm-token.js';
import { decodeYarnStrictPreemptionMessage } from './protocol/preemption-protocol.js';

const defaultHeartbeatIntervalMs = 1_000;
const defaultMaximumTaskAttempts = 4;
const defaultTaskPriority = 1;
const defaultResourceManagerConnectMaxWaitMs = 900_000;
const defaultResourceManagerConnectRetryIntervalMs = 30_000;

export type YarnApplicationTaskState = 'PENDING' | 'RUNNING' | 'SUCCEEDED' | 'FAILED' | 'KILLED';

export interface YarnApplicationTaskLaunchInput {
  readonly taskId: string;
  readonly attempt: number;
  readonly container: YarnContainer;
}

export interface YarnApplicationTaskDefinition {
  readonly id: string;
  /** Tasks in a later stage start after all earlier stages succeed. */
  readonly stage?: number;
  readonly maximumAttempts?: number;
  readonly createLaunchContext: (
    input: YarnApplicationTaskLaunchInput,
  ) => YarnContainerLaunchContext | Promise<YarnContainerLaunchContext>;
}

export interface YarnApplicationTaskStatus {
  readonly taskId: string;
  readonly state: YarnApplicationTaskState;
  readonly attempts: number;
  readonly failedAttempts?: number;
  readonly interruptedAttempts?: number;
  /** Attempt selected as the task's successful result. */
  readonly successfulAttempt?: number;
  readonly containerId?: YarnContainerId;
  readonly diagnostics?: string;
  /** Transient updates delivered with this status, in attempt order. */
  readonly attemptUpdates?: readonly YarnApplicationTaskAttemptUpdate[];
}

export interface YarnApplicationTaskAttemptUpdate {
  readonly attempt: number;
  readonly state: 'STARTED' | 'SUCCEEDED' | 'FAILED' | 'KILLED';
  readonly timeMs: number;
  readonly containerId: YarnContainerId;
  readonly nodeId: YarnContainer['nodeId'];
  readonly diagnostics?: string;
}

/** A started attempt saved by the caller before an ApplicationMaster restart. */
export interface YarnRetainedTaskAttempt {
  readonly taskId: string;
  readonly attempt: number;
  readonly containerId: YarnContainerId;
  readonly nodeId: YarnContainer['nodeId'];
  /** Unix time in milliseconds from the original STARTED update. */
  readonly startedAtMs: number;
}

export interface YarnRunningTask {
  readonly taskId: string;
  readonly stage: number;
  readonly speculationRequested: boolean;
  readonly attempts: readonly {
    readonly attempt: number;
    /** Monotonic time from performance.now() in the application master. */
    readonly startedAtMs: number;
  }[];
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
  /** Maximum number of failed attempts; YARN interruptions do not count toward this limit. */
  readonly maximumAttempts?: number;
  /** Optional limit on retries after YARN interrupts a container. */
  readonly maximumInfrastructureRetries?: number;
  readonly heartbeatIntervalMs?: number;
  readonly trackingUrl?: string;
  readonly signal?: AbortSignal;
  /** Task state restored by the caller before this application attempt starts. */
  readonly initialTaskStatuses?: ReadonlyMap<string, YarnApplicationTaskStatus>;
  /** Saved running attempts to reconcile with containers returned by the ResourceManager. */
  readonly retainedTaskAttempts?: readonly YarnRetainedTaskAttempt[];
  /** Maximum number of independent task status updates to await together. */
  readonly statusUpdateConcurrency?: number;
  /** Select running tasks for a second attempt. Each task can have two active attempts. */
  readonly selectSpeculativeTasks?: (tasks: readonly YarnRunningTask[]) => readonly string[] | Promise<readonly string[]>;
  readonly onTaskStatus?: (status: YarnApplicationTaskStatus) => void | Promise<void>;
  readonly onProgress?: (progress: YarnApplicationMasterTaskProgress) => void | Promise<void>;
  readonly onTasksComplete?: (signal: AbortSignal) => void | Promise<void>;
  /** Called once before the application master unregisters when the run did not succeed. */
  readonly onTasksStopped?: (result: YarnApplicationMasterTaskRunResult) => void | Promise<void>;
}

export interface YarnApplicationMasterTaskRunResult {
  readonly finalStatus: YarnFinalApplicationStatus;
  readonly diagnostics: string;
  readonly tasks: readonly YarnApplicationTaskStatus[];
}

interface MutableTaskStatus {
  readonly definition: YarnApplicationTaskDefinition;
  attempts: number;
  failedAttempts: number;
  interruptedAttempts: number;
  state: YarnApplicationTaskState;
  containerId: YarnContainerId | undefined;
  successfulAttempt: number | undefined;
  readonly activeAttempts: Map<string, {
    containerId: YarnContainerId; nodeId: YarnContainer['nodeId']; attempt: number; startedAtMs: number;
  }>;
  diagnostics: string | undefined;
}

interface TaskAssignment {
  readonly task: MutableTaskStatus;
  readonly container: YarnContainer;
  readonly attempt: number;
}

/** Allocates, launches, monitors, and retries a uniform set of YARN task containers. */
export class YarnApplicationMasterTaskRunner {
  readonly #applicationAttemptId: YarnApplicationAttemptId;
  readonly #amrmToken: HadoopRpcToken;
  readonly #resource: YarnResource;
  readonly #configuration: YarnConfiguration;
  readonly #priority: number;
  readonly #maximumAttempts: number;
  readonly #maximumInfrastructureRetries: number | undefined;
  readonly #heartbeatIntervalMs: number;
  readonly #resourceManagerConnectMaxWaitMs: number;
  readonly #resourceManagerConnectRetryIntervalMs: number;
  readonly #trackingUrl: string | undefined;
  readonly #signal: AbortSignal | undefined;
  readonly #initialTaskStatuses: YarnApplicationMasterTaskRunnerOptions['initialTaskStatuses'];
  readonly #retainedTaskAttempts: readonly YarnRetainedTaskAttempt[];
  readonly #statusUpdateConcurrency: number;
  readonly #selectSpeculativeTasks: YarnApplicationMasterTaskRunnerOptions['selectSpeculativeTasks'];
  readonly #notificationQueues = new Map<string, Promise<void>>();
  readonly #onTaskStatus: YarnApplicationMasterTaskRunnerOptions['onTaskStatus'];
  readonly #onProgress: YarnApplicationMasterTaskRunnerOptions['onProgress'];
  readonly #onTasksComplete: YarnApplicationMasterTaskRunnerOptions['onTasksComplete'];
  readonly #onTasksStopped: YarnApplicationMasterTaskRunnerOptions['onTasksStopped'];
  #started = false;

  constructor(options: YarnApplicationMasterTaskRunnerOptions) {
    this.#applicationAttemptId = options.applicationAttemptId;
    this.#amrmToken = options.amrmToken;
    this.#resource = options.resource;
    this.#configuration = options.configuration ?? new YarnConfiguration();
    this.#priority = options.priority ?? defaultTaskPriority;
    this.#maximumAttempts = options.maximumAttempts ?? defaultMaximumTaskAttempts;
    this.#maximumInfrastructureRetries = options.maximumInfrastructureRetries;
    const configuredHeartbeatInterval = this.#configuration.getLong(
      'yarn.app.mapreduce.am.scheduler.heartbeat.interval-ms',
      BigInt(defaultHeartbeatIntervalMs),
    );
    this.#heartbeatIntervalMs = options.heartbeatIntervalMs ?? Number(configuredHeartbeatInterval);
    this.#resourceManagerConnectMaxWaitMs = Number(this.#configuration.getLong(
      'yarn.resourcemanager.connect.max-wait.ms', BigInt(defaultResourceManagerConnectMaxWaitMs),
    ));
    this.#resourceManagerConnectRetryIntervalMs = Number(this.#configuration.getLong(
      'yarn.resourcemanager.connect.retry-interval.ms', BigInt(defaultResourceManagerConnectRetryIntervalMs),
    ));
    this.#trackingUrl = options.trackingUrl;
    this.#signal = options.signal;
    this.#initialTaskStatuses = options.initialTaskStatuses;
    this.#retainedTaskAttempts = options.retainedTaskAttempts ?? [];
    this.#statusUpdateConcurrency = options.statusUpdateConcurrency ?? 1;
    this.#selectSpeculativeTasks = options.selectSpeculativeTasks;
    this.#onTaskStatus = options.onTaskStatus;
    this.#onProgress = options.onProgress;
    this.#onTasksComplete = options.onTasksComplete;
    this.#onTasksStopped = options.onTasksStopped;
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
      if (definition.stage !== undefined && (!Number.isSafeInteger(definition.stage) || definition.stage < 0)) {
        throw new RangeError(`YARN application task ${taskId} has an invalid stage: ${definition.stage}`);
      }
      if (definition.maximumAttempts !== undefined
        && (!Number.isSafeInteger(definition.maximumAttempts) || definition.maximumAttempts < 1)) {
        throw new RangeError('YARN application task ' + taskId + ' has an invalid maximum attempts');
      }
      if (typeof definition.createLaunchContext !== 'function') {
        throw new TypeError(`YARN application task ${taskId} is missing its launch-context factory`);
      }
      const initial = this.#initialTaskStatuses?.get(taskId);
      const attempts = initial?.attempts ?? 0;
      const failedAttempts = initial?.failedAttempts ?? 0;
      const interruptedAttempts = initial?.interruptedAttempts ?? 0;
      if (initial !== undefined && (initial.taskId !== taskId
        || !['PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED'].includes(initial.state)
        || !Number.isSafeInteger(attempts) || attempts < 0 || attempts >= 0x7fffffff
        || !Number.isSafeInteger(failedAttempts) || failedAttempts < 0
        || !Number.isSafeInteger(interruptedAttempts) || interruptedAttempts < 0
        || failedAttempts + interruptedAttempts > attempts
        || (initial.state === 'RUNNING' && failedAttempts + interruptedAttempts >= attempts)
        || (initial.successfulAttempt !== undefined && (initial.state !== 'SUCCEEDED'
          || !Number.isSafeInteger(initial.successfulAttempt) || initial.successfulAttempt < 1
          || initial.successfulAttempt > attempts))
        || (initial.state !== 'PENDING' && attempts === 0))) {
        throw new RangeError('Invalid restored YARN task status: ' + taskId);
      }
      taskStatuses.set(taskId, {
        definition,
        attempts,
        failedAttempts,
        interruptedAttempts,
        state: initial?.state ?? 'PENDING',
        containerId: undefined,
        successfulAttempt: initial?.successfulAttempt ?? (initial?.state === 'SUCCEEDED' ? attempts : undefined),
        activeAttempts: new Map(),
        diagnostics: initial?.diagnostics,
      });
    }
    for (const taskId of this.#initialTaskStatuses?.keys() ?? []) {
      if (!taskStatuses.has(taskId)) throw new RangeError('Unknown restored YARN task: ' + taskId);
    }

    const runningTasks = new Map<string, MutableTaskStatus>();
    const retained = new Map<string, YarnRetainedTaskAttempt>();
    const retainedCounts = new Map<string, Set<number>>();
    for (const entry of this.#retainedTaskAttempts) {
      const task = taskStatuses.get(entry.taskId);
      const container = entry.containerId.applicationAttemptId;
      const application = this.#applicationAttemptId;
      const attempts = retainedCounts.get(entry.taskId) ?? new Set<number>();
      const key = containerKey(entry.containerId);
      if (task?.state !== 'RUNNING' || !Number.isSafeInteger(entry.attempt) || entry.attempt < 1
        || entry.attempt > task.attempts || attempts.has(entry.attempt) || retained.has(key)
        || !Number.isSafeInteger(entry.startedAtMs) || entry.startedAtMs < 0
        || container.applicationId.id !== application.applicationId.id
        || container.applicationId.clusterTimestamp !== application.applicationId.clusterTimestamp
        || container.attemptId >= application.attemptId || container.attemptId < 1
        || attempts.size + 1 > task.attempts - task.failedAttempts - task.interruptedAttempts) {
        throw new RangeError('Invalid retained YARN task attempt: ' + entry.taskId);
      }
      attempts.add(entry.attempt);
      retainedCounts.set(entry.taskId, attempts);
      retained.set(key, entry);
    }
    const recoveryUpdates = new Map<string, YarnApplicationTaskAttemptUpdate[]>();
    let reconciled = false;
    const nodeTokens = new Map<string, HadoopRpcToken>();
    const containersToRelease = new Map<string, YarnContainerId>();
    const pendingLaunchFailures = new Map<string, string>();
    const speculationRequests = new Set<string>();
    let client: YarnApplicationMasterClient | undefined;
    let amrmToken = this.#amrmToken;
    let registered = false;
    let responseId = 0;
    let resyncDeadline: number | undefined;
    let finalStatus = YarnFinalApplicationStatus.FAILED;
    let diagnostics = '';
    const currentResult = (): YarnApplicationMasterTaskRunResult => ({
      finalStatus, diagnostics, tasks: [...taskStatuses.values()].map(toTaskStatus),
    });

    const getClient = async (deadline: number): Promise<YarnApplicationMasterClient> => {
      client ??= await this.connectToResourceManager(amrmToken, deadline);
      return client;
    };
    const closeClient = (): void => {
      client?.close();
      client = undefined;
    };
    const register = async (deadline: number): Promise<void> => {
      const activeClient = await getClient(deadline);
      const registration = await activeClient.registerApplicationMaster({
        host: hostname(),
        rpcPort: 0,
        ...(this.#trackingUrl === undefined ? {} : { trackingUrl: this.#trackingUrl }),
      }, { timeoutMs: this.resourceManagerRpcTimeout(deadline) });
      registered = true;
      responseId = 0;
      this.cacheNodeManagerTokens(registration.nmTokensFromPreviousAttempts, nodeTokens);
      this.validateMaximumCapability(registration.maximumCapability);
      const recovered = new Set<string>();
      for (const encoded of registration.containersFromPreviousAttempts) {
        const container = decodeContainer(encoded);
        const owner = container.id.applicationAttemptId.applicationId;
        const application = this.#applicationAttemptId.applicationId;
        if (owner.id !== application.id || owner.clusterTimestamp !== application.clusterTimestamp) {
          throw new IOException('ResourceManager returned a container from another application');
        }
        const key = containerKey(container.id);
        if (runningTasks.has(key)) continue;
        const saved = reconciled ? undefined : retained.get(key);
        if (saved === undefined) {
          containersToRelease.set(key, container.id);
          continue;
        }
        const task = taskStatuses.get(saved.taskId)!;
        task.activeAttempts.set(key, {
          containerId: container.id, nodeId: container.nodeId, attempt: saved.attempt,
          startedAtMs: performance.now() - Math.max(0, Date.now() - saved.startedAtMs),
        });
        task.containerId ??= container.id;
        runningTasks.set(key, task);
        recovered.add(key);
      }
      if (!reconciled) {
        for (const [key, saved] of retained) {
          if (recovered.has(key)) continue;
          const updates = recoveryUpdates.get(saved.taskId) ?? [];
          updates.push({
            attempt: saved.attempt, state: 'KILLED', timeMs: Date.now(), containerId: saved.containerId,
            nodeId: saved.nodeId, diagnostics: 'Container was not retained after the application restart',
          });
          recoveryUpdates.set(saved.taskId, updates);
        }
        for (const task of taskStatuses.values()) {
          if (task.state !== 'RUNNING') continue;
          const missing = task.attempts - task.failedAttempts - task.interruptedAttempts - task.activeAttempts.size;
          if (missing <= 0) continue;
          task.interruptedAttempts += missing;
          task.diagnostics = 'Container was not retained after the application restart';
          if (task.activeAttempts.size === 0) {
            const limit = task.definition.maximumAttempts ?? this.#maximumAttempts;
            task.state = task.failedAttempts < limit && (this.#maximumInfrastructureRetries === undefined
              || task.interruptedAttempts <= this.#maximumInfrastructureRetries) ? 'PENDING' : 'FAILED';
          }
        }
        reconciled = true;
      }
    };

    const allocate = async (request: YarnAllocateRequest): Promise<YarnAllocateResponse> => {
      const deadline = performance.now() + this.#resourceManagerConnectMaxWaitMs;
      for (;;) {
        if (this.#signal?.aborted) throw new IOException('ApplicationMaster task run was cancelled');
        try {
          const activeClient = await getClient(deadline);
          return await activeClient.allocate(request, { timeoutMs: this.resourceManagerRpcTimeout(deadline) });
        } catch (error) {
          if (!isResourceManagerConnectionError(error)) throw error;
          closeClient();
          const remaining = deadline - performance.now();
          if (remaining <= 0) throw error;
          await waitForHeartbeat(Math.min(this.#resourceManagerConnectRetryIntervalMs, remaining), this.#signal);
        }
      }
    };

    const resync = async (): Promise<void> => {
      if (resyncDeadline === undefined) {
        resyncDeadline = performance.now() + this.#resourceManagerConnectMaxWaitMs;
      } else {
        const remaining = resyncDeadline - performance.now();
        if (remaining <= 0) throw new IOException('ResourceManager repeatedly requested ApplicationMaster resynchronization');
        await waitForHeartbeat(Math.min(this.#resourceManagerConnectRetryIntervalMs, remaining), this.#signal);
      }
      if (this.#signal?.aborted) throw new IOException('ApplicationMaster task run was cancelled');
      registered = false;
      await register(resyncDeadline);
    };

    const finish = async (): Promise<void> => {
      const deadline = performance.now() + this.#resourceManagerConnectMaxWaitMs;
      for (;;) {
        const activeClient = await getClient(deadline);
        let unregistered: boolean;
        try {
          const response = await activeClient.finishApplicationMaster({
            finalStatus,
            ...(diagnostics.length === 0 ? {} : { diagnostics }),
            ...(this.#trackingUrl === undefined ? {} : { trackingUrl: this.#trackingUrl }),
          }, { timeoutMs: this.resourceManagerRpcTimeout(deadline) });
          unregistered = response.isUnregistered;
        } catch (error) {
          if (!isResourceManagerConnectionError(error)) throw error;
          closeClient();
          const remaining = deadline - performance.now();
          if (remaining <= 0 || this.#signal?.aborted) throw error;
          await waitForHeartbeat(Math.min(this.#resourceManagerConnectRetryIntervalMs, remaining), this.#signal);
          continue;
        }
        if (unregistered) return;
        const remaining = deadline - performance.now();
        if (remaining <= 0 || this.#signal?.aborted) {
          throw new IOException('ResourceManager did not confirm ApplicationMaster unregistration');
        }
        await waitForHeartbeat(Math.min(this.#heartbeatIntervalMs, remaining), this.#signal);
      }
    };

    const completeTasks = async (): Promise<void> => {
      if (this.#onTasksComplete === undefined) return;
      const controller = new AbortController();
      let settled = false;
      let failed = false;
      let failure: unknown;
      const completion = Promise.resolve().then(() => this.#onTasksComplete!(controller.signal)).then(
        () => { settled = true; },
        (error: unknown) => { failed = true; failure = error; settled = true; },
      );
      try {
        while (!settled) {
          const wake = new AbortController();
          const waitSignal = this.#signal === undefined ? wake.signal : AbortSignal.any([wake.signal, this.#signal]);
          try {
            await Promise.race([completion, waitForHeartbeat(this.#heartbeatIntervalMs, waitSignal)]);
          } finally {
            wake.abort();
          }
          if (settled) break;
          if (this.#signal?.aborted) throw new IOException('ApplicationMaster task run was cancelled');
          const response = await allocate({
            asks: [encodeResourceRequest({
              priority: this.#priority, resourceName: '*', capability: this.#resource,
              numContainers: 0, relaxLocality: true, allocationRequestId: -1n,
            })],
            releases: [...containersToRelease.values()].map(encodeContainerId),
            responseId, progress: 1,
            ...(this.#trackingUrl === undefined ? {} : { trackingUrl: this.#trackingUrl }),
          });
          if (response.amRmToken !== undefined) {
            amrmToken = this.readRotatedApplicationMasterToken(response.amRmToken);
            (await getClient(performance.now() + this.#resourceManagerConnectMaxWaitMs)).updateToken(amrmToken);
          }
          if (response.command === YarnApplicationMasterCommand.RESYNC) {
            await resync();
            continue;
          }
          if (response.command !== undefined) throw new IOException('ResourceManager stopped ApplicationMaster completion');
          if (response.responseId !== ((responseId + 1) & 0x7fffffff)) {
            throw new IOException('Unexpected ResourceManager response ID during job completion');
          }
          responseId = response.responseId;
          containersToRelease.clear();
          this.cacheNodeManagerTokens(response.nmTokens, nodeTokens);
          this.releaseUnassignedContainers(response.allocatedContainers, containersToRelease);
          resyncDeadline = undefined;
        }
        if (failed) throw failure;
      } catch (error) {
        controller.abort(error);
        await completion;
        throw error;
      }
    };

    try {
      await register(performance.now() + this.#resourceManagerConnectMaxWaitMs);
      await forEachConcurrent([...taskStatuses.values()], this.#statusUpdateConcurrency,
        (task) => this.notifyTaskStatus(task, recoveryUpdates.get(task.definition.id)));

      while (true) {
        if (this.#signal?.aborted) throw new Error('ApplicationMaster task run was cancelled');
        for (const key of pendingLaunchFailures.keys()) {
          const containerId = runningTasks.get(key)?.activeAttempts.get(key)?.containerId;
          if (containerId !== undefined) containersToRelease.set(key, containerId);
        }
        for (const taskId of speculationRequests) {
          const task = taskStatuses.get(taskId);
          if (task?.state !== 'RUNNING' || task.activeAttempts.size !== 1) speculationRequests.delete(taskId);
        }
        if (this.#selectSpeculativeTasks !== undefined) {
          const running = [...taskStatuses.values()].filter((task) => task.state === 'RUNNING').map((task): YarnRunningTask => ({
            taskId: task.definition.id, stage: task.definition.stage ?? 0,
            speculationRequested: speculationRequests.has(task.definition.id),
            attempts: [...task.activeAttempts.values()].map(({ attempt, startedAtMs }) => ({ attempt, startedAtMs })),
          }));
          for (const taskId of await this.#selectSpeculativeTasks(running)) {
            const task = taskStatuses.get(taskId);
            if (task?.state === 'RUNNING' && task.activeAttempts.size === 1
              && task.failedAttempts < (task.definition.maximumAttempts ?? this.#maximumAttempts)) {
              speculationRequests.add(taskId);
            }
          }
        }
        const pendingCount = getReadyTasks(taskStatuses).length + speculationRequests.size;
        const allocateRequest: YarnAllocateRequest = {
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
        };
        let allocateResponse: YarnAllocateResponse;
        try {
          allocateResponse = await allocate(allocateRequest);
        } catch (error) {
          if (!(error instanceof RemoteRpcException)
            || !error.remoteClassName.endsWith('ApplicationMasterNotRegisteredException')) throw error;
          await resync();
          continue;
        }
        if (allocateResponse.amRmToken !== undefined) {
          amrmToken = this.readRotatedApplicationMasterToken(allocateResponse.amRmToken);
          (await getClient(performance.now() + this.#resourceManagerConnectMaxWaitMs)).updateToken(amrmToken);
        }
        if (allocateResponse.command === YarnApplicationMasterCommand.RESYNC) {
          await resync();
          continue;
        }
        if (allocateResponse.command === YarnApplicationMasterCommand.SHUTDOWN) {
          throw new IOException('ResourceManager requested ApplicationMaster shutdown');
        }
        if (allocateResponse.command !== undefined) {
          throw new IOException(`Unknown ResourceManager command: ${allocateResponse.command}`);
        }
        if (allocateResponse.responseId !== ((responseId + 1) & 0x7fffffff)) {
          throw new IOException(`Unexpected ResourceManager response ID ${allocateResponse.responseId} after ${responseId}`);
        }
        resyncDeadline = undefined;
        responseId = allocateResponse.responseId;
        containersToRelease.clear();
        this.cacheNodeManagerTokens(allocateResponse.nmTokens, nodeTokens);

        await this.processCompletedContainers(
          allocateResponse.completedContainerStatuses,
          runningTasks,
          pendingLaunchFailures,
          containersToRelease,
        );
        if (allocateResponse.preemptionMessage !== undefined) {
          for (const containerId of decodeYarnStrictPreemptionMessage(allocateResponse.preemptionMessage)) {
            const key = containerKey(containerId);
            if (runningTasks.has(key)) containersToRelease.set(key, containerId);
          }
        }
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
          pendingLaunchFailures,
          speculationRequests,
        );
        await this.#onProgress?.(getTaskProgress(taskStatuses));

        if (hasFailedTask(taskStatuses)) break;
        if (countTaskState(taskStatuses, 'SUCCEEDED') === taskStatuses.size) {
          await completeTasks();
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
      const outstandingContainerIds = [
        ...containersToRelease.values(),
        ...[...runningTasks.entries()]
          .map(([key, task]) => task.activeAttempts.get(key)?.containerId)
          .filter((containerId): containerId is YarnContainerId => containerId !== undefined),
      ];
      const stopped = finalStatus !== YarnFinalApplicationStatus.SUCCEEDED;
      if (stopped) {
        for (const task of this.markUnfinishedTasksKilled(taskStatuses, runningTasks)) {
          try {
            await this.notifyTaskStatus(task, [...task.activeAttempts.values()].map((attempt) => ({
              ...attempt, state: 'KILLED', timeMs: Date.now(), diagnostics: 'Application stopped',
            })));
          } catch (error) {
            diagnostics = appendDiagnostic(diagnostics, `Could not report ${task.definition.id}: ${errorMessage(error)}`);
          }
        }
      }
      let activeClient: YarnApplicationMasterClient | undefined;
      if (registered) {
        try {
          activeClient = await getClient(performance.now() + this.#resourceManagerConnectMaxWaitMs);
        } catch (error) {
          diagnostics = appendDiagnostic(diagnostics, `Could not reconnect to ResourceManager: ${errorMessage(error)}`);
          if (finalStatus === YarnFinalApplicationStatus.SUCCEEDED) finalStatus = YarnFinalApplicationStatus.FAILED;
        }
        if (activeClient !== undefined
          && (finalStatus !== YarnFinalApplicationStatus.SUCCEEDED || outstandingContainerIds.length > 0)) {
          try {
            await activeClient.allocate({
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
            if (isResourceManagerConnectionError(error)) closeClient();
          }
        }
      }
      if (stopped) {
        try {
          await this.#onTasksStopped?.(currentResult());
        } catch (error) {
          diagnostics = appendDiagnostic(diagnostics, `Could not clean up after the stopped tasks: ${errorMessage(error)}`);
        }
      }
      if (activeClient !== undefined) {
        try {
          await finish();
        } catch (error) {
          diagnostics = appendDiagnostic(diagnostics, `Could not unregister ApplicationMaster: ${errorMessage(error)}`);
          if (finalStatus === YarnFinalApplicationStatus.SUCCEEDED) finalStatus = YarnFinalApplicationStatus.FAILED;
        }
      }
      closeClient();
    }

    return currentResult();
  }

  private validateOptions(): void {
    if (!Number.isSafeInteger(this.#priority) || this.#priority < 0) {
      throw new RangeError(`YARN task priority must be a non-negative safe integer: ${this.#priority}`);
    }
    if (!Number.isSafeInteger(this.#maximumAttempts) || this.#maximumAttempts < 1) {
      throw new RangeError(`Maximum YARN task attempts must be a positive safe integer: ${this.#maximumAttempts}`);
    }
    if (this.#maximumInfrastructureRetries !== undefined
      && (!Number.isSafeInteger(this.#maximumInfrastructureRetries) || this.#maximumInfrastructureRetries < 0)) {
      throw new RangeError(`Maximum infrastructure retries must be a nonnegative safe integer: ${this.#maximumInfrastructureRetries}`);
    }
    if (!Number.isSafeInteger(this.#statusUpdateConcurrency) || this.#statusUpdateConcurrency < 1
      || this.#statusUpdateConcurrency > 256) {
      throw new RangeError('YARN task status update concurrency must be between 1 and 256');
    }
    if (!Number.isSafeInteger(this.#heartbeatIntervalMs) || this.#heartbeatIntervalMs < 1) {
      throw new RangeError(`YARN ApplicationMaster heartbeat interval must be positive: ${this.#heartbeatIntervalMs}`);
    }
    if (!Number.isSafeInteger(this.#resourceManagerConnectMaxWaitMs) || this.#resourceManagerConnectMaxWaitMs < 0
      || !Number.isSafeInteger(this.#resourceManagerConnectRetryIntervalMs)
      || this.#resourceManagerConnectRetryIntervalMs < 1) {
      throw new RangeError('ResourceManager connection wait must be nonnegative and its retry interval must be positive');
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

  private async connectToResourceManager(token: HadoopRpcToken, deadline: number): Promise<YarnApplicationMasterClient> {
    for (;;) {
      if (this.#signal?.aborted) throw new IOException('ApplicationMaster task run was cancelled');
      const remaining = Math.ceil(deadline - performance.now());
      const bound = this.#resourceManagerConnectMaxWaitMs === 0 ? undefined : Math.max(1, Math.min(remaining, 2_147_483_647));
      const connectTimeout = this.#configuration.getInt('ipc.client.connect.timeout', 20_000);
      try {
        return await YarnApplicationMasterClient.connect({
          configuration: this.#configuration,
          token,
          connectRetries: 0,
          connectTimeoutRetries: 0,
          connectTimeoutMs: bound === undefined ? connectTimeout : connectTimeout === 0 ? bound : Math.min(connectTimeout, bound),
          requestTimeoutMs: this.resourceManagerRpcTimeout(deadline),
        });
      } catch (error) {
        const wait = deadline - performance.now();
        if (!isResourceManagerConnectionError(error) || wait <= 0) throw error;
        await waitForHeartbeat(Math.min(this.#resourceManagerConnectRetryIntervalMs, wait), this.#signal);
        if (performance.now() >= deadline) throw error;
      }
    }
  }

  private resourceManagerRpcTimeout(deadline: number): number {
    const configured = this.#configuration.getInt('ipc.client.rpc-timeout.ms', 120_000);
    if (this.#resourceManagerConnectMaxWaitMs === 0) return configured;
    const remaining = Math.max(1, Math.min(Math.ceil(deadline - performance.now()), 2_147_483_647));
    return configured === 0 ? remaining : Math.min(configured, remaining);
  }

  private readRotatedApplicationMasterToken(encoded: Uint8Array): HadoopRpcToken {
    const token = decodeYarnContainerToken(encoded);
    if (token.kind !== YARN_AMRM_TOKEN_KIND || token.password.byteLength === 0) {
      throw new IOException('ResourceManager returned an invalid AMRM token');
    }
    const identifier = decodeYarnAMRMTokenIdentifier(token.identifier);
    if (!sameApplicationAttempt(identifier.applicationAttemptId, this.#applicationAttemptId)) {
      throw new IOException('ResourceManager returned an AMRM token for another application attempt');
    }
    return {
      identifier: Buffer.from(token.identifier),
      password: Buffer.from(token.password),
      effectiveUser: formatApplicationAttemptId(identifier.applicationAttemptId),
    };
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
    runningTasks: Map<string, MutableTaskStatus>,
    pendingLaunchFailures: Map<string, string>,
    containersToRelease: Map<string, YarnContainerId>,
  ): Promise<void> {
    await forEachConcurrent(encodedStatuses, this.#statusUpdateConcurrency, async (encodedStatus) => {
      const status = decodeContainerStatus(encodedStatus);
      await this.completeTaskContainer(status, runningTasks, pendingLaunchFailures, containersToRelease);
    });
  }

  private async completeTaskContainer(
    status: YarnContainerStatus,
    runningTasks: Map<string, MutableTaskStatus>,
    pendingLaunchFailures: Map<string, string>,
    containersToRelease: Map<string, YarnContainerId>,
  ): Promise<void> {
    if (status.state !== YarnContainerState.COMPLETE) return;
    const key = containerKey(status.containerId);
    const task = runningTasks.get(key);
    if (task === undefined) return;
    const attempt = task.activeAttempts.get(key);
    if (attempt === undefined) throw new IOException('Missing running YARN task attempt: ' + key);
    const launchFailure = pendingLaunchFailures.get(key);
    runningTasks.delete(key);
    pendingLaunchFailures.delete(key);
    task.activeAttempts.delete(key);
    task.containerId = task.activeAttempts.values().next().value?.containerId;
    const updates: YarnApplicationTaskAttemptUpdate[] = [];
    if (status.exitStatus === YarnContainerExitStatus.SUCCESS) {
      updates.push({ ...attempt, state: 'SUCCEEDED', timeMs: Date.now() });
      task.state = 'SUCCEEDED';
      task.successfulAttempt = attempt.attempt;
      task.diagnostics = status.diagnostics;
      for (const [otherKey, other] of task.activeAttempts) {
        updates.push({ ...other, state: 'KILLED', timeMs: Date.now(), diagnostics: 'Another attempt succeeded' });
        runningTasks.delete(otherKey);
        pendingLaunchFailures.delete(otherKey);
        containersToRelease.set(otherKey, other.containerId);
        task.interruptedAttempts += 1;
      }
      task.activeAttempts.clear();
      task.containerId = undefined;
    } else if (launchFailure !== undefined) {
      this.markAttemptFailed(task, status, launchFailure);
    } else {
      const interrupted = status.exitStatus === YarnContainerExitStatus.ABORTED
        || status.exitStatus === YarnContainerExitStatus.PREEMPTED
        || status.exitStatus === YarnContainerExitStatus.KILLED_BY_CONTAINER_SCHEDULER;
      this.markAttemptFailed(task, status, `Container exited with status ${status.exitStatus ?? 'unknown'}`, interrupted);
    }
    if (status.exitStatus !== YarnContainerExitStatus.SUCCESS) {
      const interrupted = status.exitStatus === YarnContainerExitStatus.ABORTED
        || status.exitStatus === YarnContainerExitStatus.PREEMPTED
        || status.exitStatus === YarnContainerExitStatus.KILLED_BY_CONTAINER_SCHEDULER;
      updates.push({
        ...attempt, state: interrupted && launchFailure === undefined ? 'KILLED' : 'FAILED', timeMs: Date.now(),
        ...(task.diagnostics === undefined ? {} : { diagnostics: task.diagnostics }),
      });
    }
    await this.notifyTaskStatus(task, updates);
  }

  private async startAllocatedContainers(
    encodedContainers: readonly Uint8Array[],
    taskStatuses: Map<string, MutableTaskStatus>,
    runningTasks: Map<string, MutableTaskStatus>,
    nodeTokens: ReadonlyMap<string, HadoopRpcToken>,
    containersToRelease: Map<string, YarnContainerId>,
    pendingLaunchFailures: Map<string, string>,
    speculationRequests: Set<string>,
  ): Promise<void> {
    const pendingTasks = [
      ...getReadyTasks(taskStatuses),
      ...[...speculationRequests].map((id) => taskStatuses.get(id))
        .filter((task): task is MutableTaskStatus => task?.state === 'RUNNING' && task.activeAttempts.size === 1),
    ];
    let pendingIndex = 0;
    const assignments: TaskAssignment[] = [];
    for (const encodedContainer of encodedContainers) {
      const container = decodeContainer(encodedContainer);
      if (!sameApplicationAttempt(container.id.applicationAttemptId, this.#applicationAttemptId)) {
        throw new IOException(`ResourceManager allocated a container from an unexpected attempt: ${containerKey(container.id)}`);
      }
      const task = pendingTasks[pendingIndex++];
      if (task === undefined) {
        containersToRelease.set(containerKey(container.id), container.id);
        continue;
      }
      task.attempts += 1;
      const attempt = task.attempts;
      task.state = 'RUNNING';
      task.containerId ??= container.id;
      task.diagnostics = undefined;
      const key = containerKey(container.id);
      task.activeAttempts.set(key, { containerId: container.id, nodeId: container.nodeId, attempt, startedAtMs: performance.now() });
      runningTasks.set(key, task);
      speculationRequests.delete(task.definition.id);
      assignments.push({ task, container, attempt });
    }
    await forEachConcurrent(assignments, this.#statusUpdateConcurrency, ({ task, container, attempt }) =>
      this.notifyTaskStatus(task, [{
        attempt, state: 'STARTED', timeMs: Date.now(), containerId: container.id, nodeId: container.nodeId,
      }]));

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
      await this.startContainersOnNode(
        nodeAssignments, nodeToken, runningTasks, containersToRelease, pendingLaunchFailures,
      );
    }
  }

  private async startContainersOnNode(
    assignments: readonly TaskAssignment[],
    nodeToken: HadoopRpcToken,
    runningTasks: Map<string, MutableTaskStatus>,
    containersToRelease: Map<string, YarnContainerId>,
    pendingLaunchFailures: Map<string, string>,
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
          attempt: assignment.attempt,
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
    let response: Awaited<ReturnType<YarnContainerManagementClient['startContainers']>> | undefined;
    let launchError: string | undefined;
    try {
      client = await YarnContainerManagementClient.connect({
        host: nodeId.host,
        port: nodeId.port,
        configuration: this.#configuration,
        token: nodeToken,
      });
      response = await client.startContainers(requests.map((request) => ({
        launchContext: request.launchContext,
        containerToken: request.containerToken,
      })));
    } catch (error) {
      launchError = errorMessage(error);
    } finally {
      client?.close();
    }

    const succeeded = new Set(response?.succeededRequests.map(containerKey) ?? []);
    const failures = new Map(response?.failedRequests.map((failure) => [
      containerKey(failure.containerId),
      `${failure.exceptionClass}: ${failure.message}`,
    ] as const) ?? []);
    const unconfirmed = requests.flatMap(({ assignment }) => {
      const key = containerKey(assignment.container.id);
      if (succeeded.has(key) && !failures.has(key)) return [];
      return [{ assignment, diagnostic: failures.get(key) ?? launchError ?? `NodeManager did not confirm ${key} startup` }];
    });
    if (unconfirmed.length === 0) return;
    await this.reconcileLaunches(unconfirmed, nodeToken, runningTasks, containersToRelease, pendingLaunchFailures);
  }

  private async reconcileLaunches(
    launches: readonly { readonly assignment: TaskAssignment; readonly diagnostic: string }[],
    nodeToken: HadoopRpcToken,
    runningTasks: Map<string, MutableTaskStatus>,
    containersToRelease: Map<string, YarnContainerId>,
    pendingLaunchFailures: Map<string, string>,
  ): Promise<void> {
    const nodeId = launches[0]!.assignment.container.nodeId;
    const statuses = new Map<string, YarnContainerStatus>();
    let client: YarnContainerManagementClient | undefined;
    let statusError: string | undefined;
    try {
      client = await YarnContainerManagementClient.connect({
        host: nodeId.host, port: nodeId.port, configuration: this.#configuration, token: nodeToken,
      });
      const response = await client.getContainerStatuses(launches.map(({ assignment }) => assignment.container.id));
      for (const status of response.statuses) statuses.set(containerKey(status.containerId), status);
    } catch (error) {
      statusError = errorMessage(error);
    } finally {
      client?.close();
    }

    for (const { assignment, diagnostic } of launches) {
      const containerId = assignment.container.id;
      const key = containerKey(containerId);
      const status = statuses.get(key);
      if (status?.state === YarnContainerState.COMPLETE) {
        await this.completeTaskContainer(status, runningTasks, pendingLaunchFailures, containersToRelease);
      } else if (status?.state !== YarnContainerState.NEW && status?.state !== YarnContainerState.RUNNING) {
        // A lost launch response may still have started the container. Wait for the
        // ResourceManager to confirm its release before scheduling another attempt.
        pendingLaunchFailures.set(key, statusError === undefined ? diagnostic : `${diagnostic}; status: ${statusError}`);
        containersToRelease.set(key, containerId);
      }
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
    assignment.task.activeAttempts.delete(key);
    assignment.task.containerId = assignment.task.activeAttempts.values().next().value?.containerId;
    this.markAttemptFailed(assignment.task, undefined, diagnostic);
    await this.notifyTaskStatus(assignment.task, [{
      attempt: assignment.attempt, state: 'FAILED', timeMs: Date.now(), containerId,
      nodeId: assignment.container.nodeId, diagnostics: assignment.task.diagnostics ?? diagnostic,
    }]);
  }

  private markAttemptFailed(
    task: MutableTaskStatus,
    status: YarnContainerStatus | undefined,
    diagnostic: string,
    interrupted = false,
  ): void {
    const detail = status?.diagnostics;
    task.diagnostics = detail === undefined || detail.length === 0
      ? diagnostic
      : `${diagnostic}: ${detail}`;
    if (interrupted) task.interruptedAttempts += 1;
    else task.failedAttempts += 1;
    const infrastructureLimitReached = this.#maximumInfrastructureRetries !== undefined
      && task.interruptedAttempts > this.#maximumInfrastructureRetries;
    task.state = task.activeAttempts.size > 0 ? 'RUNNING'
      : task.failedAttempts < (task.definition.maximumAttempts ?? this.#maximumAttempts)
        && !infrastructureLimitReached ? 'PENDING' : 'FAILED';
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
  ): MutableTaskStatus[] {
    const killed: MutableTaskStatus[] = [];
    for (const task of taskStatuses.values()) {
      if (task.state === 'PENDING' || task.state === 'RUNNING') {
        task.state = 'KILLED';
        killed.push(task);
      }
    }
    runningTasks.clear();
    return killed;
  }

  private async notifyTaskStatus(task: MutableTaskStatus, updates?: readonly YarnApplicationTaskAttemptUpdate[]): Promise<void> {
    const callback = this.#onTaskStatus;
    if (callback === undefined) return;
    const status = { ...toTaskStatus(task), ...(updates === undefined ? {} : { attemptUpdates: updates }) };
    const previous = this.#notificationQueues.get(status.taskId) ?? Promise.resolve();
    const notification = previous.then(() => callback(status)).then(() => {});
    this.#notificationQueues.set(status.taskId, notification);
    try {
      await notification;
    } finally {
      if (this.#notificationQueues.get(status.taskId) === notification) this.#notificationQueues.delete(status.taskId);
    }
  }

}

async function forEachConcurrent<T>(
  items: readonly T[], concurrency: number, operation: (item: T) => Promise<void>,
): Promise<void> {
  for (let start = 0; start < items.length; start += concurrency) {
    const results = await Promise.allSettled(items.slice(start, start + concurrency).map(operation));
    const failure = results.find((result): result is PromiseRejectedResult => result.status === 'rejected');
    if (failure !== undefined) throw failure.reason;
  }
}

function countTaskState(tasks: ReadonlyMap<string, MutableTaskStatus>, state: YarnApplicationTaskState): number {
  let count = 0;
  for (const task of tasks.values()) if (task.state === state) count += 1;
  return count;
}

function getReadyTasks(tasks: ReadonlyMap<string, MutableTaskStatus>): MutableTaskStatus[] {
  let stage = Number.POSITIVE_INFINITY;
  for (const task of tasks.values()) {
    if (task.state === 'PENDING' || task.state === 'RUNNING') stage = Math.min(stage, task.definition.stage ?? 0);
  }
  return [...tasks.values()].filter((task) => task.state === 'PENDING' && (task.definition.stage ?? 0) === stage);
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
    failedAttempts: task.failedAttempts,
    interruptedAttempts: task.interruptedAttempts,
    ...(task.successfulAttempt === undefined ? {} : { successfulAttempt: task.successfulAttempt }),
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

function isResourceManagerConnectionError(error: unknown): boolean {
  return error instanceof IOException
    && !(error instanceof RemoteRpcException)
    && !(error instanceof HadoopRpcAuthenticationException);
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
    const timer = setTimeout(finish, Math.min(intervalMs, 2_147_483_647));
    signal.addEventListener('abort', finish, { once: true });
    if (signal.aborted) finish();
  });
}
