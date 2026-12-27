import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import type { Configuration } from '../../common/config/configuration.js';
import { HadoopIOException } from '../../common/fs/errors.js';
import { FileSystem } from '../../common/fs/file-system.js';
import { FsPermission } from '../../common/fs/fs-permission.js';
import { Path } from '../../common/fs/path.js';
import { DataInputBuffer } from '../../common/io/index.js';
import type { YarnApplicationTaskAttemptUpdate, YarnApplicationTaskStatus } from '../../yarn/application-master-task-runner.js';
import {
  formatApplicationAttemptId, YarnFinalApplicationStatus, type YarnApplicationAttemptId,
} from '../../yarn/protocol/application-client-protocol.js';
import type { YarnContainerId } from '../../yarn/protocol/scheduling-protocol.js';
import { Counters, JobCounter, JOB_COUNTER_GROUP } from '../counters.js';
import { JobID, TaskAttemptID, TaskID, TaskType } from '../ids.js';
import { MRJobConfig } from '../job-config.js';
import {
  readJobArtifact, taskAttemptDirectory, type YarnJobManifest,
} from '../yarn-job-artifacts.js';
import { publishJobArtifact, writeAtomicJobArtifact, type YarnTaskResult } from '../yarn-job-recovery.js';
import {
  historyUnion, writeHadoopJobHistory, type HadoopHistoryFormat, type HadoopJobHistoryEvent,
} from './hadoop-history-format.js';

interface AttemptRecord {
  readonly applicationAttempt: number;
  readonly attempt: number;
  readonly state: YarnApplicationTaskAttemptUpdate['state'];
  readonly timeMs: number;
  readonly containerId: string;
  readonly host: string;
  readonly port: number;
  readonly diagnostics?: string;
}

interface ApplicationStart {
  readonly id: string;
  readonly timeMs: number;
  readonly containerId: string;
  readonly host: string;
  readonly port: number;
  readonly httpPort: number;
}

interface AttemptPair {
  started?: AttemptRecord;
  finished?: AttemptRecord;
}

/** Persists attempt events and publishes a Hadoop history file after a job finishes. */
export class YarnJobHistory {
  readonly #jobId: JobID;
  readonly #user: string;
  readonly #jobName: string;
  readonly #queue: string;
  readonly #submitted: number;
  readonly #application: number;

  constructor(
    private readonly fs: FileSystem,
    private readonly directory: Path,
    private readonly manifest: YarnJobManifest,
    private readonly configuration: Configuration,
    application: YarnApplicationAttemptId,
  ) {
    this.#jobId = JobID.forName(manifest.jobId)!;
    this.#user = configuration.get(MRJobConfig.USER_NAME, 'unknown').split(/[\\/@]/, 1)[0]!;
    if (this.#user.length === 0 || this.#user === '.' || this.#user === '..') throw new HadoopIOException('Invalid history user');
    this.#jobName = configuration.get(MRJobConfig.JOB_NAME, '');
    this.#queue = configuration.get('mapreduce.job.queuename', 'default');
    this.#submitted = manifest.submittedAt ?? Date.now();
    this.#application = application.attemptId;
    this.applicationId = application;
  }

  private readonly applicationId: YarnApplicationAttemptId;

  async start(): Promise<void> {
    const application = this.applicationId;
    const container = process.env.CONTAINER_ID ?? formatContainer({
      applicationAttemptId: application, id: 1n,
    });
    const entry: ApplicationStart = {
      id: formatApplicationAttemptId(application), timeMs: Date.now(), containerId: container,
      host: process.env.NM_HOST ?? hostname(), port: port(process.env.NM_PORT),
      httpPort: port(process.env.NM_HTTP_PORT),
    };
    const path = new Path(new Path(this.directory, 'history-apps'), 'app-' + this.#application + '.json');
    if (await publishJobArtifact(this.fs, path, Buffer.from(JSON.stringify(entry)))) return;
    // A replay of this attempt keeps the start time recorded by the first writer.
    const saved = JSON.parse((await readJobArtifact(this.fs, path)).toString('utf8')) as ApplicationStart | null;
    if (saved?.id !== entry.id || saved.containerId !== entry.containerId || saved.host !== entry.host
      || saved.port !== entry.port || saved.httpPort !== entry.httpPort
      || !Number.isSafeInteger(saved.timeMs) || saved.timeMs < 0) {
      throw new HadoopIOException('Conflicting MapReduce application start: ' + path);
    }
  }

  async record(status: YarnApplicationTaskStatus): Promise<void> {
    if (!/^[mr]-\d+$/.test(status.taskId)) throw new HadoopIOException('Invalid history task ID');
    for (const update of status.attemptUpdates ?? []) {
      const entry: AttemptRecord = {
        applicationAttempt: this.#application, attempt: update.attempt, state: update.state, timeMs: update.timeMs,
        containerId: formatContainer(update.containerId), host: update.nodeId.host, port: update.nodeId.port,
        ...(update.diagnostics === undefined ? {} : { diagnostics: update.diagnostics.slice(0, 16_384) }),
      };
      const phase = update.state === 'STARTED' ? 'start' : 'finish';
      const path = new Path(new Path(this.directory, 'history-attempts'), [status.taskId, update.attempt, phase, 'json'].join('.'));
      await writeAtomicJobArtifact(this.fs, path, Buffer.from(JSON.stringify(entry)));
    }
  }

  async publish(
    statuses: readonly YarnApplicationTaskStatus[], results: ReadonlyMap<string, YarnTaskResult>,
    finalStatus: YarnFinalApplicationStatus, diagnostics: string,
  ): Promise<Path> {
    const root = new Path(this.configuration.get('mapreduce.jobhistory.intermediate-done-dir',
      '/tmp/hadoop-yarn/staging/history/done_intermediate'));
    const historyFs = FileSystem.get(root, this.configuration);
    const userDirectory = historyFs.makeQualified(new Path(root, this.#user));
    if (!await historyFs.mkdirs(userDirectory, new FsPermission(0o770))) {
      throw new HadoopIOException('Could not create history directory: ' + userDirectory);
    }
    const prefix = this.#jobId.toString() + '-';
    const existing = (await historyFs.listStatus(userDirectory)).find((entry) =>
      entry.isFile() && entry.getPath().getName().startsWith(prefix) && entry.getPath().getName().endsWith('.jhist'));
    let path = existing?.getPath();
    if (path === undefined) {
      const finish = Date.now();
      const applications = await this.readApplications();
      const start = applications[0]?.timeMs ?? this.#submitted;
      const state = finalStatus === YarnFinalApplicationStatus.SUCCEEDED ? 'SUCCEEDED'
        : finalStatus === YarnFinalApplicationStatus.KILLED ? 'KILLED' : 'FAILED';
      const finishedMaps = statuses.filter((task) => task.taskId.startsWith('m-') && task.state === 'SUCCEEDED').length;
      const finishedReduces = statuses.filter((task) => task.taskId.startsWith('r-') && task.state === 'SUCCEEDED').length;
      const nameLimit = Math.max(0, this.configuration.getInt('mapreduce.jobhistory.jobname.limit', 50));
      const name = [
        this.#jobId.toString(), this.#submitted, encodeName(this.#user), encodeName(this.#jobName || 'NA', nameLimit),
        finish, finishedMaps, finishedReduces, state, encodeName(this.#queue || 'NA'), start,
      ].join('-') + '.jhist';
      path = new Path(userDirectory, name);
      const confPath = new Path(userDirectory, this.#jobId.toString() + '_conf.xml');
      if (!await historyFs.exists(confPath)) await writeSharedFile(historyFs, confPath, configurationXml(this.configuration));
      const format: HadoopHistoryFormat = this.configuration.get('mapreduce.jobhistory.jhist.format', 'binary') === 'json'
        ? 'json' : 'binary';
      await writeHadoopJobHistory(historyFs, path,
        this.events(statuses, results, applications, start, finish, state, diagnostics, confPath), format);
    }
    await writeAtomicJobArtifact(this.fs, new Path(this.directory, 'history-path.txt'), Buffer.from(path.toString()));
    const error = new Path(this.directory, 'history-error.txt');
    if (await this.fs.exists(error)) await this.fs.delete(error);
    return path;
  }

  async recordError(error: unknown): Promise<void> {
    const message = error instanceof Error ? error.message : String(error);
    await writeAtomicJobArtifact(this.fs, new Path(this.directory, 'history-error.txt'), Buffer.from(message.slice(0, 16_384)))
      .catch(() => {});
    process.stderr.write('Could not publish job history: ' + message + '\n');
  }

  private async readApplications(): Promise<ApplicationStart[]> {
    const root = new Path(this.directory, 'history-apps');
    if (!await this.fs.exists(root)) return [];
    const entries = (await this.fs.listStatus(root)).filter((entry) => entry.isFile() && /^app-\d+\.json$/.test(entry.getPath().getName()));
    const result: ApplicationStart[] = [];
    for (const entry of entries) {
      result.push(JSON.parse((await readJobArtifact(this.fs, entry.getPath())).toString('utf8')) as ApplicationStart);
    }
    return result.sort((left, right) => left.timeMs - right.timeMs);
  }

  private async readAttempts(): Promise<Map<string, Map<number, AttemptPair>>> {
    const root = new Path(this.directory, 'history-attempts');
    const result = new Map<string, Map<number, AttemptPair>>();
    if (!await this.fs.exists(root)) return result;
    const entries = await this.fs.listStatus(root);
    for (let start = 0; start < entries.length; start += 32) {
      await Promise.all(entries.slice(start, start + 32).map(async (entry) => {
        const name = entry.getPath().getName();
        if (name.startsWith('.') && name.endsWith('.tmp')) return;
        const match = /^([mr]-\d+)\.(\d+)\.(start|finish)\.json$/.exec(name);
        if (match === null || !entry.isFile()) throw new HadoopIOException('Invalid history attempt: ' + name);
        const record = JSON.parse((await readJobArtifact(this.fs, entry.getPath())).toString('utf8')) as AttemptRecord;
        const attempt = Number(match[2]);
        if (record.attempt !== attempt || !Number.isSafeInteger(attempt) || attempt < 1
          || (match[3] === 'start') !== (record.state === 'STARTED')) {
          throw new HadoopIOException('Invalid history attempt: ' + name);
        }
        const task = result.get(match[1]!) ?? new Map<number, AttemptPair>();
        const pair = task.get(attempt) ?? {};
        if (match[3] === 'start') pair.started = record;
        else pair.finished = record;
        task.set(attempt, pair);
        result.set(match[1]!, task);
      }));
    }
    return result;
  }

  private async *events(
    statuses: readonly YarnApplicationTaskStatus[], results: ReadonlyMap<string, YarnTaskResult>,
    applications: readonly ApplicationStart[], start: number, finish: number,
    state: 'SUCCEEDED' | 'FAILED' | 'KILLED', diagnostics: string, confPath: Path,
  ): AsyncGenerator<HadoopJobHistoryEvent> {
    const jobid = this.#jobId.toString();
    const acls: Record<string, string> = {};
    for (const key of ['mapreduce.job.acl-view-job', 'mapreduce.job.acl-modify-job']) {
      const value = this.configuration.get(key);
      if (value !== undefined) acls[key] = value;
    }
    yield event('JOB_SUBMITTED', 'JobSubmitted', {
      jobid, jobName: this.#jobName, userName: this.#user, submitTime: BigInt(this.#submitted),
      jobConfPath: confPath.toString(), acls, jobQueueName: this.#queue,
      workflowId: null, workflowName: null, workflowNodeName: null, workflowAdjacencies: null, workflowTags: null,
    });
    for (const app of applications) {
      yield event('AM_STARTED', 'AMStarted', {
        applicationAttemptId: app.id, startTime: BigInt(app.timeMs), containerId: app.containerId,
        nodeManagerHost: app.host, nodeManagerPort: app.port, nodeManagerHttpPort: app.httpPort,
      });
    }
    yield event('JOB_INITED', 'JobInited', {
      jobid, launchTime: BigInt(start), totalMaps: this.manifest.mapCount,
      totalReduces: this.manifest.reduceCount, jobStatus: 'RUNNING', uberized: false,
    });

    const attempts = await this.readAttempts();
    const mapCounters = new Counters(this.configuration);
    const reduceCounters = new Counters(this.configuration);
    const totalCounters = new Counters(this.configuration);
    const ordered = [...statuses].filter((task) => task.attempts > 0).sort((left, right) =>
      left.taskId[0]!.localeCompare(right.taskId[0]!) || Number(left.taskId.slice(2)) - Number(right.taskId.slice(2)));
    let finishedMaps = 0; let finishedReduces = 0;
    let failedMaps = 0; let failedReduces = 0; let killedMaps = 0; let killedReduces = 0;
    for (let offset = 0; offset < ordered.length; offset += 32) {
      const batch = ordered.slice(offset, offset + 32);
      const taskCounters = await Promise.all(batch.map(async (task) => {
        const result = results.get(task.taskId);
        const counters = new Counters(this.configuration);
        if (result !== undefined) {
          const kind = task.taskId[0] as 'm' | 'r';
          const index = Number(task.taskId.slice(2));
          const path = new Path(taskAttemptDirectory(this.directory, kind, index, result.attempt, result.applicationAttempt), 'counters.bin');
          counters.readFields(new DataInputBuffer(await readJobArtifact(this.fs, path)));
        }
        return counters;
      }));
      for (let index = 0; index < batch.length; index += 1) {
        const task = batch[index]!;
        const isMap = task.taskId.startsWith('m-');
        const kind = isMap ? TaskType.MAP : TaskType.REDUCE;
        const taskId = new TaskID(this.#jobId, kind, Number(task.taskId.slice(2)));
        const taskid = taskId.toString();
        const counters = taskCounters[index]!;
        const result = results.get(task.taskId);
        const pairs = attempts.get(task.taskId);
        const first = pairs?.get(1)?.started?.timeMs ?? start;
        yield event('TASK_STARTED', 'TaskStarted', { taskid, taskType: kind, startTime: BigInt(first), splitLocations: '' });
        let taskFinish = 0;
        for (let number = 1; number <= task.attempts; number += 1) {
          const pair = pairs?.get(number);
          const won = result?.attempt === number;
          const started = pair?.started;
          const ended = pair?.finished;
          const attemptId = new TaskAttemptID(taskId, number - 1).toString();
          const containerId = started?.containerId ?? ended?.containerId
            ?? formatContainer({ applicationAttemptId: this.applicationId, id: BigInt(number + 1) });
          const host = started?.host ?? ended?.host ?? 'unknown';
          const taskPort = started?.port ?? ended?.port ?? 0;
          const endTime = ended?.timeMs ?? finish;
          if (won || result === undefined) taskFinish = Math.max(taskFinish, endTime);
          const startTime = started?.timeMs ?? Math.max(start, endTime - (won ? result?.durationMs ?? 0 : 0));
          const outcome = won ? 'SUCCEEDED' : ended?.state ?? 'KILLED';
          const prefix = isMap ? 'MAP' : 'REDUCE';
          yield event(prefix + '_ATTEMPT_STARTED', 'TaskAttemptStarted', {
            taskid, taskType: kind, attemptId, startTime: BigInt(startTime), trackerName: host,
            httpPort: taskPort, shufflePort: 0, containerId, locality: null, avataar: null,
          });
          if (outcome === 'SUCCEEDED') {
            const common = {
              taskid, attemptId, taskType: kind, taskStatus: 'SUCCEEDED', finishTime: BigInt(endTime),
              hostname: host, port: taskPort, rackname: '/default-rack', state: 'SUCCEEDED', counters: historyCounters(counters),
              clockSplits: [], cpuUsages: [], vMemKbytes: [], physMemKbytes: [],
            };
            yield isMap
              ? event('MAP_ATTEMPT_FINISHED', 'MapAttemptFinished', { ...common, mapFinishTime: BigInt(endTime) })
              : event('REDUCE_ATTEMPT_FINISHED', 'ReduceAttemptFinished', {
                ...common, shuffleFinishTime: BigInt(startTime), sortFinishTime: BigInt(startTime),
              });
          } else {
            const killed = outcome === 'KILLED';
            yield event(prefix + (killed ? '_ATTEMPT_KILLED' : '_ATTEMPT_FAILED'), 'TaskAttemptUnsuccessfulCompletion', {
              taskid, taskType: kind, attemptId, finishTime: BigInt(endTime), hostname: host, port: taskPort,
              rackname: '/default-rack', status: killed ? 'KILLED' : 'FAILED',
              error: ended?.diagnostics ?? 'Application attempt restarted', counters: null,
              clockSplits: [], cpuUsages: [], vMemKbytes: [], physMemKbytes: [],
            });
          }
        }
        const common = { taskid, taskType: kind, finishTime: BigInt(taskFinish) };
        if (task.state === 'SUCCEEDED' && result !== undefined) {
          yield event('TASK_FINISHED', 'TaskFinished', {
            ...common, status: 'SUCCEEDED', counters: historyCounters(counters),
            successfulAttemptId: historyUnion('string', new TaskAttemptID(taskId, result.attempt - 1).toString()),
          });
          (isMap ? mapCounters : reduceCounters).incrAllCounters(counters);
        } else {
          if (task.state === 'FAILED') { if (isMap) failedMaps += 1; else failedReduces += 1; }
          else { if (isMap) killedMaps += 1; else killedReduces += 1; }
          yield event('TASK_FAILED', 'TaskFailed', {
            ...common, error: task.diagnostics ?? 'Task stopped', status: task.state === 'FAILED' ? 'FAILED' : 'KILLED',
            failedDueToAttempt: null, counters: null,
          });
        }
        const group = isMap ? JobCounter.TOTAL_LAUNCHED_MAPS : JobCounter.TOTAL_LAUNCHED_REDUCES;
        totalCounters.getCounter(JOB_COUNTER_GROUP, group).increment(task.attempts);
        if (task.failedAttempts) totalCounters.getCounter(JOB_COUNTER_GROUP, isMap ? JobCounter.NUM_FAILED_MAPS : JobCounter.NUM_FAILED_REDUCES)
          .increment(task.failedAttempts);
        if (task.interruptedAttempts) totalCounters.getCounter(JOB_COUNTER_GROUP, isMap ? JobCounter.NUM_KILLED_MAPS : JobCounter.NUM_KILLED_REDUCES)
          .increment(task.interruptedAttempts);
        if (task.state === 'SUCCEEDED') { if (isMap) finishedMaps += 1; else finishedReduces += 1; }
      }
    }
    if (state === 'SUCCEEDED') {
      totalCounters.incrAllCounters(mapCounters);
      totalCounters.incrAllCounters(reduceCounters);
      yield event('JOB_FINISHED', 'JobFinished', {
        jobid, finishTime: BigInt(finish), finishedMaps, finishedReduces, failedMaps, failedReduces, killedMaps, killedReduces,
        totalCounters: historyCounters(totalCounters), mapCounters: historyCounters(mapCounters), reduceCounters: historyCounters(reduceCounters),
      });
    } else {
      yield event(state === 'KILLED' ? 'JOB_KILLED' : 'JOB_FAILED', 'JobUnsuccessfulCompletion', {
        jobid, finishTime: BigInt(finish), finishedMaps, finishedReduces, jobStatus: state,
        diagnostics: diagnostics.length === 0 ? null : historyUnion('string', diagnostics.slice(0, 16_384)),
        failedMaps, failedReduces, killedMaps, killedReduces,
      });
    }
  }
}

function event(type: string, name: string, datum: Record<string, unknown>): HadoopJobHistoryEvent {
  return { type, name, datum };
}

function historyCounters(counters: Counters): Record<string, unknown> {
  return {
    name: 'COUNTERS',
    groups: [...counters].map((group) => ({
      name: group.getName(), displayName: group.getDisplayName(),
      counts: [...group].map((counter) => ({
        name: counter.getName(), displayName: counter.getDisplayName(), value: counter.getValue(),
      })),
    })),
  };
}

function formatContainer(container: YarnContainerId): string {
  const app = container.applicationAttemptId.applicationId;
  const epoch = container.id >> 40n;
  const prefix = epoch > 0n ? 'e' + epoch.toString().padStart(2, '0') + '_' : '';
  return 'container_' + prefix + app.clusterTimestamp + '_' + String(app.id).padStart(4, '0')
    + '_' + String(container.applicationAttemptId.attemptId).padStart(2, '0')
    + '_' + (container.id & 0xffffffffffn).toString().padStart(6, '0');
}

function port(value: string | undefined): number {
  const number = Number(value ?? 0);
  return Number.isInteger(number) && number >= 0 && number <= 65535 ? number : 0;
}

function encodeName(value: string, limit = Number.MAX_SAFE_INTEGER): string {
  let result = '';
  for (const character of value) {
    const encoded = encodeURIComponent(character).replace(/[!'()~\-]/g,
      (item) => '%' + item.charCodeAt(0).toString(16).toUpperCase()).replace(/%20/g, '+');
    if (result.length + encoded.length > limit) break;
    result += encoded;
  }
  return result;
}

function configurationXml(configuration: Configuration): Buffer {
  const sensitive = configuration.get('hadoop.security.sensitive-config-keys', '').split(/[\s,]+/).filter(Boolean)
    .flatMap((pattern) => { try { return [new RegExp(pattern, 'i')]; } catch { return []; } });
  const escape = (value: string): string => value.replace(/[&<>"']/g, (character) => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&apos;',
  })[character]!);
  const properties = [...configuration].map(({ name, value }) => {
    const redact = /password|secret|token|credential|private.?key|access.?key/i.test(name) || sensitive.some((pattern) => pattern.test(name));
    return '<property><name>' + escape(name) + '</name><value>' + escape(redact ? '[redacted]' : configuration.get(name, value))
      + '</value></property>';
  });
  return Buffer.from('<?xml version="1.0" encoding="UTF-8"?>\n<configuration>\n' + properties.join('\n') + '\n</configuration>\n');
}

async function writeSharedFile(fs: FileSystem, path: Path, bytes: Buffer): Promise<void> {
  const parent = path.getParent();
  if (parent === undefined) throw new HadoopIOException('History file must have a parent');
  const temporary = new Path(parent, '.' + path.getName() + '.' + randomUUID() + '.tmp');
  let published = false;
  try {
    const output = await fs.create(temporary, { overwrite: false, permission: new FsPermission(0o660) });
    try { await output.write(bytes); } finally { await output.close(); }
    if (await fs.exists(path) || !await fs.rename(temporary, path)) throw new HadoopIOException('Could not publish history file: ' + path);
    published = true;
  } finally {
    if (!published) await fs.delete(temporary).catch(() => false);
  }
}
