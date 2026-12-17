import { performance } from 'node:perf_hooks';
import type { Configuration } from '../common/config/configuration.js';
import type { FileSystem } from '../common/fs/file-system.js';
import type { Path } from '../common/fs/path.js';
import type { YarnRunningTask } from '../yarn/application-master-task-runner.js';
import { taskAttemptDirectory } from './yarn-job-artifacts.js';
import { readYarnTaskProgress, type YarnTaskProgress } from './yarn-task-progress.js';

interface Observation {
  sequence: number;
  progress: number;
  progressAt: number;
  rate: number;
}

interface TaskGroup {
  readonly kind: 'm' | 'r';
  readonly total: number;
  readonly enabled: boolean;
  readonly completed: Map<string, number | undefined>;
  nextScan: number;
  cursor: number;
}

/** Chooses a second attempt when a replacement is expected to finish sooner. */
export class YarnMapReduceSpeculator {
  readonly #fs: FileSystem;
  readonly #directory: Path;
  readonly #applicationAttempt: number;
  readonly #groups: readonly TaskGroup[];
  readonly #starts = new Map<string, Map<number, number>>();
  readonly #observations = new Map<string, Observation>();
  readonly #runningCap: number;
  readonly #totalCap: number;
  readonly #minimumAllowed: number;
  readonly #slowThreshold: number;
  readonly #retryAfterScan: number;
  readonly #retryAfterSpeculate: number;
  readonly #smoothing: number;
  readonly #stagnated: number;
  readonly #minimumAge: number;
  #pending: Promise<void> | undefined;
  #ready: { taskId: string; attempt: number }[] = [];
  #closed = false;

  constructor(fs: FileSystem, directory: Path, applicationAttempt: number, configuration: Configuration, maps: number, reduces: number) {
    this.#fs = fs;
    this.#directory = directory;
    this.#applicationAttempt = applicationAttempt;
    this.#groups = [
      { kind: 'm', total: maps, enabled: configuration.getBoolean('mapreduce.map.speculative', true), completed: new Map(), nextScan: 0, cursor: 0 },
      { kind: 'r', total: reduces, enabled: configuration.getBoolean('mapreduce.reduce.speculative', true), completed: new Map(), nextScan: 0, cursor: 0 },
    ];
    const fraction = (key: string, fallback: number): number => {
      const value = configuration.getDouble(key, fallback);
      return Number.isFinite(value) ? Math.max(0, Math.min(1, value)) : fallback;
    };
    const positive = (key: string, fallback: number): number => {
      const value = Number(configuration.getLong(key, BigInt(fallback)));
      return Number.isSafeInteger(value) && value > 0 ? value : fallback;
    };
    this.#runningCap = fraction('mapreduce.job.speculative.speculative-cap-running-tasks', 0.1);
    this.#totalCap = fraction('mapreduce.job.speculative.speculative-cap-total-tasks', 0.01);
    this.#minimumAllowed = Math.max(0, configuration.getInt('mapreduce.job.speculative.minimum-allowed-tasks', 10));
    const threshold = configuration.getDouble('mapreduce.job.speculative.slowtaskthreshold', 1);
    this.#slowThreshold = Number.isFinite(threshold) && threshold >= 0 ? threshold : 1;
    this.#retryAfterScan = positive('mapreduce.job.speculative.retry-after-no-speculate', 1000);
    this.#retryAfterSpeculate = positive('mapreduce.job.speculative.retry-after-speculate', 15000);
    this.#smoothing = positive('yarn.app.mapreduce.am.job.task.estimator.simple.exponential.smooth.lambda-ms', 120000);
    this.#stagnated = Math.max(2 * this.#smoothing,
      positive('yarn.app.mapreduce.am.job.task.estimator.simple.exponential.smooth.stagnated-ms', 360000));
    this.#minimumAge = Math.max(1000, 2 * positive('mapreduce.task.progress-report.interval', 3000));
  }

  start(taskId: string, attempt: number): void {
    const starts = this.#starts.get(taskId) ?? new Map<number, number>();
    if (!starts.has(attempt)) starts.set(attempt, performance.now());
    this.#starts.set(taskId, starts);
  }

  duration(taskId: string, attempt: number): number | undefined {
    const start = this.#starts.get(taskId)?.get(attempt);
    return start === undefined ? undefined : Math.max(1, Math.round(performance.now() - start));
  }

  complete(taskId: string, duration: number | undefined): void {
    const group = this.#groups[taskId.startsWith('m-') ? 0 : 1]!;
    group.completed.set(taskId, duration);
    this.clearAttempts(taskId);
  }

  clearAttempts(taskId: string): void {
    for (const attempt of this.#starts.get(taskId)?.keys() ?? []) this.#observations.delete(taskId + ':' + attempt);
    this.#starts.delete(taskId);
  }

  select(running: readonly YarnRunningTask[]): readonly string[] {
    const ready = this.#ready;
    this.#ready = [];
    if (!this.#closed && this.#pending === undefined) {
      const pending = this.scan(running).then((selected) => {
        if (!this.#closed) this.#ready = selected;
      }).catch(() => {
        // Progress collection is advisory and can be retried on the next scan.
      });
      this.#pending = pending;
      void pending.then(() => { if (this.#pending === pending) this.#pending = undefined; });
    }
    const current = new Map(running.map((task) => [task.taskId, task]));
    return ready.filter(({ taskId, attempt }) => {
      const task = current.get(taskId);
      return task !== undefined && !task.speculationRequested && task.attempts.length === 1 && task.attempts[0]!.attempt === attempt;
    }).map(({ taskId }) => taskId);
  }

  close(): void {
    this.#closed = true;
    this.#ready = [];
  }

  private async scan(running: readonly YarnRunningTask[]): Promise<{ taskId: string; attempt: number }[]> {
    const now = performance.now();
    const selected: { taskId: string; attempt: number }[] = [];
    for (let stage = 0; stage < this.#groups.length; stage += 1) {
      const group = this.#groups[stage]!;
      if (!group.enabled || group.total === 0 || now < group.nextScan) continue;
      group.nextScan = now + this.#retryAfterScan;
      const active = running.filter((task) => task.stage === stage);
      if (group.completed.size < 1 || group.completed.size / group.total < 0.05
        || group.completed.size + active.length < group.total || active.some((task) => task.speculationRequested)) continue;
      const durations = [...group.completed.values()].filter((value): value is number => value !== undefined);
      if (durations.length === 0) continue;
      const mean = durations.reduce((sum, value) => sum + value, 0) / durations.length;
      const variance = durations.reduce((sum, value) => sum + (value - mean) ** 2, 0) / durations.length;
      const deviation = Math.sqrt(Math.max(0, variance));
      const threshold = mean + this.#slowThreshold * deviation;
      const replacement = mean + Math.min(mean * 0.1, deviation / 2);
      const allowed = Math.floor(Math.max(this.#minimumAllowed, this.#totalCap * group.total, this.#runningCap * active.length));
      if (active.filter((task) => task.attempts.length > 1).length >= allowed) continue;
      const candidates = active.filter((task) => task.attempts.length === 1
        && now - task.attempts[0]!.startedAtMs >= Math.max(this.#minimumAge, threshold));
      if (candidates.length === 0) continue;

      // Bound filesystem reads per scan and rotate through large sets of tasks.
      const count = Math.min(64, candidates.length);
      const offset = group.cursor % candidates.length;
      const batch = Array.from({ length: count }, (_, index) => candidates[(offset + index) % candidates.length]!);
      group.cursor = (offset + count) % candidates.length;
      let best: { taskId: string; attempt: number; score: number } | undefined;
      for (let start = 0; start < batch.length; start += 16) {
        const samples = await Promise.all(batch.slice(start, start + 16).map(async (task) => {
          const attempt = task.attempts[0]!;
          const index = Number(task.taskId.slice(2));
          const path = taskAttemptDirectory(this.#directory, group.kind, index, attempt.attempt, this.#applicationAttempt);
          return { task, sample: await readYarnTaskProgress(this.#fs, path) };
        }));
        for (const { task, sample } of samples) {
          if (sample === undefined || group.completed.has(task.taskId)) continue;
          const attempt = task.attempts[0]!;
          if (!this.#starts.get(task.taskId)?.has(attempt.attempt)) continue;
          const key = task.taskId + ':' + attempt.attempt;
          const age = Math.max(1, now - attempt.startedAtMs);
          const observation = this.observe(key, sample, now, age);
          const stalled = now - observation.progressAt >= this.#stagnated;
          if (!stalled && observation.rate <= 0) continue;
          const remaining = stalled ? Number.POSITIVE_INFINITY : (1 - observation.progress) / observation.rate;
          if (age + remaining < threshold || remaining <= replacement) continue;
          const score = remaining - replacement;
          if (best === undefined || score > best.score) best = { taskId: task.taskId, attempt: attempt.attempt, score };
        }
      }
      if (best !== undefined) {
        selected.push({ taskId: best.taskId, attempt: best.attempt });
        group.nextScan = performance.now() + this.#retryAfterSpeculate;
      }
    }
    return selected;
  }

  private observe(key: string, sample: YarnTaskProgress, now: number, age: number): Observation {
    const previous = this.#observations.get(key);
    if (previous === undefined) {
      const initial = { ...sample, progressAt: now, rate: sample.progress / age };
      this.#observations.set(key, initial);
      return initial;
    }
    if (sample.sequence <= previous.sequence) return previous;
    if (sample.progress > previous.progress) {
      const elapsed = Math.max(1, now - previous.progressAt);
      const rate = (sample.progress - previous.progress) / elapsed;
      const weight = 1 - Math.exp(-elapsed / this.#smoothing);
      previous.rate = previous.rate === 0 ? rate : previous.rate + weight * (rate - previous.rate);
      previous.progress = sample.progress;
      previous.progressAt = now;
    }
    previous.sequence = sample.sequence;
    return previous;
  }
}
