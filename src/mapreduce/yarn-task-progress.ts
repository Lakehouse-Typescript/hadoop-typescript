import type { Configuration } from '../common/config/configuration.js';
import type { FileSystem } from '../common/fs/file-system.js';
import { Path } from '../common/fs/path.js';
import { readJobArtifact } from './yarn-job-artifacts.js';
import { writeAtomicJobArtifact } from './yarn-job-recovery.js';

export interface YarnTaskProgress {
  readonly sequence: number;
  readonly progress: number;
}

/** Publishes the latest progress in alternating slots so readers always have a complete sample. */
export class YarnTaskProgressReporter {
  readonly #fs: FileSystem;
  readonly #directory: Path;
  readonly #interval: number;
  #provider: () => number = () => 0;
  #sequence = 0;
  #lastProgress = 0;
  #timer: NodeJS.Timeout | undefined;
  #pending: Promise<void> | undefined;

  constructor(fs: FileSystem, directory: Path, configuration: Configuration) {
    this.#fs = fs;
    this.#directory = directory;
    const interval = Number(configuration.getLong('mapreduce.task.progress-report.interval', 3000n));
    this.#interval = Number.isSafeInteger(interval) && interval > 0 ? Math.max(1000, Math.min(interval, 2_147_483_647)) : 3000;
  }

  start(): void {
    this.publish();
    this.#timer = setInterval(() => this.publish(), this.#interval);
    this.#timer.unref();
  }

  setProvider(provider: () => number): void {
    this.#provider = provider;
  }

  setProgress(progress: number): void {
    this.#provider = () => progress;
  }

  async close(): Promise<void> {
    if (this.#timer !== undefined) clearInterval(this.#timer);
    await this.#pending;
  }

  private publish(): void {
    if (this.#pending !== undefined) return;
    let value: number;
    try {
      value = this.#provider();
    } catch {
      return;
    }
    if (Number.isFinite(value)) this.#lastProgress = Math.max(this.#lastProgress, Math.min(1, Math.max(0, value)));
    const sample: YarnTaskProgress = { sequence: ++this.#sequence, progress: this.#lastProgress };
    const path = new Path(this.#directory, 'progress-' + (sample.sequence % 2) + '.json');
    const pending = (async () => {
      await this.#fs.delete(path).catch(() => false);
      await writeAtomicJobArtifact(this.#fs, path, Buffer.from(JSON.stringify(sample)));
    })().catch(() => {
      // Progress is advisory; task output and checkpoints remain authoritative.
    });
    this.#pending = pending;
    void pending.then(() => {
      if (this.#pending === pending) this.#pending = undefined;
    });
  }
}

export async function readYarnTaskProgress(fs: FileSystem, directory: Path): Promise<YarnTaskProgress | undefined> {
  const samples = await Promise.all([0, 1].map(async (slot): Promise<YarnTaskProgress | undefined> => {
    try {
      const value: unknown = JSON.parse((await readJobArtifact(fs, new Path(directory, 'progress-' + slot + '.json'))).toString('utf8'));
      if (value === null || typeof value !== 'object') return undefined;
      const sample = value as Partial<YarnTaskProgress>;
      if (!Number.isSafeInteger(sample.sequence) || sample.sequence! < 1
        || typeof sample.progress !== 'number' || !Number.isFinite(sample.progress)
        || sample.progress < 0 || sample.progress > 1) return undefined;
      return sample as YarnTaskProgress;
    } catch {
      return undefined;
    }
  }));
  return samples.reduce<YarnTaskProgress | undefined>((latest, sample) =>
    sample !== undefined && (latest === undefined || sample.sequence > latest.sequence) ? sample : latest, undefined);
}
