import { execFile as execFileCallback } from 'node:child_process';
import { promisify } from 'node:util';
import type { YarnConfiguration } from '../../common/config/index.js';
import { IOException } from '../../common/io/index.js';
import type { YarnNodeLabel } from '../protocol/node-label-record.js';

const execFile = promisify(execFileCallback);

const providerKey = 'yarn.nodemanager.node-labels.provider';
const configuredPartitionKey = 'yarn.nodemanager.node-labels.provider.configured-node-partition';
const scriptPathKey = 'yarn.nodemanager.node-labels.provider.script.path';
const scriptOptionsKey = 'yarn.nodemanager.node-labels.provider.script.opts';
const scriptTimeoutKey = 'yarn.nodemanager.node-labels.provider.fetch-timeout-ms';
const defaultScriptTimeoutMs = 1_200_000n;

export interface YarnNodeLabelsProvider {
  getNodeLabels(): readonly YarnNodeLabel[] | Promise<readonly YarnNodeLabel[]>;
}

export function createYarnNodeLabelsProvider(
  configuration: YarnConfiguration,
): YarnNodeLabelsProvider | undefined {
  const configuredProvider = configuration.getTrimmed(providerKey)?.toLowerCase();
  if (configuredProvider === undefined || configuredProvider.length === 0) return undefined;
  if (configuredProvider === 'config') {
    return {
      getNodeLabels: () => {
        const label = configuration.getTrimmed(configuredPartitionKey);
        return label === undefined || label.length === 0 ? [] : [{ name: label, exclusive: true }];
      },
    };
  }
  if (configuredProvider === 'script') return new ScriptYarnNodeLabelsProvider(configuration);
  throw new IOException(
    `Unsupported ${providerKey} value ${configuredProvider}; provide a YarnNodeLabelsProvider instance for custom providers`,
  );
}

class ScriptYarnNodeLabelsProvider implements YarnNodeLabelsProvider {
  readonly #scriptPath: string;
  readonly #scriptOptions: readonly string[];
  readonly #timeoutMs: number;

  constructor(configuration: YarnConfiguration) {
    const scriptPath = configuration.getTrimmed(scriptPathKey);
    if (scriptPath === undefined || scriptPath.length === 0) {
      throw new IOException(`A script path must be configured in ${scriptPathKey}`);
    }
    const timeoutMs = configuration.getLong(scriptTimeoutKey, defaultScriptTimeoutMs);
    if (timeoutMs <= 0n || timeoutMs > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new IOException(`Invalid node-label script timeout in ${scriptTimeoutKey}: ${timeoutMs}`);
    }
    this.#scriptPath = scriptPath;
    this.#scriptOptions = configuration.getStrings(scriptOptionsKey)?.map((option) => option.trim()) ?? [];
    this.#timeoutMs = Number(timeoutMs);
  }

  async getNodeLabels(): Promise<readonly YarnNodeLabel[]> {
    let output: string;
    try {
      const result = await execFile(this.#scriptPath, [...this.#scriptOptions], {
        encoding: 'utf8',
        timeout: this.#timeoutMs,
        maxBuffer: 1024 * 1024,
        windowsHide: true,
      });
      output = result.stdout;
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      throw new IOException(`Node-label provider script failed: ${message}`, { cause: error });
    }

    let partition: string | undefined;
    for (const line of output.split(/\r?\n/u)) {
      const trimmed = line.trim();
      if (trimmed.startsWith('NODE_PARTITION:')) {
        partition = trimmed.slice('NODE_PARTITION:'.length).trim();
      }
    }
    return partition === undefined || partition.length === 0
      ? []
      : [{ name: partition, exclusive: true }];
  }
}
