import type { Readable, Writable } from 'node:stream';
import { Configuration, HdfsConfiguration } from '../common/config/index.js';
import { FileSystemPool, isHelpOption, ShellUsageError, writeOutput } from './common.js';
import { CommandContext, type ShellIO } from './command-context.js';
import { commands } from './commands.js';

export interface FsShellOptions {
  readonly stdin?: Readable;
  readonly stdout?: Writable;
  readonly stderr?: Writable;
  readonly signal?: AbortSignal;
}

/** Run Hadoop filesystem shell commands against the configured filesystem. */
export class FsShell {
  readonly #configuration: Configuration;
  readonly #io: ShellIO;
  readonly #signal: AbortSignal | undefined;

  constructor(configuration: Configuration = new HdfsConfiguration(), options: FsShellOptions = {}) {
    this.#configuration = configuration;
    this.#io = {
      stdin: options.stdin ?? process.stdin,
      stdout: options.stdout ?? process.stdout,
      stderr: options.stderr ?? process.stderr,
    };
    this.#signal = options.signal;
  }

  /** Return 0 on success, 1 on an operation failure, or 2 for invalid arguments. */
  async run(arguments_: readonly string[]): Promise<number> {
    const configuration = this.#configuration.clone({ additionalLayers: ['hdfs'] });
    let pool: FileSystemPool | undefined;
    let code = 0;
    try {
      const args = parseGenericOptions(arguments_, configuration);
      const command = args.shift();
      if (command === undefined) {
        await writeOutput(this.#io.stderr, 'Usage: hadoop-fs [-fs URI] [-conf file] [-Dkey=value] command [args]\n'
          + 'Use -help to list commands.\n');
        return 2;
      }
      if (isHelpOption(command) || command === '-usage') {
        await this.help(args, command === '-usage');
        return 0;
      }
      const implementation = commands.get(command);
      if (implementation === undefined) throw new ShellUsageError('Unknown command: ' + command);
      pool = new FileSystemPool(configuration);
      const context = new CommandContext(command, pool, this.#io, this.#signal);
      try {
        await implementation.run(context, args);
      } catch (error) {
        if (error instanceof ShellUsageError) {
          await writeOutput(this.#io.stderr, command + ': ' + error.message + '\nUsage: hadoop-fs '
            + command + ' ' + implementation.usage + '\n');
          code = 2;
        } else {
          await context.report(error);
        }
      }
      if (code === 0) code = context.errors > 0 ? 1 : context.exitCode;
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      await writeOutput(this.#io.stderr, 'hadoop-fs: ' + message + '\n');
      code = error instanceof ShellUsageError ? 2 : 1;
    } finally {
      if (pool !== undefined) {
        try { await pool.close(); } catch (error) {
          const message = error instanceof Error ? error.message : String(error);
          await writeOutput(this.#io.stderr, 'hadoop-fs: ' + message + '\n');
          if (code === 0) code = 1;
        }
      }
    }
    return code;
  }

  private async help(args: readonly string[], usageOnly: boolean): Promise<void> {
    const names = args.length === 0 ? [...commands.keys()].sort() : args.map((name) => name.startsWith('-') ? name : '-' + name);
    for (const name of names) {
      if (!commands.has(name)) throw new ShellUsageError('Unknown command: ' + name);
    }
    for (const name of names) {
      const command = commands.get(name)!;
      await writeOutput(this.#io.stdout, 'Usage: hadoop-fs ' + name + ' ' + command.usage + '\n'
        + (usageOnly ? '' : '  ' + command.description + '\n\n'));
    }
  }
}

export function parseGenericOptions(arguments_: readonly string[], configuration: Configuration): string[] {
  let index = 0;
  while (index < arguments_.length) {
    const arg = arguments_[index]!;
    if (arg === '-fs' || arg === '-conf') {
      const value = arguments_[index + 1];
      if (value === undefined) throw new ShellUsageError('Missing value for ' + arg);
      if (arg === '-fs') configuration.set('fs.defaultFS', value);
      else configuration.addResource(value);
      index += 2;
    } else if (arg === '-D' || arg.startsWith('-D')) {
      const value = arg === '-D' ? arguments_[++index] : arg.slice(2);
      const separator = value?.indexOf('=') ?? -1;
      if (value === undefined || separator < 1) throw new ShellUsageError('Expected -Dkey=value');
      configuration.set(value.slice(0, separator), value.slice(separator + 1));
      index += 1;
    } else {
      break;
    }
  }
  return arguments_.slice(index);
}
