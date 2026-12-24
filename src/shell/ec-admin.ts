import { readFile, stat } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { Configuration, HdfsConfiguration } from '../common/config/index.js';
import { HDFS_REPLICATION_POLICY_NAME, HdfsErasureCodingPolicyState } from '../hdfs/protocol/erasure-coding-policy.js';
import { parseHdfsErasureCodingPoliciesXml } from '../hdfs/protocol/erasure-coding-policy-xml.js';
import { CommandContext, type ShellIO } from './command-context.js';
import { FileSystemPool, isHelpOption, parseOptions, requireArgs, ShellUsageError, writeOutput } from './common.js';
import { parseGenericOptions, type FsShellOptions } from './fs-shell.js';

const usage: Readonly<Record<string, string>> = Object.freeze({
  '-getPolicy': '-path path',
  '-setPolicy': '-path path [-policy name | -replicate]',
  '-unsetPolicy': '-path path',
  '-listPolicies': '',
  '-listCodecs': '',
  '-addPolicies': '-policyFile file',
  '-enablePolicy': '-policy name',
  '-disablePolicy': '-policy name',
  '-removePolicy': '-policy name',
  '-verifyClusterSetup': '[-policy name ...]',
});

/** Run Hadoop erasure coding administration commands. */
export class EcAdmin {
  readonly #io: ShellIO;
  readonly #signal: AbortSignal | undefined;

  constructor(readonly configuration: Configuration = new HdfsConfiguration(), options: FsShellOptions = {}) {
    this.#io = {
      stdin: options.stdin ?? process.stdin,
      stdout: options.stdout ?? process.stdout,
      stderr: options.stderr ?? process.stderr,
    };
    this.#signal = options.signal;
  }

  async run(arguments_: readonly string[]): Promise<number> {
    const configuration = this.configuration.clone({ additionalLayers: ['hdfs'] });
    let pool: FileSystemPool | undefined;
    let code = 0;
    try {
      const args = parseGenericOptions(arguments_, configuration);
      const command = args.shift();
      if (command === undefined || isHelpOption(command)) {
        const names = args.length === 0 ? Object.keys(usage) : args.map((name) => name.startsWith('-') ? name : '-' + name);
        for (const name of names) {
          if (!Object.hasOwn(usage, name)) throw new ShellUsageError('Unknown command: ' + name);
          await writeOutput(this.#io.stdout, 'Usage: hadoop-ec ' + name + ' ' + usage[name] + '\n');
        }
        return command === undefined ? 2 : 0;
      }
      if (!Object.hasOwn(usage, command)) throw new ShellUsageError('Unknown command: ' + command);
      pool = new FileSystemPool(configuration);
      const context = new CommandContext(command, pool, this.#io, this.#signal);
      await this.execute(context, args);
      code = context.exitCode;
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      await writeOutput(this.#io.stderr, 'hadoop-ec: ' + message + '\n');
      code = error instanceof ShellUsageError ? 2 : 1;
    } finally {
      if (pool !== undefined) {
        try { await pool.close(); }
        catch (error) {
          const message = error instanceof Error ? error.message : String(error);
          await writeOutput(this.#io.stderr, 'hadoop-ec: ' + message + '\n');
          if (code === 0) code = 1;
        }
      }
    }
    return code;
  }

  private async execute(context: CommandContext, args: readonly string[]): Promise<void> {
    const command = context.command;
    const requireOption = (values: ReadonlyMap<string, string>, name: string): string => {
      const value = values.get(name);
      if (value === undefined || value.length === 0) throw new ShellUsageError('Specify -' + name);
      return value;
    };
    const cluster = () => context.pool.location('/').fs;
    switch (command) {
      case '-getPolicy':
      case '-setPolicy':
      case '-unsetPolicy': {
        const { flags, values, args: positional } = parseOptions(args, command === '-setPolicy' ? ['replicate'] : [],
          command === '-setPolicy' ? ['path', 'policy'] : ['path']);
        requireArgs(positional, 0, 0);
        const path = requireOption(values, 'path');
        const { fs, path: qualified } = context.pool.location(path);
        if (command === '-getPolicy') {
          const policy = await fs.getErasureCodingPolicy(qualified);
          await context.print((policy?.name ?? 'The erasure coding policy of ' + path + ' is unspecified') + '\n');
        } else if (command === '-unsetPolicy') {
          await fs.unsetErasureCodingPolicy(qualified);
          await context.print('Unset erasure coding policy from ' + path + '\n');
        } else {
          if (flags.has('replicate') && values.has('policy')) throw new ShellUsageError('Choose -policy or -replicate');
          const name = flags.has('replicate') ? HDFS_REPLICATION_POLICY_NAME : values.get('policy');
          await fs.setErasureCodingPolicy(qualified, name);
          await context.print('Set ' + (name ?? 'default') + ' erasure coding policy on ' + path + '\n');
        }
        return;
      }
      case '-listPolicies': {
        requireArgs(args, 0, 0);
        const policies = await cluster().getAllErasureCodingPolicies();
        await context.print('Erasure Coding Policies:\n');
        for (const policy of policies) {
          await context.print('  ' + policy.name + ' (id=' + policy.id + ', state='
            + HdfsErasureCodingPolicyState[policy.state] + ')\n');
        }
        return;
      }
      case '-listCodecs': {
        requireArgs(args, 0, 0);
        const codecs = await cluster().getAllErasureCodingCodecs();
        await context.print('Erasure Coding Codecs: Codec [Coder List]\n');
        for (const [name, coders] of Object.entries(codecs)) await context.print('  ' + name + ' [' + coders + ']\n');
        return;
      }
      case '-addPolicies': {
        const { values, args: positional } = parseOptions(args, [], ['policyFile']);
        requireArgs(positional, 0, 0);
        const input = requireOption(values, 'policyFile');
        const file = input.startsWith('file:') ? fileURLToPath(input) : input;
        if ((await stat(file)).size > 1_048_576) throw new ShellUsageError('Policy file exceeds 1 MiB');
        const definitions = parseHdfsErasureCodingPoliciesXml(await readFile(file, 'utf8'));
        const results = await cluster().addErasureCodingPolicies(definitions);
        for (const result of results) {
          await context.print(result.succeed ? 'Added erasure coding policy ' + result.policy.name + '\n'
            : 'Could not add ' + result.policy.name + ': ' + (result.errorMessage ?? 'unknown error') + '\n');
          if (!result.succeed) context.exitCode = 1;
        }
        return;
      }
      case '-enablePolicy':
      case '-disablePolicy':
      case '-removePolicy': {
        const { values, args: positional } = parseOptions(args, [], ['policy']);
        requireArgs(positional, 0, 0);
        const name = requireOption(values, 'policy');
        const fs = cluster();
        if (command === '-enablePolicy') await fs.enableErasureCodingPolicy(name);
        else if (command === '-disablePolicy') await fs.disableErasureCodingPolicy(name);
        else await fs.removeErasureCodingPolicy(name);
        await context.print('Erasure coding policy ' + name + ' is ' + command.slice(1, -6).toLowerCase() + 'd\n');
        return;
      }
      case '-verifyClusterSetup': {
        if (args.length > 0 && (args[0] !== '-policy' || args.length < 2 || args.slice(1).some((name) => name.startsWith('-')))) {
          throw new ShellUsageError('Expected -policy followed by one or more names');
        }
        const result = await cluster().getECTopologyResultForPolicies(args.slice(1));
        await context.print(result.resultMessage + '\n');
        if (!result.isSupported) context.exitCode = 2;
        return;
      }
      default: throw new ShellUsageError('Unknown command: ' + command);
    }
  }
}
