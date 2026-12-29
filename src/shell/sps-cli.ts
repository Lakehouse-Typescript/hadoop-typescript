#!/usr/bin/env node
import { globalOptions, printVersion } from '../cli-version.js';
import { HdfsConfiguration } from '../common/config/index.js';
import { FileSystem } from '../common/fs/file-system.js';
import { resolveHdfsNameNodeConnection } from '../hdfs/client/hdfs-file-system.js';
import { HdfsStoragePolicySatisfier } from '../hdfs/server/storage-policy-satisfier.js';
import { isHelpOption } from './common.js';
import { parseGenericOptions } from './fs-shell.js';

const usage = 'Usage: hadoop-sps [-fs hdfs://namenode] [-conf file] [-Dkey=value]';

async function main(args: readonly string[]): Promise<void> {
  if (printVersion(args)) return;
  const configuration = new HdfsConfiguration();
  const remaining = parseGenericOptions(args, configuration);
  if (remaining.length === 1 && isHelpOption(remaining[0])) {
    process.stdout.write(usage + '\n' + globalOptions('hadoop-sps -fs hdfs://localhost:8020'));
    return;
  }
  if (remaining.length !== 0) throw new Error(`Unexpected argument ${remaining[0]}\n${usage}\nRun hadoop-sps --help for usage.`);
  const uri = FileSystem.getDefaultUri(configuration);
  if (uri.scheme?.toLowerCase() !== 'hdfs') throw new Error('Configure an HDFS default filesystem with -fs');
  const connection = resolveHdfsNameNodeConnection(uri, configuration);
  const first = connection.endpoints[0]!;
  const service = await HdfsStoragePolicySatisfier.connect({
    ...first, configuration,
    ...(connection.nameserviceId === undefined ? {} : {
      nameserviceId: connection.nameserviceId, failoverEndpoints: connection.endpoints,
    }),
  });
  let stop!: () => void;
  const stopped = new Promise<void>((resolve) => { stop = resolve; });
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
  try {
    service.start();
    await stopped;
  } finally {
    process.removeListener('SIGINT', stop);
    process.removeListener('SIGTERM', stop);
    await service.close();
  }
}

main(process.argv.slice(2)).catch((error: unknown) => {
  process.stderr.write('hadoop-sps: ' + (error instanceof Error ? error.message : String(error)) + '\n');
  process.exitCode = 1;
});
