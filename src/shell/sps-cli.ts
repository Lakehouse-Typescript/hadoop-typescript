#!/usr/bin/env node
import { HdfsConfiguration } from '../common/config/index.js';
import { FileSystem } from '../common/fs/file-system.js';
import { resolveHdfsNameNodeConnection } from '../hdfs/client/hdfs-file-system.js';
import { HdfsStoragePolicySatisfier } from '../hdfs/server/storage-policy-satisfier.js';
import { parseGenericOptions } from './fs-shell.js';

async function main(args: readonly string[]): Promise<void> {
  const configuration = new HdfsConfiguration();
  const remaining = parseGenericOptions(args, configuration);
  if (remaining.length === 1 && (remaining[0] === '-help' || remaining[0] === '--help')) {
    process.stdout.write('Usage: hadoop-sps [-fs hdfs://namenode] [-conf file] [-Dkey=value]\n');
    return;
  }
  if (remaining.length !== 0) throw new Error('Usage: hadoop-sps [-fs hdfs://namenode] [-conf file] [-Dkey=value]');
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
