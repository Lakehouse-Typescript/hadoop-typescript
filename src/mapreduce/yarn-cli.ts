#!/usr/bin/env node
import { globalOptions, printVersion } from '../cli-version.js';
import { realpathSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { once } from 'node:events';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { HadoopConfiguration } from '../common/config/index.js';
import { FileSystem } from '../common/fs/file-system.js';
import { Path } from '../common/fs/path.js';
import { withHadoopCredentials } from '../common/security/credentials.js';
import '../common/fs/raw-local-file-system.js';
import '../common/fs/view-file-system.js';
import '../hdfs/index.js';
import {
  decodeYarnAMRMTokenIdentifier, getYarnAMRMTokenFromCredentials, HADOOP_TOKEN_FILE_LOCATION_ENV,
} from '../yarn/protocol/amrm-token.js';
import { YarnClient } from '../yarn/client/yarn-client.js';
import {
  formatApplicationId, parseApplicationId, YarnApplicationState, YarnFinalApplicationStatus, type YarnApplicationReport,
} from '../yarn/protocol/application-client-protocol.js';
import { readHadoopJobHistory } from './history/hadoop-history-format.js';
import { Job } from './job.js';
import { runYarnMapReduceApplication } from './yarn-application-master.js';
import { readJobManifest } from './yarn-job-artifacts.js';
import { YarnMapReduceRunner, type YarnMapReduceJobFactory } from './yarn-job-runner.js';
import { runYarnMapReduceTask } from './yarn-task-runtime.js';

const usage = 'Usage: hadoop-mapreduce submit <module> [--wait] | status <application-id> | kill <application-id> | history <path>';

export async function runYarnMapReduceCli(args: readonly string[]): Promise<void> {
  if (printVersion(args)) return;
  const [mode, directoryValue, kind, indexValue, attemptValue, applicationAttemptValue] = args;
  if (args.length === 1 && (mode === '-help' || mode === '--help' || mode === '-h')) {
    process.stdout.write(usage + '\n' + globalOptions('hadoop-mapreduce submit ./wordcount.mjs --wait'));
    return;
  }
  if (mode === 'submit' && directoryValue !== undefined && (args.length === 2 || (args.length === 3 && kind === '--wait'))) {
    const module: { createYarnJob?: YarnMapReduceJobFactory } = await import(pathToFileURL(resolve(directoryValue)).href);
    if (typeof module.createYarnJob !== 'function') throw new Error('The job module must export createYarnJob');
    const { job, options } = await module.createYarnJob();
    if (!(job instanceof Job) || options === null || typeof options !== 'object' || !Array.isArray(options.command)) {
      throw new Error('createYarnJob must return a Job and YARN execution options');
    }
    const handle = await new YarnMapReduceRunner().submit(job, options);
    process.stdout.write(JSON.stringify({
      applicationId: formatApplicationId(handle.applicationId), jobDirectory: handle.jobDirectory.toString(),
    }) + '\n');
    if (kind !== '--wait') return;
    const controller = new AbortController();
    const cancel = (): void => controller.abort(new Error('Completion polling stopped'));
    process.once('SIGINT', cancel);
    process.once('SIGTERM', cancel);
    try {
      const report = await handle.waitForCompletion(controller.signal);
      writeReport(report);
      if (report.finalStatus !== YarnFinalApplicationStatus.SUCCEEDED) process.exitCode = 1;
    } catch (error) {
      if (!controller.signal.aborted) throw error;
      process.exitCode = 130;
    } finally {
      process.removeListener('SIGINT', cancel);
      process.removeListener('SIGTERM', cancel);
    }
    return;
  }
  if ((mode === 'status' || mode === 'kill') && directoryValue !== undefined && args.length === 2) {
    const applicationId = parseApplicationId(directoryValue);
    const client = await YarnClient.connect();
    try {
      if (mode === 'status') writeReport(await client.getApplicationReport(applicationId));
      else {
        const completed = await client.forceKillApplication(applicationId);
        process.stdout.write(JSON.stringify({ applicationId: directoryValue, killCompleted: completed }) + '\n');
      }
    } finally {
      client.close();
    }
    return;
  }
  if (mode === 'history' && directoryValue !== undefined && args.length === 2) {
    const path = new Path(directoryValue);
    const fs = FileSystem.get(path, new HadoopConfiguration());
    for await (const event of readHadoopJobHistory(fs, path)) {
      const line = JSON.stringify(event, (_key, value: unknown) => typeof value === 'bigint' ? value.toString() : value);
      if (!process.stdout.write(line + '\n')) await once(process.stdout, 'drain');
    }
    return;
  }
  if (directoryValue === undefined || (mode !== 'master' && mode !== 'task')
    || (mode === 'master' && args.length !== 2) || (mode === 'task' && args.length !== 6)) {
    throw new Error(usage + '\nRun hadoop-mapreduce --help for usage.');
  }
  const directory = new Path(directoryValue);
  const fs = FileSystem.get(directory, new HadoopConfiguration());
  const manifest = await readJobManifest(fs, directory);
  if (mode === 'task') {
    if (kind !== 'm' && kind !== 'r') throw new Error('Invalid MapReduce task type');
    await runYarnMapReduceTask(manifest, directory, kind, integer(indexValue), integer(attemptValue),
      integer(applicationAttemptValue));
    return;
  }
  const credentialPath = process.env[HADOOP_TOKEN_FILE_LOCATION_ENV];
  if (credentialPath === undefined) throw new Error('YARN application credentials are missing');
  const credentials = await readFile(credentialPath);
  const token = getYarnAMRMTokenFromCredentials(credentials);
  if (token === undefined) throw new Error('YARN application master token is missing');
  const { applicationAttemptId } = decodeYarnAMRMTokenIdentifier(token.identifier);
  const controller = new AbortController();
  const cancel = (): void => controller.abort(new Error('Application master was stopped'));
  process.once('SIGTERM', cancel);
  process.once('SIGINT', cancel);
  try {
    const result = await runYarnMapReduceApplication(
      manifest, directory, applicationAttemptId, token, credentials, controller.signal,
    );
    if (result.finalStatus !== YarnFinalApplicationStatus.SUCCEEDED) {
      if (result.diagnostics.length > 0) process.stderr.write(result.diagnostics + '\n');
      process.exitCode = 1;
    }
  } finally {
    process.removeListener('SIGTERM', cancel);
    process.removeListener('SIGINT', cancel);
  }
}

function writeReport(report: YarnApplicationReport): void {
  process.stdout.write(JSON.stringify({
    applicationId: formatApplicationId(report.applicationId), state: YarnApplicationState[report.state],
    finalStatus: YarnFinalApplicationStatus[report.finalStatus], progress: report.progress,
    diagnostics: report.diagnostics, trackingUrl: report.trackingUrl,
  }) + '\n');
}

function integer(value: string | undefined): number {
  if (value === undefined || !/^\d+$/.test(value)) throw new Error('Invalid MapReduce task number');
  const result = Number(value);
  if (!Number.isSafeInteger(result)) throw new Error('Invalid MapReduce task number');
  return result;
}

function isCliEntrypoint(): boolean {
  if (process.argv[1] === undefined) return false;
  try {
    return pathToFileURL(realpathSync(process.argv[1])).href === import.meta.url;
  } catch {
    return false;
  }
}

if (isCliEntrypoint()) {
  withHadoopCredentials(undefined, () => FileSystem.withFileSystemScope(() => runYarnMapReduceCli(process.argv.slice(2))))
    .catch((error: unknown) => {
      process.stderr.write((error instanceof Error ? error.message : String(error)) + '\n');
      process.exitCode = 1;
    });
}
