#!/usr/bin/env node
import { globalOptions, printVersion } from '../cli-version.js';
import { CacheAdmin } from './cache-admin.js';

process.stdout.on('error', (error: NodeJS.ErrnoException) => {
  if (error.code === 'EPIPE') process.exit(0);
  throw error;
});

const args = process.argv.slice(2);
if (!printVersion(args)) process.exitCode = await new CacheAdmin().run(args);
if (args.length === 1 && (args[0] === '--help' || args[0] === '-h' || args[0] === '-help')) {
  process.stdout.write(globalOptions('hadoop-cacheadmin -fs hdfs://localhost:8020 -listPools -stats'));
} else if (process.exitCode === 2) {
  process.stderr.write('Run hadoop-cacheadmin --help for usage.\n');
}
