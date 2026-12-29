#!/usr/bin/env node
import { globalOptions, printVersion } from '../cli-version.js';
import { FsShell } from './fs-shell.js';

process.stdout.on('error', (error: NodeJS.ErrnoException) => {
  if (error.code === 'EPIPE') process.exit(0);
  throw error;
});

const args = process.argv.slice(2);
if (!printVersion(args)) process.exitCode = await new FsShell().run(args);
if (args.length === 1 && (args[0] === '--help' || args[0] === '-h' || args[0] === '-help')) {
  process.stdout.write(globalOptions('hadoop-fs -ls file:///tmp'));
} else if (process.exitCode === 2) {
  process.stderr.write('Run hadoop-fs --help for usage.\n');
}
