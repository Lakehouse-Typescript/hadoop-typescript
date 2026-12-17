#!/usr/bin/env node
import { FsShell } from './fs-shell.js';

process.stdout.on('error', (error: NodeJS.ErrnoException) => {
  if (error.code === 'EPIPE') process.exit(0);
  throw error;
});

process.exitCode = await new FsShell().run(process.argv.slice(2));
