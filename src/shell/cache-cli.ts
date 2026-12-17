#!/usr/bin/env node
import { CacheAdmin } from './cache-admin.js';

process.stdout.on('error', (error: NodeJS.ErrnoException) => {
  if (error.code === 'EPIPE') process.exit(0);
  throw error;
});

process.exitCode = await new CacheAdmin().run(process.argv.slice(2));
