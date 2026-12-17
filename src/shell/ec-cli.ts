#!/usr/bin/env node
import { EcAdmin } from './ec-admin.js';

process.stdout.on('error', (error: NodeJS.ErrnoException) => {
  if (error.code === 'EPIPE') process.exit(0);
  throw error;
});

process.exitCode = await new EcAdmin().run(process.argv.slice(2));
