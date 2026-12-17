import { chmodSync, cpSync, mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const projectRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const source = resolve(projectRoot, 'src/common/config/resources');
const destination = resolve(projectRoot, 'dist/common/config/resources');

mkdirSync(dirname(destination), { recursive: true });
cpSync(source, destination, { recursive: true });
const historyDestination = resolve(projectRoot, 'dist/mapreduce/history');
mkdirSync(historyDestination, { recursive: true });
cpSync(resolve(projectRoot, 'src/mapreduce/history/Events.avpr'), resolve(historyDestination, 'Events.avpr'));
chmodSync(resolve(projectRoot, 'dist/shell/cli.js'), 0o755);
chmodSync(resolve(projectRoot, 'dist/mapreduce/yarn-cli.js'), 0o755);
