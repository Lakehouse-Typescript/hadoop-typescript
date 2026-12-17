import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
if (!['linux', 'darwin', 'freebsd'].includes(process.platform)) {
  throw new Error('The cache lock bridge requires a Unix memory locking implementation');
}
const include = [
  process.env.NODE_INCLUDE_DIR,
  resolve(dirname(process.execPath), '../include/node'),
  '/usr/local/include/node',
  '/usr/include/node',
].find((path) => path !== undefined && existsSync(resolve(path, 'node_api.h')));
if (include === undefined) throw new Error('Set NODE_INCLUDE_DIR to the directory containing node_api.h');
const output = resolve(root, 'dist/native/cache-lock.node');
mkdirSync(dirname(output), { recursive: true });
const platformFlags = process.platform === 'darwin'
  ? ['-bundle', '-undefined', 'dynamic_lookup']
  : ['-shared', '-fPIC'];
const args = [
  '-std=c11', '-O2', '-Wall', '-Wextra', `-I${include}`,
  ...(process.env.CFLAGS?.trim().split(/\s+/).filter(Boolean) ?? []),
  resolve(root, 'native/cache-lock.c'), '-o', output, ...platformFlags,
];
const result = spawnSync(process.env.CC ?? 'cc', args, { stdio: 'inherit' });
if (result.error !== undefined) throw result.error;
if (result.status !== 0) process.exit(result.status ?? 1);
