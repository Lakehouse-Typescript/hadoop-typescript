import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const platform = process.platform;
if (platform !== 'linux' && platform !== 'darwin' && platform !== 'freebsd') {
  throw new Error('The GSSAPI bridge requires a Unix GSSAPI implementation');
}
const nodeInclude = [
  process.env.NODE_INCLUDE_DIR,
  resolve(dirname(process.execPath), '../include/node'),
  '/usr/local/include/node',
  '/usr/include/node',
].find((path) => path !== undefined && existsSync(resolve(path, 'node_api.h')));
if (nodeInclude === undefined) throw new Error('Set NODE_INCLUDE_DIR to the directory containing node_api.h');
const output = resolve(root, 'dist/native/gssapi.node');
mkdirSync(dirname(output), { recursive: true });
const flags = platform === 'darwin'
  ? ['-bundle', '-undefined', 'dynamic_lookup', '-framework', 'GSS']
  : ['-shared', '-fPIC', process.env.GSSAPI_LIBRARY ?? '-lgssapi_krb5', process.env.KRB5_LIBRARY ?? '-lkrb5'];
const args = [
  '-std=c11', '-O2', '-Wall', '-Wextra', `-I${nodeInclude}`,
  ...(process.env.CFLAGS?.trim().split(/\s+/).filter(Boolean) ?? []),
  ...(process.env.GSSAPI_INCLUDE_DIR === undefined ? [] : [`-I${process.env.GSSAPI_INCLUDE_DIR}`]),
  resolve(root, 'native/gssapi.c'), '-o', output, ...flags,
];
const result = spawnSync(process.env.CC ?? 'cc', args, { stdio: 'inherit' });
if (result.error !== undefined) throw result.error;
if (result.status !== 0) process.exit(result.status ?? 1);
