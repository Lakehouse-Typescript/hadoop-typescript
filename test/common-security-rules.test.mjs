import { chmod, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { afterEach, expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopGroups } from '../src/common/security/groups.js';
import { createHadoopUserNameMapper } from '../src/common/security/kerberos-name.js';

function config(values) {
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries(values)) configuration.set(key, value);
  return configuration;
}

// Every expected name was produced by Hadoop 3.5.0.
it.each([
  [String.raw`RULE:[1:$1@$0](.*\@EXAMPLE\.COM)s/\@.*//`, 'alice@EXAMPLE.COM', 'alice'],
  [String.raw`RULE:[2:$1-$2](svc\-.*)s/\-/_/g`, 'svc/a-b@EXAMPLE.COM', 'svc_a_b'],
  [String.raw`RULE:[1:$1](a[\-\_]b)s/[\-\_]/./`, 'a-b@EXAMPLE.COM', 'a.b'],
  [String.raw`RULE:[1:$1](\w+\d)s/(\w)(\d)$/$2$1/`, 'ab1@EXAMPLE.COM', 'a1b'],
  [String.raw`RULE:[1:$1](a\ b|a\#b)s/\#/x/`, 'a#b@EXAMPLE.COM', 'axb'],
])('accepts escaped punctuation in the rule %s', (rule, principal, expected) => {
  const map = createHadoopUserNameMapper(config({ 'hadoop.security.auth_to_local': rule }), true, 'EXAMPLE.COM');
  expect(map(principal)).toBe(expected);
});

const roots = [];
afterEach(async () => {
  vi.unstubAllEnvs();
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});
async function installId(script) {
  const root = await mkdtemp(join(tmpdir(), 'hadoop-groups-'));
  roots.push(root);
  const log = join(root, 'calls');
  if (script !== undefined) {
    await writeFile(join(root, 'id'), `#!/bin/sh\necho "$2" >> '${log}'\n${script}\n`);
    await chmod(join(root, 'id'), 0o755);
  }
  return { root, calls: async () => (await readFile(log, 'utf8').catch(() => '')).split('\n').filter(Boolean) };
}

it.skipIf(process.platform === 'win32')('gives a user that the host does not know no groups', async () => {
  expect(await new HadoopGroups(config({})).getGroups('no-such-user-for-hadoop')).toEqual([]);

  const { root, calls } = await installId(`echo "id: '$2': no such user" >&2; exit 1`);
  vi.stubEnv('PATH', root + delimiter + process.env.PATH);
  const cached = new HadoopGroups(config({ 'hadoop.security.groups.negative-cache.secs': '30' }));
  expect([await cached.getGroups('ghost'), await cached.getGroups('ghost')]).toEqual([[], []]);
  expect(await calls()).toEqual(['ghost']);
  const uncached = new HadoopGroups(config({ 'hadoop.security.groups.negative-cache.secs': '0' }));
  await uncached.getGroups('ghost');
  await uncached.getGroups('ghost');
  expect(await calls()).toEqual(['ghost', 'ghost', 'ghost']);
});

it.skipIf(process.platform === 'win32')('still reports group lookups that could not run or finish', async () => {
  const failing = await installId('echo "id: cannot reach the directory service" >&2; exit 1');
  vi.stubEnv('PATH', failing.root + delimiter + process.env.PATH);
  const groups = new HadoopGroups(config({}));
  await expect(groups.getGroups('alice')).rejects.toThrow(/Could not resolve Hadoop groups/);
  await expect(groups.getGroups('alice')).rejects.toThrow(/Could not resolve Hadoop groups/);
  expect(await failing.calls()).toEqual(['alice', 'alice']);

  const slow = await installId(`echo "id: '$2': no such user" >&2; exec sleep 5`);
  vi.stubEnv('PATH', slow.root + delimiter + process.env.PATH);
  await expect(new HadoopGroups(config({ 'hadoop.security.groups.shell.command.timeout': '200ms' })).getGroups('alice'))
    .rejects.toThrow(/Could not resolve Hadoop groups/);

  const missing = await installId();
  vi.stubEnv('PATH', missing.root);
  await expect(new HadoopGroups(config({})).getGroups('alice')).rejects.toThrow(/Could not resolve Hadoop groups/);
});
