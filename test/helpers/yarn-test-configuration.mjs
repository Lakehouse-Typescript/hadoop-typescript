import { mkdtempSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach } from 'vitest';

const roots = [];
afterEach(async () => {
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })));
});

export function isolateYarnConfiguration(configuration) {
  const root = mkdtempSync(join(tmpdir(), 'yarn-test-'));
  roots.push(root);
  configuration.set('yarn.node-attribute.fs-store.root-dir', join(root, 'attributes'));
  configuration.set('yarn.node-labels.fs-store.root-dir', join(root, 'labels'));
  configuration.set('yarn.nodemanager.local-dirs', join(root, 'local'));
  return configuration;
}
