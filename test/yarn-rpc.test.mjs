import assert from 'node:assert/strict';
import { mkdtemp, rm as removeTree } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { test } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnApplicationState, YarnClient, YarnResourceManagerServer } from '../src/yarn/index.js';

test('YARN application RPC and web lifecycle', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hadoop-yarn-rpc-'));
  const configuration = new YarnConfiguration();
  configuration.set('yarn.node-labels.fs-store.root-dir', join(root, 'labels'));
  configuration.set('yarn.node-attribute.fs-store.root-dir', join(root, 'attributes'));
  const rm = new YarnResourceManagerServer({
    host: '127.0.0.1',
    port: 0,
    resourceTrackerPort: 0,
    schedulerPort: 0,
    adminPort: 0,
    webappPort: 0,
    configuration,
  });
  let client;
  try {
    await rm.listen();
    client = await YarnClient.connect({
      host: '127.0.0.1',
      port: rm.getAddress().port,
      configuration,
      userInfo: { effectiveUser: userInfo().username },
    });
    assert.ok(await client.getClusterMetrics());
    const { applicationId, maximumCapability } = await client.getNewApplication();
    assert.ok(maximumCapability.memory > 0n);
    await client.submitApplication({
      applicationId,
      applicationName: 'rpc-smoke',
      unmanagedApplication: true,
      resource: { memory: 1024n, virtualCores: 1 },
    });
    assert.equal((await client.getApplicationReport(applicationId)).name, 'rpc-smoke');
    await client.forceKillApplication(applicationId);
    assert.equal((await client.getApplicationReport(applicationId)).state, YarnApplicationState.KILLED);
    const response = await fetch('http://127.0.0.1:' + rm.getWebappAddress().port + '/ws/v1/cluster/info');
    assert.equal(response.status, 200);
  } finally {
    client?.close();
    try {
      await rm.close();
    } finally {
      await removeTree(root, { recursive: true, force: true });
    }
  }
});
