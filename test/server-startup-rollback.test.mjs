import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration, YarnConfiguration } from '../src/common/config/index.js';
import { HdfsNameNodeServer } from '../src/hdfs/server/name-node-server.js';
import { YarnNodeManagerServer } from '../src/yarn/server/node-manager-server.js';
import { YarnResourceManagerServer } from '../src/yarn/server/resource-manager-server.js';

async function occupiedPort() {
  const server = createServer(socket => socket.destroy());
  server.listen(0, '127.0.0.1'); await once(server, 'listening');
  return { port: server.address().port, async close() { server.close(); await once(server, 'close'); } };
}

async function expectOccupiedPort(operation) {
  const error = await operation.then(() => undefined, failure => failure);
  expect(error?.code ?? error?.cause?.code).toBe('EADDRINUSE');
}

it('releases ResourceManager listeners and providers when a listener cannot start', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-startup-'));
  const occupied = await occupiedPort();
  try {
    for (const portKey of ['port', 'resourceTrackerPort', 'schedulerPort', 'adminPort', 'webappPort']) {
      const configuration = new YarnConfiguration();
      configuration.set('yarn.node-labels.enabled', 'true');
      configuration.set('yarn.node-labels.configuration-type', 'delegated-centralized');
      configuration.set('yarn.node-labels.fs-store.root-dir', join(root, portKey, 'labels'));
      configuration.set('yarn.node-attribute.fs-store.root-dir', join(root, portKey, 'attributes'));
      let started = false, closed = false;
      const rmServer = new YarnResourceManagerServer({ host: '127.0.0.1', resourceTrackerHost: '127.0.0.1',
        schedulerHost: '127.0.0.1', adminHost: '127.0.0.1', webappHost: '127.0.0.1',
        port: 0, resourceTrackerPort: 0, schedulerPort: 0, adminPort: 0, webappPort: 0, [portKey]: occupied.port,
        configuration, nodeLabelsMappingProvider: {
          start() { started = true; }, getNodeLabels() { return []; }, close() { closed = true; },
        } });
      try {
        await expectOccupiedPort(rmServer.listen());
        expect(started).toBe(true); expect(closed).toBe(true);
        await expect(rmServer.listen()).rejects.toThrow(/closed/);
      } finally { await rmServer.close(); }
    }
  } finally { await occupied.close(); await rm(root, { recursive: true, force: true }); }
}, 60_000);

it.each(['rpc', 'http'])('closes NameNode listeners after an occupied %s port', async listener => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-startup-'));
  const occupied = await occupiedPort();
  const server = new HdfsNameNodeServer({ namespaceDirectory: root, blockPoolId: 'BP-startup',
    host: '127.0.0.1', port: listener === 'rpc' ? occupied.port : 0, configuration: new HdfsConfiguration(),
    ...(listener === 'http' ? { web: { httpAddress: { host: '127.0.0.1', port: occupied.port } } } : {}) });
  try { await expectOccupiedPort(server.listen()); }
  finally { await server.close(); await occupied.close(); await rm(root, { recursive: true, force: true }); }
}, 60_000);

it('closes the NodeManager listener when registration cannot connect', async () => {
  const unused = await occupiedPort();
  const port = unused.port; await unused.close();
  const configuration = new YarnConfiguration();
  configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + port);
  const node = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
    resource: { memory: 4096n, virtualCores: 4 },
    resourceTrackerClientOptions: { connectRetries: 0, connectTimeoutRetries: 0, connectTimeoutMs: 1000 },
    containerExecutor: { startContainer() { throw new Error('Unexpected launch'); } } });
  try {
    await expect(node.listen()).rejects.toThrow();
    await expect(node.listen()).rejects.toThrow(/closed/);
  } finally { await node.close(); }
}, 60_000);
