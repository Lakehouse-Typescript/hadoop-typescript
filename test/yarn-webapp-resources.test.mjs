import { expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnResourceManagerWebApp } from '../src/yarn/server/resource-manager-webapp.js';

const applicationId = 'application_123_0001';
const attemptId = 'appattempt_123_0001_000001';
const containerId = 'container_123_0001_01_000001';
const app = {
  id: applicationId, state: 'ACCEPTED', finalStatus: 'UNDEFINED', user: 'user03', queue: 'root.default',
  name: 'batch', applicationType: 'MAPREDUCE', tags: [], startedTime: 1n, finishedTime: 0n,
  canView: true, info: { id: applicationId, priority: 2 },
};
const resource = { name: 'example.com/gpu', units: '', value: 2n, tags: ['fast&shared'],
  attributes: [{ key: 'model&name', value: '<sample>' }] };

function options() {
  return {
    host: '127.0.0.1', port: 0, hostname: 'localhost', configuration: new YarnConfiguration(),
    authenticationPolicy: { mapUserName: name => name, authorizeProxyUser: () => false },
    getNodeLabelPartitions: () => [{ name: 'gpu&batch', exclusivity: true, activeNMs: 1,
      resourceAvailable: { memory: 4096n, vCores: 4, resourceValueMap: [resource] } }],
    getClusterInfo: () => ({}), getClusterMetrics: () => ({}), getScheduler: () => ({}),
    getApplications: async () => [app, { ...app, id: 'application_123_0002', canView: false }],
    getApplication: async id => id === applicationId ? app : undefined,
    getApplicationDiagnostics: async () => ({ canView: true, attempts: [{
      id: attemptId, summary: { id: attemptId }, detail: { id: attemptId },
      containers: [{ id: containerId, info: { id: containerId }, listed: true }],
    }] }),
    getNodes: () => [{ id: 'worker:1234', state: 'RUNNING', info: { id: 'worker:1234' } }],
    getNodeLabels: () => [], getNodeLabelsForNode: () => [], getNodeToLabels: () => [],
    mutateNodeLabels: vi.fn(), newApplication: () => ({ id: applicationId, maximumCapability: { memory: 4096n, virtualCores: 4 } }),
    submitApplication: vi.fn(), killApplication: vi.fn(async () => ({ state: 'KILLED', completed: false })),
    moveApplication: vi.fn(async (_, queue) => queue), updateApplicationPriority: vi.fn(async (_, priority) => priority),
    getApplicationTimeout: id => id === applicationId ? { type: 'LIFETIME' } : undefined,
    updateApplicationTimeout: vi.fn(async (_, expiryTime) => ({ type: 'LIFETIME', expiryTime })),
  };
}

it('serializes custom node resources and selects a supported response format', async () => {
  const server = new YarnResourceManagerWebApp(options());
  try {
    await server.listen();
    const url = 'http://127.0.0.1:' + server.getAddress().port + '/ws/v1/cluster';
    const json = await (await fetch(url + '/get-rm-node-labels', { headers: { accept: 'application/*' } })).json();
    expect(json.nodeLabelsInfo[0].partitionInfo.resourceAvailable.resourceInformations.resourceInformation)
      .toEqual(expect.arrayContaining([expect.objectContaining({
        name: 'example.com/gpu', value: 2, tags: ['fast&shared'], attributes: { 'model&name': '<sample>' },
      })]));
    const xml = await fetch(url + '/get-rm-node-labels', { headers: { accept: 'text/xml' } });
    expect(xml.headers.get('content-type')).toContain('xml');
    const body = await xml.text();
    expect(body).toContain('<name>gpu&amp;batch</name>');
    expect(body).toContain('<tag>fast&amp;shared</tag>');
    expect(body).toContain('<key>model&amp;name</key><value>&lt;sample&gt;</value>');
    expect((await fetch(url + '/info', { headers: { accept: 'application/json;q=0,application/xml;q=0' } })).status).toBe(406);
    expect((await (await fetch(url + '/nodes/worker%3A1234')).json()).node.id).toBe('worker:1234');
  } finally { await server.close(); }
});

it('reports application resource state and validates related IDs', async () => {
  const config = options();
  config.configuration.set('yarn.webapp.filter-entity-list-by-user', 'true');
  const server = new YarnResourceManagerWebApp(config);
  try {
    await server.listen();
    const base = 'http://127.0.0.1:' + server.getAddress().port + '/ws/v1/cluster';
    const get = path => fetch(base + path);
    const put = (path, data) => fetch(base + path + '?user.name=user03', {
      method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify(data),
    });
    expect((await (await get('/apps')).json()).apps.app).toHaveLength(1);
    expect((await (await get('/apps/' + applicationId + '/state')).json()).state).toBe('ACCEPTED');
    const statePath = '/apps/' + applicationId + '/state';
    expect((await put(statePath, { state: 'ACCEPTED' })).status).toBe(200);
    const killed = await put(statePath, { state: 'KILLED', diagnostics: 'requested' });
    expect(killed.status).toBe(202);
    expect(killed.headers.get('location')).toContain(statePath);
    expect(config.killApplication).toHaveBeenCalledWith(applicationId, { user: 'user03' }, 'requested');
    expect((await put('/apps/invalid/state', { state: 'KILLED' })).status).toBe(400);
    expect((await put('/apps/application_123_0002/timeout', {})).status).toBe(404);
    expect((await get('/apps/invalid')).status).toBe(400);
    const attempts = '/apps/' + applicationId + '/appattempts/';
    expect((await get(attempts + 'appattempt_123_0002_000001')).status).toBe(404);
    expect((await (await get(attempts + attemptId + '/containers/' + containerId)).json()).container.id).toBe(containerId);
    expect((await get(attempts + attemptId + '/containers/container_123_0001_02_000001')).status).toBe(404);
    expect((await get('/apps/%2F')).status).toBe(400);
    expect((await fetch(base + '/info', { method: 'DELETE' })).status).toBe(405);
  } finally { await server.close(); }
});
