import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import {
  YarnClient, YarnNodeManagerServer, YarnResourceManagerServer, YarnResourceManagerAdminClient,
  YarnApplicationTimeoutType, YarnNodeState, YarnNodeAttributeMappingOperation,
} from '../src/yarn/index.js';
import { YarnReservationRequestInterpreter } from '../src/yarn/protocol/reservation-protocol.js';

it('serves application, reservation, node, and administration APIs', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-admin-'));
  const config = new YarnConfiguration();
  const profiles = join(root, 'profiles.json');
  await writeFile(profiles, JSON.stringify({ default: { 'memory-mb': 2048, vcores: 2 }, small: { 'memory-mb': 1024, vcores: 1 } }));
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username,
    'yarn.nodemanager.local-dirs': join(root, 'nm'),
    'yarn.node-labels.enabled': 'true',
    'yarn.node-labels.fs-store.root-dir': pathToFileURL(join(root, 'labels')).href,
    'yarn.node-attribute.fs-store.root-dir': pathToFileURL(join(root, 'attributes')).href,
    'yarn.resourcemanager.resource-profiles.enabled': 'true',
    'yarn.resourcemanager.resource-profiles.source-file': profiles,
    'yarn.scheduler.capacity.root.queues': 'plan,default',
    'yarn.scheduler.capacity.root.plan.capacity': '50',
    'yarn.scheduler.capacity.root.default.capacity': '50',
    'yarn.scheduler.capacity.root.plan.reservable': 'true',
    'yarn.resourcemanager.reservation-system.enable': 'true',
    'yarn.cluster.max-application-priority': '10',
    'yarn.resourcemanager.reservation-system.planfollower.time-step': '1000',
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '60000',
  })) config.set(key, value);
  const rmServer = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0,
    resourceTrackerPort: 0, schedulerPort: 0, adminPort: 0, webappPort: 0, configuration: config });
  let nm, client, admin;
  try {
    await rmServer.listen();
    config.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rmServer.getResourceTrackerAddress().port);
    nm = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration: config,
      resource: { memory: 8192n, virtualCores: 8 }, containerExecutor: { startContainer() { throw new Error('Unexpected container'); } } });
    await nm.listen();
    const options = { host: '127.0.0.1', configuration: config, userInfo: { effectiveUser: userInfo().username } };
    client = await YarnClient.connect({ ...options, port: rmServer.getAddress().port });
    admin = await YarnResourceManagerAdminClient.connect({ ...options, port: rmServer.getAdminAddress().port });
    const node = nm.getNodeId();
    expect((await client.getClusterNodes([YarnNodeState.RUNNING])).map(n => n.nodeId)).toContainEqual(node);
    const metrics = await client.getClusterMetrics();
    expect(metrics.numActiveNodeManagers).toBe(1);
    expect((await client.getQueueInfo({ queueName: 'root', includeChildQueues: true, recursive: true })).childQueues.length).toBe(2);
    expect((await client.getQueueUserAcls()).length).toBeGreaterThan(0);
    expect((await client.getResourceProfile('small')).memory).toBe(1024n);
    expect((await client.getResourceProfiles()).has('small')).toBe(true);
    expect((await client.getResourceTypeInfo()).length).toBeGreaterThan(0);
    expect((await admin.getGroupsForUser(userInfo().username)).length).toBeGreaterThan(0);
    await admin.refreshUserToGroupsMappings();
    await admin.refreshClusterMaxPriority();
    await admin.refreshQueues();
    await admin.addToClusterNodeLabels([{ name: 'gpu', exclusive: true }, { name: 'shared', exclusive: false }]);
    await admin.replaceLabelsOnNodes([{ nodeId: node, labels: ['gpu'] }], { failOnUnknownNodes: true });
    expect(await client.getClusterNodeLabels()).toEqual(expect.arrayContaining([{ name: 'gpu', exclusive: true }]));
    expect((await client.getNodeToLabels()).find(m => m.nodeId.port === node.port).labels).toEqual(['gpu']);
    expect((await client.getLabelsToNodes(['gpu']))[0].nodeIds).toContainEqual(node);
    const attribute = { prefix: 'rm.yarn.io', name: 'zone', value: 'west' };
    await admin.mapAttributesToNodes({ operation: YarnNodeAttributeMappingOperation.REPLACE,
      mappings: [{ node: node.host, attributes: [attribute] }], failOnUnknownNodes: true });
    expect((await client.getClusterNodeAttributes()).some(a => a.name === 'zone')).toBe(true);
    expect((await client.getNodesToAttributes([node.host])).length).toBeGreaterThan(0);
    expect((await client.getAttributesToNodes([{ prefix: 'rm.yarn.io', name: 'zone' }])).length).toBeGreaterThan(0);
    await admin.updateNodeResource([{ nodeId: node, resource: { memory: 4096n, virtualCores: 4 }, overCommitTimeoutMs: -1 }]);
    await nm.heartbeat();
    expect((await client.getClusterNodes())[0].capability.memory).toBe(4096n);

    const reservationId = await client.getNewReservation();
    const now = Date.now();
    const definition = { arrival: BigInt(now + 5000), deadline: BigInt(now + 60000), reservationName: 'batch',
      reservationRequests: { interpreter: YarnReservationRequestInterpreter.ALL, reservationResources: [
        { capability: { memory: 1024n, virtualCores: 1 }, numContainers: 1, concurrency: 1, duration: 5000n },
      ] } };
    await client.submitReservation({ queue: 'root.plan', reservationId, reservationDefinition: definition });
    let reservations = await client.listReservations({ queue: 'root.plan', includeResourceAllocations: true });
    expect(reservations).toHaveLength(1);
    expect(reservations[0].allocationRequests.length).toBeGreaterThan(0);
    await client.updateReservation({ reservationId, reservationDefinition: { ...definition, reservationName: 'updated' } });
    reservations = await client.listReservations({ queue: 'root.plan' });
    expect(reservations[0].reservationDefinition.reservationName).toBe('updated');
    await client.deleteReservation(reservationId);
    expect(await client.listReservations({ queue: 'root.plan' })).toEqual([]);

    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, applicationName: 'report-test', queue: 'default',
      resource: { memory: 1024n, virtualCores: 1 }, unmanagedApplication: true, priority: 1, applicationTags: ['sample'],
      applicationTimeouts: new Map([[YarnApplicationTimeoutType.LIFETIME, 300n]]) });
    const report = await client.getApplicationReport(applicationId);
    expect(report.name).toBe('report-test');
    expect((await client.getApplications({ applicationTags: ['sample'] })).map(a => a.applicationId)).toContainEqual(applicationId);
    expect((await client.getApplicationAttempts(applicationId)).length).toBeGreaterThan(0);
    expect((await client.updateApplicationPriority(applicationId, 2))).toBe(2);
    const expiry = '2099-01-01T00:00:00.000+0000';
    expect((await client.updateApplicationTimeouts(applicationId, new Map([[YarnApplicationTimeoutType.LIFETIME, expiry]]))).get(YarnApplicationTimeoutType.LIFETIME)).toBe(expiry);

    const base = 'http://127.0.0.1:' + rmServer.getWebappAddress().port + '/ws/v1/cluster';
    for (const endpoint of ['/info', '/metrics', '/scheduler', '/nodes', '/apps', '/get-rm-node-labels', '/get-node-to-labels']) {
      const response = await fetch(base + endpoint + '?user.name=' + encodeURIComponent(userInfo().username));
      expect(response.status, endpoint).toBe(200);
      expect(await response.text()).toContain('{');
    }
    const xml = await fetch(base + '/metrics', { headers: { accept: 'application/xml' } });
    expect(xml.status).toBe(200);
    expect(await xml.text()).toContain('<');
    const web = async (path, method, body, contentType = 'application/json') => {
      const separator = path.includes('?') ? '&' : '?';
      return fetch(base + path + separator + 'user.name=' + encodeURIComponent(userInfo().username), {
        method, headers: body === undefined ? {} : { 'content-type': contentType },
        ...(body === undefined ? {} : { body: contentType === 'application/json' ? JSON.stringify(body) : body }),
      });
    };
    const labels = await (await web('/get-node-labels', 'GET')).json();
    expect(labels.nodeLabelsInfo.nodeLabelInfo).toEqual(expect.arrayContaining([
      expect.objectContaining({ name: 'gpu', exclusivity: true }),
      expect.objectContaining({ name: 'shared', exclusivity: false }),
    ]));
    const mappings = await (await web('/get-node-to-labels', 'GET')).json();
    expect(mappings.nodeToLabelsInfo.nodeToLabels.entry).toEqual(expect.arrayContaining([
      expect.objectContaining({ key: node.host + ':' + node.port }),
    ]));
    const selected = await (await web('/label-mappings?labels=gpu', 'GET')).json();
    expect(selected.labelsToNodesInfo.labelsToNodes.entry).toHaveLength(1);
    expect(selected.labelsToNodesInfo.labelsToNodes.entry[0].key.name).toBe('gpu');
    const allocated = await web('/apps/new-application', 'POST');
    expect(allocated.status).toBe(200);
    const webId = (await allocated.json())['application-id'];
    const submitted = await web('/apps', 'POST', {
      'application-submission-context': {
        'application-id': webId, 'application-name': 'web-report', queue: 'default',
        resource: { memory: 1024, vCores: 1 }, 'unmanaged-AM': true, priority: 1,
        'application-tags': { tag: ['web'] },
        'am-container-spec': {
          environment: { entry: [{ key: 'MODE', value: 'batch' }] },
          commands: { command: ['echo ready'] }, 'application-acls': { VIEW_APP: '*' },
          'service-data': { service: 'aGVsbG8=' }, credentials: { secrets: { key: 'aGVsbG8=' } },
          'local-resources': { input: { resource: 'file:///tmp/input', size: 4, timestamp: 1, type: 'FILE', visibility: 'PRIVATE' } },
        },
      },
    });
    expect(submitted.status).toBe(202);
    expect(submitted.headers.get('location')).toContain(webId);
    expect((await client.getApplications({ applicationTags: ['web'] }))[0].name).toBe('web-report');
    expect((await web('/apps/' + webId + '/priority', 'PUT', '<applicationpriority><priority>3</priority></applicationpriority>', 'application/xml')).status).toBe(200);
    expect((await web('/apps/' + webId + '/queue', 'PUT', { queue: 'default' })).status).toBe(200);
    expect((await (await web('/apps/' + webId + '/queue', 'GET')).json()).queue).toBe('root.default');
    expect((await (await web('/apps/' + webId + '/priority', 'GET')).json()).priority).toBe(3);
    expect((await (await web('/apps/' + webId + '/state', 'GET')).json()).state).toBeTruthy();
    expect((await web('/apps/' + webId + '/timeout', 'PUT', { type: 'LIFETIME', expiryTime: expiry })).status).toBe(200);
    expect((await web('/apps/' + webId + '/timeouts/LIFETIME', 'GET')).status).toBe(200);
    expect((await (await web('/apps/' + webId + '/timeouts', 'GET')).json()).timeouts.timeout).toHaveLength(1);
    expect((await web('/apps/' + webId + '/timeouts/INVALID', 'GET')).status).toBe(400);
    expect((await web('/apps/' + webId + '/state', 'PUT', { state: 'RUNNING' })).status).toBe(400);
    expect((await web('/apps/' + webId + '/state', 'PUT', { state: 'KILLED', diagnostics: 'done' })).status).toBe(200);
    expect((await web('/add-node-labels', 'POST', { nodeLabelInfo: [{ name: 'web', exclusivity: false }] })).status).toBe(200);
    expect((await web('/replace-node-to-labels', 'POST', { nodeToLabels: [{ nodeId: node.host + ':' + node.port, labels: ['web'] }] })).status).toBe(200);
    const nodePath = '/nodes/' + encodeURIComponent(node.host + ':' + node.port);
    expect((await web(nodePath + '/get-labels', 'GET')).status).toBe(200);
    expect((await web(nodePath + '/replace-labels?labels=gpu', 'POST')).status).toBe(200);
    expect((await web('/remove-node-labels?labels=web', 'POST')).status).toBe(200);
    expect((await web('/apps', 'POST', '<!DOCTYPE x><x/>', 'application/xml')).status).toBe(400);
    expect((await web('/apps', 'POST', 'text', 'text/plain')).status).toBe(415);
    expect(await client.forceKillApplication(applicationId, 'finished test')).toBe(true);
    await admin.removeFromClusterNodeLabels(['gpu', 'shared']);
    expect(await client.getClusterNodeLabels()).toEqual([]);
  } finally {
    admin?.close(); client?.close(); await nm?.close(); await rmServer.close();
    await rm(root, { recursive: true, force: true });
  }
}, 90_000);
