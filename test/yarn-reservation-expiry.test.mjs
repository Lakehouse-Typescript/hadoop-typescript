import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { userInfo } from 'node:os';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnClient, YarnNodeManagerServer, YarnResourceManagerAdminClient, YarnResourceManagerServer } from '../src/yarn/index.js';
import { formatReservationId, YarnReservationRequestInterpreter } from '../src/yarn/protocol/reservation-protocol.js';

it.each(['delete', 'refresh'])('moves applications out of a reservation on %s', async action => {
  let now = Math.floor(Date.now() / 1000) * 1000;
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'yarn.scheduler.capacity.root.queues': 'plan,default',
    'yarn.scheduler.capacity.root.plan.capacity': '50',
    'yarn.scheduler.capacity.root.default.capacity': '50',
    'yarn.scheduler.capacity.root.plan.reservable': 'true',
    'yarn.resourcemanager.reservation-system.enable': 'true',
    'yarn.resourcemanager.reservation-system.planfollower.time-step': '1000',
    'yarn.resourcemanager.nodemanagers.heartbeat-interval-ms': '60000',
  })) configuration.set(key, value);
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration, clock: () => now });
  let node, client, admin;
  try {
    await rm.listen();
    configuration.set('yarn.resourcemanager.resource-tracker.address', '127.0.0.1:' + rm.getResourceTrackerAddress().port);
    node = new YarnNodeManagerServer({ host: '127.0.0.1', port: 0, nodeHost: '127.0.0.1', configuration,
      resource: { memory: 8192n, virtualCores: 8 } });
    await node.listen();
    const options = { host: '127.0.0.1', configuration, userInfo: { effectiveUser: userInfo().username } };
    client = await YarnClient.connect({ ...options, port: rm.getAddress().port });
    admin = await YarnResourceManagerAdminClient.connect({ ...options, port: rm.getAdminAddress().port });
    const reservationId = await client.getNewReservation();
    await client.submitReservation({ queue: 'root.plan', reservationId, reservationDefinition: {
      arrival: BigInt(now), deadline: BigInt(now + 20_000), reservationName: 'batch',
      reservationRequests: { interpreter: YarnReservationRequestInterpreter.ALL, reservationResources: [{
        capability: { memory: 1024n, virtualCores: 1 }, numContainers: 1, concurrency: 1, duration: 10_000n,
      }] },
    } });
    const { applicationId } = await client.getNewApplication();
    await client.submitApplication({ applicationId, reservationId, queue: 'root.plan', unmanagedApplication: true,
      resource: { memory: 1024n, virtualCores: 1 } });
    expect((await client.getApplicationReport(applicationId)).queue).toBe('root.plan.' + formatReservationId(reservationId));
    if (action === 'delete') await client.deleteReservation(reservationId);
    else { now += 30_000; await admin.refreshQueues(); }
    expect((await client.getApplicationReport(applicationId)).queue).toBe('root.plan.plan-default');
    await client.forceKillApplication(applicationId);
  } finally { admin?.close(); client?.close(); await node?.close(); await rm.close(); }
}, 30_000);
