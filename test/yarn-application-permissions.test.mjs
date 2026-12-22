import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { ProtobufWriter } from '../src/common/io/index.js';
import { YarnApplicationState, YarnApplicationTimeoutType, YarnClient, YarnResourceManagerServer } from '../src/yarn/index.js';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';

it('applies application view and modification permissions across RPC requests', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  for (const [key, value] of Object.entries({
    'yarn.acl.enable': 'true', 'yarn.admin.acl': '',
    'yarn.scheduler.capacity.root.acl_administer_queue': '',
    'yarn.scheduler.capacity.root.default.acl_administer_queue': '',
    'yarn.resourcemanager.application.max-tags': '2', 'yarn.resourcemanager.application.max-tag.length': '5',
    'yarn.cluster.max-application-priority': '10',
  })) configuration.set(key, value);
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration,
    groupResolver: user => user === 'viewer' ? ['readers'] : [] });
  const clients = {};
  try {
    await rm.listen();
    for (const user of ['owner', 'viewer', 'modifier', 'guest']) {
      clients[user] = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
        userInfo: { effectiveUser: user } });
    }
    const { applicationId } = await clients.owner.getNewApplication();
    const acl = new ProtobufWriter().writeMessage(6, new ProtobufWriter().writeEnum(1, 1).writeString(2, ' readers'))
      .writeMessage(6, new ProtobufWriter().writeEnum(1, 2).writeString(2, 'modifier')).toBuffer();
    const submission = { applicationId, applicationName: 'permissions', unmanagedApplication: true,
      resource: { memory: 1024n, virtualCores: 1 }, applicationMasterContainerSpec: acl };
    for (const [tags, error] of [
      [['one', 'two', 'three'], /Too many applicationTags/], [['longer'], /too long/], [['grün'], /ASCII/],
    ]) await expect(clients.owner.submitApplication({ ...submission, applicationTags: tags })).rejects.toThrow(error);
    await expect(clients.owner.submitApplication({ applicationId, resource: submission.resource }))
      .rejects.toThrow(/am_container_spec/);
    await expect(clients.owner.submitApplication({ ...submission, queue: 'root.missing' })).rejects.toThrow();
    await clients.owner.submitApplication({ ...submission, applicationTags: ['batch'] });
    expect((await clients.viewer.getApplicationReport(applicationId)).currentApplicationAttemptId.attemptId).toBe(1);
    expect((await clients.guest.getApplicationReport(applicationId)).currentApplicationAttemptId.attemptId).toBe(-1);
    await expect(clients.guest.forceKillApplication(applicationId)).rejects.toThrow(/cannot|access/i);
    await expect(clients.guest.updateApplicationPriority(applicationId, 2)).rejects.toThrow(/cannot modify/);
    const timeouts = new Map([[YarnApplicationTimeoutType.LIFETIME, '2099-01-01T00:00:00.000+0000']]);
    await expect(clients.guest.updateApplicationTimeouts(applicationId, timeouts)).rejects.toThrow(/privilege/);
    await expect(clients.guest.moveApplicationAcrossQueues(applicationId, 'root.default')).rejects.toThrow(/cannot modify/);
    expect(await clients.modifier.updateApplicationPriority(applicationId, 2)).toBe(2);
    expect(await clients.modifier.updateApplicationTimeouts(applicationId, timeouts)).toEqual(timeouts);
    await expect(clients.modifier.moveApplicationAcrossQueues(applicationId, '')).rejects.toThrow(/Invalid target queue/);
    await clients.modifier.forceKillApplication(applicationId);
    expect((await clients.owner.getApplicationReport(applicationId)).state).toBe(YarnApplicationState.KILLED);
    expect(await clients.owner.updateApplicationPriority(applicationId, 7)).toBe(2);
  } finally {
    for (const client of Object.values(clients)) client.close();
    await rm.close();
  }
}, 60_000);
