import { expect, it } from 'vitest';
import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnResourceManagerAdminClient, YarnResourceManagerServer } from '../src/yarn/index.js';

it('honors administrator users, groups and proxy identities', async () => {
  const config = isolateYarnConfiguration(new YarnConfiguration());
  config.set('yarn.admin.acl', 'acl-user03,~acl-operator acl-staff');
  const server = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration: config,
    groupResolver: user => {
      if (user === 'acl-unavailable') throw new Error('Group lookup unavailable');
      return user === 'acl-user06' ? ['acl-staff'] : ['other'];
    } });
  const clients = [];
  try {
    await server.listen();
    for (const user of ['acl-user03', 'acl-user06', 'acl-guest', 'acl-unavailable']) {
      clients.push(await YarnResourceManagerAdminClient.connect({ host: '127.0.0.1',
        port: server.getAdminAddress().port, configuration: config, userInfo: { effectiveUser: user } }));
    }
    await clients[0].refreshQueues();
    await clients[1].refreshQueues();
    expect(await clients[1].getGroupsForUser('acl-user06')).toEqual(['acl-staff']);
    await expect(clients[2].refreshQueues()).rejects.toThrow(/not authorized/);
    await expect(clients[3].refreshQueues()).rejects.toThrow(/not authorized/);
    await expect(server.authorizeYarnAdmin('acl-proxy', 'acl-operator')).resolves.toBeUndefined();
    await expect(server.authorizeYarnAdmin('acl-proxy', 'other')).rejects.toThrow(/not authorized/);
    config.set('yarn.admin.acl', '');
    await clients[0].refreshAdminAcls();
    await expect(server.authorizeYarnAdmin('acl-user03', undefined)).rejects.toThrow(/not authorized/);
  } finally {
    for (const client of clients) client.close();
    await server.close();
  }
}, 60_000);
