import { isolateYarnConfiguration } from './helpers/yarn-test-configuration.mjs';
import { userInfo } from 'node:os';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnClient, YarnResourceManagerServer, formatApplicationId } from '../src/yarn/index.js';

it('filters application and node listings and negotiates response formats', async () => {
  const configuration = isolateYarnConfiguration(new YarnConfiguration());
  const rm = new YarnResourceManagerServer({ host: '127.0.0.1', port: 0, resourceTrackerPort: 0,
    schedulerPort: 0, adminPort: 0, webappPort: 0, configuration });
  let client;
  try {
    await rm.listen();
    client = await YarnClient.connect({ host: '127.0.0.1', port: rm.getAddress().port, configuration,
      userInfo: { effectiveUser: userInfo().username } });
    const ids = [];
    for (const [name, tag, type] of [['alpha', 'blue', 'BATCH'], ['beta', 'green', 'STREAM']]) {
      const { applicationId } = await client.getNewApplication();
      ids.push(formatApplicationId(applicationId));
      await client.submitApplication({ applicationId, applicationName: name, applicationType: type,
        applicationTags: [tag], unmanagedApplication: true, resource: { memory: 1024n, virtualCores: 1 } });
    }
    const base = 'http://127.0.0.1:' + rm.getWebappAddress().port + '/ws/v1/cluster';
    const request = (path, options = {}) => fetch(base + path, options);
    const apps = async query => (await (await request('/apps?' + query)).json()).apps.app;
    expect((await apps('applicationTags=BLUE&applicationTypes=batch&states=ACCEPTED')).map(a => a.id)).toEqual([ids[0]]);
    expect((await apps('name=beta&user=' + encodeURIComponent(userInfo().username) + '&queue=default')).map(a => a.id)).toEqual([ids[1]]);
    expect(await apps('applicationTags=missing')).toEqual([]);
    expect((await apps('limit=1')).length).toBe(1);
    const selected = await (await request('/apps/' + ids[0] + '?deSelects=resourceRequests,appTimeouts')).json();
    expect(selected.app.id).toBe(ids[0]);
    expect(selected.app.timeouts).toBeUndefined();
    for (const query of ['states=UNKNOWN', 'finalStatus=UNKNOWN', 'limit=0', 'startedTimeBegin=10&startedTimeEnd=5']) {
      const response = await request('/apps?' + query);
      expect(response.status).toBe(400);
      expect((await response.json()).RemoteException).toBeDefined();
    }
    expect((await request('/nodes?states=RUNNING')).status).toBe(200);
    expect((await request('/nodes?states=UNKNOWN')).status).toBe(400);
    expect((await request('/nodes/localhost:12345')).status).toBe(404);
    expect((await request('/apps/' + ids[0] + '/timeouts/INVALID')).status).toBe(400);
    const xml = await request('/scheduler', { headers: { accept: 'application/xml;q=1, application/json;q=0.5' } });
    expect(xml.headers.get('content-type')).toContain('xml');
    expect(await xml.text()).toContain('schedulerInfo');
    expect((await request('/info', { headers: { accept: 'text/plain' } })).status).toBe(406);
    const head = await request('/info', { method: 'HEAD' });
    expect(head.status).toBe(200);
    expect(await head.text()).toBe('');
    expect((await request('/info', { method: 'OPTIONS' })).headers.get('allow')).toContain('GET');
    configuration.set('yarn.webapp.enable-rest-app-submissions', 'false');
    expect((await request('/apps/new-application', { method: 'POST' })).status).toBe(403);
    configuration.set('yarn.webapp.enable-rest-app-submissions', 'true');
    configuration.set('yarn.resourcemanager.webapp.rest-csrf.enabled', 'true');
    const browser = { 'user-agent': 'Mozilla/5.0' };
    expect((await request('/info', { headers: browser })).status).toBe(200);
    const newApplication = '/apps/new-application?user.name=' + encodeURIComponent(userInfo().username);
    expect((await request(newApplication, { method: 'POST', headers: browser })).status).toBe(403);
    expect((await request(newApplication, { method: 'POST', headers: { ...browser, 'X-XSRF-HEADER': 'present' } })).status)
      .toBe(200);
  } finally { client?.close(); await rm.close(); }
}, 30_000);
