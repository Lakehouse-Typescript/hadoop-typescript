import { expect, it } from 'vitest';
import { waitFor, withYarnCluster } from './helpers/yarn-test-cluster.mjs';
import { YarnApplicationState, YarnFinalApplicationStatus } from '../src/yarn/index.js';

const key = 'yarn.resourcemanager.max-completed-applications';

it('forgets the oldest completed applications but keeps counting them', async () => {
  await withYarnCluster({ settings: { [key]: '2' } }, async cluster => {
    const { executions, waitForExecution, node } = await cluster.startNode();
    const client = await cluster.connectClient();
    const running = await cluster.startUnmanaged(client);
    const finished = await cluster.startUnmanaged(client);
    await finished.finish(YarnFinalApplicationStatus.SUCCEEDED);
    const killed = [];
    for (let i = 0; i < 2; i++) {
      const { applicationId } = await cluster.startUnmanaged(client);
      await client.forceKillApplication(applicationId);
      killed.push(applicationId);
    }
    const listed = async () => (await client.getApplications()).map(report => report.applicationId.id).sort((a, b) => a - b);
    expect(await listed()).toEqual([running.applicationId.id, ...killed.map(id => id.id)]);
    await expect(client.getApplicationReport(finished.applicationId)).rejects.toMatchObject({
      remoteClassName: 'org.apache.hadoop.yarn.exceptions.ApplicationNotFoundException' });
    expect((await client.getApplicationReport(running.applicationId)).state).toBe(YarnApplicationState.RUNNING);

    // A master that unregistered counts as completed only when its container has ended.
    const managed = await cluster.submitManaged(client);
    const master = await cluster.connectLaunchedMaster(await waitForExecution(0));
    await master.register();
    await master.finish(YarnFinalApplicationStatus.SUCCEEDED);
    await node.heartbeat();
    expect(await listed()).toHaveLength(4);
    expect(await master.finish(YarnFinalApplicationStatus.SUCCEEDED)).toEqual({ isUnregistered: true });
    executions[0].complete({ exitStatus: 0 });
    await waitFor(async () => { await node.heartbeat(); return (await listed()).length === 3; });
    expect(await listed()).toEqual([running.applicationId.id, killed[1].id, managed.id]);

    expect(await cluster.metrics()).toMatchObject({ appsSubmitted: 5, appsRunning: 1, appsCompleted: 2, appsKilled: 2, appsFailed: 0 });
    expect((await client.getQueueInfo({ queueName: 'default' })).statistics)
      .toMatchObject({ numAppsSubmitted: 5n, numAppsCompleted: 2n, numAppsKilled: 2n, numAppsFailed: 0n });
  });
});

it.each([[undefined, 1000], ['0', 0], ['-5', 0]])('limits completed applications to %s by configuration', async (value, limit) => {
  await withYarnCluster({ settings: value === undefined ? {} : { [key]: value } }, async cluster => {
    const client = await cluster.connectClient();
    for (let i = 0; i < limit + 2; i += 1) {
      const { applicationId } = await client.getNewApplication();
      await client.submitApplication({ applicationId, unmanagedApplication: true });
      await client.forceKillApplication(applicationId);
    }
    expect(await client.getApplications()).toHaveLength(limit);
  });
});
