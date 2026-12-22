import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { HdfsDataNodeReportType } from '../src/hdfs/protocol/data-node-report.js';
import { encodeSendHeartbeatResponse } from '../src/hdfs/protocol/data-node-protocol.js';

it('re-registers a running DataNode and reports its blocks after the NameNode restarts', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-reregister-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0' })) configuration.set(key, value);
  const blockPoolId = 'BP-reregister';
  const options = { namespaceDirectory: join(root, 'nn'), blockPoolId, host: '127.0.0.1', configuration };
  let nn, dn, client;
  try {
    nn = new HdfsNameNodeServer({ ...options, port: 0 }); await nn.listen();
    expect(nn.getDataNodeInfos()).toEqual([]);
    expect(() => nn.getDataNodeInfo()).toThrow(/No HDFS DataNodes/);
    const port = nn.getAddress().port;
    dn = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId, configuration,
      nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 50 }, blockReportIntervalMs: 60_000 });
    await dn.listen();
    expect(nn.getDataNodeInfos().map(info => info.datanodeUuid)).toEqual([dn.getInfo().datanodeUuid]);
    expect(nn.getDataNodeInfo().datanodeUuid).toBe(dn.getInfo().datanodeUuid);
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    const output = await client.createOutputStream('/file', { replication: 1, blockSize: 1024n });
    try { await output.write('persisted block'); } finally { await output.close(); }
    client.close(); client = undefined;
    await nn.close(); nn = undefined;
    nn = new HdfsNameNodeServer({ ...options, port }); await nn.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    for (let i = 0; i < 200; i++) {
      const live = await client.getDatanodeReport(HdfsDataNodeReportType.LIVE);
      const blocks = await client.getBlockLocations('/file', 0n, 1n);
      if (live.length === 1 && blocks?.blocks[0]?.locations.length === 1) break;
      await sleep(25);
    }
    expect(await client.getDatanodeReport(HdfsDataNodeReportType.LIVE)).toHaveLength(1);
    expect((await client.getBlockLocations('/file', 0n, 1n)).blocks[0].locations).toHaveLength(1);
    expect((await client.readRange('/file')).toString()).toBe('persisted block');
  } finally { client?.close(); await dn?.close(); await nn?.close(); await rm(root, { recursive: true, force: true }); }
}, 30_000);

it('registers again and sends a full block report when requested by a heartbeat', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-register-command-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0' })) configuration.set(key, value);
  const blockPoolId = 'BP-register-command';
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId,
    host: '127.0.0.1', port: 0, configuration });
  let dn, client;
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    dn = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId, configuration,
      nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 60_000 }, blockReportIntervalMs: 60_000 });
    await dn.listen();
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    const output = await client.createOutputStream('/file', { replication: 1 });
    try { await output.write('reported block'); } finally { await output.close(); }
    const heartbeat = vi.spyOn(nn, 'sendHeartbeat').mockResolvedValueOnce(encodeSendHeartbeatResponse([], [], [], true));
    const registration = vi.spyOn(nn, 'registerDatanode');
    const report = vi.spyOn(nn, 'blockReport');
    try {
      await dn.sendHeartbeat();
      expect(heartbeat).toHaveBeenCalledOnce();
      expect(registration).toHaveBeenCalledOnce();
      expect(report).toHaveBeenCalledOnce();
      expect(registration.mock.invocationCallOrder[0]).toBeLessThan(report.mock.invocationCallOrder[0]);
      expect((await client.readRange('/file')).toString()).toBe('reported block');
    } finally { heartbeat.mockRestore(); registration.mockRestore(); report.mockRestore(); }
  } finally { client?.close(); await dn?.close(); await nn.close(); await rm(root, { recursive: true, force: true }); }
}, 30_000);
