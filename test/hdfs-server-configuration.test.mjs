import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsDataNodeServer, HdfsNameNodeServer } from '../src/hdfs/index.js';

const base = { namespaceDirectory: '/tmp/hdfs-config-fixture', blockPoolId: 'BP-config' };
it.each([
  [{ maximumListingEntries: 0 }, /directory listing limit/],
  [{ dataNode: {}, dataNodes: [] }, /either dataNode or dataNodes/],
  [{ dataNodes: [null, null] }, /unique DataNode/],
  [{ blockPoolId: '' }, /block pool ID/],
  [{ dataNodes: [{ getBlockPoolId: () => 'other' }] }, /same block pool/],
  [{ dataNodeHeartbeatExpirationMs: 0 }, /heartbeat expiration/],
])('validates NameNode options %o', (options, message) => {
  expect(() => new HdfsNameNodeServer({ ...base, ...options })).toThrow(message);
});

it.each([
  ['dfs.encrypt.data.transfer', 'true', /requires block access tokens/],
  ['dfs.datanode.ec.reconstruction.xmits.weight', '-1', /transfer weight/],
  ['dfs.batched.ls.limit', '0', /batched listing/],
  ['dfs.namenode.reencrypt.batch.size', '0', /re-encryption/],
  ['dfs.namenode.reencrypt.edek.threads', '0', /re-encryption/],
  ['dfs.block.replicator.classname', 'BlockPlacementPolicyWithNodeGroup', /NetworkTopologyWithNodeGroup/],
  ['dfs.namenode.lease-recheck-interval-ms', '0', /lease recovery/],
  ['dfs.namenode.path.based.cache.retry.interval.ms', '-1', /cache command retry/],
  ['dfs.namenode.safemode.threshold-pct', '', /empty string/],
  ['dfs.namenode.safemode.threshold-pct', 'invalid', /threshold-pct/],
  ['dfs.namenode.safemode.replication.min', '0', /minimum replication/],
  ['dfs.namenode.replication.max-streams', '0', /maximum HDFS replication/],
  ['dfs.namenode.replication.max-streams-hard-limit', '0', /hard limit/],
  ['dfs.namenode.replication.work.multiplier.per.iteration', '0', /work multiplier/],
])('validates NameNode setting %s', (key, value, message) => {
  const configuration = new HdfsConfiguration(); configuration.set(key, value);
  expect(() => new HdfsNameNodeServer({ ...base, configuration })).toThrow(message);
});

it.each(['invalid address', 'namenode:8020/path', 'namenode:8020?mode=other'])
('validates the NameNode RPC address %s', address => {
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.namenode.rpc-address', address);
  expect(() => new HdfsNameNodeServer({ ...base, configuration })).toThrow(/Invalid HDFS NameNode RPC address/);
});

it('prefers the nameservice and NameNode specific RPC address', async () => {
  const configuration = new HdfsConfiguration();
  configuration.set('dfs.nameservice.id', 'cluster');
  configuration.set('dfs.ha.namenode.id', 'primary');
  configuration.set('dfs.namenode.rpc-address', 'invalid address');
  configuration.set('dfs.namenode.rpc-address.cluster.primary', '[::1]:8020');
  const server = new HdfsNameNodeServer({ ...base, configuration, host: '127.0.0.1', port: 0 });
  await server.close();
});

const dataNode = { dataDirectory: '/tmp/hdfs-config-dn', blockPoolId: 'BP-config' };
it.each([
  [{ dataDirectory: '' }, /data directory/], [{ blockPoolId: '' }, /block pool/], [{ host: '' }, /bind host/],
  [{ advertisedHost: '' }, /advertised host/], [{ port: -1 }, /transfer port/], [{ ipcPort: 70000 }, /IPC port/],
  [{ maximumPacketSize: 63 }, /packet size/], [{ maximumBlockLength: 0n }, /block length/],
  [{ datanodeUuid: '' }, /UUID/], [{ storageUuid: '' }, /UUID/], [{ blockReportIntervalMs: 0 }, /report interval/],
  [{ additionalStorageVolumes: [{ directory: '/tmp/hdfs-config-dn' }] }, /unique directories/],
  [{ storageUuid: 'same', additionalStorageVolumes: [{ directory: '/tmp/hdfs-config-other', storageUuid: 'same' }] }, /UUIDs/],
])('validates DataNode options %o', (options, message) => {
  expect(() => new HdfsDataNodeServer({ ...dataNode, ...options })).toThrow(message);
});

it.each([
  ['dfs.datanode.ec.reconstruction.threads', '0', /erasure coding concurrency/],
  ['dfs.datanode.ec.reconstruction.xmits.weight', '-1', /erasure coding concurrency/],
  ['dfs.cachereport.intervalMsec', '-1', /cache report interval/],
])('validates DataNode setting %s', (key, value, message) => {
  const configuration = new HdfsConfiguration(); configuration.set(key, value);
  expect(() => new HdfsDataNodeServer({ ...dataNode, configuration })).toThrow(message);
});

it('validates DataNode storage and token options', () => {
  expect(() => new HdfsDataNodeServer({ ...dataNode, maximumBlockLength: 1.5 })).toThrow(/block length/);
  expect(() => new HdfsDataNodeServer({ ...dataNode, additionalStorageVolumes: [{ directory: '' }] }))
    .toThrow(/directories must not be empty/);
  expect(() => new HdfsDataNodeServer({ ...dataNode, blockTokenResolver: () => undefined }))
    .toThrow(/requires a block token validator/);
});
