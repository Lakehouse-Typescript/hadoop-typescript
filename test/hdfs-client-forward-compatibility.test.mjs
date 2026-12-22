import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsPermission, XAttrNamespace } from '../src/common/fs/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { CLIENT_NAMENODE_PROTOCOL_NAME, HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer,
  SafeModeAction } from '../src/hdfs/index.js';
import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';

it('exchanges NameNode metadata with future fields', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-client-forward-'));
  const configuration = new HdfsConfiguration();
  configuration.set('user.name', userInfo().username).set('dfs.namenode.safemode.threshold-pct', '0')
    .set('dfs.namenode.safemode.extension', '0').set('dfs.namenode.delegation.token.always-use', 'true');
  const dataNode = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId: 'BP-forward', configuration });
  const server = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId: 'BP-forward',
    host: '127.0.0.1', port: 0, dataNode, configuration });
  let rpc, client;
  try {
    await server.listen();
    rpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port: server.getAddress().port,
      protocolName: CLIENT_NAMENODE_PROTOCOL_NAME, configuration });
    client = HdfsNameNodeClient.fromTransport({ configuration, effectiveUser: userInfo().username,
      tokenEndpoint: { host: '127.0.0.1', port: server.getAddress().port }, transport: {
      async callProtobuf(header, request, options) {
        const result = await rpc.callProtobuf(header, addProtobufForwardFields(request), options);
        const nested = ['getECTopologyResultForPolicies', 'getListing', 'addErasureCodingPolicies']
          .includes(header.methodName) ? { 1: {} } : {};
        return { ...result, payload: addProtobufForwardFields(result.payload, nested) };
      },
      close() { rpc.close(); },
    } });
    await client.mkdirs('/data', new FsPermission(0o755));
    const status = await client.create('/data/file', { replication: 1, blockSize: 4096n })
      ?? await client.getFileInfo('/data/file');
    await client.complete('/data/file', { fileId: status.getFileId() });
    await client.setOwner('/data/file', userInfo().username);
    await client.createSymlink('/data/file', '/data/link', new FsPermission(0o755));
    await client.setXAttr('/data/file', { namespace: XAttrNamespace.USER, name: 'tag', value: Buffer.from('value') });
    await client.allowSnapshot('/data');
    expect((await client.createSnapshot('/data', 'before')).toString()).toBe('/data/.snapshot/before');

    expect((await client.getLocatedFileInfo('/data/file')).status.getFileId()).toBe(status.getFileId());
    expect((await client.getBlockLocations('/data/file', 0n, 1n)).blocks).toEqual([]);
    expect((await client.getStatus()).getCapacity()).toBeGreaterThanOrEqual(0n);
    expect((await client.getStoragePolicy('/data/file')).name).toBe('HOT');
    expect((await client.getStoragePolicies()).length).toBeGreaterThan(0);
    expect(await client.getErasureCodingPolicy('/data/file')).toBeUndefined();
    expect((await client.getErasureCodingPolicies()).length).toBeGreaterThan(0);
    expect(typeof (await client.getECTopologyResultForPolicies()).isSupported).toBe('boolean');
    expect(await client.getEncryptionZoneForPath('/data')).toBeUndefined();
    expect((await client.getEnclosingRoot('/data/file')).toString()).toBe('/');
    expect((await client.getLinkTarget('/data/link')).toString()).toBe('/data/file');
    expect((await client.getAclStatus('/data/file')).owner).toBe(userInfo().username);
    expect((await client.getXAttrs('/data/file'))[0].value.toString()).toBe('value');
    expect((await client.listXAttrs('/data/file'))[0].name).toBe('tag');
    expect((await client.getSnapshotListing('/data')).map(entry => entry.status.getPath().getName())).toEqual(['before']);
    expect(await client.getEncryptionZones()).toEqual([]);
    expect(await client.listReencryptionStatus()).toEqual([]);
    await client.renewLease();
    expect(await client.isFileClosed('/data/file')).toBe(true);

    const listing = await client.getListing('/data');
    expect(listing.partialListing.map(entry => entry.getPath().getName()).sort()).toEqual(['file', 'link']);
    expect((await client.append('/data/file')).fileStatus.getFileId()).toBe(status.getFileId());
    expect(await client.complete('/data/file', { fileId: status.getFileId() })).toBe(true);
    expect(await client.recoverLease('/data/file')).toBe(true);

    const [policy] = await client.addErasureCodingPolicies([
      { schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2 }, cellSize: 1024 },
    ]);
    expect(policy.succeed).toBe(true);
    await client.enableErasureCodingPolicy(policy.policy.name);
    await client.setErasureCodingPolicy('/data', policy.policy.name);
    await client.unsetErasureCodingPolicy('/data');
    const pipeline = await client.create('/pipeline', { replication: 1, blockSize: 4096n })
      ?? await client.getFileInfo('/pipeline');
    const block = await client.addBlock('/pipeline', { fileId: pipeline.getFileId() });
    expect((await client.getAdditionalDatanode('/pipeline', block, { fileId: pipeline.getFileId() })).blockId)
      .toBe(block.blockId);
    const updated = await client.updateBlockForPipeline(block);
    await client.updatePipeline(block, { ...updated, locations: block.locations, storageIds: block.storageIds });
    await client.abandonBlock('/pipeline', updated, { fileId: pipeline.getFileId() });
    expect(await client.complete('/pipeline', { fileId: pipeline.getFileId() })).toBe(true);

    const token = await client.getDelegationToken(userInfo().username);
    expect(await client.renewDelegationToken(token)).toBeGreaterThan(BigInt(Date.now()));
    await client.cancelDelegationToken(token);
    await client.setSafeMode(SafeModeAction.SAFEMODE_ENTER);
    try { expect(await client.saveNamespace()).toBe(true); }
    finally { await client.setSafeMode(SafeModeAction.SAFEMODE_LEAVE); }
  } finally {
    client?.close(); rpc?.close(); await server.close(); await rm(root, { recursive: true, force: true });
  }
}, 45_000);
